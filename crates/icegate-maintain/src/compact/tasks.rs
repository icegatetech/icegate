//! Jobmanager task layer for compaction.
//!
//! One runner per task code, each registered as the jobmanager [`TaskExecutor`] of that code.
//! A runner is the ONLY place that knows about the jobmanager: it opens the task's tracing
//! span, parses the serialized payload, drives the matching domain executor with the task
//! named as the writer of the snapshot it commits, records that snapshot in the task's
//! baggage, and returns the outcome the worker applies to the task. The domain modules
//! ([`crate::compact::data`], [`crate::compact::manifest`]) stay free of jobmanager
//! dependencies and are unit-testable without one.
//!
//! PLAN is the exception that proves the rule: fanning out REWRITE and MANIFEST
//! tasks IS a jobmanager operation, so [`PlanTaskRunner`] holds the planning
//! I/O itself and delegates only the pure bin-packing to
//! [`crate::compact::data::planner`].
//!
//! This layer also owns the trace handoff across the fan-out: PLAN puts its own
//! W3C traceparent into every task payload, and the runner that picks the task up
//! adds it to its span as a span link — see `link_planning_span` in this module
//! for why a link, and not a parent, is what joins them.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use iceberg::Catalog;
use icegate_common::icegate_table_ident;
use icegate_common::job_baggage::{
    SNAPSHOT_ID_KEY, TABLE_KEY, TaskIdentity, format_snapshot_id, insert_baggage_entry, record_execution_baggage,
};
use icegate_common::job_payload::{
    COMPACT_FILES_TASK_CODE, COMPACT_MANIFEST_TASK_CODE, ManifestCompactInput, RewriteInput,
};
use icegate_common::manifest_scan::list_data_files_with_stats;
use jobmanager::{
    Baggage, Error as JobError, TaskCode, TaskContext, TaskDefinition, TaskExecutor, TaskOutcome, TaskRef, TaskResult,
};
use tracing::{Instrument, info, info_span};

use crate::compact::compactor::CompactJobSpec;
use crate::compact::data::planner::{PlannerLimits, plan_rewrite_groups};
use crate::compact::data::rewrite::{CompactFilesExecutor, RewriteOutcome};
use crate::compact::manifest::rewrite::{ManifestCompactExecutor, ManifestCompactOutcome};
use crate::compact::metrics::CompactMetrics;

/// Per-table PLAN runner: enumerate the table's data files, bin-pack them into
/// rewrite groups, and fan out one REWRITE task per group.
///
/// Holds everything one job's PLAN task needs by value/`Arc` so the executor
/// closure is `'static`. Constructed by [`crate::compact::compactor`], which is
/// why the fields are crate-visible rather than behind a wide constructor.
pub struct PlanTaskRunner {
    /// Generic Iceberg catalog used to load the table fresh each iteration.
    pub(super) catalog: Arc<dyn Catalog>,
    /// The table this runner plans for, with its sort/encoding policy.
    pub(super) spec: CompactJobSpec,
    /// Tunables deciding which partitions to skip and how large a group may grow.
    pub(super) planner_limits: PlannerLimits,
    pub(super) compact_files_timeout: Duration,
    pub(super) compact_manifest_timeout: Duration,
    /// Compaction instruments shared with this job's other runners; the PLAN
    /// path records the partition compacted/skipped and group fan-out counts.
    pub(super) metrics: CompactMetrics,
}

impl PlanTaskRunner {
    /// Run one PLAN task: load the table fresh, plan rewrite groups against its
    /// current `main` snapshot, submit a REWRITE task per group, and complete
    /// the PLAN task.
    ///
    /// If the table has no current snapshot (freshly created, never committed
    /// to) or the planner finds no work, the task completes with no REWRITE
    /// tasks submitted.
    async fn run(&self, ctx: &TaskContext) -> std::result::Result<TaskOutcome, JobError> {
        // `rewrite_groups` is only known once the planner has run; declare it
        // empty and fill it in from `run_plan` via `Span::record`.
        let span = info_span!(
            "compact_plan",
            table = self.spec.table,
            rewrite_groups = tracing::field::Empty
        );
        self.run_plan(ctx).instrument(span).await
    }

    /// The instrumented body of [`Self::run`], split out so the `compact_plan`
    /// span wraps the whole async future (an [`tracing::Span::entered`] guard
    /// cannot be held across the `.await` points without making the future
    /// `!Send`).
    ///
    /// Cancellation is checked before each potentially slow step (table load, data
    /// file enumeration) and before fanning out each REWRITE task, so a shutdown
    /// stops the PLAN promptly. A cancelled PLAN resolves to [`TaskOutcome::Cancelled`],
    /// so nothing it planned is persisted and the PLAN task is executed again later —
    /// planning is idempotent, and a partially fanned-out group set would otherwise be
    /// re-derived on top of the tasks already written.
    async fn run_plan(&self, ctx: &TaskContext) -> std::result::Result<TaskOutcome, JobError> {
        if ctx.is_cancelled() {
            return Ok(TaskOutcome::Cancelled);
        }
        let table_ident = icegate_table_ident(self.spec.table);
        let table = self
            .catalog
            .load_table(&table_ident)
            .instrument(info_span!("compact_plan_load_table", table = self.spec.table))
            .await
            .map_err(|e| JobError::Other(format!("failed to load table '{}': {e}", self.spec.table)))?;

        // Without a current snapshot there is nothing to compact. The rewrite
        // transaction guards its own concurrency, so the planner no longer needs
        // to capture a base snapshot id for the REWRITE tasks.
        if table.metadata().current_snapshot_id().is_none() {
            info!(
                "compact plan: table '{}' has no snapshot, nothing to do",
                self.spec.table
            );
            return Ok(TaskOutcome::empty());
        }

        if ctx.is_cancelled() {
            return Ok(TaskOutcome::Cancelled);
        }
        let stats = list_data_files_with_stats(&table, self.spec.descriptor)
            .instrument(info_span!("compact_plan_list_data_files", table = self.spec.table))
            .await
            .map_err(|e| JobError::Other(format!("failed to enumerate data files: {e}")))?;

        let outcome = plan_rewrite_groups(stats, &self.planner_limits);
        let group_count = outcome.groups.len();
        tracing::Span::current().record("rewrite_groups", group_count);
        // PLAN telemetry: groups fanned out, plus the partition compacted/skipped
        // split. `usize -> u64` is lossless on every supported (<= 64-bit) target.
        self.metrics.record_plan(
            self.spec.table,
            group_count as u64,
            outcome.partitions_compacted as u64,
            outcome.partitions_skipped as u64,
        );

        // The REWRITE tasks fanned out this iteration; a `compact_manifest`
        // task depends on them so it runs only after data compaction settles.
        let mut rewrite_tasks: Vec<TaskRef> = Vec::new();
        // Every task of this fan-out links back to the same `compact_plan` span,
        // so the context is extracted once rather than per group.
        let plan_trace_context = icegate_common::extract_current_trace_context();
        // Every task of this fan-out works on the one table, so they share one
        // definition baggage naming it.
        let mut table_baggage = Baggage::new();
        insert_baggage_entry(&mut table_baggage, TABLE_KEY, self.spec.table);
        for group in outcome.groups {
            // Stop fanning out promptly on shutdown. Nothing planned so far is
            // persisted, so the PLAN task re-runs from scratch next cycle.
            if ctx.is_cancelled() {
                return Ok(TaskOutcome::Cancelled);
            }
            // Every file in a planner group shares a partition key; an empty
            // group never occurs (`plan_rewrite_groups` only emits non-empty
            // groups), but guard defensively rather than index blindly.
            let Some(first) = group.first() else { continue };
            let partition_key = first.partition_key().to_string();
            // Input paths in sort-key (`min_key`) order: that is the position
            // contract the REWRITE executor relies on. The planner preserves
            // cluster order, but re-sorting here keeps the contract explicit and
            // independent of upstream ordering guarantees.
            let mut ordered = group;
            ordered.sort_by(|left, right| left.min_key().compare(right.min_key()));
            let input_file_paths: Vec<String> =
                ordered.iter().map(|stats| stats.data_file.file_path().to_string()).collect();

            let rewrite_input = RewriteInput {
                table: self.spec.table.to_string(),
                partition_key,
                input_file_paths,
                trace_context: plan_trace_context.clone(),
            };
            let payload = serde_json::to_vec(&rewrite_input)
                .map_err(|e| JobError::Other(format!("failed to serialize rewrite input: {e}")))?;
            // TODO(med): the serialized payload embeds every input file path, so a
            // group with very many files can exceed the jobmanager's per-task
            // `max_input_bytes` and fail `add_task` (failing the whole PLAN task).
            // The byte-budget bin-packer bounds a group's summed *bytes*, not its
            // file *count*, so a partition of many tiny files can still produce a
            // large path list. Cap files-per-group (or chunk the payload) so a
            // pathological partition degrades gracefully instead of erroring.
            let files_task = TaskDefinition::new(TaskCode::new(COMPACT_FILES_TASK_CODE), self.compact_files_timeout)
                .with_input(payload)
                .with_baggage(table_baggage.clone());
            rewrite_tasks.push(ctx.job().add_task(files_task)?);
        }

        let manifest_input = ManifestCompactInput {
            table: self.spec.table.to_string(),
            trace_context: plan_trace_context,
        };
        let payload = serde_json::to_vec(&manifest_input)
            .map_err(|e| JobError::Other(format!("failed to serialize manifest compact input: {e}")))?;
        let manifest_task =
            TaskDefinition::new(TaskCode::new(COMPACT_MANIFEST_TASK_CODE), self.compact_manifest_timeout)
                .with_input(payload)
                .with_baggage(table_baggage)
                .with_dependencies(rewrite_tasks);
        ctx.job().add_task(manifest_task)?;

        info!(
            "compact plan: table '{}' scheduled {} rewrite task(s)",
            self.spec.table, group_count
        );
        Ok(TaskOutcome::empty())
    }
}

#[async_trait]
impl TaskExecutor for PlanTaskRunner {
    async fn execute(&self, ctx: TaskContext) -> TaskResult {
        Ok(self.run(&ctx).await?)
    }
}

/// Runs data-file compaction for a single Iceberg table.
pub struct CompactFilesRunner {
    executor: CompactFilesExecutor,
    table: &'static str,
}

impl CompactFilesRunner {
    /// Creates a runner bound to `table`, driven by `executor`.
    #[must_use]
    pub const fn new(executor: CompactFilesExecutor, table: &'static str) -> Self {
        Self { executor, table }
    }

    async fn run(&self, ctx: &TaskContext) -> Result<TaskOutcome, JobError> {
        // The `(tenant, day)` partition is only known after parsing the input, so
        // declare the field empty and fill it in below via `Span::record`.
        let span = info_span!("compact_files", table = self.table, partition = tracing::field::Empty);
        self.run_compact(ctx).instrument(span).await
    }

    async fn run_compact(&self, ctx: &TaskContext) -> Result<TaskOutcome, JobError> {
        let input: RewriteInput = serde_json::from_slice(ctx.task().get_input())
            .map_err(|e| JobError::Other(format!("failed to parse rewrite input: {e}")))?;
        tracing::Span::current().record("partition", input.partition_key.as_str());
        link_planning_span(input.trace_context.as_deref());

        let writer = TaskIdentity::from_task_context(ctx);
        let outcome = self
            .executor
            .execute(&input, &writer, ctx.cancel_token())
            .await
            .map_err(|e| JobError::Other(format!("rewrite of table '{}' failed: {e}", self.table)))?;

        match outcome {
            RewriteOutcome::Committed {
                input_files,
                output_files,
                rows,
                snapshot_id,
                ..
            } => {
                record_execution_baggage(ctx, SNAPSHOT_ID_KEY, &format_snapshot_id(snapshot_id));
                info!(
                    "compact files: table '{}' replaced {} file(s) with {} file(s) holding {} row(s) in snapshot {}",
                    self.table, input_files, output_files, rows, snapshot_id
                );
            }
            RewriteOutcome::Aborted => {
                info!(
                    "compact files: table '{}' aborted (an input was taken by a sibling compactor)",
                    self.table
                );
            }
        }

        Ok(TaskOutcome::empty())
    }
}

#[async_trait]
impl TaskExecutor for CompactFilesRunner {
    async fn execute(&self, ctx: TaskContext) -> TaskResult {
        Ok(self.run(&ctx).await?)
    }
}

/// Per-table MANIFEST runner: deserialize one `compact_manifest` input and
/// delegate to the table's [`ManifestCompactExecutor`].
pub struct CompactManifestRunner {
    executor: ManifestCompactExecutor,
    table: &'static str,
}

impl CompactManifestRunner {
    /// Wrap `executor` as the MANIFEST task runner for `table`.
    #[must_use]
    pub const fn new(executor: ManifestCompactExecutor, table: &'static str) -> Self {
        Self { executor, table }
    }

    /// Run one MANIFEST task: parse its [`ManifestCompactInput`], repack one
    /// manifest group (or skip when nothing is worth repacking), and complete the
    /// task. A skip is a successful completion, not a failure: the group either
    /// had too few candidates or would not reduce the manifest count.
    async fn run(&self, ctx: &TaskContext) -> std::result::Result<TaskOutcome, JobError> {
        let span = info_span!("compact_manifest", table = self.table);
        self.run_compact(ctx).instrument(span).await
    }

    /// The instrumented body of [`Self::run`], split out so the `compact_manifest`
    /// span wraps the whole async future (the span guard cannot cross the `.await`
    /// points without making the future `!Send`).
    async fn run_compact(&self, ctx: &TaskContext) -> std::result::Result<TaskOutcome, JobError> {
        if ctx.is_cancelled() {
            return Ok(TaskOutcome::Cancelled);
        }
        let input: ManifestCompactInput = serde_json::from_slice(ctx.task().get_input())
            .map_err(|e| JobError::Other(format!("failed to parse manifest compact input: {e}")))?;
        link_planning_span(input.trace_context.as_deref());

        let writer = TaskIdentity::from_task_context(ctx);
        let outcome = self
            .executor
            .execute(&input, &writer, ctx.cancel_token())
            .await
            .map_err(|e| JobError::Other(format!("manifest compaction of table '{}' failed: {e}", self.table)))?;

        match outcome {
            ManifestCompactOutcome::Committed {
                input_manifests,
                output_manifests,
                snapshot_id,
            } => {
                record_execution_baggage(ctx, SNAPSHOT_ID_KEY, &format_snapshot_id(snapshot_id));
                info!(
                    "compact manifest: table '{}' repacked {} manifest(s) into {} in snapshot {}",
                    self.table, input_manifests, output_manifests, snapshot_id
                );
            }
            ManifestCompactOutcome::Skipped => {
                info!(
                    "compact manifest: table '{}' skipped (no group worth repacking)",
                    self.table
                );
            }
        }

        Ok(TaskOutcome::empty())
    }
}

#[async_trait]
impl TaskExecutor for CompactManifestRunner {
    async fn execute(&self, ctx: TaskContext) -> TaskResult {
        Ok(self.run(&ctx).await?)
    }
}

/// Link the current task span back to the PLAN span that fanned this task out.
///
/// A fanned-out task is picked up by a worker with no ambient trace context —
/// possibly in another process — so it opens a NEW trace. The link is what joins
/// the two in the trace backend. Silently does nothing when the planner carried
/// no context (tracing disabled) or the traceparent is unparseable, since a task
/// must never fail over telemetry.
fn link_planning_span(trace_context: Option<&str>) {
    if let Some(traceparent) = trace_context
        && !icegate_common::add_span_link(traceparent)
    {
        tracing::debug!(traceparent, "compaction task carries an invalid plan traceparent");
    }
}

#[cfg(test)]
mod tests {
    use super::link_planning_span;

    /// The declared contract is "a task must never fail over telemetry", so the
    /// only thing to prove here is that no payload shape aborts the task: an
    /// absent context, unparseable bytes, and a well-formed traceparent whose
    /// all-zero ids make the `SpanContext` invalid all return normally. There is
    /// nothing to assert on — the function returns `()`; which traceparents are
    /// rejected is `add_span_link`'s rule and is tested where it lives
    /// (`icegate_common::tracing`).
    #[test]
    fn link_planning_span_never_fails_the_task() {
        link_planning_span(None);
        link_planning_span(Some("not-a-traceparent"));
        link_planning_span(Some("00-00000000000000000000000000000000-0000000000000000-01"));
    }
}
