use std::time::Instant;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use async_trait::async_trait;
use icegate_common::{job_baggage::TaskIdentity, merge::MergePosition};
use icegate_queue::{ExtractField, QueueReader, RecordBatchStream, RowGroupPlanEntry, SegmentsPlan, Topic};
use jobmanager::{Error, TaskContext};
use tokio_util::sync::CancellationToken;

use super::{
    commit_runner::{CommitResult, CommitTaskFailure, CommitTaskRunner},
    executor::TaskStatus,
    iceberg_storage::{CommittedSnapshot, Storage, WrittenDataFiles},
    plan_runner::{PlanTaskResult, PlanTaskRunner},
    row_groups_merger::{RowGroupsMergerObserver, WalMergePosition},
    shift_runner::{ShiftTaskFailure, ShiftTaskFailureReason, ShiftTaskResult, ShiftTaskRunner},
};
use crate::infra::metrics::ShiftMetrics;

/// Outcome label of a single instrumented call to the queue or to storage.
///
/// Deliberately not [`TaskStatus`]: a task status is what a runner reports about the whole task it
/// ran, while one dependency call either succeeds or fails and has no other outcome to report.
#[derive(Copy, Clone)]
enum OperationOutcome {
    /// The call returned a value.
    Ok,
    /// The call returned an error.
    Error,
}

impl OperationOutcome {
    /// Return a stable string representation for metrics.
    const fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Error => "error",
        }
    }

    /// Label for a call that produced `result`.
    const fn from_result<T, E>(result: &Result<T, E>) -> Self {
        if result.is_ok() { Self::Ok } else { Self::Error }
    }
}

/// Plan task runner wrapper that records metrics.
pub struct PlanTaskRunnerWithMetrics<R> {
    inner: Arc<R>,
    metrics: ShiftMetrics,
    topic: Topic,
}

impl<R> PlanTaskRunnerWithMetrics<R>
where
    R: PlanTaskRunner + 'static,
{
    /// Create a new plan runner wrapper.
    pub fn new(inner: Arc<R>, metrics: ShiftMetrics, topic: impl Into<String>) -> Self {
        Self {
            inner,
            metrics,
            topic: topic.into(),
        }
    }
}

#[async_trait]
impl<R> PlanTaskRunner for PlanTaskRunnerWithMetrics<R>
where
    R: PlanTaskRunner + 'static,
{
    async fn run(&self, ctx: &TaskContext) -> Result<PlanTaskResult, Error> {
        let start = Instant::now();
        let result = self.inner.run(ctx).await;
        match result {
            Ok(plan_result) => {
                self.metrics
                    .record_plan_duration(start.elapsed(), &self.topic, plan_result.status.as_str());

                // Both ends of the range are needed: a plan interrupted before it read the
                // committed offset has no start to measure the backlog from.
                let backlog =
                    plan_result
                        .start_offset
                        .zip(plan_result.last_offset)
                        .map_or(0, |(start_offset, last_offset)| {
                            if last_offset >= start_offset {
                                last_offset - start_offset + 1
                            } else {
                                0
                            }
                        });
                self.metrics.record_backlog_segments(backlog, &self.topic);

                match plan_result.status {
                    TaskStatus::Ok | TaskStatus::Empty => {
                        self.metrics.add_planned_segments(plan_result.segments_count, &self.topic);
                        self.metrics
                            .add_planned_record_batches(plan_result.record_batches_total, &self.topic);
                        self.metrics.add_planned_tasks(plan_result.shift_tasks_scheduled, &self.topic);
                        self.metrics.record_task_success(super::SHIFT_PLAN_TASK_CODE, &self.topic);
                    }
                    TaskStatus::Cancelled => {
                        self.metrics.record_task_failure(
                            super::SHIFT_PLAN_TASK_CODE,
                            plan_result.status.as_str(),
                            &self.topic,
                        );
                    }
                }

                if let Some(summary) = &plan_result.plan_summary {
                    tracing::debug!(
                        target: "icegate_ingest::shift::planner",
                        topic = %self.topic,
                        n_row_groups = summary.n_row_groups,
                        n_clusters = summary.n_clusters,
                        n_chunks = summary.n_chunks,
                        max_cluster_bytes = summary.max_cluster_bytes,
                        n_oversized_clusters = summary.oversized_clusters,
                        tail_merged = summary.tail_merged,
                        n_cross_partition_row_groups = summary.cross_partition_row_groups,
                        "planner: chunks built"
                    );
                    for &bytes in &summary.shift_task_input_bytes {
                        self.metrics.record_planned_input_bytes_per_task(bytes, &self.topic);
                    }
                    // On 64-bit targets `usize == u64`; cast is lossless.
                    self.metrics
                        .record_planner_oversized_clusters(summary.oversized_clusters as u64, &self.topic);
                }

                Ok(plan_result)
            }
            Err(err) => {
                // Everything reaching this arm really failed: the runner reports a shutdown as
                // `TaskStatus::Cancelled`, including one that surfaced as an error from the queue
                // or storage call it was waiting on. The failure reason stays a single label
                // because the runner does not classify its errors beyond the plan task boundary.
                self.metrics
                    .record_plan_duration(start.elapsed(), &self.topic, OperationOutcome::Error.as_str());
                self.metrics
                    .record_task_failure(super::SHIFT_PLAN_TASK_CODE, "queue_plan", &self.topic);
                Err(err)
            }
        }
    }
}

/// Shift task runner wrapper that records metrics.
pub struct ShiftTaskRunnerWithMetrics<R> {
    inner: Arc<R>,
    metrics: ShiftMetrics,
    topic: Topic,
}

/// Row groups merger observer that records metrics.
pub struct RowGroupsMergerObserverWithMetrics {
    metrics: ShiftMetrics,
    topic: Topic,
    opened_at: Mutex<HashMap<(u64, usize), Instant>>,
}

impl RowGroupsMergerObserverWithMetrics {
    /// Create a new merger observer wrapper.
    pub fn new(metrics: ShiftMetrics, topic: impl Into<String>) -> Self {
        Self {
            metrics,
            topic: topic.into(),
            opened_at: Mutex::new(HashMap::new()),
        }
    }
}

impl RowGroupsMergerObserver for RowGroupsMergerObserverWithMetrics {
    fn on_input_opened(&self, position: MergePosition, bytes: u64) {
        // Decode the merger's opaque position back to WAL coordinates so the
        // per-row-group lifetime map key and structured logs stay identical to
        // the pre-refactor behavior.
        let (segment_offset, row_group_idx) = position.to_wal();
        let bytes_i64 = i64::try_from(bytes).unwrap_or(i64::MAX);
        let previous = self
            .opened_at
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert((segment_offset, row_group_idx), Instant::now());
        if previous.is_some() {
            tracing::error!(
                segment_offset,
                row_group_idx,
                "row group opened twice without close; replacing previous open timestamp"
            );
        }
        self.metrics.add_row_groups_merger_open_row_groups(1, self.topic.as_str());
        self.metrics
            .add_row_groups_merger_open_row_group_bytes(bytes_i64, self.topic.as_str());
    }

    fn on_input_closed(&self, position: MergePosition, bytes: u64) {
        let (segment_offset, row_group_idx) = position.to_wal();
        // Use the same i64::MAX saturation as on_input_opened so open/close updates stay symmetric even if bytes does not fit i64.
        let bytes_i64 = i64::try_from(bytes).unwrap_or(i64::MAX);
        let opened_at = self
            .opened_at
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&(segment_offset, row_group_idx));
        self.metrics.add_row_groups_merger_open_row_groups(-1, self.topic.as_str());
        self.metrics
            .add_row_groups_merger_open_row_group_bytes(-bytes_i64, self.topic.as_str());
        if let Some(opened_at) = opened_at {
            self.metrics
                .record_row_groups_merger_row_group_lifetime_duration(opened_at.elapsed(), self.topic.as_str());
        } else {
            tracing::error!(
                segment_offset,
                row_group_idx,
                "row group closed without open; skipping lifetime metric"
            );
        }
    }
}

impl<R> ShiftTaskRunnerWithMetrics<R>
where
    R: ShiftTaskRunner + 'static,
{
    /// Create a new shift runner wrapper.
    pub fn new(inner: Arc<R>, metrics: ShiftMetrics, topic: impl Into<String>) -> Self {
        Self {
            inner,
            metrics,
            topic: topic.into(),
        }
    }
}

#[async_trait]
impl<R> ShiftTaskRunner for ShiftTaskRunnerWithMetrics<R>
where
    R: ShiftTaskRunner + 'static,
{
    async fn run(&self, ctx: &TaskContext) -> Result<ShiftTaskResult, ShiftTaskFailure> {
        let result = self.inner.run(ctx).await;
        match &result {
            Ok(shift_result) => match shift_result.status {
                TaskStatus::Ok => {
                    self.metrics
                        .record_segment_record_batches_per_task(shift_result.record_batches_total, &self.topic);
                    self.metrics.record_segment_rows_per_task(shift_result.rows_total, &self.topic);
                    self.metrics.add_parquet_files(shift_result.parquet_files_total, &self.topic);
                    self.metrics.add_bytes_written(shift_result.bytes_written_total, &self.topic);
                    self.metrics.record_task_success(super::SHIFT_TASK_CODE, &self.topic);
                }
                TaskStatus::Cancelled => {
                    self.metrics.record_task_failure(
                        super::SHIFT_TASK_CODE,
                        ShiftTaskFailureReason::Cancelled.as_str(),
                        &self.topic,
                    );
                }
                TaskStatus::Empty => {
                    self.metrics.record_task_failure(
                        super::SHIFT_TASK_CODE,
                        ShiftTaskFailureReason::EmptyBatches.as_str(),
                        &self.topic,
                    );
                }
            },
            Err(failure) => {
                self.metrics
                    .record_task_failure(super::SHIFT_TASK_CODE, failure.reason().as_str(), &self.topic);
            }
        }
        result
    }
}

/// Commit task runner wrapper that records metrics.
pub struct CommitTaskRunnerWithMetrics<R> {
    inner: Arc<R>,
    metrics: ShiftMetrics,
    topic: Topic,
}

impl<R> CommitTaskRunnerWithMetrics<R>
where
    R: CommitTaskRunner + 'static,
{
    /// Create a new commit runner wrapper.
    pub fn new(inner: Arc<R>, metrics: ShiftMetrics, topic: impl Into<String>) -> Self {
        Self {
            inner,
            metrics,
            topic: topic.into(),
        }
    }
}

#[async_trait]
impl<R> CommitTaskRunner for CommitTaskRunnerWithMetrics<R>
where
    R: CommitTaskRunner + 'static,
{
    async fn run(&self, ctx: &TaskContext) -> Result<CommitResult, CommitTaskFailure> {
        let result = self.inner.run(ctx).await;
        match &result {
            Ok(commit_result) => {
                if commit_result.already_committed {
                    self.metrics.add_already_committed(&self.topic);
                }
                if matches!(commit_result.status, TaskStatus::Ok) {
                    self.metrics.record_task_success(super::SHIFT_COMMIT_TASK_CODE, &self.topic);
                } else {
                    self.metrics.record_task_failure(
                        super::SHIFT_COMMIT_TASK_CODE,
                        commit_result.status.as_str(),
                        &self.topic,
                    );
                }
            }
            Err(failure) => {
                self.metrics
                    .record_task_failure(super::SHIFT_COMMIT_TASK_CODE, failure.reason().as_str(), &self.topic);
            }
        }
        result
    }
}

/// Queue reader wrapper that records metrics.
pub struct QueueReaderWithMetrics<Q> {
    inner: Arc<Q>,
    metrics: ShiftMetrics,
}

impl<Q> QueueReaderWithMetrics<Q>
where
    Q: QueueReader + 'static,
{
    /// Create a new queue reader wrapper.
    pub const fn new(inner: Arc<Q>, metrics: ShiftMetrics) -> Self {
        Self { inner, metrics }
    }
}

#[async_trait]
impl<Q> QueueReader for QueueReaderWithMetrics<Q>
where
    Q: QueueReader + 'static,
{
    async fn plan_segments(
        &self,
        topic: &Topic,
        start_offset: u64,
        fields: &[ExtractField],
        cancel_token: &CancellationToken,
    ) -> icegate_queue::Result<SegmentsPlan> {
        let start = Instant::now();
        let result = self.inner.plan_segments(topic, start_offset, fields, cancel_token).await;
        // Per-task input bytes are recorded by the plan-runner once it shapes
        // chunks; this surface only records the queue read duration.
        self.metrics.record_queue_plan_duration(
            start.elapsed(),
            topic.as_str(),
            OperationOutcome::from_result(&result).as_str(),
        );
        result
    }

    async fn read_row_group_entries(
        &self,
        topic: &Topic,
        segment_offsets: &[u64],
        fields: &[ExtractField],
        cancel_token: &CancellationToken,
    ) -> icegate_queue::Result<Vec<RowGroupPlanEntry>> {
        self.inner
            .read_row_group_entries(topic, segment_offsets, fields, cancel_token)
            .await
    }

    async fn read_segment(
        &self,
        topic: &Topic,
        offset: u64,
        record_batch_idxs: &[usize],
        cancel_token: &CancellationToken,
    ) -> icegate_queue::Result<RecordBatchStream> {
        let start = Instant::now();
        let result = self.inner.read_segment(topic, offset, record_batch_idxs, cancel_token).await;
        self.metrics.record_queue_read_segment_duration(
            start.elapsed(),
            topic.as_str(),
            OperationOutcome::from_result(&result).as_str(),
        );
        result
    }
}

/// Storage wrapper that records metrics.
pub struct StorageWithMetrics<S> {
    inner: Arc<S>,
    metrics: ShiftMetrics,
    topic: Topic,
}

impl<S> StorageWithMetrics<S>
where
    S: Storage + 'static,
{
    /// Create a new storage wrapper.
    pub fn new(inner: Arc<S>, metrics: ShiftMetrics, topic: impl Into<String>) -> Self {
        Self {
            inner,
            metrics,
            topic: topic.into(),
        }
    }
}

#[async_trait]
impl<S> Storage for StorageWithMetrics<S>
where
    S: Storage + 'static,
{
    type Target = S::Target;

    async fn get_last_offset(&self, cancel_token: &CancellationToken) -> crate::error::Result<Option<u64>> {
        let start = Instant::now();
        let result = self.inner.get_last_offset(cancel_token).await;
        self.metrics.record_get_last_offset_duration(
            start.elapsed(),
            &self.topic,
            OperationOutcome::from_result(&result).as_str(),
        );
        result
    }

    async fn load_write_target(&self, cancel_token: &CancellationToken) -> crate::error::Result<S::Target> {
        self.inner.load_write_target(cancel_token).await
    }

    async fn reload_write_target(&self, cancel_token: &CancellationToken) -> crate::error::Result<S::Target> {
        self.inner.reload_write_target(cancel_token).await
    }

    async fn write_record_batches(
        &self,
        target: S::Target,
        batches: super::iceberg_storage::BoxRecordBatchStream,
        cancel_token: &CancellationToken,
    ) -> crate::error::Result<WrittenDataFiles> {
        let start = Instant::now();
        let result = self.inner.write_record_batches(target, batches, cancel_token).await;
        self.metrics.record_parquet_write_duration(
            start.elapsed(),
            &self.topic,
            OperationOutcome::from_result(&result).as_str(),
        );
        result
    }

    async fn get_data_files(
        &self,
        parquet_paths: &[String],
        cancel_token: &CancellationToken,
    ) -> crate::error::Result<Vec<iceberg::spec::DataFile>> {
        let start = Instant::now();
        let result = self.inner.get_data_files(parquet_paths, cancel_token).await;
        self.metrics.record_get_data_files_duration(
            start.elapsed(),
            &self.topic,
            OperationOutcome::from_result(&result).as_str(),
        );
        result
    }

    async fn commit(
        &self,
        data_files: Vec<iceberg::spec::DataFile>,
        record_type: &str,
        last_offset: u64,
        writer: &TaskIdentity,
        cancel_token: &CancellationToken,
    ) -> crate::error::Result<CommittedSnapshot> {
        let start = Instant::now();
        let result = self
            .inner
            .commit(data_files, record_type, last_offset, writer, cancel_token)
            .await;
        self.metrics.record_commit_duration(
            start.elapsed(),
            &self.topic,
            OperationOutcome::from_result(&result).as_str(),
        );
        result
    }
}
