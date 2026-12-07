//! Each key's value format is defined beside it, with the start hook that records a task's trace
//! id.
//!
//! The services that write an entry and the console that reads it both name the key from here, so
//! a key and its format are defined once.

use std::{collections::HashMap, str::FromStr};

#[cfg(feature = "jobs")]
use jobmanager::{Baggage, TaskContext, TaskHook, TaskStartContext};
#[cfg(feature = "jobs")]
use opentelemetry::trace::TraceContextExt as _;
#[cfg(feature = "jobs")]
use tracing_opentelemetry::OpenTelemetrySpanExt as _;
use uuid::Uuid;

/// Baggage key of the W3C trace id of a task's execution, which `TraceStartBaggage` records when
/// the execution starts.
pub const TRACE_ID_KEY: &str = "icegate.trace.id";

/// Baggage key of the WAL topic a shift task reads, or a shift commit task commits.
pub const WAL_TOPIC_KEY: &str = "icegate.wal.topic";

/// Baggage key of WAL offsets as an [`OffsetRange`]: the range covering the segments a shift task
/// reads, or the run a shift commit task commits.
pub const WAL_OFFSETS_KEY: &str = "icegate.wal.offsets";

/// Baggage key of how many WAL segments a shift task reads, as [`format_segment_count`] writes it.
pub const WAL_SEGMENTS_KEY: &str = "icegate.wal.segments";

/// Baggage key of the table a task commits to: a table name in
/// [`ICEGATE_NAMESPACE`](crate::ICEGATE_NAMESPACE).
pub const TABLE_KEY: &str = "icegate.table";

/// Baggage key of the id of the snapshot a task committed, as [`format_snapshot_id`] writes it;
/// present only once the commit succeeded.
pub const SNAPSHOT_ID_KEY: &str = "icegate.snapshot.id";

/// Snapshot summary property: the code of the job whose task wrote the snapshot.
pub const JOB_CODE_PROPERTY: &str = "icegate.job.code";

/// Snapshot summary property: the iteration of that job, in decimal.
pub const JOB_ITERATION_PROPERTY: &str = "icegate.job.iteration";

/// Snapshot summary property: the id of the task that wrote the snapshot, a UUID.
pub const JOB_TASK_PROPERTY: &str = "icegate.job.task";

/// A baggage or summary-property value that does not hold what its key defines.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum BaggageValueError {
    /// An offset range whose first offset is past its last.
    #[error("WAL offset range {first}-{last} ends before it starts")]
    ReversedOffsetRange {
        /// The first offset.
        first: u64,
        /// The last offset.
        last: u64,
    },

    /// A [`WAL_OFFSETS_KEY`] value that is not two decimal offsets joined by one `-`.
    #[error("'{value}' is not a WAL offset range 'first-last'")]
    MalformedOffsetRange {
        /// The refused value.
        value: String,
    },

    /// A baggage value that holds a decimal number holds something else, or a number its type
    /// cannot hold.
    #[error("baggage entry '{key}' holds '{value}', which is not a decimal number")]
    MalformedDecimalEntry {
        /// The key of the entry.
        key: &'static str,
        /// Its refused value.
        value: String,
    },

    /// One task identity property is absent while another is present.
    #[error("snapshot summary property '{key}' is missing beside the other task identity properties")]
    MissingSummaryProperty {
        /// The absent property.
        key: &'static str,
    },

    /// A task identity property that holds a decimal number holds something else.
    #[error("snapshot summary property '{key}' holds '{value}', which is not a decimal number")]
    MalformedSummaryProperty {
        /// The property.
        key: &'static str,
        /// Its refused value.
        value: String,
    },

    /// A [`JOB_TASK_PROPERTY`] value that is not a UUID.
    #[error("snapshot summary property '{JOB_TASK_PROPERTY}' holds '{value}', which is not a task id")]
    MalformedTaskId {
        /// The refused value.
        value: String,
    },
}

/// An inclusive range of WAL offsets, as [`WAL_OFFSETS_KEY`] holds it; `first <= last`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OffsetRange {
    first: u64,
    last: u64,
}

impl OffsetRange {
    /// The offsets from `first` to `last`, both included.
    ///
    /// # Errors
    ///
    /// [`BaggageValueError::ReversedOffsetRange`] when `first` is past `last`.
    pub const fn new(first: u64, last: u64) -> Result<Self, BaggageValueError> {
        if first > last {
            return Err(BaggageValueError::ReversedOffsetRange { first, last });
        }
        Ok(Self { first, last })
    }

    /// The smallest range holding every offset of `offsets`, in any order; `None` when there are
    /// none.
    pub fn from_offsets(offsets: impl IntoIterator<Item = u64>) -> Option<Self> {
        offsets.into_iter().fold(None, |range, offset| {
            Some(range.map_or(
                Self {
                    first: offset,
                    last: offset,
                },
                |Self { first, last }| Self {
                    first: first.min(offset),
                    last: last.max(offset),
                },
            ))
        })
    }

    /// The first offset of the range.
    pub const fn first(&self) -> u64 {
        self.first
    }

    /// The last offset of the range, included.
    pub const fn last(&self) -> u64 {
        self.last
    }

    /// The range as `first-last` in decimal, the form [`Self::parse_baggage_value`] reads:
    /// `7-7` for a single offset.
    pub fn format_baggage_value(&self) -> String {
        format!("{}-{}", self.first, self.last)
    }

    /// Reads the form [`Self::format_baggage_value`] writes.
    ///
    /// # Errors
    ///
    /// [`BaggageValueError::MalformedOffsetRange`] when `value` is not two offsets of decimal
    /// digits joined by one `-`, and [`BaggageValueError::ReversedOffsetRange`] when the first is
    /// past the last.
    pub fn parse_baggage_value(value: &str) -> Result<Self, BaggageValueError> {
        let (first, last) = value
            .split_once('-')
            .and_then(|(first, last)| Some((parse_decimal(first)?, parse_decimal(last)?)))
            .ok_or_else(|| BaggageValueError::MalformedOffsetRange {
                value: value.to_string(),
            })?;
        Self::new(first, last)
    }
}

/// The [`SNAPSHOT_ID_KEY`] value of `snapshot_id`: its decimal digits, after a `-` when it is
/// negative.
pub fn format_snapshot_id(snapshot_id: i64) -> String {
    snapshot_id.to_string()
}

/// Reads the form [`format_snapshot_id`] writes: one optional leading `-`, then decimal digits.
///
/// A snapshot id is an `i64`, so the sign of a negative one is read; a `+` is not, since no writer
/// puts one.
///
/// # Errors
///
/// [`BaggageValueError::MalformedDecimalEntry`] naming [`SNAPSHOT_ID_KEY`] when `value` is in
/// another form or past the range of an `i64`.
pub fn parse_snapshot_id(value: &str) -> Result<i64, BaggageValueError> {
    if is_decimal_digits(value.strip_prefix('-').unwrap_or(value))
        && let Ok(snapshot_id) = value.parse()
    {
        return Ok(snapshot_id);
    }
    Err(BaggageValueError::MalformedDecimalEntry {
        key: SNAPSHOT_ID_KEY,
        value: value.to_string(),
    })
}

/// The [`WAL_SEGMENTS_KEY`] value of `segment_count`: its decimal digits.
pub fn format_segment_count(segment_count: usize) -> String {
    segment_count.to_string()
}

/// Reads the form [`format_segment_count`] writes: decimal digits only.
///
/// # Errors
///
/// [`BaggageValueError::MalformedDecimalEntry`] naming [`WAL_SEGMENTS_KEY`] when `value` is in
/// another form or past the range of a `usize`.
pub fn parse_segment_count(value: &str) -> Result<usize, BaggageValueError> {
    parse_decimal(value).ok_or_else(|| BaggageValueError::MalformedDecimalEntry {
        key: WAL_SEGMENTS_KEY,
        value: value.to_string(),
    })
}

/// The task that wrote a snapshot, as the snapshot's summary names it: a job, one iteration of
/// it, and a task of that iteration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskIdentity {
    job_code: String,
    iter_num: u64,
    task_id: Uuid,
}

impl TaskIdentity {
    /// The task `task_id` of iteration `iter_num` of the job `job_code`.
    pub fn new(job_code: impl Into<String>, iter_num: u64, task_id: Uuid) -> Self {
        Self {
            job_code: job_code.into(),
            iter_num,
            task_id,
        }
    }

    /// The identity of the task `ctx` executes.
    #[cfg(feature = "jobs")]
    pub fn from_task_context(ctx: &TaskContext) -> Self {
        Self::new(ctx.job_code().as_str(), ctx.job_iter_num(), *ctx.task().id())
    }

    /// The code of the job.
    pub fn job_code(&self) -> &str {
        &self.job_code
    }

    /// The iteration of the job.
    pub const fn iter_num(&self) -> u64 {
        self.iter_num
    }

    /// The id of the task within the iteration.
    pub const fn task_id(&self) -> Uuid {
        self.task_id
    }

    /// Writes the identity into `properties` as [`JOB_CODE_PROPERTY`], [`JOB_ITERATION_PROPERTY`]
    /// and [`JOB_TASK_PROPERTY`], replacing what those keys held; every other entry is left as it
    /// was.
    pub fn write_summary_properties(&self, properties: &mut HashMap<String, String>) {
        properties.insert(JOB_CODE_PROPERTY.to_string(), self.job_code.clone());
        properties.insert(JOB_ITERATION_PROPERTY.to_string(), self.iter_num.to_string());
        properties.insert(JOB_TASK_PROPERTY.to_string(), self.task_id.to_string());
    }

    /// Reads the identity [`Self::write_summary_properties`] writes. `None` when none of the three
    /// properties is present: the snapshot was not written by a task that names itself.
    ///
    /// # Errors
    ///
    /// [`BaggageValueError::MissingSummaryProperty`] naming an absent property when another is
    /// present, [`BaggageValueError::MalformedSummaryProperty`] when the iteration is not a
    /// decimal number, and [`BaggageValueError::MalformedTaskId`] when the task id is not a UUID.
    pub fn read_summary_properties(properties: &HashMap<String, String>) -> Result<Option<Self>, BaggageValueError> {
        let job_code = properties.get(JOB_CODE_PROPERTY);
        let iteration = properties.get(JOB_ITERATION_PROPERTY);
        let task_id = properties.get(JOB_TASK_PROPERTY);
        if job_code.is_none() && iteration.is_none() && task_id.is_none() {
            return Ok(None);
        }

        let job_code = job_code.ok_or(BaggageValueError::MissingSummaryProperty { key: JOB_CODE_PROPERTY })?;
        let iteration = iteration.ok_or(BaggageValueError::MissingSummaryProperty {
            key: JOB_ITERATION_PROPERTY,
        })?;
        let task_id = task_id.ok_or(BaggageValueError::MissingSummaryProperty { key: JOB_TASK_PROPERTY })?;
        let iter_num = parse_decimal(iteration).ok_or_else(|| BaggageValueError::MalformedSummaryProperty {
            key: JOB_ITERATION_PROPERTY,
            value: iteration.clone(),
        })?;
        let task_id =
            Uuid::parse_str(task_id).map_err(|_| BaggageValueError::MalformedTaskId { value: task_id.clone() })?;
        Ok(Some(Self::new(job_code.clone(), iter_num, task_id)))
    }
}

/// Whether `text` is one or more ASCII decimal digits and nothing else.
fn is_decimal_digits(text: &str) -> bool {
    !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit())
}

/// Reads `text` as a decimal number of ASCII digits only; `None` for anything else, or for a
/// number `T` cannot hold.
///
/// Stricter than an integer's `FromStr`, which also takes a leading `+`: the values here are
/// written as bare digits, and a value in another form was not written by this module.
fn parse_decimal<T: FromStr>(text: &str) -> Option<T> {
    if !is_decimal_digits(text) {
        return None;
    }
    text.parse().ok()
}

/// The start hook every IceGate job pool runs: records the W3C trace id of each task execution
/// under [`TRACE_ID_KEY`].
///
/// The id is the one the `tracing-opentelemetry` layer gave the execution span. Where that span
/// carries no valid trace context - the subscriber has no such layer, or its filter left the span
/// out - the start records nothing.
#[cfg(feature = "jobs")]
#[derive(Debug, Clone, Copy, Default)]
pub struct TraceStartBaggage;

#[cfg(feature = "jobs")]
impl TaskHook for TraceStartBaggage {
    fn collect_start_baggage(&self, task: &TaskStartContext<'_>) -> Baggage {
        collect_trace_baggage(task.execution_span())
    }
}

/// The baggage [`TraceStartBaggage`] records for an execution running in `execution_span`.
#[cfg(feature = "jobs")]
fn collect_trace_baggage(execution_span: &tracing::Span) -> Baggage {
    let mut baggage = Baggage::new();
    // `span()` borrows the context and `span_context()` the span, so both stay bound here.
    let context = execution_span.context();
    let otel_span = context.span();
    let span_context = otel_span.span_context();
    if span_context.is_valid() {
        insert_baggage_entry(&mut baggage, TRACE_ID_KEY, &span_context.trace_id().to_string());
    }
    baggage
}

/// Sets `key` to `value` in `baggage`. An entry the baggage refuses is logged as a warning and
/// left out, so baggage never fails the work it describes.
#[cfg(feature = "jobs")]
pub fn insert_baggage_entry(baggage: &mut Baggage, key: &str, value: &str) {
    if let Err(error) = baggage.insert(key, value) {
        tracing::warn!(key, %error, "baggage entry refused; the task goes on without it");
    }
}

/// Sets `key` to `value` in the baggage of the execution `ctx` runs. An entry the execution
/// refuses is logged as a warning and left out, so baggage never fails the work it describes.
#[cfg(feature = "jobs")]
pub fn record_execution_baggage(ctx: &TaskContext, key: &str, value: &str) {
    let mut baggage = Baggage::new();
    let extension = baggage
        .insert(key, value)
        .map_err(jobmanager::Error::from)
        .and_then(|()| ctx.extend_task_baggage(baggage));
    if let Err(error) = extension {
        tracing::warn!(key, %error, "execution baggage entry refused; the task goes on without it");
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;
    use crate::WAL_OFFSET_PROPERTY;

    #[test]
    fn offset_range_formats_and_parses() {
        let range = OffsetRange::new(120_472, 120_609).expect("first precedes last");

        let value = range.format_baggage_value();

        assert_eq!(value, "120472-120609");
        assert_eq!(OffsetRange::parse_baggage_value(&value), Ok(range));
        let single = OffsetRange::parse_baggage_value("7-7").expect("a one-offset range");
        assert_eq!((single.first(), single.last()), (7, 7));
    }

    #[test]
    fn offset_range_refuses_a_reversed_or_malformed_value() {
        let reversed = BaggageValueError::ReversedOffsetRange { first: 9, last: 7 };
        assert_eq!(OffsetRange::new(9, 7), Err(reversed.clone()));
        assert_eq!(OffsetRange::parse_baggage_value("9-7"), Err(reversed));
        for value in ["7", "a-b", "1-2-3", "+7-9", ""] {
            assert_eq!(
                OffsetRange::parse_baggage_value(value),
                Err(BaggageValueError::MalformedOffsetRange {
                    value: value.to_string()
                }),
                "{value:?}"
            );
        }
    }

    #[test]
    fn offset_range_covers_scattered_offsets() {
        let covering = OffsetRange::from_offsets([9, 7, 120]);

        assert_eq!(covering.map(|range| (range.first(), range.last())), Some((7, 120)));
        assert_eq!(OffsetRange::from_offsets([]), None);
    }

    #[test]
    fn snapshot_id_formats_and_parses() {
        assert_eq!(format_snapshot_id(4242), "4242");
        assert_eq!(format_snapshot_id(-4242), "-4242");
        for snapshot_id in [0, 4242, -4242, i64::MAX, i64::MIN] {
            assert_eq!(parse_snapshot_id(&format_snapshot_id(snapshot_id)), Ok(snapshot_id));
        }
    }

    #[test]
    fn snapshot_id_refuses_a_value_not_written_as_one() {
        let past_max = format!("{}0", i64::MAX);
        for value in ["+4242", "", "4a", "-", "--4242", " 4242", "4242 ", past_max.as_str()] {
            assert_eq!(
                parse_snapshot_id(value),
                Err(BaggageValueError::MalformedDecimalEntry {
                    key: SNAPSHOT_ID_KEY,
                    value: value.to_string(),
                }),
                "{value:?}"
            );
        }
    }

    #[test]
    fn segment_count_formats_and_parses() {
        assert_eq!(format_segment_count(136), "136");
        for segment_count in [0, 1, 136, usize::MAX] {
            assert_eq!(
                parse_segment_count(&format_segment_count(segment_count)),
                Ok(segment_count)
            );
        }
    }

    #[test]
    fn segment_count_refuses_a_value_not_written_as_one() {
        let past_max = format!("{}0", usize::MAX);
        for value in ["+3", "", "4a", "-3", " 3", past_max.as_str()] {
            assert_eq!(
                parse_segment_count(value),
                Err(BaggageValueError::MalformedDecimalEntry {
                    key: WAL_SEGMENTS_KEY,
                    value: value.to_string(),
                }),
                "{value:?}"
            );
        }
    }

    /// A task id as a job store writes one.
    const TASK_ID: &str = "0193a5b4-7c1e-7d2a-9f3e-5b6c7d8e9f01";

    #[test]
    fn task_identity_round_trips_through_summary_properties() {
        let identity = TaskIdentity::new("shift_logs", 42, Uuid::parse_str(TASK_ID).expect("a UUID"));
        let mut properties = HashMap::new();

        identity.write_summary_properties(&mut properties);

        // Literal keys, not the constants: a snapshot keeps its summary until it expires, so
        // renaming a key cuts the snapshots already written off from the console.
        let expected = HashMap::from([
            ("icegate.job.code".to_string(), "shift_logs".to_string()),
            ("icegate.job.iteration".to_string(), "42".to_string()),
            ("icegate.job.task".to_string(), TASK_ID.to_string()),
        ]);
        assert_eq!(properties, expected);
        assert_eq!(TaskIdentity::read_summary_properties(&properties), Ok(Some(identity)));
    }

    #[test]
    fn task_identity_is_absent_without_properties() {
        let properties = HashMap::from([(WAL_OFFSET_PROPERTY.to_string(), "120609".to_string())]);

        assert_eq!(TaskIdentity::read_summary_properties(&properties), Ok(None));
    }

    #[test]
    fn task_identity_refuses_partial_or_malformed_properties() {
        let only_job_code = HashMap::from([(JOB_CODE_PROPERTY.to_string(), "shift_logs".to_string())]);
        let malformed_iteration = HashMap::from([
            (JOB_CODE_PROPERTY.to_string(), "shift_logs".to_string()),
            (JOB_ITERATION_PROPERTY.to_string(), "abc".to_string()),
            (JOB_TASK_PROPERTY.to_string(), TASK_ID.to_string()),
        ]);

        assert_eq!(
            TaskIdentity::read_summary_properties(&only_job_code),
            Err(BaggageValueError::MissingSummaryProperty {
                key: JOB_ITERATION_PROPERTY
            })
        );
        // Each map lacks exactly one property while the other two are well formed.
        for absent_key in [JOB_CODE_PROPERTY, JOB_ITERATION_PROPERTY, JOB_TASK_PROPERTY] {
            let mut properties = HashMap::from([
                (JOB_CODE_PROPERTY.to_string(), "shift_logs".to_string()),
                (JOB_ITERATION_PROPERTY.to_string(), "42".to_string()),
                (JOB_TASK_PROPERTY.to_string(), TASK_ID.to_string()),
            ]);
            properties.remove(absent_key);
            assert_eq!(
                TaskIdentity::read_summary_properties(&properties),
                Err(BaggageValueError::MissingSummaryProperty { key: absent_key }),
                "{absent_key}"
            );
        }
        assert_eq!(
            TaskIdentity::read_summary_properties(&malformed_iteration),
            Err(BaggageValueError::MalformedSummaryProperty {
                key: JOB_ITERATION_PROPERTY,
                value: "abc".to_string(),
            })
        );
    }

    /// The console links a task by its id, and only a UUID names a task there.
    #[test]
    fn task_identity_refuses_a_task_id_that_is_not_a_uuid() {
        let properties = HashMap::from([
            (JOB_CODE_PROPERTY.to_string(), "shift_logs".to_string()),
            (JOB_ITERATION_PROPERTY.to_string(), "42".to_string()),
            (JOB_TASK_PROPERTY.to_string(), "commit".to_string()),
        ]);

        assert_eq!(
            TaskIdentity::read_summary_properties(&properties),
            Err(BaggageValueError::MalformedTaskId {
                value: "commit".to_string()
            })
        );
    }

    #[cfg(feature = "jobs")]
    #[test]
    fn trace_start_baggage_records_the_span_trace_id() {
        use opentelemetry::trace::TracerProvider as _;
        use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
        use tracing_subscriber::layer::SubscriberExt as _;

        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder().with_simple_exporter(exporter.clone()).build();
        let subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("job_baggage_test")));

        // The span closes when the closure returns, which exports it.
        let baggage = tracing::subscriber::with_default(subscriber, || {
            collect_trace_baggage(&tracing::info_span!("execute_task"))
        });

        let finished_spans = exporter.get_finished_spans().expect("the exporter holds the closed span");
        assert_eq!(finished_spans.len(), 1);
        let exported_trace_id = format!("{:032x}", finished_spans[0].span_context.trace_id());
        let recorded = baggage.get(TRACE_ID_KEY).expect("the trace id is recorded");
        assert_eq!(recorded, exported_trace_id);
        assert!(
            recorded.len() == 32 && recorded.bytes().all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f')),
            "{recorded}"
        );
    }

    #[cfg(feature = "jobs")]
    #[test]
    fn trace_start_baggage_is_empty_without_a_trace() {
        let without_layer = tracing::subscriber::with_default(tracing_subscriber::registry(), || {
            collect_trace_baggage(&tracing::info_span!("execute_task"))
        });
        let disabled = collect_trace_baggage(&tracing::Span::none());

        assert!(without_layer.is_empty(), "{without_layer:?}");
        assert!(disabled.is_empty(), "{disabled:?}");
    }

    #[cfg(feature = "jobs")]
    #[test]
    fn a_refused_entry_is_skipped() {
        let mut baggage = jobmanager::Baggage::new();
        insert_baggage_entry(&mut baggage, TABLE_KEY, "logs");
        assert_eq!(baggage.get(TABLE_KEY), Some("logs"));
        let before = baggage.clone();
        let oversized = "x".repeat(jobmanager::MAX_BAGGAGE_VALUE_BYTES + 1);

        insert_baggage_entry(&mut baggage, TABLE_KEY, &oversized);
        insert_baggage_entry(&mut baggage, WAL_TOPIC_KEY, &oversized);

        assert_eq!(baggage, before);
    }
}
