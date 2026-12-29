//! Iceberg schema definitions for OpenTelemetry data structures.
//!
//! This module provides Iceberg table schemas for OpenTelemetry logs, spans
//! (traces), events, and metrics, based on the OpenTelemetry Protocol (OTLP)
//! protobuf definitions.

use std::sync::Arc;

use iceberg::{
    Error, ErrorKind,
    spec::{
        ListType, MapType, NestedField, PartitionSpec, PrimitiveType, Schema, SortDirection, SortField, SortOrder,
        StructType, Transform, Type,
    },
};

use crate::error::Result;

/// Decimal precision of every `icegate.prices` rate column. 38 is the
/// `Decimal128` maximum; see [`prices_schema`] for why decimal, not `Double`.
pub const PRICE_DECIMAL_PRECISION: u32 = 38;
/// Decimal scale (fractional digits) of every `icegate.prices` rate column.
/// The crawler quantizes rates onto this grid before storing them.
pub const PRICE_DECIMAL_SCALE: u32 = 10;

/// Creates the Iceberg schema for `OpenTelemetry` logs.
///
/// Based on the `LogRecord` message from
/// opentelemetry/proto/logs/v1/logs.proto. Body is simplified from `AnyValue`
/// variant to String type. Attributes are stored one Map<String, String> per
/// OTLP level — `Resource.attributes`, `InstrumentationScope.attributes`, and
/// `LogRecord.attributes` — with keys in their dotted OTel-native form.
///
/// # Partitioning
/// - `tenant_id` (identity)
/// - day(`timestamp`)
///
/// # Sorting
/// - `service_name` (ascending)
/// - `timestamp` (descending) - recent-first ordering
///
/// # Field IDs
/// Field IDs are assigned sequentially to match Iceberg catalog behavior.
/// Each map's key/value ids follow its parent: 13/14/15, 16/17/18, 19/20/21.
///
/// Ids 10-12 are **retired**: they belonged to the pre-split merged
/// `attributes` map. A field id is what Iceberg matches on, so reusing 10 for
/// `resource_attributes` would make every old data file's merged, underscored
/// map read back as this column — silently, since the name is only a label.
/// Old data survives the mandated drop-and-recreate inside queued WAL segments,
/// which are shifted against the current schema, so the ids must stay distinct.
/// Same reasoning as the appended ids on `spans` and `metrics`.
pub fn logs_schema() -> Result<Schema> {
    // One MAP<String, String> per OTLP level. Parent/key/value ids are
    // consecutive per map, which is what the Iceberg catalog expects.
    let resource_attributes_map = Type::Map(MapType::new(
        Arc::new(NestedField::required(14, "key", Type::Primitive(PrimitiveType::String))),
        Arc::new(NestedField::required(
            15,
            "value",
            Type::Primitive(PrimitiveType::String),
        )),
    ));
    let scope_attributes_map = Type::Map(MapType::new(
        Arc::new(NestedField::required(17, "key", Type::Primitive(PrimitiveType::String))),
        Arc::new(NestedField::required(
            18,
            "value",
            Type::Primitive(PrimitiveType::String),
        )),
    ));
    let log_attributes_map = Type::Map(MapType::new(
        Arc::new(NestedField::required(20, "key", Type::Primitive(PrimitiveType::String))),
        Arc::new(NestedField::required(
            21,
            "value",
            Type::Primitive(PrimitiveType::String),
        )),
    ));

    let schema = Schema::builder()
        .with_schema_id(1)
        .with_fields(vec![
            // Multi-tenancy field
            Arc::new(NestedField::required(
                1,
                "tenant_id",
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::optional(
                2,
                "service_name",
                Type::Primitive(PrimitiveType::String),
            )),
            // Timestamp fields (microsecond precision)
            Arc::new(NestedField::required(
                3,
                "timestamp",
                Type::Primitive(PrimitiveType::Timestamp),
            )),
            Arc::new(NestedField::required(
                4,
                "observed_timestamp",
                Type::Primitive(PrimitiveType::Timestamp),
            )),
            Arc::new(NestedField::required(
                5,
                "ingested_timestamp",
                Type::Primitive(PrimitiveType::Timestamp),
            )),
            // W3C trace context. Stored as raw fixed-length bytes (16 / 8) — half
            // the wire size of the previous lowercase-hex strings, and a perfect
            // fit for `FIXED_LEN_BYTE_ARRAY` in Parquet. The query layer hex-
            // encodes/decodes at API boundaries.
            Arc::new(NestedField::optional(
                6,
                "trace_id",
                Type::Primitive(PrimitiveType::Fixed(16)),
            )),
            Arc::new(NestedField::optional(
                7,
                "span_id",
                Type::Primitive(PrimitiveType::Fixed(8)),
            )),
            // Severity information
            Arc::new(NestedField::optional(
                8,
                "severity_text",
                Type::Primitive(PrimitiveType::String),
            )),
            // Body (simplified from AnyValue variant to String)
            Arc::new(NestedField::optional(9, "body", Type::Primitive(PrimitiveType::String))),
            // Attributes, one column per OTLP level. Keys keep their dotted
            // OTel-native form; nothing normalises them on the write path.
            // Ids start at 13, past the retired 10-12 of the merged map they
            // replaced — see this function's doc.
            Arc::new(NestedField::required(
                13,
                "resource_attributes",
                resource_attributes_map,
            )),
            Arc::new(NestedField::required(16, "scope_attributes", scope_attributes_map)),
            Arc::new(NestedField::required(19, "log_attributes", log_attributes_map)),
        ])
        .build()?;

    Ok(schema)
}

/// Creates partition specification for logs table.
///
/// Partitions by:
/// - `tenant_id` (identity transform)
/// - day(`timestamp`) (day transform)
pub fn logs_partition_spec(schema: &Schema) -> Result<PartitionSpec> {
    let spec = PartitionSpec::builder(schema.clone())
        .with_spec_id(1)
        .add_partition_field("tenant_id", "tenant_id", Transform::Identity)?
        .add_partition_field("timestamp", "timestamp_day", Transform::Day)?
        .build()?;

    Ok(spec)
}

/// Creates sort order for logs table.
///
/// Sorts by:
/// - `service_name` (ascending)
/// - `timestamp` (descending) - recent-first ordering
pub fn logs_sort_order(schema: &Schema) -> Result<SortOrder> {
    let service_name_field = schema
        .field_by_name("service_name")
        .ok_or_else(|| Error::new(ErrorKind::DataInvalid, "field 'service_name' not found in logs schema"))?;

    let timestamp_field = schema
        .field_by_name("timestamp")
        .ok_or_else(|| Error::new(ErrorKind::DataInvalid, "field 'timestamp' not found in logs schema"))?;

    let sort_order = SortOrder::builder()
        .with_order_id(1)
        .with_sort_field(SortField {
            source_id: service_name_field.id,
            transform: Transform::Identity,
            direction: SortDirection::Ascending,
            null_order: iceberg::spec::NullOrder::First,
        })
        .with_sort_field(SortField {
            source_id: timestamp_field.id,
            transform: Transform::Identity,
            direction: SortDirection::Descending,
            null_order: iceberg::spec::NullOrder::First,
        })
        .build(schema)?;

    Ok(sort_order)
}

/// Creates the Iceberg schema for `OpenTelemetry` spans (traces).
///
/// Based on the Span message from opentelemetry/proto/trace/v1/trace.proto.
/// Includes nested events and links as List<Struct> types.
/// Attributes are stored one Map<String, String> per OTLP level:
/// - `resource_attributes` (Map<string, string>): OTLP `Resource.attributes`.
/// - `scope_attributes` (Map<string, string>): OTLP `InstrumentationScope.attributes`.
/// - `span_attributes` (Map<string, string>): OTLP `Span.attributes`.
///
/// # Nested Structures
/// - events: `List<Struct>` - Span events (NO `trace_id`/`span_id`, inherits from parent)
/// - links: `List<Struct>` - Span links (HAS `trace_id`/`span_id`, references linked span)
///
/// # Partitioning
/// - `tenant_id` (identity)
/// - day(`timestamp`)
///
/// # Sorting
/// - `trace_id` (ascending) - groups spans by trace for reconstruction
/// - `timestamp` (descending)
#[allow(clippy::too_many_lines)]
pub fn spans_schema() -> Result<Schema> {
    // Field IDs are hardcoded depth-first so reading top-to-bottom gives the
    // assignment order. Parents sit on the left column, their nested children
    // on indented lines immediately below.
    let schema = Schema::builder()
        .with_schema_id(2)
        .with_fields(vec![
            // Multi-tenancy field
            Arc::new(NestedField::required(
                1,
                "tenant_id",
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::optional(
                2,
                "service_name",
                Type::Primitive(PrimitiveType::String),
            )),
            // Trace identifiers stored as raw fixed-length bytes — see logs schema
            // doc comment for rationale. Hex encode/decode at API boundaries only.
            Arc::new(NestedField::required(
                3,
                "trace_id",
                Type::Primitive(PrimitiveType::Fixed(16)),
            )),
            Arc::new(NestedField::required(
                4,
                "span_id",
                Type::Primitive(PrimitiveType::Fixed(8)),
            )),
            Arc::new(NestedField::optional(
                5,
                "parent_span_id",
                Type::Primitive(PrimitiveType::Fixed(8)),
            )),
            // Timestamp fields
            Arc::new(NestedField::required(
                6,
                "timestamp",
                Type::Primitive(PrimitiveType::Timestamp),
            )),
            Arc::new(NestedField::required(
                7,
                "end_timestamp",
                Type::Primitive(PrimitiveType::Timestamp),
            )),
            Arc::new(NestedField::required(
                8,
                "ingested_timestamp",
                Type::Primitive(PrimitiveType::Timestamp),
            )),
            Arc::new(NestedField::required(
                9,
                "duration_micros",
                Type::Primitive(PrimitiveType::Long),
            )),
            // Span metadata
            Arc::new(NestedField::optional(
                10,
                "trace_state",
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::required(
                11,
                "name",
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::optional(12, "kind", Type::Primitive(PrimitiveType::Int))),
            Arc::new(NestedField::optional(
                13,
                "status_code",
                Type::Primitive(PrimitiveType::Int),
            )),
            Arc::new(NestedField::optional(
                14,
                "status_message",
                Type::Primitive(PrimitiveType::String),
            )),
            // Resource-level attributes (OTLP `Resource.attributes`).
            // Map nested key/value consume IDs 16, 17.
            Arc::new(NestedField::required(
                15,
                "resource_attributes",
                Type::Map(MapType::new(
                    Arc::new(NestedField::required(16, "key", Type::Primitive(PrimitiveType::String))),
                    Arc::new(NestedField::required(
                        17,
                        "value",
                        Type::Primitive(PrimitiveType::String),
                    )),
                )),
            )),
            // Flags and monitoring
            Arc::new(NestedField::optional(
                18,
                COL_FLAGS,
                Type::Primitive(PrimitiveType::Int),
            )),
            Arc::new(NestedField::optional(
                19,
                COL_DROPPED_ATTRIBUTES_COUNT,
                Type::Primitive(PrimitiveType::Int),
            )),
            Arc::new(NestedField::optional(
                20,
                COL_DROPPED_EVENTS_COUNT,
                Type::Primitive(PrimitiveType::Int),
            )),
            Arc::new(NestedField::optional(
                21,
                COL_DROPPED_LINKS_COUNT,
                Type::Primitive(PrimitiveType::Int),
            )),
            // Nested events (NO trace_id/span_id — inherits from parent span).
            // List element struct consumes ID 23; its fields consume 24–26, 29;
            // the nested attributes Map consumes 26 with key/value 27, 28.
            Arc::new(NestedField::optional(
                22,
                "events",
                Type::List(ListType::new(Arc::new(NestedField::list_element(
                    23,
                    Type::Struct(StructType::new(vec![
                        Arc::new(NestedField::required(
                            24,
                            "timestamp",
                            Type::Primitive(PrimitiveType::Timestamp),
                        )),
                        Arc::new(NestedField::required(
                            25,
                            "name",
                            Type::Primitive(PrimitiveType::String),
                        )),
                        Arc::new(NestedField::required(
                            26,
                            COL_ATTRIBUTES,
                            Type::Map(MapType::new(
                                Arc::new(NestedField::required(27, "key", Type::Primitive(PrimitiveType::String))),
                                Arc::new(NestedField::required(
                                    28,
                                    "value",
                                    Type::Primitive(PrimitiveType::String),
                                )),
                            )),
                        )),
                        Arc::new(NestedField::required(
                            29,
                            COL_DROPPED_ATTRIBUTES_COUNT,
                            Type::Primitive(PrimitiveType::Int),
                        )),
                    ])),
                    true,
                )))),
            )),
            // Nested links (HAS trace_id/span_id — references linked span).
            // List element struct consumes ID 31; its fields consume 32–35, 38, 39;
            // the nested attributes Map consumes 35 with key/value 36, 37.
            Arc::new(NestedField::optional(
                30,
                "links",
                Type::List(ListType::new(Arc::new(NestedField::list_element(
                    31,
                    Type::Struct(StructType::new(vec![
                        Arc::new(NestedField::required(
                            32,
                            "trace_id",
                            Type::Primitive(PrimitiveType::Fixed(16)),
                        )),
                        Arc::new(NestedField::required(
                            33,
                            "span_id",
                            Type::Primitive(PrimitiveType::Fixed(8)),
                        )),
                        Arc::new(NestedField::optional(
                            34,
                            "trace_state",
                            Type::Primitive(PrimitiveType::String),
                        )),
                        Arc::new(NestedField::required(
                            35,
                            COL_ATTRIBUTES,
                            Type::Map(MapType::new(
                                Arc::new(NestedField::required(36, "key", Type::Primitive(PrimitiveType::String))),
                                Arc::new(NestedField::required(
                                    37,
                                    "value",
                                    Type::Primitive(PrimitiveType::String),
                                )),
                            )),
                        )),
                        Arc::new(NestedField::required(
                            38,
                            COL_DROPPED_ATTRIBUTES_COUNT,
                            Type::Primitive(PrimitiveType::Int),
                        )),
                        Arc::new(NestedField::optional(
                            39,
                            COL_FLAGS,
                            Type::Primitive(PrimitiveType::Int),
                        )),
                    ])),
                    true,
                )))),
            )),
            // Span-level attributes (OTLP `Span.attributes`). Parent + key +
            // value consume IDs 40, 41, 42.
            Arc::new(NestedField::required(
                40,
                "span_attributes",
                Type::Map(MapType::new(
                    Arc::new(NestedField::required(41, "key", Type::Primitive(PrimitiveType::String))),
                    Arc::new(NestedField::required(
                        42,
                        "value",
                        Type::Primitive(PrimitiveType::String),
                    )),
                )),
            )),
            // Scope-level attributes (OTLP `InstrumentationScope.attributes`).
            // Appended rather than placed beside `resource_attributes` so every
            // pre-existing field id stays put. Parent + key + value consume
            // 43, 44, 45.
            Arc::new(NestedField::required(
                43,
                "scope_attributes",
                Type::Map(MapType::new(
                    Arc::new(NestedField::required(44, "key", Type::Primitive(PrimitiveType::String))),
                    Arc::new(NestedField::required(
                        45,
                        "value",
                        Type::Primitive(PrimitiveType::String),
                    )),
                )),
            )),
        ])
        .build()?;

    Ok(schema)
}

/// Creates the Iceberg schema for the `operations` table.
///
/// `operations` is a typed columnar projection icegate maintains over the
/// LLM/GenAI-flavoured subset of trace `spans` (see TRI-72 design). Every span
/// carrying at least one LLM/GenAI marker attribute, or an evaluation result,
/// is projected into exactly one `operations` row (1:1 by `span_id`), with
/// `gen_ai.*` / `OpenInference` / `Traceloop` semantic-convention attributes
/// normalized into typed columns. A span that a convention recognizes by its
/// name is an operation too.
///
/// # Field IDs
/// The scalar fields take the lowest ids in declaration order; the three
/// `List<String>` columns follow them so each list and its element hold
/// adjacent ids. `evaluations`, a `List<Struct>`, is appended after that block
/// so every earlier id stays where it was. `environment` follows `evaluations`
/// at the next free id, the id `migrate create` assigns it on an existing table.
///
/// # Partitioning
/// - `tenant_id` (identity)
/// - day(`timestamp`)
///
/// # Sorting
/// - `trace_id` (ascending) - clusters a trace's operations together
/// - `timestamp` (descending) - recent-first ordering
#[allow(clippy::too_many_lines)]
pub fn operations_schema() -> Result<Schema> {
    // Field IDs are hardcoded so reading top-to-bottom gives the assignment
    // order.
    let schema = Schema::builder()
        .with_schema_id(5)
        .with_fields(vec![
            // ── tenancy ──────────────────────────────────────────────────
            Arc::new(NestedField::required(
                1,
                "tenant_id",
                Type::Primitive(PrimitiveType::String),
            )),
            // ── conversation ─────────────────────────────────────────────
            // Leading identity column (placed before `trace_id`): groups a
            // multi-turn conversation's operations across traces. Sourced from
            // `gen_ai.conversation.id` / session id; NULL when absent.
            Arc::new(NestedField::optional(
                2,
                COL_CONVERSATION_ID,
                Type::Primitive(PrimitiveType::String),
            )),
            // ── identity ─────────────────────────────────────────────────
            // Trace context stored as raw fixed-length bytes — see logs/spans
            // schema rationale. Hex encode/decode at API boundaries only.
            // `trace_id` mirrors `spans.trace_id` byte-for-byte and shares its
            // field ID (3) so operations join to spans on `trace_id`.
            Arc::new(NestedField::required(
                3,
                "trace_id",
                Type::Primitive(PrimitiveType::Fixed(16)),
            )),
            Arc::new(NestedField::required(
                4,
                "span_id",
                Type::Primitive(PrimitiveType::Fixed(8)),
            )),
            Arc::new(NestedField::optional(
                5,
                "parent_span_id",
                Type::Primitive(PrimitiveType::Fixed(8)),
            )),
            Arc::new(NestedField::optional(
                6,
                "service_name",
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::optional(
                7,
                "scope_name",
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::optional(
                8,
                "scope_version",
                Type::Primitive(PrimitiveType::String),
            )),
            // ── timing ───────────────────────────────────────────────────
            Arc::new(NestedField::required(
                9,
                "timestamp",
                Type::Primitive(PrimitiveType::Timestamp),
            )),
            Arc::new(NestedField::required(
                10,
                "end_timestamp",
                Type::Primitive(PrimitiveType::Timestamp),
            )),
            Arc::new(NestedField::required(
                11,
                "duration_micros",
                Type::Primitive(PrimitiveType::Long),
            )),
            Arc::new(NestedField::required(
                12,
                "ingested_timestamp",
                Type::Primitive(PrimitiveType::Timestamp),
            )),
            // ── discrimination ───────────────────────────────────────────
            Arc::new(NestedField::required(
                13,
                "operation_name",
                Type::Primitive(PrimitiveType::String),
            )),
            // ── provider / model ─────────────────────────────────────────
            Arc::new(NestedField::optional(
                14,
                "provider_name",
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::optional(
                15,
                "request_model",
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::optional(
                16,
                "response_model",
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::optional(
                17,
                COL_RESPONSE_ID,
                Type::Primitive(PrimitiveType::String),
            )),
            // ── sampling ─────────────────────────────────────────────────
            Arc::new(NestedField::optional(
                18,
                "temperature",
                Type::Primitive(PrimitiveType::Double),
            )),
            Arc::new(NestedField::optional(
                19,
                "top_p",
                Type::Primitive(PrimitiveType::Double),
            )),
            Arc::new(NestedField::optional(20, "top_k", Type::Primitive(PrimitiveType::Long))),
            Arc::new(NestedField::optional(
                21,
                "max_tokens",
                Type::Primitive(PrimitiveType::Long),
            )),
            Arc::new(NestedField::optional(
                22,
                "frequency_penalty",
                Type::Primitive(PrimitiveType::Double),
            )),
            Arc::new(NestedField::optional(
                23,
                "presence_penalty",
                Type::Primitive(PrimitiveType::Double),
            )),
            Arc::new(NestedField::optional(24, "seed", Type::Primitive(PrimitiveType::Long))),
            Arc::new(NestedField::optional(
                25,
                "stream",
                Type::Primitive(PrimitiveType::Boolean),
            )),
            Arc::new(NestedField::optional(
                26,
                "choice_count",
                Type::Primitive(PrimitiveType::Long),
            )),
            Arc::new(NestedField::optional(
                27,
                "output_type",
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::optional(
                28,
                "reasoning_effort",
                Type::Primitive(PrimitiveType::String),
            )),
            // ── response ─────────────────────────────────────────────────
            Arc::new(NestedField::optional(
                29,
                "time_to_first_chunk_ms",
                Type::Primitive(PrimitiveType::Long),
            )),
            // ── tokens ───────────────────────────────────────────────────
            Arc::new(NestedField::optional(
                30,
                "input_tokens",
                Type::Primitive(PrimitiveType::Long),
            )),
            Arc::new(NestedField::optional(
                31,
                "output_tokens",
                Type::Primitive(PrimitiveType::Long),
            )),
            Arc::new(NestedField::optional(
                32,
                "total_tokens",
                Type::Primitive(PrimitiveType::Long),
            )),
            Arc::new(NestedField::optional(
                33,
                "reasoning_tokens",
                Type::Primitive(PrimitiveType::Long),
            )),
            Arc::new(NestedField::optional(
                34,
                "cache_creation_input_tokens",
                Type::Primitive(PrimitiveType::Long),
            )),
            Arc::new(NestedField::optional(
                35,
                "cache_read_input_tokens",
                Type::Primitive(PrimitiveType::Long),
            )),
            // ── identity context ─────────────────────────────────────────
            Arc::new(NestedField::optional(
                36,
                "user_id",
                Type::Primitive(PrimitiveType::String),
            )),
            // ── tool ─────────────────────────────────────────────────────
            Arc::new(NestedField::optional(
                37,
                "tool_name",
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::optional(
                38,
                "tool_call_id",
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::optional(
                39,
                "tool_type",
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::optional(
                40,
                "tool_description",
                Type::Primitive(PrimitiveType::String),
            )),
            // ── retrieval ────────────────────────────────────────────────
            Arc::new(NestedField::optional(
                41,
                "data_source_id",
                Type::Primitive(PrimitiveType::String),
            )),
            // ── embeddings ───────────────────────────────────────────────
            Arc::new(NestedField::optional(
                42,
                "embedding_dimensions",
                Type::Primitive(PrimitiveType::Int),
            )),
            // ── server / status ──────────────────────────────────────────
            Arc::new(NestedField::optional(
                43,
                "server_address",
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::optional(
                44,
                "server_port",
                Type::Primitive(PrimitiveType::Int),
            )),
            Arc::new(NestedField::optional(
                45,
                "status_code",
                Type::Primitive(PrimitiveType::Int),
            )),
            Arc::new(NestedField::optional(
                46,
                "status_message",
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::optional(
                47,
                COL_ERROR_TYPE,
                Type::Primitive(PrimitiveType::String),
            )),
            // ── agent / workflow ─────────────────────────────────────────
            Arc::new(NestedField::optional(
                48,
                "agent_id",
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::optional(
                49,
                "agent_name",
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::optional(
                50,
                "agent_version",
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::optional(
                51,
                "agent_description",
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::optional(
                52,
                "workflow_name",
                Type::Primitive(PrimitiveType::String),
            )),
            // ── content (JSON-encoded String) ────────────────────────────
            Arc::new(NestedField::optional(
                53,
                "input_messages",
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::optional(
                54,
                "output_messages",
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::optional(
                55,
                "system_instructions",
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::optional(
                56,
                "tool_definitions",
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::optional(
                57,
                "tool_call_arguments",
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::optional(
                58,
                "tool_call_result",
                Type::Primitive(PrimitiveType::String),
            )),
            // ── List<String> columns, placed last for contiguous element IDs ─
            // Parent 59 / element 60.
            Arc::new(NestedField::optional(
                59,
                "stop_sequences",
                Type::List(ListType::new(Arc::new(NestedField::list_element(
                    60,
                    Type::Primitive(PrimitiveType::String),
                    true,
                )))),
            )),
            // Parent 61 / element 62.
            Arc::new(NestedField::optional(
                61,
                "finish_reasons",
                Type::List(ListType::new(Arc::new(NestedField::list_element(
                    62,
                    Type::Primitive(PrimitiveType::String),
                    true,
                )))),
            )),
            // Parent 63 / element 64.
            Arc::new(NestedField::optional(
                63,
                "encoding_formats",
                Type::List(ListType::new(Arc::new(NestedField::list_element(
                    64,
                    Type::Primitive(PrimitiveType::String),
                    true,
                )))),
            )),
            // ── evaluations: List<Struct> appended after the List<String> block,
            // one element per evaluation result the span carries. The metric
            // and its outcome come first, then the provenance the conventions
            // attach to a result, then what the result is about.
            Arc::new(NestedField::optional(
                65,
                COL_EVALUATIONS,
                Type::List(ListType::new(Arc::new(NestedField::list_element(
                    66,
                    Type::Struct(StructType::new(vec![
                        Arc::new(NestedField::required(
                            67,
                            COL_NAME,
                            Type::Primitive(PrimitiveType::String),
                        )),
                        Arc::new(NestedField::optional(
                            68,
                            COL_SCORE_VALUE,
                            Type::Primitive(PrimitiveType::Double),
                        )),
                        Arc::new(NestedField::optional(
                            69,
                            COL_SCORE_LABEL,
                            Type::Primitive(PrimitiveType::String),
                        )),
                        Arc::new(NestedField::optional(
                            70,
                            COL_EXPLANATION,
                            Type::Primitive(PrimitiveType::String),
                        )),
                        Arc::new(NestedField::optional(
                            71,
                            COL_RESPONSE_ID,
                            Type::Primitive(PrimitiveType::String),
                        )),
                        Arc::new(NestedField::optional(
                            72,
                            COL_ERROR_TYPE,
                            Type::Primitive(PrimitiveType::String),
                        )),
                        Arc::new(NestedField::optional(
                            73,
                            COL_ANNOTATOR_KIND,
                            Type::Primitive(PrimitiveType::String),
                        )),
                        Arc::new(NestedField::optional(
                            74,
                            COL_IDENTIFIER,
                            Type::Primitive(PrimitiveType::String),
                        )),
                        Arc::new(NestedField::optional(
                            75,
                            COL_EVALUATION_METADATA,
                            Type::Primitive(PrimitiveType::String),
                        )),
                        Arc::new(NestedField::required(
                            76,
                            COL_TARGET_SCOPE,
                            Type::Primitive(PrimitiveType::String),
                        )),
                        Arc::new(NestedField::optional(
                            77,
                            COL_TARGET_TRACE_ID,
                            Type::Primitive(PrimitiveType::Fixed(16)),
                        )),
                        Arc::new(NestedField::optional(
                            78,
                            COL_TARGET_SPAN_ID,
                            Type::Primitive(PrimitiveType::Fixed(8)),
                        )),
                    ])),
                    true,
                )))),
            )),
            // ── resource: appended after `evaluations`, see `# Field IDs` above ──
            Arc::new(NestedField::optional(
                79,
                COL_ENVIRONMENT,
                Type::Primitive(PrimitiveType::String),
            )),
        ])
        .build()?;

    Ok(schema)
}

/// Creates partition specification for the operations table.
///
/// Partitions by:
/// - `tenant_id` (identity transform)
/// - day(`timestamp`) (day transform)
///
/// Identical to `spans_partition_spec`; required by the shared shift planner
/// spec (`CURRENT_PLANNER_PARTITION_SPEC` hardcodes `tenant_id` + `timestamp`).
pub fn operations_partition_spec(schema: &Schema) -> Result<PartitionSpec> {
    let spec = PartitionSpec::builder(schema.clone())
        .with_spec_id(5)
        .add_partition_field("tenant_id", "tenant_id", Transform::Identity)?
        .add_partition_field("timestamp", "timestamp_day", Transform::Day)?
        .build()?;

    Ok(spec)
}

/// Creates sort order for the operations table.
///
/// Sorts by:
/// - `trace_id` (ascending) - clusters a trace's operations into adjacent
///   row groups for `findOperationsByTraceId`
/// - `timestamp` (descending) - recent-first ordering for time-range scans
///
/// Deliberately omits `service_name` (which leads `spans_sort_order`): it adds
/// no pruning value for the operations read patterns and only costs sort work
/// (D10).
pub fn operations_sort_order(schema: &Schema) -> Result<SortOrder> {
    let trace_id_field = schema.field_by_name("trace_id").ok_or_else(|| {
        Error::new(
            ErrorKind::DataInvalid,
            "field 'trace_id' not found in operations schema",
        )
    })?;

    let timestamp_field = schema.field_by_name("timestamp").ok_or_else(|| {
        Error::new(
            ErrorKind::DataInvalid,
            "field 'timestamp' not found in operations schema",
        )
    })?;

    let sort_order = SortOrder::builder()
        .with_order_id(5)
        .with_sort_field(SortField {
            source_id: trace_id_field.id,
            transform: Transform::Identity,
            direction: SortDirection::Ascending,
            null_order: iceberg::spec::NullOrder::First,
        })
        .with_sort_field(SortField {
            source_id: timestamp_field.id,
            transform: Transform::Identity,
            direction: SortDirection::Descending,
            null_order: iceberg::spec::NullOrder::First,
        })
        .build(schema)?;

    Ok(sort_order)
}

/// Creates the Iceberg schema for the global LLM rate card.
///
/// Unlike the five telemetry tables this carries **no `tenant_id`**: rates are
/// reference data, identical for every tenant. It is an append-only observation
/// log — a row is written only when a rate first differs from the previous one
/// for its key, and `valid_to` is derived at query time (there is no row-level
/// update in this codebase; the only write path is `fast_append`).
///
/// # Key
///
/// `(provider, model, service_tier, region, min_input_tokens, min_week_minute,
/// valid_from)`. Context tiers, time-of-day windows, and service tiers live in
/// the key rather than in extra columns so the rate columns stay flat as the
/// card grows.
///
/// # Time of day
///
/// A row applies from `min_week_minute` (inclusive; NULL is 0) to
/// `max_week_minute` (exclusive; NULL is [`MINUTES_PER_WEEK`]), counted in
/// minutes of the UTC week from Monday 00:00. A row with both NULL is not
/// time-scoped, and a model's window starting the week keeps that key, so it
/// revises the unscoped row the model had before it gained windows. The rows one crawl writes for a model partition the
/// week without gaps or overlaps, and a consumer selects the one for a request
/// at week minute `m` with `coalesce(min_week_minute, 0) <= m AND m <
/// coalesce(max_week_minute, MINUTES_PER_WEEK)`; one that omits it matches a
/// time-scoped model once per window. The `prices_effective` view therefore
/// leaves time-scoped rows out for readers written before these columns, and
/// `prices_effective_by_time_of_day` keeps them. Nothing retracts a
/// key, so a window boundary that later moves upstream leaves the old row in
/// effect beside the new ones, exactly as a moved context-tier boundary does.
///
/// Both columns are optional rather than required with a sentinel because they
/// were added to tables that already held rows: those rows read back NULL, so
/// NULL is the one encoding of either end of the week a writer may use.
///
/// # Field IDs
///
/// Assigned sequentially 1–24. Schema ID is 6 (1–5 are the telemetry tables).
///
/// # Errors
///
/// Returns an error if the schema cannot be built.
#[allow(clippy::too_many_lines)]
pub fn prices_schema() -> Result<Schema> {
    // Rate columns are fixed-point decimal, not `Double`: money must be exact,
    // and binary `f64` cannot represent values like `0.075` nor sum them without
    // drift. `Decimal(38, 10)` fits every real rate (ceiling is 10_000, so 5
    // integer digits, far below 28) with 10 fractional digits — well beyond the
    // ~6 significant decimals any token price carries. 38 is the `Decimal128`
    // maximum and costs nothing over a smaller precision (both are 16 bytes).
    let rate_type = Type::Primitive(PrimitiveType::Decimal {
        precision: PRICE_DECIMAL_PRECISION,
        scale: PRICE_DECIMAL_SCALE,
    });
    let schema = Schema::builder()
        .with_schema_id(6)
        .with_fields(vec![
            // ── key ──────────────────────────────────────────────────────
            // Matches `operations.provider_name` verbatim (OTel `gen_ai.provider.name`).
            Arc::new(NestedField::required(
                1,
                COL_PROVIDER,
                Type::Primitive(PrimitiveType::String),
            )),
            // The serving platform's own name, matching `operations.request_model`.
            Arc::new(NestedField::required(
                2,
                COL_MODEL,
                Type::Primitive(PrimitiveType::String),
            )),
            // ── identity ─────────────────────────────────────────────────
            // Cross-provider model identity, namespaced by AUTHOR not seller
            // (`anthropic/claude-3-5-sonnet-20241022`). Nullable: a wrong or
            // absent value costs grouping accuracy, never pricing accuracy.
            Arc::new(NestedField::optional(
                3,
                COL_CANONICAL_ID,
                Type::Primitive(PrimitiveType::String),
            )),
            // ── key (continued) ──────────────────────────────────────────
            Arc::new(NestedField::required(
                4,
                COL_SERVICE_TIER,
                Type::Primitive(PrimitiveType::String),
            )),
            // Reseller region; `global` for vendors with one worldwide price.
            // Required with a sentinel rather than nullable so the key is always
            // complete and the configured-region filter always has a match.
            Arc::new(NestedField::required(
                5,
                COL_REGION,
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::required(
                6,
                COL_MIN_INPUT_TOKENS,
                Type::Primitive(PrimitiveType::Long),
            )),
            Arc::new(NestedField::optional(
                7,
                COL_MAX_INPUT_TOKENS,
                Type::Primitive(PrimitiveType::Long),
            )),
            Arc::new(NestedField::required(
                8,
                COL_VALID_FROM,
                Type::Primitive(PrimitiveType::Timestamp),
            )),
            // `vendor` when the source published an effective date (AWS does),
            // `observed` when it is the crawl time that first saw the change.
            Arc::new(NestedField::required(
                9,
                COL_VALID_FROM_SOURCE,
                Type::Primitive(PrimitiveType::String),
            )),
            // ── token rates (USD per 1M tokens) ──────────────────────────
            Arc::new(NestedField::optional(10, COL_INPUT_USD_PER_1M, rate_type.clone())),
            Arc::new(NestedField::optional(11, COL_OUTPUT_USD_PER_1M, rate_type.clone())),
            Arc::new(NestedField::optional(12, COL_CACHE_READ_USD_PER_1M, rate_type.clone())),
            Arc::new(NestedField::optional(13, COL_CACHE_WRITE_USD_PER_1M, rate_type.clone())),
            Arc::new(NestedField::optional(14, COL_REASONING_USD_PER_1M, rate_type.clone())),
            // ── non-token rates ──────────────────────────────────────────
            Arc::new(NestedField::optional(15, COL_REQUEST_USD, rate_type.clone())),
            // Image and audio rates are populated by the crawler but currently
            // unjoinable: `operations` stores only the six token counters. They
            // are carried because reading them is nearly free and backfilling a
            // column later is far more painful than shipping it inert.
            Arc::new(NestedField::optional(
                16,
                COL_IMAGE_INPUT_USD_PER_UNIT,
                rate_type.clone(),
            )),
            Arc::new(NestedField::optional(
                17,
                COL_IMAGE_OUTPUT_USD_PER_UNIT,
                rate_type.clone(),
            )),
            Arc::new(NestedField::optional(
                18,
                COL_AUDIO_INPUT_USD_PER_SECOND,
                rate_type.clone(),
            )),
            Arc::new(NestedField::optional(19, COL_AUDIO_OUTPUT_USD_PER_SECOND, rate_type)),
            // ── provenance ───────────────────────────────────────────────
            Arc::new(NestedField::required(
                20,
                COL_CURRENCY,
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::required(
                21,
                COL_SOURCE,
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::optional(
                22,
                COL_SOURCE_URL,
                Type::Primitive(PrimitiveType::String),
            )),
            // ── key (time of day) ────────────────────────────────────────
            // Added to tables already in service, so they trail every field
            // above and are optional; see "Time of day" on this function.
            Arc::new(NestedField::optional(
                23,
                COL_MIN_WEEK_MINUTE,
                Type::Primitive(PrimitiveType::Int),
            )),
            Arc::new(NestedField::optional(
                24,
                COL_MAX_WEEK_MINUTE,
                Type::Primitive(PrimitiveType::Int),
            )),
        ])
        .build()?;

    Ok(schema)
}

/// Unpartitioned spec for [`prices_schema`].
///
/// The table holds a few thousand rows and is scanned whole on every cost query,
/// so partitioning would add file count and manifest overhead with no pruning
/// benefit. This is the only unpartitioned table in the catalog.
///
/// # Errors
///
/// Returns an error if the spec cannot be built for the given schema.
pub fn prices_partition_spec(schema: &Schema) -> Result<PartitionSpec> {
    let spec = PartitionSpec::builder(schema.clone()).with_spec_id(6).build()?;

    Ok(spec)
}

/// Sort order for [`prices_schema`], matching the append key.
///
/// Ordering by the key clusters each model's revision history together, so the
/// `LEAD(valid_from)` window that derives `valid_to` reads sequentially.
///
/// # Errors
///
/// Returns an error if any sort column is missing from the schema.
pub fn prices_sort_order(schema: &Schema) -> Result<SortOrder> {
    let mut builder = SortOrder::builder();
    builder.with_order_id(6);

    for name in PRICES_KEY_COLUMNS.iter().copied().chain([COL_VALID_FROM]) {
        let field = schema.field_by_name(name).ok_or_else(|| {
            Error::new(
                ErrorKind::DataInvalid,
                format!("field '{name}' not found in prices schema"),
            )
        })?;
        builder.with_sort_field(SortField {
            source_id: field.id,
            transform: Transform::Identity,
            direction: SortDirection::Ascending,
            null_order: iceberg::spec::NullOrder::First,
        });
    }

    let sort_order = builder.build(schema)?;

    Ok(sort_order)
}

/// Creates partition specification for spans table.
///
/// Partitions by:
/// - `tenant_id` (identity transform)
/// - day(`timestamp`) (day transform)
pub fn spans_partition_spec(schema: &Schema) -> Result<PartitionSpec> {
    let spec = PartitionSpec::builder(schema.clone())
        .with_spec_id(2)
        .add_partition_field("tenant_id", "tenant_id", Transform::Identity)?
        .add_partition_field("timestamp", "timestamp_day", Transform::Day)?
        .build()?;

    Ok(spec)
}

/// Creates sort order for spans table.
///
/// Sorts by:
/// - `trace_id` (ascending) - groups spans by trace for reconstruction
/// - `timestamp` (descending)
pub fn spans_sort_order(schema: &Schema) -> Result<SortOrder> {
    let trace_id_field = schema
        .field_by_name("trace_id")
        .ok_or_else(|| Error::new(ErrorKind::DataInvalid, "field 'trace_id' not found in spans schema"))?;

    let timestamp_field = schema
        .field_by_name("timestamp")
        .ok_or_else(|| Error::new(ErrorKind::DataInvalid, "field 'timestamp' not found in spans schema"))?;

    let sort_order = SortOrder::builder()
        .with_order_id(2)
        .with_sort_field(SortField {
            source_id: trace_id_field.id,
            transform: Transform::Identity,
            direction: SortDirection::Ascending,
            null_order: iceberg::spec::NullOrder::First,
        })
        .with_sort_field(SortField {
            source_id: timestamp_field.id,
            transform: Transform::Identity,
            direction: SortDirection::Descending,
            null_order: iceberg::spec::NullOrder::First,
        })
        .build(schema)?;

    Ok(sort_order)
}

/// Creates the Iceberg schema for `OpenTelemetry` semantic events.
///
/// Events are extracted from the logs stream based on the `event_name` field.
/// See: <https://opentelemetry.io/docs/specs/semconv/general/events/>
///
/// Attributes are stored one Map<String, String> per OTLP level —
/// `Resource.attributes`, `InstrumentationScope.attributes`, and
/// `LogRecord.attributes` — with keys in their dotted OTel-native form.
///
/// # Partitioning
/// - `tenant_id` (identity)
/// - day(`timestamp`)
///
/// # Sorting
/// - `service_name` (ascending)
/// - `timestamp` (descending) - recent-first ordering
///
/// # Field IDs
/// Field IDs are assigned sequentially to match Iceberg catalog behavior.
/// Each map's key/value ids follow its parent: 13/14/15, 16/17/18, 19/20/21.
///
/// Ids 10-12 are **retired** for the same reason as on `logs`: they belonged
/// to the pre-split merged `attributes` map, and Iceberg matches on the id, so
/// reusing them would make an old data file's merged map read back as
/// `resource_attributes`.
pub fn events_schema() -> Result<Schema> {
    // One MAP<String, String> per OTLP level. Parent/key/value ids are
    // consecutive per map, which is what the Iceberg catalog expects.
    let resource_attributes_map = Type::Map(MapType::new(
        Arc::new(NestedField::required(14, "key", Type::Primitive(PrimitiveType::String))),
        Arc::new(NestedField::required(
            15,
            "value",
            Type::Primitive(PrimitiveType::String),
        )),
    ));
    let scope_attributes_map = Type::Map(MapType::new(
        Arc::new(NestedField::required(17, "key", Type::Primitive(PrimitiveType::String))),
        Arc::new(NestedField::required(
            18,
            "value",
            Type::Primitive(PrimitiveType::String),
        )),
    ));
    let log_attributes_map = Type::Map(MapType::new(
        Arc::new(NestedField::required(20, "key", Type::Primitive(PrimitiveType::String))),
        Arc::new(NestedField::required(
            21,
            "value",
            Type::Primitive(PrimitiveType::String),
        )),
    ));

    let schema = Schema::builder()
        .with_schema_id(3)
        .with_fields(vec![
            // Multi-tenancy field
            Arc::new(NestedField::required(
                1,
                "tenant_id",
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::optional(
                2,
                "service_name",
                Type::Primitive(PrimitiveType::String),
            )),
            // Timestamp fields
            Arc::new(NestedField::required(
                3,
                "timestamp",
                Type::Primitive(PrimitiveType::Timestamp),
            )),
            Arc::new(NestedField::required(
                4,
                "observed_timestamp",
                Type::Primitive(PrimitiveType::Timestamp),
            )),
            Arc::new(NestedField::required(
                5,
                "ingested_timestamp",
                Type::Primitive(PrimitiveType::Timestamp),
            )),
            // Event identification
            Arc::new(NestedField::required(
                6,
                "event_domain",
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::required(
                7,
                "event_name",
                Type::Primitive(PrimitiveType::String),
            )),
            // Trace context — raw fixed-length bytes (see logs schema rationale).
            Arc::new(NestedField::optional(
                8,
                "trace_id",
                Type::Primitive(PrimitiveType::Fixed(16)),
            )),
            Arc::new(NestedField::optional(
                9,
                "span_id",
                Type::Primitive(PrimitiveType::Fixed(8)),
            )),
            // Attributes, one column per OTLP level. Keys keep their dotted
            // OTel-native form; nothing normalises them on the write path.
            // Ids start at 13, past the retired 10-12 of the merged map they
            // replaced — see this function's doc.
            Arc::new(NestedField::required(
                13,
                "resource_attributes",
                resource_attributes_map,
            )),
            Arc::new(NestedField::required(16, "scope_attributes", scope_attributes_map)),
            Arc::new(NestedField::required(19, "log_attributes", log_attributes_map)),
        ])
        .build()?;

    Ok(schema)
}

/// Creates partition specification for events table.
///
/// Partitions by:
/// - `tenant_id` (identity transform)
/// - day(`timestamp`) (day transform)
pub fn events_partition_spec(schema: &Schema) -> Result<PartitionSpec> {
    let spec = PartitionSpec::builder(schema.clone())
        .with_spec_id(3)
        .add_partition_field("tenant_id", "tenant_id", Transform::Identity)?
        .add_partition_field("timestamp", "timestamp_day", Transform::Day)?
        .build()?;

    Ok(spec)
}

/// Creates sort order for events table.
///
/// Sorts by:
/// - `service_name` (ascending)
/// - `timestamp` (descending) - recent-first ordering
pub fn events_sort_order(schema: &Schema) -> Result<SortOrder> {
    let service_name_field = schema.field_by_name("service_name").ok_or_else(|| {
        Error::new(
            ErrorKind::DataInvalid,
            "field 'service_name' not found in events schema",
        )
    })?;

    let timestamp_field = schema
        .field_by_name("timestamp")
        .ok_or_else(|| Error::new(ErrorKind::DataInvalid, "field 'timestamp' not found in events schema"))?;

    let sort_order = SortOrder::builder()
        .with_order_id(3)
        .with_sort_field(SortField {
            source_id: service_name_field.id,
            transform: Transform::Identity,
            direction: SortDirection::Ascending,
            null_order: iceberg::spec::NullOrder::First,
        })
        .with_sort_field(SortField {
            source_id: timestamp_field.id,
            transform: Transform::Identity,
            direction: SortDirection::Descending,
            null_order: iceberg::spec::NullOrder::First,
        })
        .build(schema)?;

    Ok(sort_order)
}

/// Creates the Iceberg schema for `OpenTelemetry` metrics.
///
/// Based on the `Metric` and `DataPoint` messages from
/// opentelemetry/proto/metrics/v1/metrics.proto. This schema combines all
/// metric types (gauge, sum, histogram, `exponential_histogram`, summary)
/// into a single table with optional fields for type-specific data.
///
/// Attributes are stored one Map<String, String> per OTLP level:
/// - `resource_attributes` (Map<string, string>): OTLP `Resource.attributes`.
/// - `scope_attributes` (Map<string, string>): OTLP `InstrumentationScope.attributes`.
/// - `data_point_attributes` (Map<string, string>): OTLP `<X>DataPoint.attributes`.
///   Named after the data point, not the metric: `Metric` itself has no
///   `attributes` field, and a row in this table IS a data point.
///
/// `metadata` (OTLP `Metric.metadata`) is a separate, explicitly
/// non-identifying level and keeps its own column — it is not an attribute map.
///
/// # Partitioning
/// - `tenant_id` (identity)
/// - day(`timestamp`)
///
/// # Sorting
/// - `metric_name` (ascending)
/// - `service_name` (ascending)
/// - `service_instance_id` (ascending)
/// - `timestamp` (descending) - recent-first ordering
#[allow(clippy::too_many_lines)]
pub fn metrics_schema() -> Result<Schema> {
    // Create Map<String, String> for data-point attributes (field IDs: 32, 33)
    let data_point_attributes_map = Type::Map(MapType::new(
        Arc::new(NestedField::required(32, "key", Type::Primitive(PrimitiveType::String))),
        Arc::new(NestedField::required(
            33,
            "value",
            Type::Primitive(PrimitiveType::String),
        )),
    ));

    // Create Map<String, String> for metric metadata (field IDs: 51, 52)
    let metadata_map = Type::Map(MapType::new(
        Arc::new(NestedField::required(51, "key", Type::Primitive(PrimitiveType::String))),
        Arc::new(NestedField::required(
            52,
            "value",
            Type::Primitive(PrimitiveType::String),
        )),
    ));

    // Create Map<String, String> for exemplar attributes (field IDs: 34, 35)
    let exemplar_attributes_map = Type::Map(MapType::new(
        Arc::new(NestedField::required(34, "key", Type::Primitive(PrimitiveType::String))),
        Arc::new(NestedField::required(
            35,
            "value",
            Type::Primitive(PrimitiveType::String),
        )),
    ));

    // Quantile value struct for summary metrics
    let quantile_struct = Type::Struct(StructType::new(vec![
        Arc::new(NestedField::required(
            36,
            QUANTILE_FIELD_QUANTILE,
            Type::Primitive(PrimitiveType::Double),
        )),
        Arc::new(NestedField::required(
            37,
            QUANTILE_FIELD_VALUE,
            Type::Primitive(PrimitiveType::Double),
        )),
    ]));

    // Exemplar struct for histogram/gauge/sum metrics; its members share the names of the
    // point columns they mirror.
    let exemplar_struct = Type::Struct(StructType::new(vec![
        Arc::new(NestedField::optional(
            38,
            COL_TIMESTAMP,
            Type::Primitive(PrimitiveType::Timestamp),
        )),
        Arc::new(NestedField::optional(
            39,
            COL_VALUE_DOUBLE,
            Type::Primitive(PrimitiveType::Double),
        )),
        Arc::new(NestedField::optional(
            40,
            COL_VALUE_INT,
            Type::Primitive(PrimitiveType::Long),
        )),
        Arc::new(NestedField::optional(
            41,
            COL_SPAN_ID,
            Type::Primitive(PrimitiveType::Fixed(8)),
        )),
        Arc::new(NestedField::optional(
            42,
            COL_TRACE_ID,
            Type::Primitive(PrimitiveType::Fixed(16)),
        )),
        Arc::new(NestedField::required(43, COL_ATTRIBUTES, exemplar_attributes_map)),
    ]));

    let schema = Schema::builder()
        .with_schema_id(4)
        .with_fields(vec![
            // Multi-tenancy field
            Arc::new(NestedField::required(
                1,
                "tenant_id",
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::optional(
                2,
                "service_name",
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::optional(
                3,
                COL_SERVICE_INSTANCE_ID,
                Type::Primitive(PrimitiveType::String),
            )),
            // Timestamp fields
            Arc::new(NestedField::required(
                4,
                "timestamp",
                Type::Primitive(PrimitiveType::Timestamp),
            )),
            Arc::new(NestedField::optional(
                5,
                "start_timestamp",
                Type::Primitive(PrimitiveType::Timestamp),
            )),
            Arc::new(NestedField::required(
                6,
                "ingested_timestamp",
                Type::Primitive(PrimitiveType::Timestamp),
            )),
            // Metric identification
            Arc::new(NestedField::required(
                7,
                COL_METRIC_NAME,
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::required(
                8,
                COL_METRIC_TYPE,
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::optional(
                9,
                COL_DESCRIPTION,
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::optional(
                10,
                COL_UNIT,
                Type::Primitive(PrimitiveType::String),
            )),
            // Metric metadata
            Arc::new(NestedField::optional(
                11,
                COL_AGGREGATION_TEMPORALITY,
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::optional(
                12,
                COL_IS_MONOTONIC,
                Type::Primitive(PrimitiveType::Boolean),
            )),
            // Data-point attributes (OTLP `<X>DataPoint.attributes`). Renamed
            // from `attributes`: after the per-level split it holds only the
            // data point's own attributes.
            Arc::new(NestedField::required(
                13,
                "data_point_attributes",
                data_point_attributes_map,
            )),
            // Value fields (for gauge and sum metrics)
            Arc::new(NestedField::optional(
                14,
                "value_double",
                Type::Primitive(PrimitiveType::Double),
            )),
            Arc::new(NestedField::optional(
                15,
                COL_VALUE_INT,
                Type::Primitive(PrimitiveType::Long),
            )),
            // Common histogram fields (for histogram, exponential_histogram, and summary)
            Arc::new(NestedField::optional(16, "count", Type::Primitive(PrimitiveType::Long))),
            Arc::new(NestedField::optional(17, "sum", Type::Primitive(PrimitiveType::Double))),
            Arc::new(NestedField::optional(18, "min", Type::Primitive(PrimitiveType::Double))),
            Arc::new(NestedField::optional(19, "max", Type::Primitive(PrimitiveType::Double))),
            // Standard histogram fields
            Arc::new(NestedField::optional(
                20,
                COL_BUCKET_COUNTS,
                Type::List(ListType::new(Arc::new(NestedField::list_element(
                    44,
                    Type::Primitive(PrimitiveType::Long),
                    true,
                )))),
            )),
            Arc::new(NestedField::optional(
                21,
                COL_EXPLICIT_BOUNDS,
                Type::List(ListType::new(Arc::new(NestedField::list_element(
                    45,
                    Type::Primitive(PrimitiveType::Double),
                    true,
                )))),
            )),
            // Exponential histogram fields
            Arc::new(NestedField::optional(
                22,
                COL_SCALE,
                Type::Primitive(PrimitiveType::Int),
            )),
            Arc::new(NestedField::optional(
                23,
                "zero_count",
                Type::Primitive(PrimitiveType::Long),
            )),
            Arc::new(NestedField::optional(
                24,
                "zero_threshold",
                Type::Primitive(PrimitiveType::Double),
            )),
            Arc::new(NestedField::optional(
                25,
                COL_POSITIVE_OFFSET,
                Type::Primitive(PrimitiveType::Int),
            )),
            Arc::new(NestedField::optional(
                26,
                COL_POSITIVE_BUCKET_COUNTS,
                Type::List(ListType::new(Arc::new(NestedField::list_element(
                    46,
                    Type::Primitive(PrimitiveType::Long),
                    true,
                )))),
            )),
            Arc::new(NestedField::optional(
                27,
                COL_NEGATIVE_OFFSET,
                Type::Primitive(PrimitiveType::Int),
            )),
            Arc::new(NestedField::optional(
                28,
                COL_NEGATIVE_BUCKET_COUNTS,
                Type::List(ListType::new(Arc::new(NestedField::list_element(
                    47,
                    Type::Primitive(PrimitiveType::Long),
                    true,
                )))),
            )),
            // Summary fields
            Arc::new(NestedField::optional(
                29,
                COL_QUANTILE_VALUES,
                Type::List(ListType::new(Arc::new(NestedField::list_element(
                    48,
                    quantile_struct,
                    true,
                )))),
            )),
            // Flags and exemplars
            Arc::new(NestedField::optional(
                30,
                COL_FLAGS,
                Type::Primitive(PrimitiveType::Int),
            )),
            Arc::new(NestedField::optional(
                31,
                COL_EXEMPLARS,
                Type::List(ListType::new(Arc::new(NestedField::list_element(
                    49,
                    exemplar_struct,
                    true,
                )))),
            )),
            // OTLP Metric.metadata: additional KeyValue metadata describing the metric.
            Arc::new(NestedField::optional(50, "metadata", metadata_map)),
            // Resource and scope attributes. Appended after the previous
            // maximum field id (52) so every existing id stays put.
            Arc::new(NestedField::required(
                53,
                "resource_attributes",
                Type::Map(MapType::new(
                    Arc::new(NestedField::required(54, "key", Type::Primitive(PrimitiveType::String))),
                    Arc::new(NestedField::required(
                        55,
                        "value",
                        Type::Primitive(PrimitiveType::String),
                    )),
                )),
            )),
            Arc::new(NestedField::required(
                56,
                "scope_attributes",
                Type::Map(MapType::new(
                    Arc::new(NestedField::required(57, "key", Type::Primitive(PrimitiveType::String))),
                    Arc::new(NestedField::required(
                        58,
                        "value",
                        Type::Primitive(PrimitiveType::String),
                    )),
                )),
            )),
        ])
        .build()?;

    Ok(schema)
}

/// Creates partition specification for metrics table.
///
/// Partitions by:
/// - `tenant_id` (identity transform)
/// - day(`timestamp`) (day transform)
pub fn metrics_partition_spec(schema: &Schema) -> Result<PartitionSpec> {
    let spec = PartitionSpec::builder(schema.clone())
        .with_spec_id(4)
        .add_partition_field("tenant_id", "tenant_id", Transform::Identity)?
        .add_partition_field("timestamp", "timestamp_day", Transform::Day)?
        .build()?;

    Ok(spec)
}

/// Creates sort order for metrics table.
///
/// Sorts by:
/// - `metric_name` (ascending)
/// - `service_name` (ascending)
/// - `service_instance_id` (ascending)
/// - `timestamp` (descending) - recent-first ordering
pub fn metrics_sort_order(schema: &Schema) -> Result<SortOrder> {
    let metric_name_id_field = schema.field_by_name(COL_METRIC_NAME).ok_or_else(|| {
        Error::new(
            ErrorKind::DataInvalid,
            "field 'metric_name' not found in metrics schema",
        )
    })?;

    let service_name_field = schema.field_by_name(COL_SERVICE_NAME).ok_or_else(|| {
        Error::new(
            ErrorKind::DataInvalid,
            format!("field '{COL_SERVICE_NAME}' not found in metrics schema"),
        )
    })?;

    let service_instance_id_field = schema.field_by_name(COL_SERVICE_INSTANCE_ID).ok_or_else(|| {
        Error::new(
            ErrorKind::DataInvalid,
            format!("field '{COL_SERVICE_INSTANCE_ID}' not found in metrics schema"),
        )
    })?;

    let timestamp_field = schema.field_by_name(COL_TIMESTAMP).ok_or_else(|| {
        Error::new(
            ErrorKind::DataInvalid,
            format!("field '{COL_TIMESTAMP}' not found in metrics schema"),
        )
    })?;

    let sort_order = SortOrder::builder()
        .with_order_id(4)
        .with_sort_field(SortField {
            source_id: metric_name_id_field.id,
            transform: Transform::Identity,
            direction: SortDirection::Ascending,
            null_order: iceberg::spec::NullOrder::First,
        })
        .with_sort_field(SortField {
            source_id: service_name_field.id,
            transform: Transform::Identity,
            direction: SortDirection::Ascending,
            null_order: iceberg::spec::NullOrder::First,
        })
        .with_sort_field(SortField {
            source_id: service_instance_id_field.id,
            transform: Transform::Identity,
            direction: SortDirection::Ascending,
            null_order: iceberg::spec::NullOrder::First,
        })
        .with_sort_field(SortField {
            source_id: timestamp_field.id,
            transform: Transform::Identity,
            direction: SortDirection::Descending,
            null_order: iceberg::spec::NullOrder::First,
        })
        .build(schema)?;

    Ok(sort_order)
}

// ── Log table column name constants ──────────────────────────────────

/// Multi-tenancy partition column.
pub const COL_TENANT_ID: &str = "tenant_id";
/// Primary event timestamp (microsecond precision).
pub const COL_TIMESTAMP: &str = "timestamp";
/// Log message body.
pub const COL_BODY: &str = "body";
/// Resource-attribute MAP column — OTLP `Resource.attributes`.
///
/// Present on `logs`, `spans`, `events`, and `metrics`.
pub const COL_RESOURCE_ATTRIBUTES: &str = "resource_attributes";

/// Scope-attribute MAP column — OTLP `InstrumentationScope.attributes`.
///
/// Present on `logs`, `spans`, `events`, and `metrics`.
pub const COL_SCOPE_ATTRIBUTES: &str = "scope_attributes";

/// Logs record-attribute MAP column — OTLP `LogRecord.attributes`.
///
/// Present on `logs` and `events` (events rows are extracted from OTLP
/// `LogRecord`s, so they carry this column rather than a dedicated
/// `event_attributes` one).
pub const COL_LOG_ATTRIBUTES: &str = "log_attributes";

/// Metrics record-attribute MAP column — OTLP `<X>DataPoint.attributes`.
///
/// Not to be confused with [`COL_METADATA`]: `Metric` has no `attributes`
/// field, and `Metric.metadata` is explicitly non-identifying.
pub const COL_DATA_POINT_ATTRIBUTES: &str = "data_point_attributes";

/// Metrics — OTLP `Metric.metadata` MAP column.
///
/// Non-identifying by the OTLP spec: it exists for lossless round-trip
/// translation and takes no part in series identity.
pub const COL_METADATA: &str = "metadata";

/// Spans table — span-attribute MAP column.
///
/// Holds OTLP `Span.attributes` only; scope-level attributes live in
/// [`COL_SCOPE_ATTRIBUTES`] instead of being folded in here.
pub const COL_SPAN_ATTRIBUTES: &str = "span_attributes";
/// `OpenTelemetry` severity text (e.g. `"ERROR"`, `"INFO"`).
pub const COL_SEVERITY_TEXT: &str = "severity_text";
/// Service name extracted from resource attributes.
pub const COL_SERVICE_NAME: &str = "service_name";
/// Operations — deployment environment of the resource that produced the operation.
pub const COL_ENVIRONMENT: &str = "environment";
/// Metrics — service instance column, promoted from the [`SERVICE_INSTANCE_ID_ATTRIBUTE_KEY`]
/// resource attribute.
pub const COL_SERVICE_INSTANCE_ID: &str = "service_instance_id";
/// W3C Trace Context trace identifier (`FIXED_LEN_BYTE_ARRAY(16)`).
pub const COL_TRACE_ID: &str = "trace_id";
/// W3C Trace Context span identifier (`FIXED_LEN_BYTE_ARRAY(8)`).
pub const COL_SPAN_ID: &str = "span_id";
/// Spans table — `parent_span_id` column (`FIXED_LEN_BYTE_ARRAY(8)`).
pub const COL_PARENT_SPAN_ID: &str = "parent_span_id";
/// Spans table — `duration_micros` column (BIGINT).
pub const COL_DURATION_MICROS: &str = "duration_micros";
/// Spans table — `end_timestamp` column (TIMESTAMP).
pub const COL_END_TIMESTAMP: &str = "end_timestamp";
/// Spans table — `name` column (STRING).
pub const COL_NAME: &str = "name";
/// Spans table — `kind` column (INT, OTLP `SpanKind` enum).
pub const COL_KIND: &str = "kind";
/// Spans table — `status_code` column (INT, OTLP `Status.code` enum).
pub const COL_STATUS_CODE: &str = "status_code";
/// Spans table — `status_message` column (STRING).
pub const COL_STATUS_MESSAGE: &str = "status_message";
/// Spans table — `events` column (ARRAY of struct).
pub const COL_EVENTS: &str = "events";
/// Spans table — `links` column (ARRAY of struct).
pub const COL_LINKS: &str = "links";
/// Nested `attributes` map inside the `events`, `links`, and `exemplars` structs.
///
/// Distinct from the top-level per-OTLP-level attribute columns
/// ([`COL_RESOURCE_ATTRIBUTES`] and friends): this one is a struct field, not a
/// table column.
pub const COL_ATTRIBUTES: &str = "attributes";
/// Spans — OTLP-reported count of attributes dropped before export (`INT`).
/// Present on the span itself and inside the `events` / `links` structs.
pub const COL_DROPPED_ATTRIBUTES_COUNT: &str = "dropped_attributes_count";
/// Spans — OTLP-reported count of events dropped before export (`INT`).
pub const COL_DROPPED_EVENTS_COUNT: &str = "dropped_events_count";
/// Spans — OTLP-reported count of links dropped before export (`INT`).
pub const COL_DROPPED_LINKS_COUNT: &str = "dropped_links_count";
/// Spans/metrics — OTLP `flags` bitmask (`INT`).
///
/// The bits differ per table: on spans (the span itself and the `links`
/// struct) they are `SpanFlags`, carrying the W3C trace flags plus the
/// remote-parent bit; on a metrics data point they are `DataPointFlags`,
/// which are unrelated to W3C trace flags.
pub const COL_FLAGS: &str = "flags";
/// Logs/events/spans — observed-by-collector timestamp (`TIMESTAMP`).
pub const COL_OBSERVED_TIMESTAMP: &str = "observed_timestamp";
/// Logs/events/spans/metrics — write-side timestamp captured by ingest (`TIMESTAMP`).
pub const COL_INGESTED_TIMESTAMP: &str = "ingested_timestamp";
/// Spans — W3C trace state (`STRING`).
pub const COL_TRACE_STATE: &str = "trace_state";
/// Metrics — histogram/summary start timestamp (`TIMESTAMP`).
pub const COL_START_TIMESTAMP: &str = "start_timestamp";
/// Metrics — histogram/summary count (`BIGINT`).
pub const COL_COUNT: &str = "count";
/// Metrics — exponential-histogram zero-bucket count (`BIGINT`).
pub const COL_ZERO_COUNT: &str = "zero_count";
/// Metrics — point value as `DOUBLE`.
pub const COL_VALUE_DOUBLE: &str = "value_double";
/// Metrics — point value as `BIGINT`; [`COL_VALUE_DOUBLE`] holds the other kind.
pub const COL_VALUE_INT: &str = "value_int";
/// Metrics — histogram/summary sum (`DOUBLE`).
pub const COL_SUM: &str = "sum";
/// Metrics — histogram min (`DOUBLE`).
pub const COL_MIN: &str = "min";
/// Metrics — histogram max (`DOUBLE`).
pub const COL_MAX: &str = "max";
/// Metrics — exponential-histogram zero threshold (`DOUBLE`).
pub const COL_ZERO_THRESHOLD: &str = "zero_threshold";
/// Metrics — metric name (`STRING`).
pub const COL_METRIC_NAME: &str = "metric_name";
/// Metrics — metric type (`STRING`).
///
/// One of [`METRIC_TYPE_GAUGE`], [`METRIC_TYPE_SUM`], [`METRIC_TYPE_HISTOGRAM`],
/// [`METRIC_TYPE_EXPONENTIAL_HISTOGRAM`] and [`METRIC_TYPE_SUMMARY`].
pub const COL_METRIC_TYPE: &str = "metric_type";
/// Metrics — metric description (`STRING`).
pub const COL_DESCRIPTION: &str = "description";
/// Metrics — metric unit (`STRING`).
pub const COL_UNIT: &str = "unit";
/// Metrics — aggregation temporality (`STRING`).
///
/// [`AGGREGATION_TEMPORALITY_DELTA`], [`AGGREGATION_TEMPORALITY_CUMULATIVE`], or NULL for a
/// metric type without one.
pub const COL_AGGREGATION_TEMPORALITY: &str = "aggregation_temporality";
/// Metrics — whether a sum is monotonic (`BOOLEAN`).
pub const COL_IS_MONOTONIC: &str = "is_monotonic";
/// Metrics — exponential-histogram scale (`INT`).
pub const COL_SCALE: &str = "scale";
/// Metrics — exponential-histogram positive bucket offset (`INT`).
pub const COL_POSITIVE_OFFSET: &str = "positive_offset";
/// Metrics — exponential-histogram negative bucket offset (`INT`).
pub const COL_NEGATIVE_OFFSET: &str = "negative_offset";
/// Metrics — histogram bucket counts (`List<BIGINT>`).
pub const COL_BUCKET_COUNTS: &str = "bucket_counts";
/// Metrics — histogram explicit bounds (`List<DOUBLE>`).
pub const COL_EXPLICIT_BOUNDS: &str = "explicit_bounds";
/// Metrics — exponential-histogram positive bucket counts (`List<BIGINT>`).
pub const COL_POSITIVE_BUCKET_COUNTS: &str = "positive_bucket_counts";
/// Metrics — exponential-histogram negative bucket counts (`List<BIGINT>`).
pub const COL_NEGATIVE_BUCKET_COUNTS: &str = "negative_bucket_counts";
/// Metrics — summary quantiles (`List<Struct>`), each element
/// `{QUANTILE_FIELD_QUANTILE, QUANTILE_FIELD_VALUE}`.
pub const COL_QUANTILE_VALUES: &str = "quantile_values";
/// Metrics — exemplars (`List<Struct>`).
pub const COL_EXEMPLARS: &str = "exemplars";
/// Metrics — the quantile member of a `quantile_values` element (`DOUBLE`).
pub const QUANTILE_FIELD_QUANTILE: &str = "quantile";
/// Metrics — the value member of a `quantile_values` element (`DOUBLE`).
pub const QUANTILE_FIELD_VALUE: &str = "value";
/// Metrics — the [`COL_METRIC_TYPE`] of an `OTel` gauge.
pub const METRIC_TYPE_GAUGE: &str = "gauge";
/// Metrics — the [`COL_METRIC_TYPE`] of an `OTel` sum.
pub const METRIC_TYPE_SUM: &str = "sum";
/// Metrics — the [`COL_METRIC_TYPE`] of an `OTel` explicit-bucket histogram.
pub const METRIC_TYPE_HISTOGRAM: &str = "histogram";
/// Metrics — the [`COL_METRIC_TYPE`] of an `OTel` exponential histogram.
pub const METRIC_TYPE_EXPONENTIAL_HISTOGRAM: &str = "exponential_histogram";
/// Metrics — the [`COL_METRIC_TYPE`] of an `OTel` summary.
pub const METRIC_TYPE_SUMMARY: &str = "summary";
/// Metrics — the [`COL_AGGREGATION_TEMPORALITY`] of a delta point.
pub const AGGREGATION_TEMPORALITY_DELTA: &str = "DELTA";
/// Metrics — the [`COL_AGGREGATION_TEMPORALITY`] of a cumulative point.
pub const AGGREGATION_TEMPORALITY_CUMULATIVE: &str = "CUMULATIVE";
/// Grafana-compatible alias for [`COL_SEVERITY_TEXT`].
pub const LEVEL_ALIAS: &str = "level";

// ── Operations table column name constants ───────────────────────────

/// Operations — conversation the operation belongs to (`STRING`); NULL when
/// the span carries none.
pub const COL_CONVERSATION_ID: &str = "conversation_id";
/// Operations — evaluation results (`List<Struct>`), one element per complete
/// result found on the span; NULL when it carries none. The element's `name`
/// field reuses [`COL_NAME`].
pub const COL_EVALUATIONS: &str = "evaluations";
/// Operations — `evaluations` element: numeric score (`DOUBLE`).
pub const COL_SCORE_VALUE: &str = "score_value";
/// Operations — `evaluations` element: categorical, human-readable score.
pub const COL_SCORE_LABEL: &str = "score_label";
/// Operations — `evaluations` element: the judge's free-form reason.
pub const COL_EXPLANATION: &str = "explanation";
/// Operations — provider response id: a top-level column, and the
/// `evaluations` element field naming the evaluated response.
pub const COL_RESPONSE_ID: &str = "response_id";
/// Operations — error class: a top-level column for the operation, and the
/// `evaluations` element field for an evaluation that itself failed.
pub const COL_ERROR_TYPE: &str = "error_type";
/// Operations — `evaluations` element: kind of judge (`HUMAN`, `LLM`, `CODE`,
/// or a custom value).
pub const COL_ANNOTATOR_KIND: &str = "annotator_kind";
/// Operations — `evaluations` element: producer-assigned id, stable across
/// results with the same name and target.
pub const COL_IDENTIFIER: &str = "identifier";
/// Operations — `evaluations` element: extra result or judge data, a JSON
/// object serialized as text. Unrelated to the metrics [`COL_METADATA`] map.
pub const COL_EVALUATION_METADATA: &str = "metadata";
/// Operations — `evaluations` element: what the result is about — `span`,
/// `trace`, or `session`.
pub const COL_TARGET_SCOPE: &str = "target_scope";
/// Operations — `evaluations` element: trace of the evaluated span (`span`
/// scope) or the evaluated trace (`trace` scope); NULL when unknown.
pub const COL_TARGET_TRACE_ID: &str = "target_trace_id";
/// Operations — `evaluations` element: the evaluated span (`span` scope only);
/// NULL for the wider scopes and when unknown.
pub const COL_TARGET_SPAN_ID: &str = "target_span_id";

// ── Prices table column name constants ───────────────────────────────

/// Prices — selling platform, matching `operations.provider_name`.
pub const COL_PROVIDER: &str = "provider";
/// Prices — platform's own model name, matching `operations.request_model`.
pub const COL_MODEL: &str = "model";
/// Prices — service tier (`standard`, `batch`, …).
pub const COL_SERVICE_TIER: &str = "service_tier";
/// Prices — reseller region; `global` for one worldwide price.
pub const COL_REGION: &str = "region";
/// Prices — inclusive lower bound of the context tier, in tokens.
pub const COL_MIN_INPUT_TOKENS: &str = "min_input_tokens";
/// Prices — instant this revision took effect.
pub const COL_VALID_FROM: &str = "valid_from";
/// Prices — cross-provider model identity, namespaced by author.
pub const COL_CANONICAL_ID: &str = "canonical_id";
/// Prices — exclusive upper bound of the context tier; NULL is unbounded.
pub const COL_MAX_INPUT_TOKENS: &str = "max_input_tokens";
/// Prices — whether [`COL_VALID_FROM`] is the vendor's date or the crawl's.
pub const COL_VALID_FROM_SOURCE: &str = "valid_from_source";
/// Prices — USD per 1M input tokens.
pub const COL_INPUT_USD_PER_1M: &str = "input_usd_per_1m";
/// Prices — USD per 1M output tokens.
pub const COL_OUTPUT_USD_PER_1M: &str = "output_usd_per_1m";
/// Prices — USD per 1M cache-read tokens.
pub const COL_CACHE_READ_USD_PER_1M: &str = "cache_read_usd_per_1m";
/// Prices — USD per 1M cache-write tokens.
pub const COL_CACHE_WRITE_USD_PER_1M: &str = "cache_write_usd_per_1m";
/// Prices — USD per 1M reasoning tokens.
pub const COL_REASONING_USD_PER_1M: &str = "reasoning_usd_per_1m";
/// Prices — flat per-request fee in USD.
pub const COL_REQUEST_USD: &str = "request_usd";
/// Prices — USD per input image.
pub const COL_IMAGE_INPUT_USD_PER_UNIT: &str = "image_input_usd_per_unit";
/// Prices — USD per output image.
pub const COL_IMAGE_OUTPUT_USD_PER_UNIT: &str = "image_output_usd_per_unit";
/// Prices — USD per second of input audio.
pub const COL_AUDIO_INPUT_USD_PER_SECOND: &str = "audio_input_usd_per_second";
/// Prices — USD per second of output audio.
pub const COL_AUDIO_OUTPUT_USD_PER_SECOND: &str = "audio_output_usd_per_second";
/// Prices — ISO currency code of every rate on the row.
pub const COL_CURRENCY: &str = "currency";
/// Prices — identifier of the upstream rate card the row came from.
pub const COL_SOURCE: &str = "source";
/// Prices — provenance URL of the upstream rate card.
pub const COL_SOURCE_URL: &str = "source_url";
/// Prices — inclusive start of the row's time-of-day window, in minutes of the
/// UTC week; NULL is the start of the week. See [`prices_schema`].
pub const COL_MIN_WEEK_MINUTE: &str = "min_week_minute";
/// Prices — exclusive end of the row's time-of-day window, in minutes of the
/// UTC week; NULL is the end of the week.
pub const COL_MAX_WEEK_MINUTE: &str = "max_week_minute";
/// Minutes in one week: the implicit end of a NULL [`COL_MAX_WEEK_MINUTE`].
pub const MINUTES_PER_WEEK: i32 = 7 * 24 * 60;

/// The `prices` key columns that identify one rate line across revisions.
///
/// [`COL_VALID_FROM`] completes the append key but is deliberately excluded:
/// consumers partition by this slice and order by `valid_from` within it, which
/// is exactly how [`prices_sort_order`] clusters the table and how the
/// `prices_effective` view derives `valid_to`.
pub const PRICES_KEY_COLUMNS: &[&str] = &[
    COL_PROVIDER,
    COL_MODEL,
    COL_SERVICE_TIER,
    COL_REGION,
    COL_MIN_INPUT_TOKENS,
    COL_MIN_WEEK_MINUTE,
];

/// Indexed attribute columns for log label extraction.
///
/// These columns are extracted as top-level fields from log query results.
/// Used by planner (for grouping) and handlers (for output).
pub const LOG_INDEXED_ATTRIBUTE_COLUMNS: &[&str] = &[COL_SERVICE_NAME, COL_TRACE_ID, COL_SPAN_ID, COL_SEVERITY_TEXT];

/// Indexed columns visible in label discovery and series identification.
///
/// Excludes high-cardinality columns (`trace_id`, `span_id`) that have
/// per-request uniqueness — including them would explode the number of
/// distinct series and make `/labels` output noisy. These columns are still
/// readable via `/label_values` when explicitly requested.
///
/// Used by `/labels`, `/label_values` discovery, and `/series` endpoints.
pub const LOG_SERIES_LABEL_COLUMNS: &[&str] = &[COL_SERVICE_NAME, COL_SEVERITY_TEXT];

// ── Span tag-discovery lists ─────────────────────────────────────────

/// Indexed top-level columns on the `spans` table whose distinct values can
/// be enumerated via the tag-values endpoint.
///
/// Combines low-cardinality columns (`service_name`, `name`) useful for
/// label-style discovery with high-cardinality identifiers (`trace_id`,
/// `span_id`, `parent_span_id`) that are useful as explicit filter values.
/// Numeric-only columns (`duration_micros`, `kind`, `status_code`) are
/// excluded — they are exposed separately as `TraceQL` intrinsics.
pub const SPAN_INDEXED_ATTRIBUTE_COLUMNS: &[&str] = &[
    COL_SERVICE_NAME,
    COL_NAME,
    COL_TRACE_ID,
    COL_SPAN_ID,
    COL_PARENT_SPAN_ID,
];

/// `TraceQL` intrinsic tag names exposed on `/api/v2/search/tags` with
/// `scope=intrinsic`.
///
/// These are not literal column names — they are the user-facing tag names
/// Grafana expects. Internal mapping to underlying columns happens in the
/// tempo metadata layer.
///
/// Both legacy bare names (`name`, `status`, `kind`, `duration`,
/// `traceDuration`, `rootName`, `rootServiceName`) and the modern
/// colon-prefixed forms (`span:name`, `trace:duration`, …) are surfaced
/// side-by-side, mirroring Tempo's own `/api/v2/search/tags` response
/// (see <https://grafana.com/docs/tempo/latest/api_docs/>). Older
/// Grafana versions and `TraceQL` queries use the bare names; newer
/// versions use the colon-prefixed forms.
///
/// `trace:id` / `span:id` (and the legacy `traceID` / `spanID`) are
/// **deliberately omitted** — Tempo itself does not surface them in tag
/// discovery because enumerating the distinct value set of a per-trace
/// or per-span identifier is both useless (every value is unique) and
/// expensive. They remain queryable in `TraceQL` via the parser; the
/// `tempo::metadata::target_column_for_tag` mapping still resolves them
/// for predicate pushdown.
pub const TRACEQL_INTRINSIC_TAGS: &[&str] = &[
    // Legacy bare names — kept for backward compat with older Grafana
    // versions that have not adopted the colon-prefixed spellings.
    "name",
    "status",
    "statusMessage",
    "kind",
    "duration",
    "traceDuration",
    "rootName",
    "rootServiceName",
    // Modern `span:*` colon-prefixed aliases per Tempo's intrinsic
    // naming convention.
    "span:duration",
    "span:kind",
    "span:name",
    "span:status",
    "span:statusMessage",
    // Modern `trace:*` colon-prefixed aliases.
    "trace:duration",
    "trace:rootName",
    "trace:rootService",
];

/// OTLP resource attribute naming the service, in the dotted form it arrives on the wire.
pub const SERVICE_NAME_ATTRIBUTE_KEY: &str = "service.name";
/// OTLP resource attribute naming the service instance, in the dotted form it arrives on the
/// wire.
pub const SERVICE_INSTANCE_ID_ATTRIBUTE_KEY: &str = "service.instance.id";

/// A resource attribute that ingest moves out of a table's resource map into a column of its own.
///
/// The key is absent from the stored map of such a table, so a reader resolves a resource path
/// naming it to [`Self::column`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PromotedResourceKey {
    /// The attribute key as sent on the wire, dotted.
    pub attribute_key: &'static str,
    /// The column that holds the attribute's value.
    pub column: &'static str,
}

/// Promoted resource keys of the logs table.
const LOGS_PROMOTED_RESOURCE_KEYS: &[PromotedResourceKey] = &[PromotedResourceKey {
    attribute_key: SERVICE_NAME_ATTRIBUTE_KEY,
    column: COL_SERVICE_NAME,
}];

/// Promoted resource keys of the metrics table.
const METRICS_PROMOTED_RESOURCE_KEYS: &[PromotedResourceKey] = &[
    PromotedResourceKey {
        attribute_key: SERVICE_NAME_ATTRIBUTE_KEY,
        column: COL_SERVICE_NAME,
    },
    PromotedResourceKey {
        attribute_key: SERVICE_INSTANCE_ID_ATTRIBUTE_KEY,
        column: COL_SERVICE_INSTANCE_ID,
    },
];

/// The resource attributes `table` promotes to columns.
///
/// This is the single list for both sides: ingest drops each listed key from the table's
/// resource map, so a reader resolves a resource path naming one of them to
/// [`PromotedResourceKey::column`].
///
/// Only logs and metrics promote keys. The list is empty for every other table: spans and events
/// keep every resource attribute in their resource map, and operations and prices have no
/// resource map.
#[must_use]
pub fn promoted_resource_keys(table: &str) -> &'static [PromotedResourceKey] {
    match table {
        crate::LOGS_TABLE => LOGS_PROMOTED_RESOURCE_KEYS,
        crate::METRICS_TABLE => METRICS_PROMOTED_RESOURCE_KEYS,
        _ => &[],
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_logs_schema() {
        let schema = logs_schema().expect("Failed to create logs schema");
        // highest_field_id includes nested field IDs from the three attribute maps
        assert_eq!(schema.highest_field_id(), 21);
        assert!(schema.field_by_name("tenant_id").is_some());
        assert!(schema.field_by_name("timestamp").is_some());
        assert!(schema.field_by_name("body").is_some());
        assert!(
            schema.field_by_name("cloud_account_id").is_none(),
            "cloud_account_id must be gone"
        );
    }

    #[test]
    fn logs_schema_splits_attributes_by_otlp_level() {
        let schema = logs_schema().expect("logs schema");

        assert!(
            schema.field_by_name("attributes").is_none(),
            "merged `attributes` map must be gone from logs"
        );

        for (name, parent, key, value) in [
            ("resource_attributes", 13, 14, 15),
            ("scope_attributes", 16, 17, 18),
            ("log_attributes", 19, 20, 21),
        ] {
            let field = schema.field_by_name(name).unwrap_or_else(|| panic!("{name} field"));
            assert_eq!(field.id, parent, "{name} parent id");
            let Type::Map(map) = &*field.field_type else {
                panic!("{name} must be Map");
            };
            assert_eq!(map.key_field.id, key, "{name} key id");
            assert_eq!(map.value_field.id, value, "{name} value id");
        }
    }

    #[test]
    fn retired_merged_attributes_ids_are_not_reused_on_logs_or_events() {
        // Iceberg identifies a column by field id, not by name, so reusing an
        // id changes what old data means rather than what it is called. Ids
        // 10-12 belonged to the pre-split merged `attributes` map on both
        // tables; a data file still carrying them — a WAL segment queued
        // across the upgrade, say — must not read back as one of the new
        // per-level maps. `spans` and `metrics` avoid this by appending, and
        // these two must not quietly diverge from that.
        for (table, schema) in [
            ("logs", logs_schema().expect("logs schema")),
            ("events", events_schema().expect("events schema")),
        ] {
            for field in schema.as_struct().fields() {
                assert!(
                    field.id > 12 || !matches!(&*field.field_type, Type::Map(_)),
                    "{table}: attribute map `{}` reuses retired id {}",
                    field.name,
                    field.id
                );
            }
        }
    }

    #[test]
    fn test_spans_schema() {
        let schema = spans_schema().expect("Failed to create spans schema");
        // Field IDs 1-21 + events(22-29) + links(30-39) + span_attributes(40-42)
        // + scope_attributes(43-45).
        assert_eq!(schema.highest_field_id(), 45);
        assert!(schema.field_by_name("trace_id").is_some());
        assert!(schema.field_by_name("span_id").is_some());
        assert!(schema.field_by_name("events").is_some());
        assert!(schema.field_by_name("links").is_some());
        assert!(
            schema.field_by_name("cloud_account_id").is_none(),
            "cloud_account_id must be gone"
        );
        // Attributes split (spec 2026-04-19-spans-attributes-split-design.md):
        assert!(
            schema.field_by_name("attributes").is_none(),
            "legacy single `attributes` field must be gone"
        );
        assert!(schema.field_by_name("resource_attributes").is_some());
        assert!(schema.field_by_name("span_attributes").is_some());
    }

    #[test]
    fn test_operations_schema() {
        let schema = operations_schema().expect("Failed to create operations schema");
        // 58 scalar fields (1..=58), 3 List<String> columns (59..=64), the
        // `evaluations` List<Struct> (65..=78), and `environment` appended last
        // (79). highest_field_id includes nested ids.
        assert_eq!(schema.highest_field_id(), 79);
        assert_eq!(schema.schema_id(), 5);
        assert!(schema.field_by_name("tenant_id").is_some());
        assert!(schema.field_by_name("trace_id").is_some());
        assert!(schema.field_by_name("span_id").is_some());
        assert!(schema.field_by_name("operation_name").is_some());
        assert!(schema.field_by_name("stop_sequences").is_some());
        assert!(schema.field_by_name("finish_reasons").is_some());
        assert!(schema.field_by_name("encoding_formats").is_some());
        assert!(schema.field_by_name("evaluations").is_some());
        assert!(
            schema.field_by_name("cloud_account_id").is_none(),
            "cloud_account_id must be gone"
        );
        // operations stores typed columns only (D5) — no passthrough attribute map.
        assert!(
            schema.field_by_name("attributes").is_none(),
            "operations has no merged `attributes` map"
        );
        assert!(
            schema.field_by_name("span_attributes").is_none(),
            "operations has no `span_attributes` map"
        );
    }

    #[test]
    fn test_operations_schema_nested_ids_sequential() {
        use iceberg::spec::Type;

        let schema = operations_schema().expect("Failed to create operations schema");

        // The three List<String> columns are declared last so their parent and
        // element IDs are contiguous (the PR #146 element-id lesson):
        //   stop_sequences   parent=59 element=60
        //   finish_reasons   parent=61 element=62
        //   encoding_formats parent=63 element=64
        let stop_sequences = schema.field_by_name("stop_sequences").expect("stop_sequences field");
        assert_eq!(stop_sequences.id, 59);
        let Type::List(stop_list) = &*stop_sequences.field_type else {
            panic!("stop_sequences must be List");
        };
        assert_eq!(stop_list.element_field.id, 60);
        assert_eq!(
            *stop_list.element_field.field_type,
            Type::Primitive(iceberg::spec::PrimitiveType::String)
        );

        let finish_reasons = schema.field_by_name("finish_reasons").expect("finish_reasons field");
        assert_eq!(finish_reasons.id, 61);
        let Type::List(finish_list) = &*finish_reasons.field_type else {
            panic!("finish_reasons must be List");
        };
        assert_eq!(finish_list.element_field.id, 62);
        assert_eq!(
            *finish_list.element_field.field_type,
            Type::Primitive(iceberg::spec::PrimitiveType::String)
        );

        let encoding_formats = schema.field_by_name("encoding_formats").expect("encoding_formats field");
        assert_eq!(encoding_formats.id, 63);
        let Type::List(encoding_list) = &*encoding_formats.field_type else {
            panic!("encoding_formats must be List");
        };
        assert_eq!(encoding_list.element_field.id, 64);
        assert_eq!(
            *encoding_list.element_field.field_type,
            Type::Primitive(iceberg::spec::PrimitiveType::String)
        );

        // The three list element IDs are strictly contiguous after the scalar
        // block (58): 60, 62, 64 — no gaps that would collide with a future
        // column or break catalog round-trips.
        let mut list_element_ids = vec![
            stop_list.element_field.id,
            finish_list.element_field.id,
            encoding_list.element_field.id,
        ];
        list_element_ids.sort_unstable();
        assert_eq!(list_element_ids, vec![60, 62, 64]);

        // Fixed-width identity columns keep the canonical byte widths.
        let trace_id = schema.field_by_name("trace_id").expect("trace_id field");
        assert_eq!(
            *trace_id.field_type,
            Type::Primitive(iceberg::spec::PrimitiveType::Fixed(16))
        );
        let span_id = schema.field_by_name("span_id").expect("span_id field");
        assert_eq!(
            *span_id.field_type,
            Type::Primitive(iceberg::spec::PrimitiveType::Fixed(8))
        );
    }

    #[test]
    fn test_operations_evaluations_is_an_optional_list_of_structs_with_ids_65_to_78() {
        use iceberg::spec::{PrimitiveType, Type};

        let schema = operations_schema().expect("Failed to create operations schema");
        let evaluations = schema.field_by_name(COL_EVALUATIONS).expect("evaluations field");
        assert_eq!(evaluations.id, 65);
        assert!(!evaluations.required, "a span without evaluations stores a NULL list");
        let Type::List(list) = &*evaluations.field_type else {
            panic!("evaluations must be List");
        };
        assert_eq!(list.element_field.id, 66);
        assert!(list.element_field.required, "list elements are never NULL");
        let Type::Struct(element) = &*list.element_field.field_type else {
            panic!("evaluations element must be Struct");
        };
        // One evaluation result: the metric and its outcome, where it came
        // from, and what it is about. Only the name and the target scope are
        // on every stored result.
        let fields: Vec<(i32, &str, &Type, bool)> = element
            .fields()
            .iter()
            .map(|field| (field.id, field.name.as_str(), &*field.field_type, field.required))
            .collect();
        assert_eq!(
            fields,
            vec![
                (67, "name", &Type::Primitive(PrimitiveType::String), true),
                (68, "score_value", &Type::Primitive(PrimitiveType::Double), false),
                (69, "score_label", &Type::Primitive(PrimitiveType::String), false),
                (70, "explanation", &Type::Primitive(PrimitiveType::String), false),
                (71, "response_id", &Type::Primitive(PrimitiveType::String), false),
                (72, "error_type", &Type::Primitive(PrimitiveType::String), false),
                (73, "annotator_kind", &Type::Primitive(PrimitiveType::String), false),
                (74, "identifier", &Type::Primitive(PrimitiveType::String), false),
                (75, "metadata", &Type::Primitive(PrimitiveType::String), false),
                (76, "target_scope", &Type::Primitive(PrimitiveType::String), true),
                (77, "target_trace_id", &Type::Primitive(PrimitiveType::Fixed(16)), false),
                (78, "target_span_id", &Type::Primitive(PrimitiveType::Fixed(8)), false),
            ]
        );
    }

    #[test]
    fn test_operations_environment_is_the_last_column_an_optional_string_with_id_79() {
        use iceberg::spec::{PrimitiveType, Type};

        let schema = operations_schema().expect("Failed to create operations schema");
        let last_column = schema.as_struct().fields().last().expect("operations has columns");

        assert_eq!(last_column.name, "environment");
        assert_eq!(last_column.id, 79);
        assert!(!last_column.required, "a resource without the attribute stores NULL");
        assert_eq!(*last_column.field_type, Type::Primitive(PrimitiveType::String));
    }

    #[test]
    fn test_operations_partition_and_sort_build() {
        let schema = operations_schema().expect("Failed to create operations schema");

        // Partition spec mirrors spans: `tenant_id` identity + `timestamp` day.
        let partition = operations_partition_spec(&schema).expect("Failed to build operations partition spec");
        assert_eq!(partition.spec_id(), 5);
        assert_eq!(partition.fields().len(), 2);

        // Sort order is `trace_id` ASC -> `timestamp` DESC, with NO `service_name` leg (D10).
        let sort = operations_sort_order(&schema).expect("Failed to build operations sort order");
        assert_eq!(sort.order_id, 5);
        assert_eq!(sort.fields.len(), 2);

        let trace_id_id = schema.field_by_name("trace_id").expect("trace_id field").id;
        let timestamp_id = schema.field_by_name("timestamp").expect("timestamp field").id;
        let service_name_id = schema.field_by_name("service_name").expect("service_name field").id;

        assert_eq!(sort.fields[0].source_id, trace_id_id);
        assert_eq!(sort.fields[0].direction, SortDirection::Ascending);
        assert_eq!(sort.fields[1].source_id, timestamp_id);
        assert_eq!(sort.fields[1].direction, SortDirection::Descending);
        assert!(
            !sort.fields.iter().any(|f| f.source_id == service_name_id),
            "operations sort order must omit service_name (D10)"
        );
    }

    #[test]
    fn test_spans_schema_nested_ids_sequential() {
        use iceberg::spec::Type;

        let schema = spans_schema().expect("Failed to create spans schema");

        // resource_attributes Map: parent=15, key=16, value=17
        let resource_attrs = schema.field_by_name("resource_attributes").expect("resource_attributes field");
        assert_eq!(resource_attrs.id, 15);
        let Type::Map(map) = &*resource_attrs.field_type else {
            panic!("resource_attributes must be Map");
        };
        assert_eq!(map.key_field.id, 16);
        assert_eq!(map.value_field.id, 17);

        // events List<Struct>: list=22, elem struct=23,
        // struct fields timestamp=24, name=25, attributes=26 (map key=27, value=28), dropped_attributes_count=29
        let events = schema.field_by_name("events").expect("events field");
        assert_eq!(events.id, 22);
        let Type::List(list) = &*events.field_type else {
            panic!("events must be List");
        };
        assert_eq!(list.element_field.id, 23);
        let Type::Struct(s) = &*list.element_field.field_type else {
            panic!("events element must be Struct");
        };
        let ids: Vec<i32> = s.fields().iter().map(|f| f.id).collect();
        assert_eq!(ids, vec![24, 25, 26, 29]);
        let inner_attrs = s.fields().iter().find(|f| f.name == "attributes").expect("event attrs");
        let Type::Map(m) = &*inner_attrs.field_type else {
            panic!("event attributes must be Map");
        };
        assert_eq!(m.key_field.id, 27);
        assert_eq!(m.value_field.id, 28);

        // links List<Struct>: list=30, elem struct=31,
        // struct fields trace_id=32, span_id=33, trace_state=34,
        // attributes=35 (map key=36, value=37), dropped_attributes_count=38, flags=39
        let links = schema.field_by_name("links").expect("links field");
        assert_eq!(links.id, 30);
        let Type::List(link_list) = &*links.field_type else {
            panic!("links must be List");
        };
        assert_eq!(link_list.element_field.id, 31);
        let Type::Struct(link_struct) = &*link_list.element_field.field_type else {
            panic!("links element must be Struct");
        };
        let link_field_ids: Vec<i32> = link_struct.fields().iter().map(|f| f.id).collect();
        assert_eq!(link_field_ids, vec![32, 33, 34, 35, 38, 39]);
        let link_attrs = link_struct
            .fields()
            .iter()
            .find(|f| f.name == "attributes")
            .expect("link attrs");
        let Type::Map(link_attr_map) = &*link_attrs.field_type else {
            panic!("link attributes must be Map");
        };
        assert_eq!(link_attr_map.key_field.id, 36);
        assert_eq!(link_attr_map.value_field.id, 37);

        // span_attributes Map: parent=40, key=41, value=42.
        let span_attrs = schema.field_by_name("span_attributes").expect("span_attributes field");
        assert_eq!(span_attrs.id, 40);
        let Type::Map(sm) = &*span_attrs.field_type else {
            panic!("span_attributes must be Map");
        };
        assert_eq!(sm.key_field.id, 41);
        assert_eq!(sm.value_field.id, 42);
    }

    #[test]
    fn spans_schema_has_a_dedicated_scope_attributes_map() {
        let schema = spans_schema().expect("spans schema");
        let field = schema.field_by_name("scope_attributes").expect("scope_attributes field");
        assert_eq!(field.id, 43);
        let Type::Map(map) = &*field.field_type else {
            panic!("scope_attributes must be Map");
        };
        assert_eq!(map.key_field.id, 44);
        assert_eq!(map.value_field.id, 45);

        // The pre-existing maps keep their ids so the rest of the schema is stable.
        assert_eq!(schema.field_by_name("resource_attributes").expect("resource").id, 15);
        assert_eq!(schema.field_by_name("span_attributes").expect("span").id, 40);
    }

    #[test]
    fn test_events_schema() {
        let schema = events_schema().expect("Failed to create events schema");
        // highest_field_id includes nested field IDs from the three attribute maps
        assert_eq!(schema.highest_field_id(), 21);
        assert!(schema.field_by_name("event_domain").is_some());
        assert!(schema.field_by_name("event_name").is_some());
        assert!(
            schema.field_by_name("cloud_account_id").is_none(),
            "cloud_account_id must be gone"
        );
    }

    #[test]
    fn events_schema_splits_attributes_by_otlp_level() {
        let schema = events_schema().expect("events schema");

        assert!(
            schema.field_by_name("attributes").is_none(),
            "merged `attributes` map must be gone from events"
        );

        for (name, parent, key, value) in [
            ("resource_attributes", 13, 14, 15),
            ("scope_attributes", 16, 17, 18),
            ("log_attributes", 19, 20, 21),
        ] {
            let field = schema.field_by_name(name).unwrap_or_else(|| panic!("{name} field"));
            assert_eq!(field.id, parent, "{name} parent id");
            let Type::Map(map) = &*field.field_type else {
                panic!("{name} must be Map");
            };
            assert_eq!(map.key_field.id, key, "{name} key id");
            assert_eq!(map.value_field.id, value, "{name} value id");
        }
    }

    #[test]
    fn test_metrics_schema() {
        let schema = metrics_schema().expect("Failed to create metrics schema");
        // highest_field_id includes nested field IDs from Maps, Lists, and Structs.
        // Top-level fields occupy 1..=31; nested IDs run 32..=49; the appended
        // `metadata` map adds field 50 (key 51, value 52); the appended
        // `resource_attributes`/`scope_attributes` maps add fields 53 (54, 55)
        // and 56 (57, 58).
        assert_eq!(schema.highest_field_id(), 58);
        assert!(schema.field_by_name("metric_name").is_some());
        assert!(schema.field_by_name("metric_type").is_some());
        assert!(schema.field_by_name("value_double").is_some());
        assert!(schema.field_by_name("bucket_counts").is_some());
        assert!(schema.field_by_name("exemplars").is_some());
        assert!(schema.field_by_name("metadata").is_some());
        assert!(
            schema.field_by_name("cloud_account_id").is_none(),
            "cloud_account_id must be gone"
        );
    }

    #[test]
    fn metrics_schema_splits_attributes_by_otlp_level() {
        let schema = metrics_schema().expect("metrics schema");

        assert!(
            schema.field_by_name("attributes").is_none(),
            "renamed to data_point_attributes"
        );

        // Renamed in place: ids are unchanged.
        let dp = schema.field_by_name("data_point_attributes").expect("data_point_attributes");
        assert_eq!(dp.id, 13);
        let Type::Map(dp_map) = &*dp.field_type else {
            panic!("data_point_attributes must be Map");
        };
        assert_eq!(dp_map.key_field.id, 32);
        assert_eq!(dp_map.value_field.id, 33);

        // Appended after the previous maximum id (52).
        for (name, parent, key, value) in [("resource_attributes", 53, 54, 55), ("scope_attributes", 56, 57, 58)] {
            let field = schema.field_by_name(name).unwrap_or_else(|| panic!("{name} field"));
            assert_eq!(field.id, parent, "{name} parent id");
            let Type::Map(map) = &*field.field_type else {
                panic!("{name} must be Map");
            };
            assert_eq!(map.key_field.id, key);
            assert_eq!(map.value_field.id, value);
        }

        // Metric.metadata is a different level and keeps its own column.
        assert_eq!(schema.field_by_name("metadata").expect("metadata").id, 50);
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn test_metrics_schema_nested_ids_sequential() {
        use iceberg::spec::Type;

        let schema = metrics_schema().expect("Failed to create metrics schema");

        // data_point_attributes Map (renamed in place from `attributes`):
        // parent=13, key=32, value=33.
        let attributes = schema
            .field_by_name("data_point_attributes")
            .expect("data_point_attributes field");
        assert_eq!(attributes.id, 13);
        let Type::Map(attr_map) = &*attributes.field_type else {
            panic!("data_point_attributes must be Map");
        };
        assert_eq!(attr_map.key_field.id, 32);
        assert_eq!(attr_map.value_field.id, 33);

        // bucket_counts List<Long>: parent=20, element=44.
        let bucket_counts = schema.field_by_name("bucket_counts").expect("bucket_counts");
        assert_eq!(bucket_counts.id, 20);
        let Type::List(bc) = &*bucket_counts.field_type else {
            panic!("bucket_counts must be List");
        };
        assert_eq!(bc.element_field.id, 44);

        // explicit_bounds List<Double>: parent=21, element=45.
        let explicit_bounds = schema.field_by_name("explicit_bounds").expect("explicit_bounds");
        assert_eq!(explicit_bounds.id, 21);
        let Type::List(eb) = &*explicit_bounds.field_type else {
            panic!("explicit_bounds must be List");
        };
        assert_eq!(eb.element_field.id, 45);

        // positive_bucket_counts List<Long>: parent=26, element=46.
        let pos = schema.field_by_name("positive_bucket_counts").expect("positive_bucket_counts");
        assert_eq!(pos.id, 26);
        let Type::List(p) = &*pos.field_type else {
            panic!("positive_bucket_counts must be List");
        };
        assert_eq!(p.element_field.id, 46);

        // negative_bucket_counts List<Long>: parent=28, element=47.
        let neg = schema.field_by_name("negative_bucket_counts").expect("negative_bucket_counts");
        assert_eq!(neg.id, 28);
        let Type::List(n) = &*neg.field_type else {
            panic!("negative_bucket_counts must be List");
        };
        assert_eq!(n.element_field.id, 47);

        // quantile_values List<Struct{quantile=36,value=37}>: parent=29, element=48.
        let qv = schema.field_by_name("quantile_values").expect("quantile_values");
        assert_eq!(qv.id, 29);
        let Type::List(qv_list) = &*qv.field_type else {
            panic!("quantile_values must be List");
        };
        assert_eq!(qv_list.element_field.id, 48);
        let Type::Struct(qv_struct) = &*qv_list.element_field.field_type else {
            panic!("quantile_values element must be Struct");
        };
        let qv_ids: Vec<i32> = qv_struct.fields().iter().map(|f| f.id).collect();
        assert_eq!(qv_ids, vec![36, 37]);

        // exemplars List<Struct>: parent=31, element=49.
        // Struct fields: timestamp=38, value_double=39, value_int=40, span_id=41,
        // trace_id=42, attributes=43 (map key=34, value=35).
        let exemplars = schema.field_by_name("exemplars").expect("exemplars");
        assert_eq!(exemplars.id, 31);
        let Type::List(ex_list) = &*exemplars.field_type else {
            panic!("exemplars must be List");
        };
        assert_eq!(ex_list.element_field.id, 49);
        let Type::Struct(ex_struct) = &*ex_list.element_field.field_type else {
            panic!("exemplars element must be Struct");
        };
        let ex_ids: Vec<i32> = ex_struct.fields().iter().map(|f| f.id).collect();
        assert_eq!(ex_ids, vec![38, 39, 40, 41, 42, 43]);
        let ex_attrs = ex_struct
            .fields()
            .iter()
            .find(|f| f.name == "attributes")
            .expect("exemplar attributes");
        let Type::Map(ex_attr_map) = &*ex_attrs.field_type else {
            panic!("exemplar attributes must be Map");
        };
        assert_eq!(ex_attr_map.key_field.id, 34);
        assert_eq!(ex_attr_map.value_field.id, 35);

        // metadata Map<String,String>: parent=50, key=51, value=52.
        let metadata = schema.field_by_name("metadata").expect("metadata field");
        assert_eq!(metadata.id, 50);
        let Type::Map(meta_map) = &*metadata.field_type else {
            panic!("metadata must be Map");
        };
        assert_eq!(meta_map.key_field.id, 51);
        assert_eq!(meta_map.value_field.id, 52);
    }

    #[test]
    fn prices_schema_has_expected_key_and_rate_fields() {
        let schema = prices_schema().expect("prices schema builds");

        // Key columns — all required.
        for name in [
            "provider",
            "model",
            "service_tier",
            "region",
            "min_input_tokens",
            "valid_from",
            "valid_from_source",
            "currency",
            "source",
        ] {
            let field = schema
                .field_by_name(name)
                .unwrap_or_else(|| panic!("field '{name}' missing from prices schema"));
            assert!(field.required, "field '{name}' must be required");
        }

        // Cross-provider identity is nullable by design: a missing canonical_id
        // degrades grouping, never pricing.
        assert!(!schema.field_by_name("canonical_id").expect("canonical_id").required);

        // Rate columns are all optional — not every model prices every dimension.
        for name in [
            "input_usd_per_1m",
            "output_usd_per_1m",
            "cache_read_usd_per_1m",
            "cache_write_usd_per_1m",
            "reasoning_usd_per_1m",
            "request_usd",
            "image_input_usd_per_unit",
            "image_output_usd_per_unit",
            "audio_input_usd_per_second",
            "audio_output_usd_per_second",
            "max_input_tokens",
            "source_url",
        ] {
            let field = schema
                .field_by_name(name)
                .unwrap_or_else(|| panic!("field '{name}' missing from prices schema"));
            assert!(!field.required, "field '{name}' must be optional");
        }
    }

    #[test]
    fn prices_week_minute_columns_are_optional_ints_trailing_the_schema() {
        // Both columns are added to an already-populated `prices` in place, so
        // they must be optional (old rows have no value), and they must trail
        // every pre-existing field: writers build Arrow batches positionally
        // from this schema while the Parquet writer binds them to the table's
        // evolved schema, where added columns land last.
        let schema = prices_schema().expect("prices schema builds");
        let names: Vec<&str> = schema.as_struct().fields().iter().map(|f| f.name.as_str()).collect();
        assert_eq!(
            names[names.len() - 3..],
            ["source_url", "min_week_minute", "max_week_minute"]
        );
        for name in ["min_week_minute", "max_week_minute"] {
            let field = schema.field_by_name(name).unwrap_or_else(|| panic!("field '{name}' missing"));
            assert!(!field.required, "field '{name}' must be optional");
            assert_eq!(*field.field_type, Type::Primitive(PrimitiveType::Int), "{name} type");
        }
        assert_eq!(MINUTES_PER_WEEK, 10_080, "minutes in a 7-day week");
    }

    #[test]
    fn prices_rate_columns_are_fixed_point_decimal_not_double() {
        // Money must be exact. A regression back to `Double` would silently
        // reintroduce float rounding into stored rates and cost sums.
        let schema = prices_schema().expect("prices schema builds");
        for name in [
            "input_usd_per_1m",
            "output_usd_per_1m",
            "cache_read_usd_per_1m",
            "cache_write_usd_per_1m",
            "reasoning_usd_per_1m",
            "request_usd",
            "image_input_usd_per_unit",
            "image_output_usd_per_unit",
            "audio_input_usd_per_second",
            "audio_output_usd_per_second",
        ] {
            let field = schema.field_by_name(name).unwrap_or_else(|| panic!("field '{name}' missing"));
            match &*field.field_type {
                Type::Primitive(PrimitiveType::Decimal { precision, scale }) => {
                    assert_eq!(*precision, PRICE_DECIMAL_PRECISION, "{name} precision");
                    assert_eq!(*scale, PRICE_DECIMAL_SCALE, "{name} scale");
                }
                other => panic!("rate column '{name}' must be Decimal, got {other:?}"),
            }
        }
    }

    #[test]
    fn prices_schema_has_no_tenant_id() {
        // `prices` is global reference data. A tenant_id column here would imply
        // per-tenant rates and would make the GLOBAL_TABLES allowlist wrong.
        let schema = prices_schema().expect("prices schema builds");
        assert!(schema.field_by_name("tenant_id").is_none());
    }

    #[test]
    fn prices_partition_spec_is_unpartitioned() {
        // A few thousand rows: partitioning adds file count for no pruning benefit.
        let schema = prices_schema().expect("prices schema builds");
        let spec = prices_partition_spec(&schema).expect("partition spec builds");
        assert!(spec.fields().is_empty(), "prices must be unpartitioned");
    }

    #[test]
    fn prices_sort_order_matches_the_append_key() {
        let schema = prices_schema().expect("prices schema builds");
        let order = prices_sort_order(&schema).expect("sort order builds");
        let ids: Vec<i32> = order.fields.iter().map(|f| f.source_id).collect();
        let expected: Vec<i32> = [
            "provider",
            "model",
            "service_tier",
            "region",
            "min_input_tokens",
            "min_week_minute",
            "valid_from",
        ]
        .iter()
        .map(|n| schema.field_by_name(n).expect("field present").id)
        .collect();
        assert_eq!(ids, expected);
    }

    /// Durable guard for the OTel-native attributes migration: every
    /// per-table test above already checks this incidentally, but a future
    /// edit to any one of them could drop the assertion without anyone
    /// noticing. This test exists solely to keep failing if a merged
    /// `attributes` column ever comes back on any of the four OTLP tables.
    #[test]
    fn no_table_has_a_merged_attributes_column() {
        for (table, schema) in [
            ("logs", logs_schema().expect("logs")),
            ("spans", spans_schema().expect("spans")),
            ("events", events_schema().expect("events")),
            ("metrics", metrics_schema().expect("metrics")),
        ] {
            assert!(
                schema.field_by_name("attributes").is_none(),
                "{table} must not carry a merged `attributes` column"
            );
        }
    }

    /// The expected pairs are literals: the map is the single list ingest drops from the resource
    /// map and a reader resolves a resource path with, so a renamed key or column must fail here
    /// rather than move both sides at once.
    #[test]
    fn promoted_resource_keys_name_the_service_identity_columns_of_logs_and_metrics_only() {
        let pairs = |table: &str| {
            promoted_resource_keys(table)
                .iter()
                .map(|promoted_key| (promoted_key.attribute_key, promoted_key.column))
                .collect::<Vec<_>>()
        };

        assert_eq!(pairs(crate::LOGS_TABLE), vec![("service.name", "service_name")]);
        assert_eq!(
            pairs(crate::METRICS_TABLE),
            vec![
                ("service.name", "service_name"),
                ("service.instance.id", "service_instance_id")
            ]
        );
        for table in [
            crate::SPANS_TABLE,
            crate::OPERATIONS_TABLE,
            crate::EVENTS_TABLE,
            crate::PRICES_TABLE,
        ] {
            assert!(pairs(table).is_empty(), "{table} promotes no resource key");
        }
    }

    /// Field discovery prunes MAP keys to a tenant from partition data alone, and `_cat/indices`
    /// counts a tenant's rows and bytes from the data files planned for its partition. Both are
    /// exact only while every table carrying `tenant_id` identity-partitions it.
    #[test]
    fn every_table_carrying_tenant_id_identity_partitions_it() {
        type SpecBuilder = fn(&Schema) -> Result<PartitionSpec>;
        let tables: [(&str, Result<Schema>, SpecBuilder); 6] = [
            ("logs", logs_schema(), logs_partition_spec),
            ("spans", spans_schema(), spans_partition_spec),
            ("events", events_schema(), events_partition_spec),
            ("metrics", metrics_schema(), metrics_partition_spec),
            ("operations", operations_schema(), operations_partition_spec),
            ("prices", prices_schema(), prices_partition_spec),
        ];
        let mut tenant_scoped_tables = Vec::new();
        for (table, table_schema, build_spec) in tables {
            let table_schema = table_schema.expect("schema");
            let Some(tenant_field) = table_schema.field_by_name("tenant_id") else {
                continue;
            };
            let spec = build_spec(&table_schema).expect("partition spec");
            assert!(
                spec.fields()
                    .iter()
                    .any(|field| field.source_id == tenant_field.id && field.transform == Transform::Identity),
                "{table} carries tenant_id without an identity partition on it"
            );
            tenant_scoped_tables.push(table);
        }
        assert_eq!(
            tenant_scoped_tables,
            ["logs", "spans", "events", "metrics", "operations"]
        );
    }

    /// Every metrics column constant names a column of the metrics schema, spelled as written
    /// here; the quantile members name the members of the `quantile_values` element struct, and
    /// the exemplar struct names its members with the point-column constants they mirror.
    #[test]
    fn every_metrics_column_constant_names_a_column_of_the_metrics_schema() {
        let schema = metrics_schema().expect("metrics schema");
        let constants = [
            (COL_METRIC_NAME, "metric_name"),
            (COL_METRIC_TYPE, "metric_type"),
            (COL_DESCRIPTION, "description"),
            (COL_UNIT, "unit"),
            (COL_AGGREGATION_TEMPORALITY, "aggregation_temporality"),
            (COL_IS_MONOTONIC, "is_monotonic"),
            (COL_SCALE, "scale"),
            (COL_POSITIVE_OFFSET, "positive_offset"),
            (COL_NEGATIVE_OFFSET, "negative_offset"),
            (COL_BUCKET_COUNTS, "bucket_counts"),
            (COL_EXPLICIT_BOUNDS, "explicit_bounds"),
            (COL_POSITIVE_BUCKET_COUNTS, "positive_bucket_counts"),
            (COL_NEGATIVE_BUCKET_COUNTS, "negative_bucket_counts"),
            (COL_QUANTILE_VALUES, "quantile_values"),
            (COL_EXEMPLARS, "exemplars"),
        ];
        for (constant, spelled_name) in constants {
            assert_eq!(constant, spelled_name);
            assert!(schema.field_by_name(constant).is_some(), "metrics lacks `{constant}`");
        }

        let quantiles = schema.field_by_name(COL_QUANTILE_VALUES).expect("quantile_values");
        let Type::List(list) = quantiles.field_type.as_ref() else {
            panic!("quantile_values is a list");
        };
        let Type::Struct(element) = list.element_field.field_type.as_ref() else {
            panic!("quantile_values holds structs");
        };
        let members: Vec<&str> = element.fields().iter().map(|field| field.name.as_str()).collect();
        assert_eq!(members, [QUANTILE_FIELD_QUANTILE, QUANTILE_FIELD_VALUE]);
        assert_eq!((QUANTILE_FIELD_QUANTILE, QUANTILE_FIELD_VALUE), ("quantile", "value"));

        let exemplars = schema.field_by_name(COL_EXEMPLARS).expect("exemplars");
        let Type::List(list) = exemplars.field_type.as_ref() else {
            panic!("exemplars is a list");
        };
        let Type::Struct(element) = list.element_field.field_type.as_ref() else {
            panic!("exemplars holds structs");
        };
        let members: Vec<&str> = element.fields().iter().map(|field| field.name.as_str()).collect();
        assert_eq!(
            members,
            [
                COL_TIMESTAMP,
                COL_VALUE_DOUBLE,
                COL_VALUE_INT,
                COL_SPAN_ID,
                COL_TRACE_ID,
                COL_ATTRIBUTES
            ]
        );
        assert_eq!(
            members,
            [
                "timestamp",
                "value_double",
                "value_int",
                "span_id",
                "trace_id",
                "attributes"
            ]
        );
    }
}
