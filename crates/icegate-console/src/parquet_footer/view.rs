//! The footer as plain values, and the markup that shows them.

use std::borrow::Cow;

use chrono::{DateTime, Utc};
use maud::{Markup, html};
use parquet::{
    basic::{Compression, ConvertedType, LogicalType, TimeUnit},
    data_type::{AsBytes, Int96},
    file::{
        metadata::{ColumnChunkMetaData, ParquetMetaData, RowGroupMetaData},
        statistics::{Statistics, ValueStatistics},
    },
    schema::types::ColumnDescriptor,
};

use crate::web::format::{
    ABSENT_VALUE, OptionalValue, SubsecondPrecision, format_count, format_date, format_decimal, format_hex,
    format_signed_bytes, format_signed_count, format_stored_timestamp, render_long_value, render_raw_badge,
};
use crate::web::panel::{FIELD_LIST_CLASS, SECTION_HEADING_CLASS, render_empty};

/// Seconds in a day: a Parquet `DATE` counts days since the epoch.
const SECONDS_PER_DAY: i64 = 86_400;

/// Bytes the widest decimal the console decodes takes: an `i128`.
const MAX_DECIMAL_BYTES: usize = 16;

/// What a minimum the file does not record as exact still guarantees.
const INEXACT_MIN_LABEL: &str = "lower bound";

/// What a maximum the file does not record as exact still guarantees.
const INEXACT_MAX_LABEL: &str = "upper bound";

/// One leaf column of the file schema.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaColumnView {
    /// Dotted column path.
    pub path: String,
    /// Parquet physical type name.
    pub physical_type: String,
    /// Logical type, when the file annotates one.
    pub logical_type: Option<String>,
    /// Iceberg field id, when the file carries one.
    pub field_id: Option<i32>,
}

/// One column chunk of one row group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnChunkView {
    /// Dotted column path.
    pub path: String,
    /// Parquet physical type name.
    pub physical_type: String,
    /// Encodings used by the chunk's pages.
    pub encodings: Vec<String>,
    /// Codec name without a level: the level is not stored in the file, so a rendered one
    /// would be a default and not the file's.
    pub compression: &'static str,
    /// Bytes on disk after compression.
    pub compressed_size: i64,
    /// Bytes before compression.
    pub uncompressed_size: i64,
    /// The minimum, when the chunk's statistics record one.
    pub min: Option<StatisticBound>,
    /// The maximum, when the chunk's statistics record one.
    pub max: Option<StatisticBound>,
    /// Null count, when recorded.
    pub null_count: Option<u64>,
    /// Distinct count, when recorded.
    pub distinct_count: Option<u64>,
    /// Offset of the dictionary page, when the chunk has one.
    pub dictionary_page_offset: Option<i64>,
    /// Offset of the bloom filter, when the chunk has one.
    pub bloom_filter_offset: Option<i64>,
    /// Length of the bloom filter, when recorded.
    pub bloom_filter_length: Option<i32>,
    /// Whether the chunk records a column index offset.
    pub has_column_index: bool,
    /// Whether the chunk records an offset index offset.
    pub has_offset_index: bool,
}

/// One bound of a column chunk's statistics, as the console shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StatisticBound {
    /// The value rendered by the column's logical type, or its stored form when
    /// [`Self::is_raw`].
    pub text: String,
    /// Whether the file records the bound as the chunk's exact extreme. A bound that is not
    /// exact only bounds the chunk's values: the value itself need not occur in the chunk.
    pub is_exact: bool,
    /// Whether `text` is the stored form, because the console does not render the column's
    /// annotation or the stored value does not decode as it.
    pub is_raw: bool,
}

/// A value rendered for display, before its exactness is known.
struct RenderedValue {
    /// The text shown.
    text: String,
    /// Whether `text` is the stored form rather than the value its annotation describes.
    is_raw: bool,
}

impl RenderedValue {
    /// A value rendered by what its annotation says it is.
    const fn from_typed(text: String) -> Self {
        Self { text, is_raw: false }
    }

    /// A value shown in its stored form.
    const fn from_stored(text: String) -> Self {
        Self { text, is_raw: true }
    }
}

/// One row group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowGroupView {
    /// Position of the row group in the file.
    pub ordinal: usize,
    /// Rows in the group.
    pub num_rows: i64,
    /// Uncompressed bytes of the group.
    pub total_byte_size: i64,
    /// Compressed bytes of the group.
    pub compressed_size: i64,
    /// Declared sort order, one entry per sorting column, e.g. `tenant_id asc nulls_last`.
    pub sorting_columns: Vec<String>,
    /// Column chunks, in schema order.
    pub columns: Vec<ColumnChunkView>,
}

/// A Parquet footer reduced to what the console shows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FooterView {
    /// Parquet format version.
    pub version: i32,
    /// Writer identification string.
    pub created_by: Option<String>,
    /// Rows in the file.
    pub num_rows: i64,
    /// File-level key-value metadata, in file order.
    pub key_values: Vec<(String, Option<String>)>,
    /// Leaf columns of the schema.
    pub columns: Vec<SchemaColumnView>,
    /// Row groups, in file order.
    pub row_groups: Vec<RowGroupView>,
}

impl FooterView {
    /// Reduces `metadata` to the displayed values. Never fails: a field the file omits is `None`.
    #[must_use]
    pub fn from_metadata(metadata: &ParquetMetaData) -> Self {
        let file = metadata.file_metadata();
        Self {
            version: file.version(),
            created_by: file.created_by().map(str::to_string),
            num_rows: file.num_rows(),
            key_values: file
                .key_value_metadata()
                .map(|entries| entries.iter().map(|entry| (entry.key.clone(), entry.value.clone())).collect())
                .unwrap_or_default(),
            columns: file
                .schema_descr()
                .columns()
                .iter()
                .map(|descriptor| {
                    let info = descriptor.self_type().get_basic_info();
                    SchemaColumnView {
                        path: descriptor.path().string(),
                        physical_type: format!("{:?}", descriptor.physical_type()),
                        logical_type: descriptor.logical_type_ref().map(|logical| format!("{logical:?}")),
                        field_id: info.has_id().then(|| info.id()),
                    }
                })
                .collect(),
            row_groups: metadata
                .row_groups()
                .iter()
                .enumerate()
                .map(|(ordinal, row_group)| RowGroupView::from_metadata(ordinal, row_group))
                .collect(),
        }
    }
}

impl RowGroupView {
    fn from_metadata(ordinal: usize, row_group: &RowGroupMetaData) -> Self {
        let schema = row_group.schema_descr();
        Self {
            ordinal,
            num_rows: row_group.num_rows(),
            total_byte_size: row_group.total_byte_size(),
            compressed_size: row_group.compressed_size(),
            sorting_columns: row_group
                .sorting_columns()
                .map(|sorting| {
                    sorting
                        .iter()
                        .map(|column| {
                            // A sorting column index outside the schema is a malformed file; show
                            // the raw index rather than failing the page.
                            let path = usize::try_from(column.column_idx)
                                .ok()
                                .filter(|&index| index < schema.num_columns())
                                .map_or_else(
                                    || format!("column #{}", column.column_idx),
                                    |index| schema.column(index).path().string(),
                                );
                            format!(
                                "{path} {} nulls_{}",
                                if column.descending { "desc" } else { "asc" },
                                if column.nulls_first { "first" } else { "last" },
                            )
                        })
                        .collect()
                })
                .unwrap_or_default(),
            columns: row_group.columns().iter().map(ColumnChunkView::from_metadata).collect(),
        }
    }
}

impl ColumnChunkView {
    fn from_metadata(chunk: &ColumnChunkMetaData) -> Self {
        let statistics = chunk.statistics();
        let (min, max) = statistics.map_or((None, None), |stats| render_statistic(stats, chunk.column_descr()));
        Self {
            path: chunk.column_path().string(),
            physical_type: format!("{:?}", chunk.column_descr().physical_type()),
            encodings: chunk.encodings().map(|encoding| format!("{encoding:?}")).collect(),
            compression: name_compression(chunk.compression()),
            compressed_size: chunk.compressed_size(),
            uncompressed_size: chunk.uncompressed_size(),
            min,
            max,
            null_count: statistics.and_then(Statistics::null_count_opt),
            distinct_count: statistics.and_then(Statistics::distinct_count_opt),
            dictionary_page_offset: chunk.dictionary_page_offset(),
            bloom_filter_offset: chunk.bloom_filter_offset(),
            bloom_filter_length: chunk.bloom_filter_length(),
            has_column_index: chunk.column_index_offset().is_some(),
            has_offset_index: chunk.offset_index_offset().is_some(),
        }
    }
}

/// Names the codec without its level.
///
/// The level is a writer-side setting that the file does not store, so printing it would show a
/// default as if it were the file's.
const fn name_compression(compression: Compression) -> &'static str {
    match compression {
        Compression::UNCOMPRESSED => "UNCOMPRESSED",
        Compression::SNAPPY => "SNAPPY",
        Compression::GZIP(_) => "GZIP",
        Compression::LZO => "LZO",
        Compression::BROTLI(_) => "BROTLI",
        Compression::LZ4 => "LZ4",
        Compression::ZSTD(_) => "ZSTD",
        Compression::LZ4_RAW => "LZ4_RAW",
    }
}

/// Renders the minimum and maximum of one column chunk's statistics by the column's logical
/// type.
///
/// - A timestamp shows as a date and time with every fractional digit its unit stores, named
///   UTC when the writer adjusted it to UTC; a date as `YYYY-MM-DD`; a decimal scaled by its
///   scale; an unsigned integer as unsigned; a string, JSON or enum as UTF-8 text.
/// - A value without an annotation shows as itself: booleans and numbers as values, binary and
///   fixed-length bytes (and a UUID) as lowercase hex.
/// - Every other value, one that does not decode as its logical type, and every value of a
///   column annotated only with a legacy converted type, shows in its stored form, marked raw.
///
/// Each bound carries whether the file records it as exact; see [`StatisticBound::is_exact`].
#[must_use]
pub fn render_statistic(
    statistics: &Statistics,
    descriptor: &ColumnDescriptor,
) -> (Option<StatisticBound>, Option<StatisticBound>) {
    let logical_type = descriptor.logical_type_ref();
    // A converted type alone carries a meaning the console does not decode, so the plain
    // rendering below is only the stored form there.
    let is_legacy_annotated = logical_type.is_none() && descriptor.converted_type() != ConvertedType::NONE;
    let (min, max) = match statistics {
        Statistics::Boolean(stats) => render_bounds(stats, |value| RenderedValue::from_typed(value.to_string())),
        Statistics::Int32(stats) => render_bounds(stats, |value| render_int32(*value, logical_type)),
        Statistics::Int64(stats) => render_bounds(stats, |value| render_int64(*value, logical_type)),
        Statistics::Int96(stats) => render_bounds(stats, |value| {
            RenderedValue::from_stored(format_hex(&encode_int96(value)))
        }),
        Statistics::Float(stats) => render_bounds(stats, |value| render_float(value.to_string(), logical_type)),
        Statistics::Double(stats) => render_bounds(stats, |value| render_float(value.to_string(), logical_type)),
        Statistics::ByteArray(stats) => render_bounds(stats, |value| render_bytes(value.as_bytes(), logical_type)),
        Statistics::FixedLenByteArray(stats) => {
            render_bounds(stats, |value| render_bytes(value.as_bytes(), logical_type))
        }
    };
    let mark_legacy = |bound: Option<StatisticBound>| {
        bound.map(|bound| StatisticBound {
            is_raw: bound.is_raw || is_legacy_annotated,
            ..bound
        })
    };
    (mark_legacy(min), mark_legacy(max))
}

/// Renders both bounds of `stats` with `render`, each with its own exactness.
fn render_bounds<T>(
    stats: &ValueStatistics<T>,
    render: impl Fn(&T) -> RenderedValue,
) -> (Option<StatisticBound>, Option<StatisticBound>) {
    let render_bound = |value: Option<&T>, is_exact: bool| {
        value.map(|value| {
            let rendered = render(value);
            StatisticBound {
                text: rendered.text,
                is_exact,
                is_raw: rendered.is_raw,
            }
        })
    };
    (
        render_bound(stats.min_opt(), stats.min_is_exact()),
        render_bound(stats.max_opt(), stats.max_is_exact()),
    )
}

/// The twelve bytes a Parquet `INT96` is stored as: its three words, each little-endian, in order.
///
/// Built from the words rather than from the value's memory, so the hex is the same on every host.
fn encode_int96(value: &Int96) -> [u8; 12] {
    let mut bytes = [0; 12];
    // `as_chunks_mut` views the array as `[u8; 4]` words; the remainder is empty for 12 bytes.
    let (words, _) = bytes.as_chunks_mut::<4>();
    for (stored, word) in words.iter_mut().zip(value.data()) {
        *stored = word.to_le_bytes();
    }
    bytes
}

/// Renders a stored `INT32` by its logical type.
fn render_int32(value: i32, logical_type: Option<&LogicalType>) -> RenderedValue {
    match logical_type {
        None | Some(LogicalType::Integer { is_signed: true, .. }) => RenderedValue::from_typed(value.to_string()),
        // Parquet keeps an unsigned integer in the signed physical type: the same bits, read as
        // unsigned, are the value.
        Some(LogicalType::Integer { is_signed: false, .. }) => {
            RenderedValue::from_typed(value.cast_unsigned().to_string())
        }
        Some(LogicalType::Date) => DateTime::<Utc>::from_timestamp(i64::from(value) * SECONDS_PER_DAY, 0).map_or_else(
            || RenderedValue::from_stored(value.to_string()),
            |midnight| RenderedValue::from_typed(format_date(midnight.date_naive())),
        ),
        Some(LogicalType::Decimal { scale, precision }) => render_decimal(i128::from(value), *scale, *precision)
            .unwrap_or_else(|| RenderedValue::from_stored(value.to_string())),
        Some(_) => RenderedValue::from_stored(value.to_string()),
    }
}

/// Renders a stored `INT64` by its logical type.
fn render_int64(value: i64, logical_type: Option<&LogicalType>) -> RenderedValue {
    match logical_type {
        None | Some(LogicalType::Integer { is_signed: true, .. }) => RenderedValue::from_typed(value.to_string()),
        // As for `INT32`: the same bits, read as unsigned, are the value.
        Some(LogicalType::Integer { is_signed: false, .. }) => {
            RenderedValue::from_typed(value.cast_unsigned().to_string())
        }
        Some(LogicalType::Timestamp {
            is_adjusted_to_u_t_c,
            unit,
        }) => {
            let (instant, precision) = match unit {
                TimeUnit::MILLIS => (
                    DateTime::<Utc>::from_timestamp_millis(value),
                    SubsecondPrecision::Millis,
                ),
                TimeUnit::MICROS => (
                    DateTime::<Utc>::from_timestamp_micros(value),
                    SubsecondPrecision::Micros,
                ),
                TimeUnit::NANOS => (
                    Some(DateTime::<Utc>::from_timestamp_nanos(value)),
                    SubsecondPrecision::Nanos,
                ),
            };
            instant.map_or_else(
                || RenderedValue::from_stored(value.to_string()),
                |instant| RenderedValue::from_typed(format_stored_timestamp(instant, precision, *is_adjusted_to_u_t_c)),
            )
        }
        Some(LogicalType::Decimal { scale, precision }) => render_decimal(i128::from(value), *scale, *precision)
            .unwrap_or_else(|| RenderedValue::from_stored(value.to_string())),
        Some(_) => RenderedValue::from_stored(value.to_string()),
    }
}

/// Renders a stored `FLOAT` or `DOUBLE`, already formatted as `text`; a float carries no logical
/// type, so one that does is shown as stored.
const fn render_float(text: String, logical_type: Option<&LogicalType>) -> RenderedValue {
    if logical_type.is_none() {
        RenderedValue::from_typed(text)
    } else {
        RenderedValue::from_stored(text)
    }
}

/// Renders a stored `BYTE_ARRAY` or `FIXED_LEN_BYTE_ARRAY` by its logical type.
///
/// Text whose bytes are not valid UTF-8 is shown as hex, never with replacement characters that
/// would read as part of the value.
fn render_bytes(bytes: &[u8], logical_type: Option<&LogicalType>) -> RenderedValue {
    match logical_type {
        None | Some(LogicalType::Uuid) => RenderedValue::from_typed(format_hex(bytes)),
        Some(LogicalType::String | LogicalType::Json | LogicalType::Enum) => std::str::from_utf8(bytes).map_or_else(
            |_| RenderedValue::from_stored(format_hex(bytes)),
            |text| RenderedValue::from_typed(text.to_owned()),
        ),
        Some(LogicalType::Decimal { scale, precision }) => decode_big_endian_signed(bytes)
            .and_then(|unscaled| render_decimal(unscaled, *scale, *precision))
            .unwrap_or_else(|| RenderedValue::from_stored(format_hex(bytes))),
        Some(_) => RenderedValue::from_stored(format_hex(bytes)),
    }
}

/// Renders a decimal's unscaled value at its scale, or `None` when the annotation is malformed:
/// a scale below zero or above the precision.
fn render_decimal(unscaled: i128, scale: i32, precision: i32) -> Option<RenderedValue> {
    let scale = u8::try_from(scale).ok().filter(|&scale| i32::from(scale) <= precision)?;
    Some(RenderedValue::from_typed(format_decimal(unscaled, scale)))
}

/// Decodes a big-endian two's-complement integer, the form a byte-array decimal is stored in,
/// or `None` when it is empty or wider than an `i128`.
fn decode_big_endian_signed(bytes: &[u8]) -> Option<i128> {
    let (&lead, _) = bytes.split_first()?;
    if bytes.len() > MAX_DECIMAL_BYTES {
        return None;
    }
    // Sign-extend: pad the high bytes with the sign bit of the leading byte.
    let fill = if lead & 0x80 == 0 { 0x00 } else { 0xff };
    let mut padded = [fill; MAX_DECIMAL_BYTES];
    padded[MAX_DECIMAL_BYTES - bytes.len()..].copy_from_slice(bytes);
    Some(i128::from_be_bytes(padded))
}

/// Renders the footer body: file fields, key-value metadata, schema, and one collapsed
/// section per row group.
///
/// The row groups are a Basecoat accordion of native `<details>` elements, so expanding one
/// needs no request. Every table scrolls inside its own container, so a wide one never widens
/// the page.
#[must_use]
pub fn render_footer(view: &FooterView) -> Markup {
    html! {
        dl class=(FIELD_LIST_CLASS) {
            dt { "Format version" } dd { (view.version) }
            dt { "Created by" } dd { (OptionalValue(view.created_by.as_deref())) }
            dt { "Rows" } dd { (format_signed_count(view.num_rows)) }
            dt { "Row groups" } dd { (format_count(view.row_groups.len() as u64)) }
        }

        h2 class=(SECTION_HEADING_CLASS) { "Key-value metadata" }
        @if view.key_values.is_empty() {
            (render_empty("none"))
        } @else {
            div class="table-container" {
                table class="table" {
                    thead { tr { th { "Key" } th { "Value" } } }
                    tbody {
                        @for (key, value) in &view.key_values {
                            tr {
                                td class="font-mono" { (key) }
                                td class="font-mono" { (OptionalValue(value.as_deref().map(render_long_value))) }
                            }
                        }
                    }
                }
            }
        }

        h2 class=(SECTION_HEADING_CLASS) { "Schema" }
        div class="table-container" data-pin-first-column {
            table class="table" {
                thead { tr { th { "Column" } th { "Physical" } th { "Logical" } th { "Field id" } } }
                tbody {
                    @for column in &view.columns {
                        tr {
                            td class="font-mono" { (column.path) }
                            td { (column.physical_type) }
                            // A logical type can be a long phrase; it wraps rather than widen the table.
                            td class="whitespace-normal" { (OptionalValue(column.logical_type.as_deref())) }
                            td { (OptionalValue(column.field_id)) }
                        }
                    }
                }
            }
        }

        h2 class=(SECTION_HEADING_CLASS) { "Row groups" }
        // `data-multiple`: row groups open independently, to compare them side by side.
        section class="accordion" data-multiple {
            @for row_group in &view.row_groups {
                details {
                    summary {
                        "Row group " (row_group.ordinal) ": " (format_signed_count(row_group.num_rows)) " rows, "
                        (format_signed_bytes(row_group.compressed_size)) " compressed, "
                        (format_signed_bytes(row_group.total_byte_size)) " uncompressed"
                        // The accordion turns its summary's last `svg` when the group opens.
                        svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 24 24" fill="none" stroke="currentColor"
                            stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true" {
                            path d="m6 9 6 6 6-6" {}
                        }
                    }
                    // One wrapper: the accordion clips every child of an item, which would stop the
                    // table's own container from scrolling sideways.
                    div {
                        (render_row_group_columns(row_group))
                    }
                }
            }
        }
    }
}

/// Renders one row group's sort order, when it records one, and its column chunks.
///
/// The statistics a reader comes for, the bounds and counts, follow the column and its type; the
/// sizes come next and how the chunk is stored last, so on a narrow screen what scrolls out of
/// view is what is read least.
fn render_row_group_columns(row_group: &RowGroupView) -> Markup {
    html! {
        @if !row_group.sorting_columns.is_empty() {
            p class="mb-2" { "Sorted by " (row_group.sorting_columns.join(", ")) }
        }
        div class="table-container" data-pin-first-column {
            table class="table" {
                thead {
                    tr {
                        th { "Column" } th { "Type" } th { "Min" } th { "Max" } th { "Nulls" }
                        th { "Distinct" } th { "Compressed" } th { "Uncompressed" } th { "Encodings" }
                        th { "Codec" } th { "Dictionary" } th { "Bloom" } th { "Column index" }
                        th { "Offset index" }
                    }
                }
                tbody {
                    @for chunk in &row_group.columns {
                        tr {
                            td class="font-mono" { (chunk.path) }
                            td { (chunk.physical_type) }
                            td class="font-mono" { (render_statistic_bound(chunk.min.as_ref(), INEXACT_MIN_LABEL)) }
                            td class="font-mono" { (render_statistic_bound(chunk.max.as_ref(), INEXACT_MAX_LABEL)) }
                            td { (OptionalValue(chunk.null_count.map(format_count))) }
                            td { (OptionalValue(chunk.distinct_count.map(format_count))) }
                            td { (format_signed_bytes(chunk.compressed_size)) }
                            td { (format_signed_bytes(chunk.uncompressed_size)) }
                            td { (chunk.encodings.join(", ")) }
                            td { (chunk.compression) }
                            td { (OptionalValue(chunk.dictionary_page_offset)) }
                            td { (render_bloom_filter(chunk)) }
                            td { (yes_no(chunk.has_column_index)) }
                            td { (yes_no(chunk.has_offset_index)) }
                        }
                    }
                }
            }
        }
    }
}

/// Renders one statistic bound; a bound the file does not record as exact is marked with
/// `inexact_label`, what it still guarantees, so it is never read as the chunk's extreme.
fn render_statistic_bound(bound: Option<&StatisticBound>, inexact_label: &str) -> Markup {
    html! {
        @if let Some(bound) = bound {
            (render_long_value(&bound.text))
            @if bound.is_raw { (render_raw_badge()) }
            @if !bound.is_exact { " " span class="badge" data-variant="outline" { (inexact_label) } }
        } @else {
            (ABSENT_VALUE)
        }
    }
}

fn render_bloom_filter(chunk: &ColumnChunkView) -> Cow<'static, str> {
    match (chunk.bloom_filter_offset, chunk.bloom_filter_length) {
        (Some(offset), Some(length)) => Cow::Owned(format!("@{offset} ({length} B)")),
        (Some(offset), None) => Cow::Owned(format!("@{offset}")),
        (None, _) => Cow::Borrowed(ABSENT_VALUE),
    }
}

const fn yes_no(flag: bool) -> &'static str {
    if flag { "yes" } else { "no" }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use parquet::{
        basic::{Compression, ConvertedType, LogicalType, Repetition, TimeUnit, Type as PhysicalType, ZstdLevel},
        data_type::{ByteArray, FixedLenByteArray},
        file::statistics::{Statistics, ValueStatistics},
        schema::types::{ColumnDescriptor, ColumnPath, Type},
    };

    use super::*;

    fn describe_column(
        name: &str,
        physical: PhysicalType,
        length: i32,
        logical: Option<LogicalType>,
    ) -> ColumnDescriptor {
        let decimal = match &logical {
            Some(LogicalType::Decimal { scale, precision }) => Some((*scale, *precision)),
            _ => None,
        };
        let mut builder = Type::primitive_type_builder(name, physical)
            .with_repetition(Repetition::OPTIONAL)
            .with_logical_type(logical);
        if length > 0 {
            builder = builder.with_length(length);
        }
        if let Some((scale, precision)) = decimal {
            builder = builder.with_precision(precision).with_scale(scale);
        }
        let primitive = builder.build().unwrap();
        ColumnDescriptor::new(Arc::new(primitive), 1, 0, ColumnPath::from(name))
    }

    /// The text, exactness and raw flag of both bounds, for a compact comparison; both bounds
    /// must be present.
    fn summarize(bounds: (Option<StatisticBound>, Option<StatisticBound>)) -> [(String, bool, bool); 2] {
        let summarize_bound = |bound: Option<StatisticBound>| {
            let bound = bound.expect("the statistics record this bound");
            (bound.text, bound.is_exact, bound.is_raw)
        };
        [summarize_bound(bounds.0), summarize_bound(bounds.1)]
    }

    /// An exact bound rendered by its logical type.
    fn typed(text: &str) -> (String, bool, bool) {
        (text.to_string(), true, false)
    }

    /// An exact bound shown in its stored form, marked raw.
    fn stored(text: &str) -> (String, bool, bool) {
        (text.to_string(), true, true)
    }

    #[test]
    fn fixed_len_statistics_render_as_hex() {
        let descriptor = describe_column("trace_id", PhysicalType::FIXED_LEN_BYTE_ARRAY, 16, None);
        let min: Vec<u8> = (0..16).collect();
        let max: Vec<u8> = vec![0xff; 16];
        let statistics = Statistics::fixed_len_byte_array(
            Some(FixedLenByteArray::from(min)),
            Some(FixedLenByteArray::from(max)),
            None,
            None,
            false,
        );

        assert_eq!(
            summarize(render_statistic(&statistics, &descriptor)),
            [
                typed("000102030405060708090a0b0c0d0e0f"),
                typed("ffffffffffffffffffffffffffffffff")
            ]
        );
    }

    #[test]
    fn string_statistics_render_as_text() {
        let statistics = Statistics::byte_array(
            Some(ByteArray::from("a")),
            Some(ByteArray::from("zz")),
            None,
            None,
            false,
        );

        for logical in [LogicalType::String, LogicalType::Json, LogicalType::Enum] {
            let descriptor = describe_column("text", PhysicalType::BYTE_ARRAY, 0, Some(logical.clone()));

            assert_eq!(
                summarize(render_statistic(&statistics, &descriptor)),
                [typed("a"), typed("zz")],
                "{logical:?}"
            );
        }
    }

    #[test]
    fn uuid_statistics_render_as_hex() {
        let descriptor = describe_column("id", PhysicalType::FIXED_LEN_BYTE_ARRAY, 16, Some(LogicalType::Uuid));
        let statistics = Statistics::fixed_len_byte_array(
            Some(FixedLenByteArray::from(vec![0x01; 16])),
            Some(FixedLenByteArray::from(vec![0xfe; 16])),
            None,
            None,
            false,
        );

        assert_eq!(
            summarize(render_statistic(&statistics, &descriptor)),
            [typed(&"01".repeat(16)), typed(&"fe".repeat(16))]
        );
    }

    #[test]
    fn plain_booleans_and_floats_render_as_values() {
        let boolean = describe_column("flag", PhysicalType::BOOLEAN, 0, None);
        let float = describe_column("ratio", PhysicalType::FLOAT, 0, None);
        let double = describe_column("value", PhysicalType::DOUBLE, 0, None);

        assert_eq!(
            summarize(render_statistic(
                &Statistics::boolean(Some(false), Some(true), None, None, false),
                &boolean
            )),
            [typed("false"), typed("true")]
        );
        assert_eq!(
            summarize(render_statistic(
                &Statistics::float(Some(-1.5), Some(0.25), None, None, false),
                &float
            )),
            [typed("-1.5"), typed("0.25")]
        );
        assert_eq!(
            summarize(render_statistic(
                &Statistics::double(Some(-2.25), Some(1e10), None, None, false),
                &double
            )),
            [typed("-2.25"), typed("10000000000")]
        );
        // A float carries no logical type; one that claims one is shown as stored.
        assert!(render_float("1.5".to_string(), Some(&LogicalType::Date)).is_raw);
    }

    #[test]
    fn int96_statistics_render_as_raw_hex() {
        let descriptor = describe_column("legacy_time", PhysicalType::INT96, 0, None);
        let mut low = Int96::new();
        low.set_data(1, 0, 0);
        let mut high = Int96::new();
        high.set_data(0, 0, 2);
        let statistics = Statistics::int96(Some(low), Some(high), None, None, false);

        // Three words, each written little-endian, in order.
        assert_eq!(
            summarize(render_statistic(&statistics, &descriptor)),
            [stored("010000000000000000000000"), stored("000000000000000002000000")]
        );
    }

    #[test]
    fn value_outside_the_calendar_is_shown_as_stored() {
        let day = describe_column("day", PhysicalType::INT32, 0, Some(LogicalType::Date));
        let timestamp = describe_column(
            "timestamp",
            PhysicalType::INT64,
            0,
            Some(LogicalType::Timestamp {
                is_adjusted_to_u_t_c: true,
                unit: TimeUnit::MILLIS,
            }),
        );

        assert_eq!(
            summarize(render_statistic(
                &Statistics::int32(Some(i32::MIN), Some(i32::MAX), None, None, false),
                &day
            )),
            [stored(&i32::MIN.to_string()), stored(&i32::MAX.to_string())]
        );
        assert_eq!(
            summarize(render_statistic(
                &Statistics::int64(Some(i64::MIN), Some(i64::MAX), None, None, false),
                &timestamp
            )),
            [stored(&i64::MIN.to_string()), stored(&i64::MAX.to_string())]
        );
    }

    #[test]
    fn binary_statistics_without_string_type_render_as_hex() {
        let descriptor = describe_column("payload", PhysicalType::BYTE_ARRAY, 0, None);
        let statistics = Statistics::byte_array(
            Some(ByteArray::from(vec![0x0a, 0xb0])),
            Some(ByteArray::from(vec![0xff])),
            None,
            None,
            false,
        );

        assert_eq!(
            summarize(render_statistic(&statistics, &descriptor)),
            [typed("0ab0"), typed("ff")]
        );
    }

    #[test]
    fn int64_statistics_render_as_numbers() {
        let descriptor = describe_column("count", PhysicalType::INT64, 0, None);
        let statistics = Statistics::int64(Some(-5), Some(9), None, None, false);

        assert_eq!(
            summarize(render_statistic(&statistics, &descriptor)),
            [typed("-5"), typed("9")]
        );
    }

    #[test]
    fn absent_bounds_render_as_none() {
        let descriptor = describe_column("count", PhysicalType::INT64, 0, None);
        let statistics = Statistics::int64(None, None, None, Some(3), false);

        assert_eq!(render_statistic(&statistics, &descriptor), (None, None));
    }

    #[test]
    fn inexact_bound_is_marked_with_what_it_guarantees() {
        let descriptor = describe_column("body", PhysicalType::BYTE_ARRAY, 0, Some(LogicalType::String));
        // The minimum is recorded as exact and the maximum as not.
        let statistics = Statistics::ByteArray(
            ValueStatistics::new(
                Some(ByteArray::from("aaa")),
                Some(ByteArray::from("zzb")),
                None,
                None,
                false,
            )
            .with_max_is_exact(false),
        );

        let (min, max) = render_statistic(&statistics, &descriptor);
        let min_cell = render_statistic_bound(min.as_ref(), INEXACT_MIN_LABEL).into_string();
        let max_cell = render_statistic_bound(max.as_ref(), INEXACT_MAX_LABEL).into_string();

        assert_eq!(min.map(|bound| bound.is_exact), Some(true));
        assert_eq!(max.map(|bound| bound.is_exact), Some(false));
        assert!(!min_cell.contains("bound"), "{min_cell}");
        assert!(
            max_cell.contains(r#"<span class="badge" data-variant="outline">upper bound</span>"#),
            "{max_cell}"
        );
    }

    #[test]
    fn inexact_minimum_reads_as_a_lower_bound() {
        let bound = StatisticBound {
            text: "aaa".to_string(),
            is_exact: false,
            is_raw: false,
        };

        let cell = render_statistic_bound(Some(&bound), INEXACT_MIN_LABEL).into_string();

        assert!(
            cell.contains(r#"<span class="badge" data-variant="outline">lower bound</span>"#),
            "{cell}"
        );
    }

    #[test]
    fn timestamp_bound_renders_as_a_date_and_time_at_its_unit() {
        // 1_700_000_000 s after the epoch is 2023-11-14 22:13:20 UTC.
        let cases = [
            (TimeUnit::MILLIS, true, 1_700_000_000_123, "2023-11-14 22:13:20.123 UTC"),
            (
                TimeUnit::MICROS,
                true,
                1_700_000_000_123_456,
                "2023-11-14 22:13:20.123456 UTC",
            ),
            (
                TimeUnit::NANOS,
                true,
                1_700_000_000_123_456_789,
                "2023-11-14 22:13:20.123456789 UTC",
            ),
            // Not adjusted to UTC: the value names no zone, so none is printed.
            (
                TimeUnit::MICROS,
                false,
                1_700_000_000_000_000,
                "2023-11-14 22:13:20.000000",
            ),
        ];
        for (unit, is_adjusted_to_u_t_c, value, expected) in cases {
            let descriptor = describe_column(
                "timestamp",
                PhysicalType::INT64,
                0,
                Some(LogicalType::Timestamp {
                    is_adjusted_to_u_t_c,
                    unit,
                }),
            );
            let statistics = Statistics::int64(Some(value), Some(value), None, None, false);

            assert_eq!(
                summarize(render_statistic(&statistics, &descriptor)),
                [typed(expected), typed(expected)],
                "{unit:?}"
            );
        }
    }

    #[test]
    fn date_bound_renders_as_the_calendar_day() {
        let descriptor = describe_column("day", PhysicalType::INT32, 0, Some(LogicalType::Date));
        // Day 19_675 after the epoch is 2023-11-14; day -1 is 1969-12-31.
        let statistics = Statistics::int32(Some(-1), Some(19_675), None, None, false);

        assert_eq!(
            summarize(render_statistic(&statistics, &descriptor)),
            [typed("1969-12-31"), typed("2023-11-14")]
        );
    }

    #[test]
    fn decimal_bound_renders_scaled() {
        let int32 = describe_column(
            "price",
            PhysicalType::INT32,
            0,
            Some(LogicalType::Decimal { scale: 2, precision: 9 }),
        );
        let int64 = describe_column(
            "rate",
            PhysicalType::INT64,
            0,
            Some(LogicalType::Decimal {
                scale: 4,
                precision: 18,
            }),
        );
        let fixed = describe_column(
            "wide",
            PhysicalType::FIXED_LEN_BYTE_ARRAY,
            16,
            Some(LogicalType::Decimal {
                scale: 2,
                precision: 38,
            }),
        );
        let bytes = describe_column(
            "short",
            PhysicalType::BYTE_ARRAY,
            0,
            Some(LogicalType::Decimal { scale: 1, precision: 4 }),
        );

        assert_eq!(
            summarize(render_statistic(
                &Statistics::int32(Some(12_345), Some(7), None, None, false),
                &int32
            )),
            [typed("123.45"), typed("0.07")]
        );
        assert_eq!(
            summarize(render_statistic(
                &Statistics::int64(Some(-5), Some(10_000), None, None, false),
                &int64
            )),
            [typed("-0.0005"), typed("1.0000")]
        );
        assert_eq!(
            summarize(render_statistic(
                &Statistics::fixed_len_byte_array(
                    Some(FixedLenByteArray::from((-12_345_i128).to_be_bytes().to_vec())),
                    Some(FixedLenByteArray::from(12_345_i128.to_be_bytes().to_vec())),
                    None,
                    None,
                    false,
                ),
                &fixed
            )),
            [typed("-123.45"), typed("123.45")]
        );
        // Two big-endian two's-complement bytes: 0xff85 is -123, 0x007b is 123.
        assert_eq!(
            summarize(render_statistic(
                &Statistics::byte_array(
                    Some(ByteArray::from(vec![0xff, 0x85])),
                    Some(ByteArray::from(vec![0x00, 0x7b])),
                    None,
                    None,
                    false,
                ),
                &bytes
            )),
            [typed("-12.3"), typed("12.3")]
        );
    }

    #[test]
    fn unsigned_integer_bound_renders_unsigned() {
        let int32 = describe_column(
            "u32",
            PhysicalType::INT32,
            0,
            Some(LogicalType::Integer {
                bit_width: 32,
                is_signed: false,
            }),
        );
        let int64 = describe_column(
            "u64",
            PhysicalType::INT64,
            0,
            Some(LogicalType::Integer {
                bit_width: 64,
                is_signed: false,
            }),
        );

        assert_eq!(
            summarize(render_statistic(
                &Statistics::int32(Some(1), Some(-1), None, None, false),
                &int32
            )),
            [typed("1"), typed("4294967295")]
        );
        assert_eq!(
            summarize(render_statistic(
                &Statistics::int64(Some(1), Some(-1), None, None, false),
                &int64
            )),
            [typed("1"), typed("18446744073709551615")]
        );
    }

    #[test]
    fn value_the_console_cannot_render_faithfully_is_marked_raw() {
        let time = describe_column(
            "time",
            PhysicalType::INT64,
            0,
            Some(LogicalType::Time {
                is_adjusted_to_u_t_c: true,
                unit: TimeUnit::MICROS,
            }),
        );
        let half = describe_column(
            "half",
            PhysicalType::FIXED_LEN_BYTE_ARRAY,
            2,
            Some(LogicalType::Float16),
        );
        let text = describe_column("text", PhysicalType::BYTE_ARRAY, 0, Some(LogicalType::String));
        let legacy = Type::primitive_type_builder("legacy", PhysicalType::BYTE_ARRAY)
            .with_repetition(Repetition::OPTIONAL)
            .with_converted_type(ConvertedType::UTF8)
            .build()
            .unwrap();
        let legacy = ColumnDescriptor::new(Arc::new(legacy), 1, 0, ColumnPath::from("legacy"));

        assert_eq!(
            summarize(render_statistic(
                &Statistics::int64(Some(5), Some(6), None, None, false),
                &time
            )),
            [stored("5"), stored("6")]
        );
        assert_eq!(
            summarize(render_statistic(
                &Statistics::fixed_len_byte_array(
                    Some(FixedLenByteArray::from(vec![0x00, 0x3c])),
                    Some(FixedLenByteArray::from(vec![0x00, 0x40])),
                    None,
                    None,
                    false,
                ),
                &half
            )),
            [stored("003c"), stored("0040")]
        );
        // A bound cut inside a multibyte character is not valid UTF-8.
        assert_eq!(
            summarize(render_statistic(
                &Statistics::byte_array(
                    Some(ByteArray::from(vec![0x61])),
                    Some(ByteArray::from(vec![0x61, 0xc3])),
                    None,
                    None,
                    false,
                ),
                &text
            )),
            [typed("a"), stored("61c3")]
        );
        assert_eq!(
            summarize(render_statistic(
                &Statistics::byte_array(
                    Some(ByteArray::from("abc")),
                    Some(ByteArray::from("abd")),
                    None,
                    None,
                    false,
                ),
                &legacy
            )),
            [stored("616263"), stored("616264")]
        );
    }

    #[test]
    fn decimal_that_cannot_be_decoded_is_marked_raw() {
        let descriptor = describe_column(
            "price",
            PhysicalType::BYTE_ARRAY,
            0,
            Some(LogicalType::Decimal { scale: 2, precision: 4 }),
        );
        // Seventeen bytes do not fit an `i128`.
        let wide = vec![0x01; 17];
        let statistics = Statistics::byte_array(
            Some(ByteArray::from(vec![0x7b])),
            Some(ByteArray::from(wide)),
            None,
            None,
            false,
        );

        assert_eq!(
            summarize(render_statistic(&statistics, &descriptor)),
            [typed("1.23"), stored(&"01".repeat(17))]
        );
        assert!(render_decimal(5, 3, 2).is_none(), "a scale above the precision");
        assert!(render_decimal(5, -1, 2).is_none(), "a negative scale");
        let malformed = LogicalType::Decimal { scale: 3, precision: 2 };
        assert!(render_int32(5, Some(&malformed)).is_raw);
        assert!(render_int64(5, Some(&malformed)).is_raw);
    }

    #[test]
    fn long_bound_is_truncated_with_its_whole_value_in_title() {
        let descriptor = describe_column("payload", PhysicalType::BYTE_ARRAY, 0, None);
        let bytes = vec![0xab; 64];
        let whole = "ab".repeat(64);
        let statistics = Statistics::byte_array(
            Some(ByteArray::from(bytes.clone())),
            Some(ByteArray::from(bytes)),
            None,
            None,
            false,
        );

        let (min, _) = render_statistic(&statistics, &descriptor);
        let cell = render_statistic_bound(min.as_ref(), INEXACT_MIN_LABEL).into_string();

        assert!(cell.contains(&format!(r#"title="{whole}""#)), "{cell}");
        assert!(cell.contains('…'), "{cell}");
        assert!(!cell.contains(&format!(">{whole}<")), "{cell}");
    }

    #[test]
    fn compression_names_drop_the_level() {
        assert_eq!(name_compression(Compression::ZSTD(ZstdLevel::default())), "ZSTD");
        assert_eq!(name_compression(Compression::UNCOMPRESSED), "UNCOMPRESSED");
        assert_eq!(name_compression(Compression::LZ4_RAW), "LZ4_RAW");
    }

    #[test]
    fn render_footer_lists_every_section() {
        let long_value = "v".repeat(300);
        let view = FooterView {
            version: 2,
            created_by: Some("parquet-rs".to_string()),
            num_rows: 5,
            key_values: vec![
                ("icegate.k".to_string(), Some(long_value.clone())),
                ("bare".to_string(), None),
            ],
            columns: vec![SchemaColumnView {
                path: "tenant_id".to_string(),
                physical_type: "BYTE_ARRAY".to_string(),
                logical_type: Some("String".to_string()),
                field_id: Some(1),
            }],
            row_groups: vec![RowGroupView {
                ordinal: 0,
                num_rows: 5,
                total_byte_size: 2048,
                compressed_size: 50,
                sorting_columns: vec!["tenant_id asc nulls_last".to_string()],
                columns: vec![ColumnChunkView {
                    path: "tenant_id".to_string(),
                    physical_type: "BYTE_ARRAY".to_string(),
                    encodings: vec!["PLAIN".to_string()],
                    compression: "ZSTD",
                    compressed_size: 20,
                    uncompressed_size: 3072,
                    min: Some(StatisticBound {
                        text: "a".to_string(),
                        is_exact: true,
                        is_raw: false,
                    }),
                    max: None,
                    null_count: Some(0),
                    distinct_count: None,
                    dictionary_page_offset: None,
                    bloom_filter_offset: Some(7),
                    bloom_filter_length: Some(64),
                    has_column_index: true,
                    has_offset_index: false,
                }],
            }],
        };

        let html = render_footer(&view).into_string();

        for expected in [
            "<dt>Created by</dt><dd>parquet-rs</dd>",
            "<dt>Rows</dt><dd>5</dd>",
            "icegate.k",
            &format!(r#"title="{long_value}""#),
            r#"<td class="font-mono">bare</td><td class="font-mono">—</td>"#,
            // An accordion item: the chevron the accordion turns, then one wrapper around the
            // table, whose own container must stay free to scroll sideways.
            r#"<section class="accordion" data-multiple><details><summary>Row group 0: 5 rows, 50 B compressed, 2.0 KiB uncompressed<svg"#,
            "</svg></summary><div>",
            // Bounds and counts follow the column and its type; storage details come last.
            r#"<td>BYTE_ARRAY</td><td class="font-mono"><span class="wrap-anywhere" title="a">a</span></td><td class="font-mono">—</td><td>0</td>"#,
            "<td>20 B</td><td>3.0 KiB</td><td>PLAIN</td><td>ZSTD</td>",
            "<td>@7 (64 B)</td>",
            "tenant_id asc nulls_last",
        ] {
            assert!(html.contains(expected), "missing {expected} in {html}");
        }
        assert!(
            !html.contains(&format!(">{long_value}<")),
            "the key-value value is shortened"
        );
        // Every table scrolls inside its own container; the column tables pin their first
        // column, which names the row, while the rest scrolls.
        assert_eq!(html.matches("<table").count(), 3);
        assert_eq!(html.matches(r#"<div class="table-container""#).count(), 3);
        assert_eq!(
            html.matches(r#"<div class="table-container" data-pin-first-column>"#).count(),
            2
        );
    }
}
