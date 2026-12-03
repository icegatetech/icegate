//! Pure value formatting for the console tables, and the cell markup every screen shares.

use std::borrow::Cow;

use chrono::{DateTime, NaiveDate, TimeDelta, Utc};
use maud::{Markup, Render, html};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};

/// Longest value a table cell shows whole; longer ones keep their head and tail.
pub const LONG_TEXT_MAX_CHARS: usize = 48;

/// Longest snapshot id a table cell shows whole; a longer one keeps its head and tail, and a
/// copy button for the whole id.
pub const SNAPSHOT_ID_MAX_CHARS: usize = 12;

/// Fewest characters a wrapping value keeps on a line: a table short of width scrolls rather
/// than squeeze such a value narrower. A value no longer than this never wraps.
const WRAP_FLOOR_CHARS: usize = 12;

/// The class of a wrapping value, its width floored at [`WRAP_FLOOR_CHARS`] characters of its
/// own font. Written out whole so Tailwind finds it; a test keeps the two in step.
const WRAPPING_CLASS: &str = "inline-block min-w-[12ch] whitespace-normal";

/// What a cell shows for a value that is absent.
pub const ABSENT_VALUE: &str = "—";

/// Characters a path segment keeps as they are.
///
/// Everything else is encoded, so the result never contains `/`, `?`, `#` or whitespace, and
/// holds `%` only as the lead of an escape (a raw `%` becomes `%25`): it is always one path
/// segment, and a valid query value too.
const SEGMENT_SAFE: &AsciiSet = &NON_ALPHANUMERIC.remove(b'-').remove(b'_').remove(b'.');

const BYTE_UNITS: [&str; 6] = ["KiB", "MiB", "GiB", "TiB", "PiB", "EiB"];

/// An optional value that renders as itself, or as [`ABSENT_VALUE`] when it is `None`.
///
/// A [`Render`] wrapper rather than a function returning a `String`: the value is written
/// straight into the page buffer, so a table of optional cells costs no allocation per cell.
#[derive(Debug, Clone, Copy)]
pub struct OptionalValue<T>(pub Option<T>);

impl<T: Render> Render for OptionalValue<T> {
    fn render_to(&self, buffer: &mut String) {
        match &self.0 {
            Some(value) => value.render_to(buffer),
            None => ABSENT_VALUE.render_to(buffer),
        }
    }
}

/// `text` as one URL path segment, so a name holding `/` or `?` cannot alter the route.
///
/// The router decodes the segment back to `text` exactly once, so a handler receives the name as
/// it was.
#[must_use]
pub fn encode_path_segment(text: &str) -> String {
    utf8_percent_encode(text, SEGMENT_SAFE).to_string()
}

/// Formats `offset` the way every screen writes a WAL queue offset, e.g. `#7`.
#[must_use]
pub fn format_offset(offset: u64) -> String {
    format!("#{offset}")
}

/// Formats a byte count in binary units with one decimal, e.g. `1536` as `1.5 KiB`.
///
/// Counts below one `KiB` print as whole bytes.
#[must_use]
pub fn format_bytes(bytes: u64) -> String {
    if bytes < 1024 {
        return format!("{bytes} B");
    }
    // `f64` is exact enough for a one-decimal display; the loss above 2^53 is invisible.
    #[allow(clippy::cast_precision_loss)]
    let mut value = bytes as f64 / 1024.0;
    let mut unit = 0;
    while value >= 1024.0 && unit + 1 < BYTE_UNITS.len() {
        value /= 1024.0;
        unit += 1;
    }
    format!("{value:.1} {}", BYTE_UNITS[unit])
}

/// Formats a byte count that file metadata stores as a signed integer.
///
/// A negative count is malformed metadata: it reads as `invalid size -5`, never as a size.
#[must_use]
pub fn format_signed_bytes(bytes: i64) -> String {
    u64::try_from(bytes).map_or_else(|_| format!("invalid size {bytes}"), format_bytes)
}

/// Formats a count with its thousands grouped by commas, e.g. `1827316` as `1,827,316`.
///
/// Only counts are grouped: offsets, ids and sequence numbers are identifiers that are matched
/// against file names and logs, so they keep their bare digits.
#[must_use]
pub fn format_count(count: u64) -> String {
    let digits = count.to_string();
    let mut grouped = String::with_capacity(digits.len() + digits.len() / 3);
    for (position, digit) in digits.chars().enumerate() {
        // A comma goes before every digit that starts a group of three counted from the right.
        if position > 0 && (digits.len() - position).is_multiple_of(3) {
            grouped.push(',');
        }
        grouped.push(digit);
    }
    grouped
}

/// Formats a count that file metadata stores as a signed integer.
///
/// A negative count is malformed metadata: it reads as `invalid count -5`, never as a count.
#[must_use]
pub fn format_signed_count(count: i64) -> String {
    u64::try_from(count).map_or_else(|_| format!("invalid count {count}"), format_count)
}

/// Formats an instant as `YYYY-MM-DD HH:MM:SS UTC`.
#[must_use]
pub fn format_timestamp(timestamp: DateTime<Utc>) -> String {
    timestamp.format("%Y-%m-%d %H:%M:%S UTC").to_string()
}

/// The sub-second precision a stored timestamp carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubsecondPrecision {
    /// Milliseconds: three fractional digits.
    Millis,
    /// Microseconds: six fractional digits.
    Micros,
    /// Nanoseconds: nine fractional digits.
    Nanos,
}

/// Formats a stored timestamp like [`format_timestamp`] but with every fractional digit its
/// `precision` carries, e.g. `2026-11-30 09:05:07.000123 UTC`, so a stored bound is never
/// rounded to the second.
///
/// `is_utc` is false for a timestamp its writer did not adjust to UTC: such a value names no
/// zone, so none is printed.
#[must_use]
pub fn format_stored_timestamp(timestamp: DateTime<Utc>, precision: SubsecondPrecision, is_utc: bool) -> String {
    let pattern = match (precision, is_utc) {
        (SubsecondPrecision::Millis, true) => "%Y-%m-%d %H:%M:%S%.3f UTC",
        (SubsecondPrecision::Micros, true) => "%Y-%m-%d %H:%M:%S%.6f UTC",
        (SubsecondPrecision::Nanos, true) => "%Y-%m-%d %H:%M:%S%.9f UTC",
        (SubsecondPrecision::Millis, false) => "%Y-%m-%d %H:%M:%S%.3f",
        (SubsecondPrecision::Micros, false) => "%Y-%m-%d %H:%M:%S%.6f",
        (SubsecondPrecision::Nanos, false) => "%Y-%m-%d %H:%M:%S%.9f",
    };
    timestamp.format(pattern).to_string()
}

/// Formats a calendar date as `YYYY-MM-DD`.
#[must_use]
pub fn format_date(date: NaiveDate) -> String {
    date.format("%Y-%m-%d").to_string()
}

/// Formats a decimal given as its unscaled integer and its scale, e.g. `-12345` at scale 2 as
/// `-123.45`.
///
/// Works on the digits as text, so no precision is lost to a floating-point conversion. The
/// scale is a `u8` so a malformed one cannot ask for an unbounded run of padding zeros.
#[must_use]
pub fn format_decimal(unscaled: i128, scale: u8) -> String {
    let sign = if unscaled < 0 { "-" } else { "" };
    let digits = unscaled.unsigned_abs().to_string();
    let scale = usize::from(scale);
    if scale == 0 {
        return format!("{sign}{digits}");
    }
    if digits.len() > scale {
        let (whole, fraction) = digits.split_at(digits.len() - scale);
        return format!("{sign}{whole}.{fraction}");
    }
    // Fewer digits than the scale: the whole part is zero and the fraction is zero-padded.
    format!("{sign}0.{digits:0>scale$}")
}

/// Formats the time elapsed between `since` and `now` using its two largest units.
///
/// A `since` in the future of `now` (clock skew between writer and console) reads as `0 s`
/// rather than a negative age.
#[must_use]
pub fn format_age(since: DateTime<Utc>, now: DateTime<Utc>) -> String {
    format_duration(now - since)
}

/// Formats `elapsed` using its two largest units, whole seconds the smallest, e.g. `3 min 12 s`.
///
/// A negative `elapsed` reads as `0 s`.
#[must_use]
pub fn format_duration(elapsed: TimeDelta) -> String {
    let seconds = elapsed.num_seconds().max(0);
    let (days, hours, minutes, secs) = (
        seconds / 86_400,
        seconds % 86_400 / 3_600,
        seconds % 3_600 / 60,
        seconds % 60,
    );
    if days > 0 {
        format!("{days} d {hours} h")
    } else if hours > 0 {
        format!("{hours} h {minutes} min")
    } else if minutes > 0 {
        format!("{minutes} min {secs} s")
    } else {
        format!("{secs} s")
    }
}

/// Formats bytes as lowercase hexadecimal.
#[must_use]
pub fn format_hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;

    bytes.iter().fold(String::with_capacity(bytes.len() * 2), |mut out, byte| {
        // Writing to a `String` cannot fail.
        let _ = write!(out, "{byte:02x}");
        out
    })
}

/// Shortens `text` to at most `max_chars` characters by replacing its middle with `…`.
///
/// Borrows when no shortening is needed. Counts characters, not bytes, so a multibyte
/// character is never split.
#[must_use]
pub fn truncate_middle(text: &str, max_chars: usize) -> Cow<'_, str> {
    let length = text.chars().count();
    if length <= max_chars {
        return Cow::Borrowed(text);
    }
    // One character is spent on the ellipsis; the head takes the odd one out.
    let kept = max_chars.saturating_sub(1);
    let head_len = kept.div_ceil(2);
    let tail_len = kept - head_len;
    let head: String = text.chars().take(head_len).collect();
    let tail: String = text.chars().skip(length - tail_len).collect();
    Cow::Owned(format!("{head}…{tail}"))
}

/// Renders a value of unbounded length (a path, a bound, a partition value) in one cell.
///
/// The cell shows [`truncate_middle`] of `text` at [`LONG_TEXT_MAX_CHARS`], as
/// [`render_shortened`] does, free to wrap as [`render_wrapping`] lets it.
#[must_use]
pub fn render_long_value(text: &str) -> Markup {
    render_wrapping(text, &render_shortened(text, LONG_TEXT_MAX_CHARS, None, "full value"))
}

/// The file name of the storage `path`: its last segment, or the whole path when it has no
/// directory.
#[must_use]
pub fn extract_file_name(path: &str) -> &str {
    path.rsplit_once('/').map_or(path, |(_, name)| name)
}

/// Renders a link to `href` that reads the file name of the storage `path`, its last segment,
/// shortened at [`LONG_TEXT_MAX_CHARS`] and free to wrap as [`render_wrapping`] lets it.
///
/// Files listed together share their directory, so the name is what tells them apart; it is
/// shown whole wherever it fits, as names written together differ only in a few characters. The
/// whole path stays in `title`, and a button copies it; `what` names the path in the button's
/// label.
#[must_use]
pub fn render_file_link(href: &str, path: &str, what: &str) -> Markup {
    render_file(Some(href), path, what)
}

/// Renders the file name of the storage `path` as [`render_file_link`] does, for a file the
/// console has no page of.
#[must_use]
pub fn render_file_name(path: &str, what: &str) -> Markup {
    render_file(None, path, what)
}

/// Renders the file name of `path`, linking to `href` when there is one, for
/// [`render_file_link`] and [`render_file_name`].
fn render_file(href: Option<&str>, path: &str, what: &str) -> Markup {
    let shown = truncate_middle(extract_file_name(path), LONG_TEXT_MAX_CHARS);
    // The button goes inside the wrapping block: a table cell keeps its content on one line, so
    // a button after a block that fills the cell would run into the next column.
    let file = html! {
        @if let Some(href) = href {
            a href=(href) { span class="wrap-anywhere" title=(path) { (shown) } }
        } @else {
            span class="wrap-anywhere" title=(path) { (shown) }
        }
        (render_copy_button(path, what))
    };
    render_wrapping(&shown, &file)
}

/// Renders `value`, which shows `shown`, free to wrap even in a table cell that keeps its values
/// on one line, as Basecoat's tables do, but never narrower than [`WRAP_FLOOR_CHARS`]. A table
/// short of width then wraps its long values before it scrolls, while ids, counts and short
/// values stay whole on one line.
fn render_wrapping(shown: &str, value: &Markup) -> Markup {
    // Bounded: no more than the floor's characters are counted, however long `shown` is.
    let is_short = shown.chars().nth(WRAP_FLOOR_CHARS).is_none();
    html! {
        @if is_short {
            (value)
        } @else {
            span class=(WRAPPING_CLASS) { (value) }
        }
    }
}

/// Renders `text` shortened to `max_chars` by [`truncate_middle`], as a link to `href` when there
/// is one.
///
/// The whole value stays in `title`. Wherever its context lets it wrap, the text breaks at its
/// spaces, and anywhere inside a word too long for the line, as a path or a hash is. A shortened value is followed by a copy button for the whole of it, since
/// it can no longer be selected whole; the button sits after the link, as a button cannot sit
/// inside one. `what` names the value in the button's label.
#[must_use]
pub fn render_shortened(text: &str, max_chars: usize, href: Option<&str>, what: &str) -> Markup {
    let shown = truncate_middle(text, max_chars);
    let is_shortened = matches!(shown, Cow::Owned(_));
    html! {
        @if let Some(href) = href {
            a href=(href) { span class="wrap-anywhere" title=(text) { (shown) } }
        } @else {
            span class="wrap-anywhere" title=(text) { (shown) }
        }
        @if is_shortened {
            (render_copy_button(text, what))
        }
    }
}

/// Renders a button that copies `value` to the clipboard: Basecoat's 24 px ghost icon button,
/// labelled "Copy `what`" for assistive technology and in a Basecoat tooltip.
///
/// `assets/copy.js` does the copying and announces the outcome in the page's status region; the
/// button shows a check for a moment after a copy (`[data-copy]` in `assets/app.css`).
#[must_use]
pub fn render_copy_button(value: &str, what: &str) -> Markup {
    html! {
        // Muted, so a table of them stays quiet; the ghost variant brings the text colour back on
        // hover.
        button type="button" class="btn ms-1 align-middle text-muted-foreground" data-variant="ghost" data-size="icon-xs"
            data-copy=(value) aria-label={ "Copy " (what) } data-tooltip={ "Copy " (what) } {
            svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 24 24" fill="none" stroke="currentColor"
                stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true" {
                rect width="14" height="14" x="8" y="8" rx="2" ry="2" {}
                path d="M4 16c-1.1 0-2-.9-2-2V4c0-1.1.9-2 2-2h10c1.1 0 2 .9 2 2" {}
            }
            svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 24 24" fill="none" stroke="currentColor"
                stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true" {
                path d="M20 6 9 17l-5-5" {}
            }
        }
    }
}

/// Renders the badge that marks a value shown in its stored form because it could not be
/// interpreted, so the stored form is never read as the interpreted value.
#[must_use]
pub fn render_raw_badge() -> Markup {
    html! { " " span class="badge" data-variant="outline" { "raw" } }
}

/// Renders a cell's label for a table whose rows stack below `sm`.
///
/// `data-stack-rows` in `assets/app.css` hides the table head there; from `sm` up the head names
/// the column, so the label is hidden and never read twice.
#[must_use]
pub fn render_cell_label(column: &str) -> Markup {
    html! {
        div class="text-xs font-medium text-muted-foreground sm:hidden" { (column) }
    }
}

/// Renders a moment with its age, for example `2026-11-12 15:48:26 UTC, 18 d 5 h ago`.
///
/// A table that stopped receiving commits then shows it without date arithmetic. The age is
/// measured against `now`, the request's single clock reading. The time and the age each stay
/// on one line when the cell wraps.
#[must_use]
pub fn render_time_and_age(time: DateTime<Utc>, now: DateTime<Utc>) -> Markup {
    html! {
        span class="whitespace-nowrap" { (format_timestamp(time)) } ", "
        span class="whitespace-nowrap" { (format_age(time, now)) " ago" }
    }
}

#[cfg(test)]
mod tests {
    use chrono::{Duration, TimeZone};

    use super::*;

    #[test]
    fn value_shown_whole_has_no_copy_button() {
        let rendered = render_long_value("s3://warehouse/short").into_string();

        assert_eq!(
            rendered,
            r#"<span class="inline-block min-w-[12ch] whitespace-normal"><span class="wrap-anywhere" title="s3://warehouse/short">s3://warehouse/short</span></span>"#
        );
    }

    #[test]
    fn wrapping_class_floors_at_the_documented_width() {
        assert!(WRAPPING_CLASS.contains(&format!("min-w-[{WRAP_FLOOR_CHARS}ch]")));
    }

    #[test]
    fn short_value_stays_on_one_line() {
        let rendered = render_long_value("tenant=demo").into_string();

        assert_eq!(
            rendered,
            r#"<span class="wrap-anywhere" title="tenant=demo">tenant=demo</span>"#
        );
    }

    #[test]
    fn file_link_reads_the_file_name_and_copies_the_whole_path() {
        let path = "s3://warehouse/catalog/tables/d39d/data/01a22ec4-04ee-70d0-b81e-cfd3833f672d-00000.parquet";

        let rendered = render_file_link("/entry", path, "data file path").into_string();

        // The name is the last segment, kept whole up to the long-text limit and shortened past it.
        let shown = truncate_middle(
            "01a22ec4-04ee-70d0-b81e-cfd3833f672d-00000.parquet",
            LONG_TEXT_MAX_CHARS,
        );
        assert!(
            rendered.contains(&format!(
                r#"<a href="/entry"><span class="wrap-anywhere" title="{path}">{shown}</span></a>"#
            )),
            "{rendered}"
        );
        assert!(!rendered.contains(">s3://"), "{rendered}");
        assert!(rendered.contains(&format!(r#"data-copy="{path}""#)), "{rendered}");
    }

    #[test]
    fn short_file_name_is_shown_whole_and_its_path_still_copied() {
        let rendered = render_file_link("/m", "s3://w/meta/snap-1.avro", "manifest path").into_string();

        assert!(
            rendered.contains(r#"title="s3://w/meta/snap-1.avro">snap-1.avro</span></a>"#),
            "{rendered}"
        );
        assert!(
            rendered.contains(r#"data-copy="s3://w/meta/snap-1.avro""#),
            "{rendered}"
        );
    }

    #[test]
    fn shortened_value_can_be_copied_whole() {
        let path = format!("s3://warehouse/{}", "a".repeat(LONG_TEXT_MAX_CHARS));

        let value = render_long_value(&path).into_string();
        let link = render_shortened(&path, LONG_TEXT_MAX_CHARS, Some("/somewhere"), "path").into_string();

        assert!(value.contains('…'), "{value}");
        assert!(
            value.contains(&format!(r#"data-copy="{path}" aria-label="Copy full value""#)),
            "{value}"
        );
        // The button follows the link: a button cannot sit inside one.
        assert!(
            link.contains(&format!(
                r#"</span></a><button type="button" class="btn ms-1 align-middle text-muted-foreground" data-variant="ghost" data-size="icon-xs" data-copy="{path}""#
            )),
            "{link}"
        );
    }

    #[test]
    fn short_snapshot_id_link_has_no_copy_button() {
        let rendered = render_shortened("7", SNAPSHOT_ID_MAX_CHARS, Some("/s/7"), "snapshot id").into_string();

        assert!(!rendered.contains("data-copy"), "{rendered}");
    }

    #[test]
    fn format_bytes_uses_binary_units() {
        let cases = [
            (0, "0 B"),
            (1023, "1023 B"),
            (1024, "1.0 KiB"),
            (1536, "1.5 KiB"),
            (1_048_576, "1.0 MiB"),
            (5 * 1024 * 1024 * 1024, "5.0 GiB"),
        ];
        for (bytes, expected) in cases {
            assert_eq!(format_bytes(bytes), expected);
        }
    }

    #[test]
    fn format_signed_bytes_refuses_a_negative_size() {
        assert_eq!(format_signed_bytes(1536), "1.5 KiB");
        assert_eq!(format_signed_bytes(0), "0 B");
        assert_eq!(format_signed_bytes(-5), "invalid size -5");
    }

    #[test]
    fn format_count_groups_thousands() {
        assert_eq!(format_count(0), "0");
        assert_eq!(format_count(999), "999");
        assert_eq!(format_count(1_000), "1,000");
        assert_eq!(format_count(102_110), "102,110");
        assert_eq!(format_count(1_827_316), "1,827,316");
        assert_eq!(format_count(u64::MAX), "18,446,744,073,709,551,615");
    }

    #[test]
    fn format_signed_count_refuses_a_negative_count() {
        assert_eq!(format_signed_count(20_000), "20,000");
        assert_eq!(format_signed_count(-5), "invalid count -5");
    }

    #[test]
    fn optional_value_renders_the_value_or_the_absent_marker() {
        assert_eq!(html! { (OptionalValue(Some(7_i64))) }.into_string(), "7");
        assert_eq!(html! { (OptionalValue(Some("<a>"))) }.into_string(), "&lt;a&gt;");
        assert_eq!(html! { (OptionalValue(None::<i64>)) }.into_string(), "—");
    }

    #[test]
    fn format_offset_prefixes_a_hash() {
        assert_eq!(format_offset(7), "#7");
        assert_eq!(format_offset(0), "#0");
    }

    #[test]
    fn format_stored_timestamp_keeps_every_stored_digit() {
        let timestamp = Utc.with_ymd_and_hms(2026, 11, 30, 9, 5, 7).unwrap() + Duration::nanoseconds(123_456_789);
        let cases = [
            (SubsecondPrecision::Millis, true, "2026-11-30 09:05:07.123 UTC"),
            (SubsecondPrecision::Micros, true, "2026-11-30 09:05:07.123456 UTC"),
            (SubsecondPrecision::Nanos, true, "2026-11-30 09:05:07.123456789 UTC"),
            (SubsecondPrecision::Micros, false, "2026-11-30 09:05:07.123456"),
        ];
        for (precision, is_utc, expected) in cases {
            assert_eq!(format_stored_timestamp(timestamp, precision, is_utc), expected);
        }
    }

    #[test]
    fn format_date_prints_the_calendar_day() {
        let date = NaiveDate::from_ymd_opt(2026, 11, 30).unwrap();

        assert_eq!(format_date(date), "2026-11-30");
    }

    #[test]
    fn format_decimal_places_the_point_by_scale() {
        let cases = [
            (12_345, 2, "123.45"),
            (-12_345, 2, "-123.45"),
            (5, 3, "0.005"),
            (-5, 3, "-0.005"),
            (123, 3, "0.123"),
            (0, 2, "0.00"),
            (42, 0, "42"),
            (i128::MIN, 0, "-170141183460469231731687303715884105728"),
        ];
        for (unscaled, scale, expected) in cases {
            assert_eq!(format_decimal(unscaled, scale), expected, "{unscaled} at scale {scale}");
        }
    }

    #[test]
    fn format_timestamp_prints_utc_seconds() {
        let timestamp = Utc.with_ymd_and_hms(2026, 11, 30, 9, 5, 7).unwrap();

        assert_eq!(format_timestamp(timestamp), "2026-11-30 09:05:07 UTC");
    }

    #[test]
    fn format_age_rounds_to_two_units() {
        let now = Utc.with_ymd_and_hms(2026, 11, 30, 12, 0, 0).unwrap();
        let cases = [
            (3, "3 s"),
            (242, "4 min 2 s"),
            (2 * 3600 + 5 * 60 + 9, "2 h 5 min"),
            (3 * 86_400 + 4 * 3600 + 59, "3 d 4 h"),
            (-10, "0 s"),
        ];
        for (seconds, expected) in cases {
            let since = now - Duration::seconds(seconds);
            assert_eq!(format_age(since, now), expected);
        }
    }

    #[test]
    fn format_hex_is_lowercase() {
        assert_eq!(format_hex(&[0x00, 0xAB, 0xff]), "00abff");
        assert_eq!(format_hex(&[]), "");
    }

    #[test]
    fn truncate_middle_keeps_both_ends() {
        assert_eq!(truncate_middle("a", 5), "a");
        assert_eq!(truncate_middle("abcde", 5), "abcde");
        assert_eq!(truncate_middle("abcdefghij", 5), "ab…ij");
        assert_eq!(truncate_middle("abcdefghij", 6), "abc…ij");
        assert_eq!(truncate_middle("ééééé", 3), "é…é");
        assert!(matches!(truncate_middle("abc", 5), Cow::Borrowed(_)));
    }
}
