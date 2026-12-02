//! Namespace identifiers, table names and storage locations as URL path segments.

use iceberg::NamespaceIdent;
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};

use crate::error::ConsoleError;

/// Separator `NamespaceIdent::to_url_string` puts between the levels of a namespace.
const LEVEL_SEPARATOR: char = '\u{1f}';

/// Separator the pages show between the levels of a namespace.
const DISPLAY_SEPARATOR: &str = ".";

/// Characters left as they are in a segment.
///
/// Everything else is encoded, so the result never contains `/`, `?`, `#`, whitespace or the
/// level separator, and holds `%` only as the lead of an escape (a raw `%` becomes `%25`): it is
/// always one path segment.
const SEGMENT_SAFE: &AsciiSet = &NON_ALPHANUMERIC.remove(b'-').remove(b'_').remove(b'.');

/// The namespace as one URL path segment.
///
/// [`decode_namespace`] is its inverse.
#[must_use]
pub fn encode_namespace(namespace: &NamespaceIdent) -> String {
    encode_segment(&namespace.to_url_string())
}

/// The table name as one URL path segment, so a name with `/` or `?` cannot alter the route.
///
/// The router decodes the segment back to the name as it was; the round trip through a page
/// link is pinned by `http_it::nested_namespace_table_link_round_trips`.
#[must_use]
pub fn encode_table_name(name: &str) -> String {
    encode_segment(name)
}

/// A storage location as one URL path segment: its `/` are encoded with the rest, so the whole
/// location, directories included, addresses one page.
///
/// The router decodes the segment back to the location as it was, as it does a table name; the
/// round trip through a page link is pinned by
/// `http_it::metadata_log_entries_sharing_a_file_name_each_open_their_own_file`.
#[must_use]
pub fn encode_location(location: &str) -> String {
    encode_segment(location)
}

fn encode_segment(text: &str) -> String {
    utf8_percent_encode(text, SEGMENT_SAFE).to_string()
}

/// The namespace a router-decoded path segment names.
///
/// The caller passes the segment as the router already decoded it. Decoding here again would
/// corrupt a name that holds a literal `%41`, so this only splits on the level separator. That
/// the router decodes exactly once is pinned by `http_it::nested_namespace_table_link_round_trips`.
///
/// # Errors
///
/// [`ConsoleError::NotFound`] when the segment is empty or has an empty level: no namespace has
/// such a name.
pub fn decode_namespace(segment: &str) -> Result<NamespaceIdent, ConsoleError> {
    NamespaceIdent::from_strs(segment.split(LEVEL_SEPARATOR))
        .ok()
        .filter(|namespace| namespace.as_ref().iter().all(|level| !level.is_empty()))
        .ok_or_else(|| ConsoleError::NotFound {
            what: format!("namespace {}", format_namespace(segment)),
        })
}

/// A namespace as every page shows it: its levels joined by dots.
///
/// Takes the namespace in its one-string form, levels separated by the level separator. That is
/// both what [`NamespaceIdent::to_url_string`] returns and the segment a handler receives, so a
/// page title can show a segment that does not name a namespace by the same rule.
#[must_use]
pub fn format_namespace(levels: &str) -> String {
    levels.replace(LEVEL_SEPARATOR, DISPLAY_SEPARATOR)
}

#[cfg(test)]
mod tests {
    use iceberg::NamespaceIdent;
    use percent_encoding::percent_decode_str;

    use super::{decode_namespace, encode_location, encode_namespace, encode_table_name, format_namespace};
    use crate::error::ConsoleError;

    #[test]
    fn namespace_round_trips_through_a_path_segment() {
        let cases: [&[&str]; 4] = [&["icegate"], &["icegate", "sub"], &["a b", "c/d"], &["50%41"]];

        for levels in cases {
            let namespace = NamespaceIdent::from_strs(levels).expect("namespace has levels");

            let segment = encode_namespace(&namespace);

            assert!(
                !segment.contains(['/', ' ', '?', '#', '\u{1f}']),
                "unsafe segment {segment}"
            );
            // The router decodes the segment once before a handler sees it; the test stands in for it.
            let routed = percent_decode_str(&segment).decode_utf8().expect("segment is UTF-8");
            assert_eq!(decode_namespace(&routed).expect("segment decodes"), namespace);
        }
    }

    #[test]
    fn table_name_is_one_path_segment() {
        let segment = encode_table_name("a/b?c#d e");

        assert!(!segment.contains(['/', ' ', '?', '#']), "unsafe segment {segment}");
        assert_eq!(
            percent_decode_str(&segment).decode_utf8().expect("segment is UTF-8"),
            "a/b?c#d e"
        );
    }

    #[test]
    fn location_is_one_path_segment() {
        let location = "s3://warehouse/a b/metadata/00001-x?.metadata.json";

        let segment = encode_location(location);

        assert!(!segment.contains(['/', ' ', '?', '#', ':']), "unsafe segment {segment}");
        assert_eq!(
            percent_decode_str(&segment).decode_utf8().expect("segment is UTF-8"),
            location
        );
    }

    #[test]
    fn empty_segments_and_levels_are_not_found() {
        for segment in ["", "a\u{1f}", "\u{1f}b"] {
            assert!(
                matches!(decode_namespace(segment), Err(ConsoleError::NotFound { .. })),
                "segment {segment:?}"
            );
        }
    }

    #[test]
    fn namespace_shows_its_levels_joined_by_dots() {
        let nested = NamespaceIdent::from_strs(["icegate", "sub"]).expect("namespace has levels");

        assert_eq!(format_namespace(&nested.to_url_string()), "icegate.sub");
        assert_eq!(format_namespace("icegate"), "icegate");
        assert_eq!(format_namespace("a\u{1f}"), "a.");
    }

    #[test]
    fn encoded_segment_holds_percent_only_as_an_escape() {
        let namespace = NamespaceIdent::from_strs(["50%41"]).expect("namespace has levels");

        assert_eq!(encode_namespace(&namespace), "50%2541");
    }
}
