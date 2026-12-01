//! The console's own stylesheet fills only the gaps Basecoat's components leave.
//!
//! Every class and data attribute a rule in `assets/app.css` selects on is either Basecoat's or
//! htmx's own, or a gap listed in [`DOCUMENTED_GAPS`] with the reason Basecoat cannot cover it.
//! A new hook therefore cannot land without being added here, where a reviewer sees the reason.
//! A selector may not escape a character, which would spell a hook this test cannot read.

use std::collections::BTreeSet;

/// The console's own selector hooks, each with the gap in Basecoat it fills.
const DOCUMENTED_GAPS: [(&str, &str); 9] = [
    (
        ".field-list",
        "labels beside their values: Basecoat has no description list",
    ),
    (
        ".shift-arrow",
        "the shift drawn as an arrow between a WAL topic and its table",
    ),
    ("data-severity", "how heavy the shift arrow's line is drawn"),
    (
        ".refresh-idle",
        "the Refresh label while idle: Basecoat buttons have no busy state",
    ),
    (".refresh-busy", "the Refresh label while its request runs"),
    (
        "data-pin-first-column",
        "a table column that stays in view while the rest scrolls",
    ),
    ("data-stack-rows", "table rows laid out as blocks on a phone"),
    (
        "data-copy",
        "the copy button's two icons: Basecoat buttons have no copied state",
    ),
    ("data-copied", "the moment after a copy, when the check icon shows"),
];

/// Hooks that belong to Basecoat or htmx, which the stylesheet may refine: Basecoat's component
/// classes and dark-mode class, and the class htmx sets on an element whose request runs.
const FOREIGN_HOOKS: [&str; 7] = [
    ".btn",
    ".table",
    ".table-container",
    ".breadcrumb",
    ".tabs",
    ".dark",
    ".htmx-request",
];

/// The console's stylesheet, as committed.
const STYLESHEET: &str = include_str!("../assets/app.css");

/// The selectors of every rule in `css`: the text before each `{` that opens a rule, at-rules and
/// comments left out.
fn collect_selectors(css: &str) -> Vec<String> {
    let mut uncommented = String::with_capacity(css.len());
    let mut rest = css;
    while let Some(start) = rest.find("/*") {
        uncommented.push_str(&rest[..start]);
        rest = rest[start..].find("*/").map_or("", |end| &rest[start + end + 2..]);
    }
    uncommented.push_str(rest);

    let mut selectors = Vec::new();
    let mut pending = String::new();
    for character in uncommented.chars() {
        match character {
            '{' => {
                let selector = pending.trim();
                if !selector.is_empty() && !selector.starts_with('@') {
                    selectors.push(selector.to_string());
                }
                pending.clear();
            }
            '}' | ';' => pending.clear(),
            other => pending.push(other),
        }
    }
    selectors
}

/// Whether `character` can continue a CSS identifier (CSS Syntax, "ident code point"; escapes
/// are not read).
const fn is_name_char(character: char) -> bool {
    character.is_ascii_alphanumeric() || character == '-' || character == '_' || !character.is_ascii()
}

/// Whether `name` opens with a CSS identifier (CSS Syntax, "would start an identifier"): a
/// letter, `_` or non-ASCII character, or a `-` before one of those or before a second `-`.
fn starts_identifier(name: &str) -> bool {
    let is_name_start = |character: char| character.is_ascii_alphabetic() || character == '_' || !character.is_ascii();
    let mut characters = name.chars();
    match characters.next() {
        Some('-') => characters.next().is_some_and(|second| second == '-' || is_name_start(second)),
        Some(first) => is_name_start(first),
        None => false,
    }
}

/// The hooks `selector` selects on: each class, as `.name`, and each attribute, as its name.
///
/// A quoted attribute value is text: a `.` or `[` inside one names no hook.
fn collect_hooks(selector: &str) -> BTreeSet<String> {
    let mut hooks = BTreeSet::new();
    // The quote that opened the value being skipped, and whether the character before was a
    // backslash, which keeps a quote it precedes from closing the value.
    let mut open_quote: Option<char> = None;
    let mut is_escaped = false;
    for (index, character) in selector.char_indices() {
        if let Some(quote) = open_quote {
            if is_escaped {
                is_escaped = false;
            } else if character == '\\' {
                is_escaped = true;
            } else if character == quote {
                open_quote = None;
            }
            continue;
        }
        match character {
            '"' | '\'' => open_quote = Some(character),
            '.' | '[' => {
                let start = index + character.len_utf8();
                let name: String = selector[start..].chars().take_while(|&next| is_name_char(next)).collect();
                if starts_identifier(&name) {
                    hooks.insert(if character == '.' { format!(".{name}") } else { name });
                }
            }
            _ => {}
        }
    }
    hooks
}

/// The selectors of `selectors` that hold a backslash: a CSS escape, which [`collect_hooks`]
/// does not decode, so the hook it spells would go unchecked. Refused rather than decoded: a
/// class written plainly reads the same to the browser and to this test.
fn find_escaped_selectors(selectors: &[String]) -> Vec<&str> {
    selectors
        .iter()
        .map(String::as_str)
        .filter(|selector| selector.contains('\\'))
        .collect()
}

#[test]
fn stylesheet_selects_only_basecoat_htmx_and_documented_gap_hooks() {
    let allowed: BTreeSet<&str> = DOCUMENTED_GAPS.iter().map(|(hook, _)| *hook).chain(FOREIGN_HOOKS).collect();
    let selectors = collect_selectors(STYLESHEET);

    let escaped = find_escaped_selectors(&selectors);
    let used: BTreeSet<String> = selectors.iter().flat_map(|selector| collect_hooks(selector)).collect();

    assert!(
        escaped.is_empty(),
        "assets/app.css escapes a character in {escaped:?}: write each class and attribute plainly, so the hooks below can be read"
    );

    let undocumented: Vec<&String> = used.iter().filter(|hook| !allowed.contains(hook.as_str())).collect();
    assert!(
        undocumented.is_empty(),
        "assets/app.css selects on {undocumented:?}: render the Basecoat component instead, or list the gap in DOCUMENTED_GAPS"
    );
    let stale: Vec<&str> = DOCUMENTED_GAPS
        .iter()
        .map(|(hook, _)| *hook)
        .filter(|hook| !used.contains(*hook))
        .collect();
    assert!(stale.is_empty(), "DOCUMENTED_GAPS lists hooks no rule uses: {stale:?}");
}

#[test]
fn hooks_are_read_from_selectors_only() {
    // A quoted attribute value is text, not a selector: `.example` and `[x]` inside one name
    // nothing, while the class inside `:not(...)` is a hook.
    let css = "/* .commented */ .card > [data-x=\"1\"] .b, a:not(.c) { @apply mt-2 max-sm:block; color: red; }\n@layer components { .d::after {} }\n[data-copy=\".example\"] [data-y='[x] .z'], [data-w=\"a\\\".v\"]:not(.e) {}";

    let hooks: BTreeSet<String> = collect_selectors(css)
        .iter()
        .flat_map(|selector| collect_hooks(selector))
        .collect();

    assert_eq!(
        hooks,
        [
            ".card",
            "data-x",
            ".b",
            ".c",
            ".d",
            "data-copy",
            "data-y",
            "data-w",
            ".e"
        ]
        .map(String::from)
        .into_iter()
        .collect()
    );
}

#[test]
fn escaped_selector_is_refused() {
    // `\5f custom` is an escaped `_custom`: the hook reader does not decode escapes, so a class
    // written so would slip past the documented-gap check unless the escape itself is refused.
    let css = ".\\5f custom > .plain {} .other {}";

    let selectors = collect_selectors(css);

    assert_eq!(find_escaped_selectors(&selectors), [".\\5f custom > .plain"]);
}

#[test]
fn hooks_may_start_with_an_underscore_or_a_dash() {
    // CSS identifiers may open with `_`, or with `-` before a letter or `_`; a class written
    // so is a hook like any other, and is rejected when undocumented. A `-` before a digit
    // starts no identifier.
    let css = "._custom, .-lead, .-_x, .-9 {}";

    let hooks: BTreeSet<String> = collect_selectors(css)
        .iter()
        .flat_map(|selector| collect_hooks(selector))
        .collect();

    assert_eq!(
        hooks,
        ["._custom", ".-lead", ".-_x"].map(String::from).into_iter().collect()
    );
}
