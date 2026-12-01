//! The console's own stylesheet fills only the gaps Basecoat's components leave.
//!
//! Every class and data attribute a rule in `assets/app.css` selects on is either Basecoat's or
//! htmx's own, or a gap listed in [`DOCUMENTED_GAPS`] with the reason Basecoat cannot cover it.
//! A new hook therefore cannot land without being added here, where a reviewer sees the reason.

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

/// The hooks `selector` selects on: each class, as `.name`, and each attribute, as its name.
fn collect_hooks(selector: &str) -> BTreeSet<String> {
    let is_name_char = |character: char| character.is_ascii_alphanumeric() || character == '-' || character == '_';
    let mut hooks = BTreeSet::new();
    for (index, character) in selector.char_indices() {
        let start = match character {
            '.' | '[' => index + 1,
            _ => continue,
        };
        let name: String = selector[start..].chars().take_while(|&next| is_name_char(next)).collect();
        if name.chars().next().is_some_and(|first| first.is_ascii_alphabetic()) {
            hooks.insert(if character == '.' { format!(".{name}") } else { name });
        }
    }
    hooks
}

#[test]
fn stylesheet_selects_only_basecoat_htmx_and_documented_gap_hooks() {
    let allowed: BTreeSet<&str> = DOCUMENTED_GAPS.iter().map(|(hook, _)| *hook).chain(FOREIGN_HOOKS).collect();

    let used: BTreeSet<String> = collect_selectors(STYLESHEET)
        .iter()
        .flat_map(|selector| collect_hooks(selector))
        .collect();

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
    let css = "/* .commented */ .card > [data-x=\"1\"] .b, a:not(.c) { @apply mt-2 max-sm:block; color: red; }\n@layer components { .d::after {} }";

    let hooks: BTreeSet<String> = collect_selectors(css)
        .iter()
        .flat_map(|selector| collect_hooks(selector))
        .collect();

    assert_eq!(
        hooks,
        [".card", "data-x", ".b", ".c", ".d"].map(String::from).into_iter().collect()
    );
}
