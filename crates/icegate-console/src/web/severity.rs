//! How much a state asks of an operator, and the badge that says it.

use maud::{Markup, html};

/// How much a state asks of an operator: the three answers to "is anything stuck?".
///
/// Only a fault is drawn in the destructive colour, so red on any screen means something is
/// broken, never that something is merely waiting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Severity {
    /// Nothing waits and nothing is wrong.
    Settled,
    /// Something waits, or will be tried again, without anything being broken.
    Waiting,
    /// Something is broken, or its state could not be established.
    Fault,
}

impl Severity {
    /// The Basecoat badge variant: destructive for a fault, solid while something waits, quiet
    /// otherwise.
    #[must_use]
    pub const fn to_badge_variant(self) -> &'static str {
        match self {
            Self::Settled => "secondary",
            Self::Waiting => "primary",
            Self::Fault => "destructive",
        }
    }

    /// The `data-severity` value `.shift-arrow` in `assets/app.css` styles its line by.
    #[must_use]
    pub const fn to_attribute(self) -> &'static str {
        match self {
            Self::Settled => "settled",
            Self::Waiting => "waiting",
            Self::Fault => "fault",
        }
    }
}

/// Renders Basecoat's Badge reading `label`, in `severity`'s variant.
#[must_use]
pub fn render_severity_badge(severity: Severity, label: &str) -> Markup {
    html! {
        span class="badge" data-variant=(severity.to_badge_variant()) { (label) }
    }
}
