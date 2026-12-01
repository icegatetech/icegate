//! Rendering primitives shared by every console screen.

/// Pure formatting of sizes, times, and identifiers.
pub mod format;
/// Page numbering and the previous/next links.
pub mod pagination;
/// The single refreshable panel every screen renders.
pub mod panel;
/// How much a state asks of an operator, and its badge.
pub mod severity;
/// The full-document shell and the htmx-aware responder.
pub mod shell;
