//! How tracing-core decides whether a span reaches the default dispatcher of the thread that
//! starts it, which the trace case of `src/shift/pipeline_it_tests.rs` works around with a second
//! dispatcher.
//!
//! A binary of its own holding this one case: the behavior depends on how many dispatchers the
//! process holds, so no other case may register one beside it.
#![allow(clippy::expect_used)]

use std::{
    sync::{Arc, Mutex, PoisonError},
    thread,
};

use tracing::{Dispatch, Subscriber, span, subscriber::NoSubscriber};
use tracing_subscriber::{
    Layer,
    layer::{Context, SubscriberExt as _},
};

/// Name of the span started while the recording dispatcher is the only one in the process.
const SINGLE_DISPATCHER_SPAN: &str = "single_dispatcher_span";

/// Name of the span started once a second dispatcher is registered.
const TWO_DISPATCHERS_SPAN: &str = "two_dispatchers_span";

/// Names of the spans the dispatcher it is layered into created.
#[derive(Clone, Default)]
struct CreatedSpanNames(Arc<Mutex<Vec<&'static str>>>);

impl CreatedSpanNames {
    /// Number of created spans named `span_name`.
    fn count_spans(&self, span_name: &str) -> usize {
        // A poisoned lock still holds every name pushed before the panic.
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter(|created_name| **created_name == span_name)
            .count()
    }
}

impl<S: Subscriber> Layer<S> for CreatedSpanNames {
    fn on_new_span(&self, attributes: &span::Attributes<'_>, _: &span::Id, _: Context<'_, S>) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(attributes.metadata().name());
    }
}

/// While the recording dispatcher is the only one, the first thread to hit a callsite decides its
/// interest for every thread: a thread with no default hits it first, and the span is then lost
/// even on a thread whose default is the recording dispatcher. Registering a second dispatcher
/// rebuilds that cached interest, and from then on each start of a callsite, cached or fresh,
/// asks the default of its own thread.
#[test]
fn a_span_follows_the_first_thread_to_hit_its_callsite_only_while_one_dispatcher_exists() {
    let created_span_names = CreatedSpanNames::default();
    let recording_dispatch = Dispatch::new(tracing_subscriber::registry().with(created_span_names.clone()));

    start_span_without_then_with_default(&recording_dispatch, start_single_dispatcher_span);
    assert_eq!(
        created_span_names.count_spans(SINGLE_DISPATCHER_SPAN),
        0,
        "with one dispatcher the callsite keeps the interest of the thread that hit it first"
    );

    let _second_dispatch = Dispatch::new(NoSubscriber::default());
    start_span_without_then_with_default(&recording_dispatch, start_single_dispatcher_span);
    assert_eq!(
        created_span_names.count_spans(SINGLE_DISPATCHER_SPAN),
        1,
        "registering a second dispatcher rebuilds the interest a callsite cached under one dispatcher"
    );

    start_span_without_then_with_default(&recording_dispatch, start_two_dispatchers_span);
    assert_eq!(
        created_span_names.count_spans(TWO_DISPATCHERS_SPAN),
        1,
        "with two dispatchers the span reaches the default of the thread that starts it"
    );
}

/// Starts the span of `start_span` first on a thread with no default dispatcher, then on a thread
/// whose default is `dispatch`.
fn start_span_without_then_with_default(dispatch: &Dispatch, start_span: fn()) {
    thread::scope(|scope| {
        scope.spawn(start_span).join().expect("start the span with no default");
        scope
            .spawn(|| tracing::dispatcher::with_default(dispatch, start_span))
            .join()
            .expect("start the span under the recording default");
    });
}

/// The one callsite of [`SINGLE_DISPATCHER_SPAN`].
fn start_single_dispatcher_span() {
    drop(tracing::info_span!(SINGLE_DISPATCHER_SPAN));
}

/// The one callsite of [`TWO_DISPATCHERS_SPAN`].
fn start_two_dispatchers_span() {
    drop(tracing::info_span!(TWO_DISPATCHERS_SPAN));
}
