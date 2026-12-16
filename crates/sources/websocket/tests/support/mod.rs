//! A `tracing` subscriber that records every field of every event, so a test
//! can check what a log line would print.

use std::{
    fmt,
    sync::{Arc, Mutex},
};

use tracing::{
    Event, Metadata, Subscriber,
    field::{Field, Visit},
    span,
};

/// One event: each field's name and the text a log line would print for it.
#[derive(Debug)]
pub struct CapturedEvent {
    /// Name and printed value of each field, `message` included.
    pub fields: Vec<(String, String)>,
}

impl CapturedEvent {
    /// Text of the field `name`, if the event has it.
    pub fn field(&self, name: &str) -> Option<&str> {
        self.fields
            .iter()
            .find(|(field, _)| field == name)
            .map(|(_, value)| value.as_str())
    }
}

#[derive(Default)]
struct FieldVisitor {
    fields: Vec<(String, String)>,
}

impl Visit for FieldVisitor {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.fields
            .push((field.name().to_string(), format!("{value:?}")));
    }
}

/// Records events only; the code under test opens no span.
#[derive(Clone, Default)]
struct CapturingSubscriber {
    events: Arc<Mutex<Vec<CapturedEvent>>>,
}

impl Subscriber for CapturingSubscriber {
    fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _span: &span::Attributes<'_>) -> span::Id {
        span::Id::from_u64(1)
    }

    fn record(&self, _span: &span::Id, _values: &span::Record<'_>) {}

    fn record_follows_from(&self, _span: &span::Id, _follows: &span::Id) {}

    fn event(&self, event: &Event<'_>) {
        let mut visitor = FieldVisitor::default();
        event.record(&mut visitor);
        self.events
            .lock()
            .expect("captured events")
            .push(CapturedEvent {
                fields: visitor.fields,
            });
    }

    fn enter(&self, _span: &span::Id) {}

    fn exit(&self, _span: &span::Id) {}
}

/// Run `f` with the capturing subscriber on this thread, and return its
/// result with the events it logged.
///
/// # Panics
///
/// When a thread panicked while holding the event list.
pub fn capture<R>(f: impl FnOnce() -> R) -> (R, Vec<CapturedEvent>) {
    let subscriber = CapturingSubscriber::default();
    let events = Arc::clone(&subscriber.events);
    let result = tracing::subscriber::with_default(subscriber, f);
    let events = std::mem::take(&mut *events.lock().expect("captured events"));
    (result, events)
}

/// The event whose message is `message`.
///
/// # Panics
///
/// When no event has that message.
pub fn event<'a>(events: &'a [CapturedEvent], message: &str) -> &'a CapturedEvent {
    events
        .iter()
        .find(|event| event.field("message") == Some(message))
        .unwrap_or_else(|| panic!("no event {message:?} in {events:?}"))
}

/// Fail when any field of any event contains one of `secrets`.
///
/// # Panics
///
/// On the first field that holds a secret.
pub fn assert_no_secret(events: &[CapturedEvent], secrets: &[&str]) {
    for event in events {
        for (name, value) in &event.fields {
            for secret in secrets {
                assert!(!value.contains(secret), "{secret} in field {name}: {value}");
            }
        }
    }
}
