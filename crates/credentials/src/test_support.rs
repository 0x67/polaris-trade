//! Test doubles: a `tracing` subscriber that collects events, for tests that
//! check what a log line holds and what it leaves out, fake lookup sources,
//! a field builder, a token store in memory and a fake clock.

use std::{
    collections::{BTreeMap, HashMap},
    ffi::OsString,
    fmt::{Debug, Write as _},
    path::Path,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime},
};

use tracing::{
    Event, Level, Metadata, Subscriber,
    field::{Field, Visit},
    span,
};

use crate::{Clock, CredentialError, Fields, Secret, TokenStore, lookup::Sources};

/// Sources with a fake environment of `env`, `dir` as the credentials
/// directory, and an empty Keychain.
pub(crate) fn sources(
    env: &[(&str, OsString)],
    dir: Option<&Path>,
) -> Sources<impl Fn(&str) -> Option<OsString> + use<>> {
    let env: HashMap<String, OsString> = env
        .iter()
        .map(|(name, value)| ((*name).to_owned(), value.clone()))
        .collect();
    Sources {
        env: move |name: &str| env.get(name).cloned(),
        credentials_dir: dir.map(Path::to_path_buf),
        keychain: |_| Ok(None),
    }
}

/// A field holding `value` that expires at `expires`. Named in full, as
/// `tracing` has a `Field` too.
pub(crate) fn field(value: &str, expires: Option<SystemTime>) -> crate::Field {
    crate::Field {
        value: Secret::new(value.to_owned()),
        expires,
    }
}

/// A token store in memory whose next load can be made to fail.
#[derive(Default)]
pub(crate) struct TestStore {
    stored: Mutex<BTreeMap<String, Fields>>,
    next_load_error: Mutex<Option<CredentialError>>,
}

impl TestStore {
    /// A store with `tokens` stored for `credential`.
    pub(crate) fn holding(credential: &str, tokens: Fields) -> Self {
        let store = Self::default();
        store
            .stored
            .lock()
            .expect("store lock")
            .insert(credential.to_owned(), tokens);
        store
    }

    /// A store whose next load returns `error`.
    pub(crate) fn failing_load(error: CredentialError) -> Self {
        let store = Self::default();
        *store.next_load_error.lock().expect("store lock") = Some(error);
        store
    }
}

impl TokenStore for TestStore {
    fn load(&self, credential: &str) -> Result<Option<Fields>, CredentialError> {
        if let Some(error) = self.next_load_error.lock().expect("store lock").take() {
            return Err(error);
        }
        Ok(self
            .stored
            .lock()
            .expect("store lock")
            .get(credential)
            .cloned())
    }

    fn save(&self, credential: &str, tokens: &Fields) -> Result<(), CredentialError> {
        self.stored
            .lock()
            .expect("store lock")
            .insert(credential.to_owned(), tokens.clone());
        Ok(())
    }
}

/// A clock that moves only when a test moves it or a renewal call sleeps.
/// Clones share one time.
#[derive(Clone)]
pub(crate) struct FakeClock(Arc<Mutex<SystemTime>>);

impl FakeClock {
    pub(crate) fn at(time: SystemTime) -> Self {
        Self(Arc::new(Mutex::new(time)))
    }

    pub(crate) fn advance(&self, by: Duration) {
        *self.0.lock().expect("clock lock") += by;
    }
}

impl Clock for FakeClock {
    fn now(&self) -> SystemTime {
        *self.0.lock().expect("clock lock")
    }

    fn sleep(&mut self, duration: Duration) {
        self.advance(duration);
    }
}

/// Runs `run` and returns its result with every event it logged: the level,
/// and the fields as `name=value` text in `Debug` form.
pub(crate) fn logged<T>(run: impl FnOnce() -> T) -> (T, Vec<(Level, String)>) {
    let events = Arc::new(Mutex::new(Vec::new()));
    let result = tracing::subscriber::with_default(Capture(Arc::clone(&events)), run);
    let events = events.lock().expect("capture lock").clone();
    (result, events)
}

struct Capture(Arc<Mutex<Vec<(Level, String)>>>);

struct FieldText(String);

impl Visit for FieldText {
    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        let _ = write!(self.0, "{}={value:?} ", field.name());
    }
}

impl Subscriber for Capture {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
        span::Id::from_u64(1)
    }

    fn record(&self, _: &span::Id, _: &span::Record<'_>) {}

    fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}

    fn event(&self, event: &Event<'_>) {
        let mut fields = FieldText(String::new());
        event.record(&mut fields);
        self.0
            .lock()
            .expect("capture lock")
            .push((*event.metadata().level(), fields.0));
    }

    fn enter(&self, _: &span::Id) {}

    fn exit(&self, _: &span::Id) {}
}
