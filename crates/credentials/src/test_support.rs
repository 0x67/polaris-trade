//! Test doubles: a `tracing` subscriber that collects events, for tests that
//! check what a log line holds and what it leaves out, fake lookup sources,
//! a field builder, a token store in memory, a fake clock and a scripted
//! renewal call.

use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    ffi::OsString,
    fmt::{Debug, Write as _},
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime},
};

use tracing::{
    Event, Level, Metadata, Subscriber,
    field::{Field, Visit},
    span,
};

use crate::{
    Attempt, Clock, CredentialError, Fields, Renew, RenewError, Secret, TokenStore, lookup::Sources,
};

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

/// A token store in memory whose next load or saves can be made to fail.
/// Clones share one store, so a test keeps a clone to look into the store a
/// renewal owns.
#[derive(Clone, Default)]
pub(crate) struct TestStore(Arc<StoreState>);

#[derive(Default)]
struct StoreState {
    stored: Mutex<BTreeMap<String, Fields>>,
    next_load_error: Mutex<Option<CredentialError>>,
    save_errors: Mutex<VecDeque<CredentialError>>,
    saves: AtomicUsize,
    on_save: Mutex<Option<Box<dyn Fn() + Send>>>,
}

impl TestStore {
    /// A store with `tokens` stored for `credential`.
    pub(crate) fn holding(credential: &str, tokens: Fields) -> Self {
        let store = Self::default();
        store
            .0
            .stored
            .lock()
            .expect("store lock")
            .insert(credential.to_owned(), tokens);
        store
    }

    /// A store whose next load returns `error`.
    pub(crate) fn failing_load(error: CredentialError) -> Self {
        let store = Self::default();
        *store.0.next_load_error.lock().expect("store lock") = Some(error);
        store
    }

    /// Makes the next saves fail with `errors`, in order.
    pub(crate) fn fail_saves(&self, errors: impl IntoIterator<Item = CredentialError>) {
        self.0
            .save_errors
            .lock()
            .expect("store lock")
            .extend(errors);
    }

    /// Runs `hook` at the start of every save.
    pub(crate) fn on_save(&self, hook: impl Fn() + Send + 'static) {
        *self.0.on_save.lock().expect("store lock") = Some(Box::new(hook));
    }

    /// How many saves were asked for, failed ones included.
    pub(crate) fn saves(&self) -> usize {
        self.0.saves.load(Ordering::SeqCst)
    }

    /// The tokens stored for `credential`.
    pub(crate) fn stored(&self, credential: &str) -> Option<Fields> {
        self.0
            .stored
            .lock()
            .expect("store lock")
            .get(credential)
            .cloned()
    }
}

impl TokenStore for TestStore {
    fn load(&self, credential: &str) -> Result<Option<Fields>, CredentialError> {
        if let Some(error) = self.0.next_load_error.lock().expect("store lock").take() {
            return Err(error);
        }
        Ok(self.stored(credential))
    }

    fn save(&self, credential: &str, tokens: &Fields) -> Result<(), CredentialError> {
        self.0.saves.fetch_add(1, Ordering::SeqCst);
        if let Some(hook) = &*self.0.on_save.lock().expect("store lock") {
            hook();
        }
        if let Some(error) = self.0.save_errors.lock().expect("store lock").pop_front() {
            return Err(error);
        }
        self.0
            .stored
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

    pub(crate) fn set(&self, time: SystemTime) {
        *self.0.lock().expect("clock lock") = time;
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

/// A renewal call that runs `call`, so a test scripts what the provider does.
pub(crate) fn scripted<F>(call: F) -> Scripted<F>
where
    F: FnMut(&mut Attempt<'_>) -> Result<Fields, RenewError>,
{
    Scripted(call)
}

pub(crate) struct Scripted<F>(F);

impl<F> Renew for Scripted<F>
where
    F: FnMut(&mut Attempt<'_>) -> Result<Fields, RenewError>,
{
    fn renew(&mut self, attempt: &mut Attempt<'_>) -> Result<Fields, RenewError> {
        (self.0)(attempt)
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
