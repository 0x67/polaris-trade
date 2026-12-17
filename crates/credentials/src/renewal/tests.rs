use std::{
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use super::*;
use crate::{
    CredentialConfig, MemoryOnly, label,
    test_support::{FakeClock, TestStore, field, scripted},
};

const NAME: &str = "broker-data";

/// When each test starts and the stored tokens were published, in Unix
/// seconds.
const START_UNIX_SECONDS: u64 = 1_797_379_200;

fn start() -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(START_UNIX_SECONDS)
}

/// When the stored access token `tok-1` expires.
fn first_expiry() -> SystemTime {
    start() + Duration::from_mins(150)
}

/// When the stored tokens are due: the 30-minute margin before
/// [`first_expiry`], two hours after [`start`].
fn first_due() -> SystemTime {
    first_expiry() - Duration::from_mins(30)
}

/// When the access token the renewal call returns expires.
fn second_expiry() -> SystemTime {
    first_due() + Duration::from_hours(2)
}

fn refresh_expiry() -> SystemTime {
    start() + Duration::from_hours(30 * 24)
}

fn credential<S>(tokens: Option<Fields>, store: S) -> Credential<S> {
    let mut statics = Fields::default();
    statics.insert(label::USERNAME, field("user-1", None));
    statics.insert(label::PASSWORD, field("pass-1", None));
    statics.insert(label::PIN, field("123456", None));
    Credential {
        config: CredentialConfig {
            name: NAME.to_owned(),
            provider: "broker".to_owned(),
            account: "acct-7".to_owned(),
            static_fields: Vec::new(),
        },
        statics: Arc::new(statics),
        tokens,
        store,
    }
}

fn access(value: &str, expires: SystemTime) -> Fields {
    let mut tokens = Fields::default();
    tokens.insert(label::ACCESS, field(value, Some(expires)));
    tokens
}

/// A renewal of the stored tokens `tok-1` and `ref-1`, published at the
/// clock's time.
fn renewal<R: Renew>(
    renew: R,
    store: TestStore,
    clock: &FakeClock,
) -> Renewal<R, TestStore, FakeClock> {
    let mut tokens = access("tok-1", first_expiry());
    tokens.insert(label::REFRESH, field("ref-1", Some(refresh_expiry())));
    Renewal::with_clock(
        credential(Some(tokens), store),
        renew,
        Timing::default(),
        clock.clone(),
    )
    .expect("default timing")
}

/// Moves the clock to `now` and polls there.
fn poll_at<R: Renew>(
    renewal: &mut Renewal<R, TestStore, FakeClock>,
    clock: &FakeClock,
    now: SystemTime,
) -> SystemTime {
    clock.set(now);
    renewal.poll(now)
}

/// The access token a read at the clock's time returns.
fn read_access(handle: &CredentialHandle, clock: &FakeClock) -> Option<String> {
    let current = handle.read(clock.now()).ok()?;
    current
        .field(label::ACCESS)
        .map(|value| value.expose().to_owned())
}

/// A renewal call that returns `tok-2`, expiring at [`second_expiry`], and
/// counts its calls.
fn returns_tok_2(calls: Arc<AtomicUsize>) -> impl Renew {
    scripted(move |_| {
        calls.fetch_add(1, Ordering::SeqCst);
        Ok(access("tok-2", second_expiry()))
    })
}

fn never_called() -> impl Renew {
    scripted(|_| unreachable!("no renewal is due"))
}

/// A renewal call that records each attempt's trigger and returns `tok-2`.
fn records_triggers(triggers: Arc<Mutex<Vec<Trigger>>>) -> impl Renew {
    scripted(move |attempt| {
        triggers.lock().expect("triggers").push(attempt.trigger());
        Ok(access("tok-2", second_expiry()))
    })
}

fn request_failed() -> RenewError {
    RenewError::Request { status: Some(503) }
}

#[test]
fn margin_must_exceed_the_approval_limit() {
    let timing = |margin| Timing {
        margin,
        approval_limit: Duration::from_mins(5),
        ..Timing::default()
    };

    let refused = Renewal::new(
        credential(None, MemoryOnly),
        never_called(),
        timing(Duration::from_mins(5)),
    );
    assert!(matches!(
        &refused,
        Err(CredentialError::Timing { credential }) if credential == NAME
    ));

    let accepted = Renewal::new(
        credential(None, MemoryOnly),
        never_called(),
        timing(Duration::from_mins(5) + Duration::from_secs(1)),
    );
    assert!(accepted.is_ok());
}

#[test]
fn renewal_passes_every_field_and_publishes_returned_expiries() {
    let clock = FakeClock::at(start());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let renew = scripted({
        let seen = Arc::clone(&seen);
        move |attempt| {
            let labels = [
                label::USERNAME,
                label::PASSWORD,
                label::PIN,
                label::ACCESS,
                label::REFRESH,
            ];
            seen.lock().expect("seen").push(labels.map(|label| {
                attempt
                    .field(label)
                    .map(|field| field.value.expose().to_owned())
            }));
            Ok(access("tok-2", second_expiry()))
        }
    });
    let mut renewal = renewal(renew, TestStore::default(), &clock);

    poll_at(&mut renewal, &clock, first_due());

    let expected =
        ["user-1", "pass-1", "123456", "tok-1", "ref-1"].map(|value| Some(value.to_owned()));
    assert_eq!(*seen.lock().expect("seen"), [expected]);
    assert_eq!(
        read_access(&renewal.handle(), &clock).as_deref(),
        Some("tok-2")
    );

    // the next renewal is due 30 minutes before the returned expiry
    let next_due = second_expiry() - Duration::from_mins(30);
    assert_eq!(
        poll_at(&mut renewal, &clock, next_due - Duration::from_secs(1)),
        next_due
    );
    assert_eq!(seen.lock().expect("seen").len(), 1);
}

#[test]
fn a_label_the_call_omits_keeps_its_value() {
    let clock = FakeClock::at(start());
    let store = TestStore::default();
    let mut renewal = renewal(returns_tok_2(Arc::default()), store.clone(), &clock);

    poll_at(&mut renewal, &clock, first_due());

    let stored = store.stored(NAME).expect("saved");
    let refresh = stored.get(label::REFRESH).expect("refresh kept");
    assert_eq!(refresh.value.expose(), "ref-1");
    assert_eq!(refresh.expires, Some(refresh_expiry()));
    let access = stored.get(label::ACCESS).expect("access");
    assert_eq!(access.value.expose(), "tok-2");
}

#[test]
fn tokens_are_saved_before_readers_see_them() {
    let clock = FakeClock::at(start());
    let store = TestStore::default();
    let mut renewal = renewal(returns_tok_2(Arc::default()), store.clone(), &clock);
    let read_in_save = Arc::new(Mutex::new(Vec::new()));
    store.on_save({
        let handle = renewal.handle();
        let clock = clock.clone();
        let read_in_save = Arc::clone(&read_in_save);
        move || {
            read_in_save
                .lock()
                .expect("reads")
                .push(read_access(&handle, &clock));
        }
    });

    poll_at(&mut renewal, &clock, first_due());

    assert_eq!(
        *read_in_save.lock().expect("reads"),
        [Some("tok-1".to_owned())]
    );
    assert_eq!(
        read_access(&renewal.handle(), &clock).as_deref(),
        Some("tok-2")
    );
}

#[test]
fn no_stored_token_renews_at_once() {
    let clock = FakeClock::at(start());
    let triggers = Arc::new(Mutex::new(Vec::new()));
    let mut renewal = Renewal::with_clock(
        credential(None, MemoryOnly),
        records_triggers(Arc::clone(&triggers)),
        Timing::default(),
        clock.clone(),
    )
    .expect("default timing");

    renewal.poll(start());

    assert_eq!(*triggers.lock().expect("triggers"), [Trigger::NoToken]);
}

#[test]
fn poll_asks_to_be_called_within_the_check_interval() {
    let clock = FakeClock::at(start());
    let mut renewal = renewal(never_called(), TestStore::default(), &clock);

    // due in two hours
    assert_eq!(
        poll_at(&mut renewal, &clock, start()),
        start() + Duration::from_mins(1)
    );
    assert_eq!(
        poll_at(&mut renewal, &clock, first_due() - Duration::from_secs(10)),
        first_due()
    );
}

#[test]
fn backoff_counts_from_the_end_of_the_call() {
    let clock = FakeClock::at(start());
    let calls = Arc::new(AtomicUsize::new(0));
    let renew = scripted({
        let calls = Arc::clone(&calls);
        move |attempt| {
            calls.fetch_add(1, Ordering::SeqCst);
            attempt.sleep(Duration::from_mins(5));
            Err(request_failed())
        }
    });
    let mut renewal = renewal(renew, TestStore::default(), &clock);
    let call_end = first_due() + Duration::from_mins(5);

    assert_eq!(
        poll_at(&mut renewal, &clock, first_due()),
        call_end + Duration::from_secs(15)
    );
    poll_at(&mut renewal, &clock, call_end + Duration::from_secs(10));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn failed_renewal_keeps_the_old_fields_readable() {
    let clock = FakeClock::at(start());
    let mut renewal = renewal(
        scripted(|_| Err(request_failed())),
        TestStore::default(),
        &clock,
    );

    poll_at(&mut renewal, &clock, first_due());

    assert_eq!(
        read_access(&renewal.handle(), &clock).as_deref(),
        Some("tok-1")
    );
}

#[test]
fn a_reported_refusal_renews_at_the_next_poll() {
    let clock = FakeClock::at(start());
    let triggers = Arc::new(Mutex::new(Vec::new()));
    let mut renewal = renewal(
        records_triggers(Arc::clone(&triggers)),
        TestStore::default(),
        &clock,
    );
    let handle = renewal.handle();

    let current = handle.read(start()).expect("stored tokens");
    handle.report_refused(&current);
    renewal.poll(start());

    assert_eq!(*triggers.lock().expect("triggers"), [Trigger::Refused]);
}
