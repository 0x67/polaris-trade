use std::{
    collections::VecDeque,
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use tracing::Level;

use super::*;
use crate::{
    CredentialConfig, MemoryOnly, label,
    test_support::{FakeClock, TestStore, field, logged, scripted},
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

fn keychain_failure(failure: KeychainFailure) -> CredentialError {
    CredentialError::Keychain {
        service: "polaris.tokens",
        account: NAME.to_owned(),
        failure,
    }
}

fn events_with<'a>(events: &'a [(Level, String)], message: &str) -> Vec<&'a (Level, String)> {
    events
        .iter()
        .filter(|(_, fields)| fields.contains(message))
        .collect()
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
fn failed_save_publishes_and_retries_at_next_poll() {
    let clock = FakeClock::at(start());
    let store = TestStore::default();
    store.fail_saves([keychain_failure(KeychainFailure::Exit { exit: Some(1) })]);
    let calls = Arc::new(AtomicUsize::new(0));
    let mut renewal = renewal(returns_tok_2(Arc::clone(&calls)), store.clone(), &clock);

    let (_, events) = logged(|| poll_at(&mut renewal, &clock, first_due()));

    assert_eq!(
        read_access(&renewal.handle(), &clock).as_deref(),
        Some("tok-2")
    );
    let failures = events_with(&events, "token save failed");
    assert_eq!(failures.len(), 1, "{events:?}");
    assert_eq!(failures[0].0, Level::ERROR);
    assert!(store.stored(NAME).is_none());

    poll_at(&mut renewal, &clock, first_due() + Duration::from_mins(1));
    assert_eq!(store.saves(), 2);
    let stored = store.stored(NAME).expect("saved at the retry");
    let access = stored.get(label::ACCESS).expect("access");
    assert_eq!(access.value.expose(), "tok-2");

    poll_at(&mut renewal, &clock, first_due() + Duration::from_mins(2));
    assert_eq!(store.saves(), 2);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn too_long_save_is_not_retried() {
    let clock = FakeClock::at(start());
    let store = TestStore::default();
    store.fail_saves([keychain_failure(KeychainFailure::TooLong {
        len: 4_000,
        limit: 3_840,
    })]);
    let mut renewal = renewal(returns_tok_2(Arc::default()), store.clone(), &clock);

    let (_, events) = logged(|| poll_at(&mut renewal, &clock, first_due()));

    assert_eq!(
        read_access(&renewal.handle(), &clock).as_deref(),
        Some("tok-2")
    );
    let warnings: Vec<_> = events
        .iter()
        .filter(|(level, _)| *level == Level::WARN)
        .collect();
    assert_eq!(warnings.len(), 1, "{events:?}");
    assert!(warnings[0].1.contains("memory only"), "{warnings:?}");

    poll_at(&mut renewal, &clock, first_due() + Duration::from_mins(1));
    assert_eq!(store.saves(), 1);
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
fn one_event_per_state_change_and_none_per_read() {
    let clock = FakeClock::at(start());
    let mut results = VecDeque::from([Ok(access("tok-2", second_expiry())), Err(request_failed())]);
    let renew = scripted(move |_| results.pop_front().expect("a scripted result"));
    let mut renewal = renewal(renew, TestStore::default(), &clock);
    let handle = renewal.handle();
    let next_due = second_expiry() - Duration::from_mins(30);

    let ((), events) = logged(|| {
        poll_at(&mut renewal, &clock, first_due());
        for _ in 0..100 {
            handle.read(clock.now()).expect("renewed fields");
        }
        poll_at(&mut renewal, &clock, next_due);
    });

    let expires_unix = format!("expires_unix={}", unix_seconds(second_expiry()));
    let retry_unix = format!(
        "retry_unix={}",
        unix_seconds(next_due + Duration::from_secs(15))
    );
    let expected = [
        (Level::INFO, vec!["renewal started", "trigger=Expiring"]),
        (
            Level::INFO,
            vec!["credential renewed", expires_unix.as_str()],
        ),
        (Level::INFO, vec!["renewal started", "trigger=Expiring"]),
        (
            Level::WARN,
            vec![
                "renewal failed",
                "error=request failed, HTTP status Some(503)",
                retry_unix.as_str(),
            ],
        ),
    ];
    assert_eq!(events.len(), expected.len(), "{events:?}");
    for ((level, fields), (expected_level, parts)) in events.iter().zip(&expected) {
        assert_eq!(level, expected_level, "{fields}");
        for part in parts.iter().chain(&["credential=broker-data"]) {
            assert!(fields.contains(part), "{part} not in {fields}");
        }
    }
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

#[test]
fn replaced_session_is_logged_as_another_session() {
    let clock = FakeClock::at(start());
    let mut renewal = renewal(
        scripted(|_| Err(RenewError::SessionReplaced)),
        TestStore::default(),
        &clock,
    );

    let (_, events) = logged(|| poll_at(&mut renewal, &clock, first_due()));

    let failures = events_with(&events, "renewal failed");
    assert_eq!(failures.len(), 1, "{events:?}");
    let (level, fields) = failures[0];
    assert_eq!(*level, Level::ERROR);
    assert!(
        fields.contains("error=another session on the same account and platform may be active"),
        "{fields}"
    );
    let retry_unix = unix_seconds(first_due() + Duration::from_mins(15));
    assert!(
        fields.contains(&format!("retry_unix={retry_unix}")),
        "{fields}"
    );
}
