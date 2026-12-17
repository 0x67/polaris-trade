use std::{
    collections::VecDeque,
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

use tracing::Level;

use super::*;
use crate::{
    CredentialConfig, MemoryOnly, Secret, WaitOutcome, label,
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
    credential_of("user-1", "pass-1", tokens, store)
}

fn credential_of<S>(
    username: &str,
    password: &str,
    tokens: Option<Fields>,
    store: S,
) -> Credential<S> {
    let mut statics = Fields::default();
    statics.insert(label::USERNAME, field(username, None));
    statics.insert(label::PASSWORD, field(password, None));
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

#[test]
fn newer_stored_tokens_are_published_without_a_renewal_call() {
    let clock = FakeClock::at(start());
    let store = TestStore::holding(NAME, access("tok-3", second_expiry()));
    let mut renewal = renewal(never_called(), store.clone(), &clock);

    let (_, events) = logged(|| poll_at(&mut renewal, &clock, first_due()));

    assert_eq!(
        read_access(&renewal.handle(), &clock).as_deref(),
        Some("tok-3")
    );
    let adopted = events_with(&events, "stored tokens adopted");
    assert_eq!(adopted.len(), 1, "{events:?}");
    let (level, fields) = adopted[0];
    assert_eq!(*level, Level::INFO);
    let expires_unix = format!("expires_unix={}", unix_seconds(second_expiry()));
    assert!(fields.contains(&expires_unix), "{fields}");
    assert_eq!(store.saves(), 0);
}

#[test]
fn equal_or_older_stored_tokens_still_renew() {
    for stored_expiry in [first_expiry(), first_expiry() - Duration::from_mins(1)] {
        let clock = FakeClock::at(start());
        let store = TestStore::holding(NAME, access("tok-0", stored_expiry));
        let calls = Arc::new(AtomicUsize::new(0));
        let mut renewal = renewal(returns_tok_2(Arc::clone(&calls)), store, &clock);

        poll_at(&mut renewal, &clock, first_due());

        assert_eq!(calls.load(Ordering::SeqCst), 1, "{stored_expiry:?}");
        assert_eq!(
            read_access(&renewal.handle(), &clock).as_deref(),
            Some("tok-2")
        );
    }
}

#[test]
fn failed_reread_still_renews() {
    let clock = FakeClock::at(start());
    let store =
        TestStore::failing_load(keychain_failure(KeychainFailure::Unreachable { exit: 36 }));
    let calls = Arc::new(AtomicUsize::new(0));
    let mut renewal = renewal(returns_tok_2(Arc::clone(&calls)), store, &clock);

    let (_, events) = logged(|| poll_at(&mut renewal, &clock, first_due()));

    let warnings: Vec<_> = events
        .iter()
        .filter(|(level, _)| *level == Level::WARN)
        .collect();
    assert_eq!(warnings.len(), 1, "{events:?}");
    assert!(warnings[0].1.contains("re-read failed"), "{warnings:?}");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        read_access(&renewal.handle(), &clock).as_deref(),
        Some("tok-2")
    );
}

#[test]
fn retried_save_adopts_newer_stored_tokens_instead_of_overwriting_them() {
    let clock = FakeClock::at(start());
    let store = TestStore::default();
    store.fail_saves([keychain_failure(KeychainFailure::Exit { exit: Some(1) })]);
    let mut renewal = renewal(returns_tok_2(Arc::default()), store.clone(), &clock);
    poll_at(&mut renewal, &clock, first_due());

    let newer = access("tok-3", second_expiry() + Duration::from_hours(1));
    store.save(NAME, &newer).expect("another process saves");
    poll_at(&mut renewal, &clock, first_due() + Duration::from_mins(1));

    assert_eq!(
        read_access(&renewal.handle(), &clock).as_deref(),
        Some("tok-3")
    );
    assert_eq!(store.saves(), 2);
    let stored = store.stored(NAME).expect("the other process's tokens");
    assert_eq!(
        stored.get(label::ACCESS).map(|f| f.value.expose()),
        Some("tok-3")
    );
}

#[test]
fn expiry_is_logged_once_per_generation() {
    let clock = FakeClock::at(start());
    let short_expiry = first_expiry() + Duration::from_mins(14);
    let mut results = VecDeque::from([
        Err(request_failed()),
        Err(request_failed()),
        Err(request_failed()),
        Err(request_failed()),
        Ok(access("tok-2", short_expiry)),
        Err(request_failed()),
        Err(request_failed()),
    ]);
    let renew = scripted(move |_| results.pop_front().expect("a scripted result"));
    let mut renewal = renewal(renew, TestStore::default(), &clock);

    // the polls after the first expiry come after each backoff
    let polls = [0, 1, 2, 4].map(|mins| first_expiry() + Duration::from_mins(mins));
    let ((), events) = logged(|| {
        poll_at(&mut renewal, &clock, first_due());
        for at in polls {
            poll_at(&mut renewal, &clock, at);
        }
        poll_at(&mut renewal, &clock, short_expiry);
        poll_at(&mut renewal, &clock, short_expiry + Duration::from_mins(1));
    });

    let expired = events_with(&events, "credential expired");
    assert_eq!(expired.len(), 2, "{events:?}");
    for (level, fields) in expired {
        assert_eq!(*level, Level::ERROR);
        assert!(fields.contains("credential=broker-data"), "{fields}");
    }
}

#[test]
fn no_event_holds_a_field_value() {
    let clock = FakeClock::at(start());
    let store = TestStore::default();
    store.fail_saves([keychain_failure(KeychainFailure::Exit { exit: Some(1) })]);
    let short_expiry = first_due() + Duration::from_mins(10);
    let mut results = VecDeque::from([
        Ok(access("tok-SECRET-2", short_expiry)),
        Err(request_failed()),
        Err(request_failed()),
    ]);
    let renew = scripted(move |_| results.pop_front().expect("a scripted result"));
    let credential = credential_of(
        "user-SECRET",
        "pass-SECRET",
        Some(access("tok-SECRET", first_expiry())),
        store,
    );
    let mut renewal =
        Renewal::with_clock(credential, renew, Timing::default(), clock.clone()).expect("timing");
    let handle = renewal.handle();

    let (read_error, events) = logged(|| {
        poll_at(&mut renewal, &clock, first_due());
        poll_at(&mut renewal, &clock, first_due() + Duration::from_mins(1));
        poll_at(&mut renewal, &clock, first_due() + Duration::from_mins(5));
        poll_at(&mut renewal, &clock, short_expiry + Duration::from_mins(1));
        handle.read(clock.now()).expect_err("expired")
    });

    for message in [
        "token save failed",
        "credential renewed",
        "renewal failed",
        "credential expired",
    ] {
        assert!(
            !events_with(&events, message).is_empty(),
            "{message} not logged"
        );
    }
    for (_, fields) in &events {
        assert!(!fields.contains("SECRET"), "{fields}");
    }
    assert!(!read_error.to_string().contains("SECRET"), "{read_error}");
}

/// Tokens a renewal thread publishes, valid for two hours from now.
fn fresh_tokens() -> Fields {
    access("tok-2", SystemTime::now() + Duration::from_hours(2))
}

#[test]
fn spawned_thread_publishes_and_wait_ready_returns() {
    let renew = scripted(|_| Ok(fresh_tokens()));
    let renewal = Renewal::new(credential(None, MemoryOnly), renew, Timing::default())
        .expect("default timing");
    let handle = renewal.handle();
    let _renewal_thread = renewal.spawn().expect("spawn");

    // stop the wait after 2 s, so a thread that never publishes fails the test
    let stop = AtomicBool::new(false);
    let outcome = thread::scope(|scope| {
        let waiter = scope.spawn(|| handle.wait_ready(&stop));
        let deadline = Instant::now() + Duration::from_secs(2);
        while !waiter.is_finished() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }
        stop.store(true, Ordering::Relaxed);
        waiter.join().expect("waiter")
    });

    assert_eq!(outcome, WaitOutcome::Ready);
    let current = handle.read(SystemTime::now()).expect("published");
    assert_eq!(
        current.field(label::ACCESS).map(Secret::expose),
        Some("tok-2")
    );
}

#[test]
fn renewal_thread_is_named_after_the_credential() {
    let (sender, names) = mpsc::channel();
    let renew = scripted(move |_| {
        let name = thread::current().name().map(str::to_owned);
        sender.send(name).expect("the test receives");
        Ok(fresh_tokens())
    });
    let renewal = Renewal::new(credential(None, MemoryOnly), renew, Timing::default())
        .expect("default timing");
    let _renewal_thread = renewal.spawn().expect("spawn");

    let name = names
        .recv_timeout(Duration::from_secs(2))
        .expect("a renewal call");
    assert_eq!(name.as_deref(), Some("renew-broker-data"));
}

#[test]
fn spawned_thread_renews_when_due() {
    let (sender, calls) = mpsc::channel();
    let renew = scripted(move |_| {
        sender.send(()).expect("the test receives");
        Ok(fresh_tokens())
    });
    let timing = Timing {
        check_interval: Duration::from_millis(50),
        ..Timing::default()
    };
    // a 600 ms token is due at half its lifetime
    let stored = access("tok-1", SystemTime::now() + Duration::from_millis(600));
    let renewal =
        Renewal::new(credential(Some(stored), MemoryOnly), renew, timing).expect("timing");
    let _renewal_thread = renewal.spawn().expect("spawn");

    calls
        .recv_timeout(Duration::from_secs(2))
        .expect("a renewal within 2 s");
}

#[test]
fn dropping_the_thread_handle_stops_an_idle_thread() {
    let held = Arc::new(());
    let in_renew = Arc::clone(&held);
    let renew = scripted(move |_| {
        unreachable!(
            "no renewal is due, {} holders",
            Arc::strong_count(&in_renew)
        )
    });
    let renewal = Renewal::new(
        credential(Some(fresh_tokens()), MemoryOnly),
        renew,
        Timing::default(),
    )
    .expect("default timing");
    let renewal_thread = renewal.spawn().expect("spawn");

    // let the thread poll once and park for its one-minute check interval
    thread::sleep(Duration::from_millis(100));
    drop(renewal_thread);

    let deadline = Instant::now() + Duration::from_secs(1);
    while Arc::strong_count(&held) > 1 && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(Arc::strong_count(&held), 1);
}
