use std::{
    sync::Barrier,
    thread,
    time::{Instant, UNIX_EPOCH},
};

use tracing::Level;

use super::*;
use crate::{
    Credential, CredentialConfig, MemoryOnly, Renewal, Timing, label,
    test_support::{FakeClock, field, logged, scripted},
};

/// Expiry of the access token in [`expiry`], in Unix seconds.
const EXPIRES_UNIX_SECONDS: u64 = 1_797_379_200;

fn expiry() -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(EXPIRES_UNIX_SECONDS)
}

fn handle() -> CredentialHandle {
    let mut statics = Fields::default();
    statics.insert(label::USERNAME, field("user-1", None));
    statics.insert(label::PASSWORD, field("pass-1", None));
    CredentialHandle::new("broker-data".to_owned(), Arc::new(statics))
}

fn access(value: &str, expires: Option<SystemTime>) -> Fields {
    let mut tokens = Fields::default();
    tokens.insert(label::ACCESS, field(value, expires));
    tokens
}

/// When the tests publish: an hour before [`expiry`].
fn published_at() -> SystemTime {
    expiry() - Duration::from_hours(1)
}

/// A read at a time no test token has expired by.
fn before_expiry() -> SystemTime {
    expiry() - Duration::from_secs(1)
}

fn names_the_credential(error: &CredentialError) -> bool {
    match error {
        CredentialError::LoginInProgress { credential }
        | CredentialError::Refused { credential }
        | CredentialError::Expired { credential } => credential == "broker-data",
        _ => false,
    }
}

fn exposed(current: &Current, label: &str) -> Option<String> {
    current
        .field(label)
        .map(|secret| secret.expose().to_owned())
}

#[test]
fn reads_say_login_in_progress_until_the_first_publish() {
    let handle = handle();

    let error = handle.read(before_expiry()).expect_err("no token yet");
    assert!(
        matches!(error, CredentialError::LoginInProgress { .. }) && names_the_credential(&error),
        "{error:?}"
    );

    handle.publish(access("tok-1", Some(expiry())), published_at());

    let current = handle.read(before_expiry()).expect("published");
    assert_eq!(exposed(&current, label::ACCESS).as_deref(), Some("tok-1"));
    assert_eq!(
        exposed(&current, label::USERNAME).as_deref(),
        Some("user-1")
    );
}

#[test]
fn token_field_is_read_before_a_static_field_of_the_same_label() {
    let handle = handle();
    let mut tokens = access("tok-1", None);
    tokens.insert(label::PASSWORD, field("session-pass", None));
    handle.publish(tokens, published_at());

    let current = handle.read(before_expiry()).expect("published");

    assert_eq!(
        exposed(&current, label::PASSWORD).as_deref(),
        Some("session-pass")
    );
}

#[test]
fn reads_fail_with_the_name_after_expiry() {
    let handle = handle();
    let mut tokens = access("tok-1", Some(expiry()));
    tokens.insert(
        label::REFRESH,
        field("ref-1", Some(expiry() + Duration::from_hours(1))),
    );
    handle.publish(tokens, published_at());
    let second = Duration::from_secs(1);

    assert!(handle.read(expiry() - second).is_ok());
    for now in [expiry(), expiry() + second] {
        let error = handle.read(now).expect_err("expired");
        assert!(
            matches!(error, CredentialError::Expired { .. }) && names_the_credential(&error),
            "{now:?}: {error:?}"
        );
    }
}

#[test]
fn fields_without_expiry_never_expire() {
    let handle = handle();
    handle.publish(access("tok-1", None), published_at());

    let year_later = expiry() + Duration::from_hours(365 * 24);

    assert!(handle.read(year_later).is_ok());
}

#[test]
fn report_refused_fails_reads_with_the_name() {
    let handle = handle();
    handle.publish(access("tok-1", None), published_at());
    let current = handle.read(before_expiry()).expect("published");

    handle.report_refused(&current);

    let error = handle.read(before_expiry()).expect_err("refused");
    assert!(
        matches!(error, CredentialError::Refused { .. }) && names_the_credential(&error),
        "{error:?}"
    );
}

#[test]
fn a_report_about_an_older_generation_is_ignored() {
    let handle = handle();
    handle.publish(access("tok-1", None), published_at());
    let old = handle.read(before_expiry()).expect("generation 1");
    handle.publish(access("tok-2", None), published_at());

    handle.report_refused(&old);

    let current = handle.read(before_expiry()).expect("generation 2");
    assert_eq!(current.generation, 2);
    assert_eq!(exposed(&current, label::ACCESS).as_deref(), Some("tok-2"));
}

#[test]
fn one_refused_event_per_generation() {
    let handle = handle();
    handle.publish(access("tok-1", None), published_at());
    let current = handle.read(before_expiry()).expect("published");

    let ((), events) = logged(|| {
        handle.report_refused(&current);
        handle.report_refused(&current);
    });

    assert_eq!(events.len(), 1, "{events:?}");
    let (level, fields) = &events[0];
    assert_eq!(*level, Level::WARN);
    assert!(
        fields.contains("token refused") && fields.contains("credential=broker-data"),
        "{fields}"
    );
    assert!(!fields.contains("tok-1"), "{fields}");
}

#[test]
fn a_publish_clears_a_refusal() {
    let handle = handle();
    handle.publish(access("tok-1", None), published_at());
    let refused = handle.read(before_expiry()).expect("generation 1");
    handle.report_refused(&refused);

    handle.publish(access("tok-2", None), published_at());

    let current = handle.read(before_expiry()).expect("generation 2");
    assert_eq!(exposed(&current, label::ACCESS).as_deref(), Some("tok-2"));
}

#[test]
fn wait_ready_returns_stopped_when_stop_is_set() {
    let handle = handle();

    let stop = AtomicBool::new(true);
    assert_eq!(handle.wait_ready(&stop), WaitOutcome::Stopped);

    let stop = Arc::new(AtomicBool::new(false));
    let setter = {
        let stop = Arc::clone(&stop);
        thread::spawn(move || {
            thread::sleep(Duration::from_millis(100));
            stop.store(true, Ordering::Relaxed);
        })
    };
    let started = Instant::now();

    assert_eq!(handle.wait_ready(&stop), WaitOutcome::Stopped);
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "{:?}",
        started.elapsed()
    );
    setter.join().expect("setter");
}

/// Publishes `tokens` from another thread after 50 ms.
fn publish_later(handle: &CredentialHandle, tokens: Fields) -> thread::JoinHandle<()> {
    let handle = handle.clone();
    thread::spawn(move || {
        thread::sleep(Duration::from_millis(50));
        handle.publish(tokens, published_at());
    })
}

#[test]
fn wait_ready_returns_ready_on_publish() {
    let stop = AtomicBool::new(false);

    let first = handle();
    let publisher = publish_later(&first, access("tok-1", None));
    let started = Instant::now();
    assert_eq!(first.wait_ready(&stop), WaitOutcome::Ready);
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "{:?}",
        started.elapsed()
    );
    publisher.join().expect("publisher");

    let refused = handle();
    refused.publish(access("tok-1", None), published_at());
    let current = refused.read(before_expiry()).expect("generation 1");
    refused.report_refused(&current);
    let publisher = publish_later(&refused, access("tok-2", None));
    assert_eq!(refused.wait_ready(&stop), WaitOutcome::Ready);
    // `Ready` before the publish would leave generation 1 refused here
    assert_eq!(
        refused.read(SystemTime::now()).expect("ready").generation,
        2
    );
    publisher.join().expect("publisher");
}

#[test]
fn a_poisoned_lock_still_reads() {
    let handle = handle();
    handle.publish(access("tok-1", None), published_at());
    let holder = handle.clone();

    let panicked = thread::spawn(move || {
        let _state = holder.shared.state.lock().expect("unpoisoned");
        panic!("poison the state lock");
    })
    .join();

    assert!(panicked.is_err() && handle.shared.state.is_poisoned());
    let current = handle
        .read(before_expiry())
        .expect("read through the poison");
    assert_eq!(exposed(&current, label::ACCESS).as_deref(), Some("tok-1"));
}

#[test]
fn read_returns_old_fields_while_a_renewal_is_in_progress() {
    let entered = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    let renew = scripted({
        let (entered, release) = (Arc::clone(&entered), Arc::clone(&release));
        move |_| {
            entered.wait();
            release.wait();
            Ok(access("tok-2", Some(expiry())))
        }
    });
    let credential = Credential {
        config: CredentialConfig {
            name: "broker-data".to_owned(),
            provider: "broker".to_owned(),
            account: "acct-7".to_owned(),
            static_fields: Vec::new(),
        },
        statics: Arc::new(Fields::default()),
        tokens: Some(access("tok-1", Some(expiry()))),
        store: MemoryOnly,
    };
    let clock = FakeClock::at(published_at());
    let mut renewal = Renewal::with_clock(credential, renew, Timing::default(), clock.clone())
        .expect("default timing");
    let handle = renewal.handle();
    // published an hour before the expiry, so due half an hour before it
    let due = expiry() - Duration::from_mins(30);
    clock.set(due);

    let during = thread::scope(|scope| {
        let polling = scope.spawn(|| renewal.poll(due));
        entered.wait();
        let during = handle
            .read(due)
            .ok()
            .and_then(|current| exposed(&current, label::ACCESS));
        release.wait();
        polling.join().expect("poll");
        during
    });

    assert_eq!(during.as_deref(), Some("tok-1"));
    let after = handle.read(due).expect("generation 2");
    assert_eq!(exposed(&after, label::ACCESS).as_deref(), Some("tok-2"));
}
