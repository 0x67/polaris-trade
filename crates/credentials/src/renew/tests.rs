use std::{
    cell::RefCell,
    collections::VecDeque,
    time::{Instant, UNIX_EPOCH},
};

use super::*;
use crate::{
    MemoryOnly, label,
    test_support::{FakeClock, TestStore, field},
};

/// When the test attempt runs, in Unix seconds.
const NOW_UNIX_SECONDS: u64 = 1_797_379_200;

fn now() -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(NOW_UNIX_SECONDS)
}

fn value(attempt: &Attempt<'_>, label: &str) -> Option<String> {
    attempt
        .field(label)
        .map(|field| field.value.expose().to_owned())
}

#[test]
fn field_reads_tokens_before_statics_expired_ones_included() {
    let mut statics = Fields::default();
    statics.insert(label::USERNAME, field("user-1", None));
    statics.insert(label::ACCESS, field("static-1", None));
    let mut tokens = Fields::default();
    tokens.insert(
        label::ACCESS,
        field("tok-1", Some(now() - Duration::from_hours(1))),
    );
    let timing = Timing::default();
    let mut clock = FakeClock::at(now());

    let with_tokens = Attempt {
        credential: "broker-data",
        statics: &statics,
        tokens: Some(&tokens),
        trigger: Trigger::Expiring,
        last_renewed: None,
        timing: &timing,
        store: &MemoryOnly,
        clock: &mut clock,
    };
    assert_eq!(value(&with_tokens, label::ACCESS).as_deref(), Some("tok-1"));
    assert_eq!(
        value(&with_tokens, label::USERNAME).as_deref(),
        Some("user-1")
    );
    assert_eq!(value(&with_tokens, label::PIN), None);

    let without_tokens = Attempt {
        tokens: None,
        ..with_tokens
    };
    assert_eq!(
        value(&without_tokens, label::ACCESS).as_deref(),
        Some("static-1")
    );
}

/// Runs `wait_for_approval` with the default timing on a fake clock, and
/// returns its result and how far the clock moved.
fn wait(
    probe: impl FnMut() -> Result<Probe<u32>, RenewError>,
) -> (Result<u32, RenewError>, Duration) {
    let statics = Fields::default();
    let timing = Timing::default();
    let mut clock = FakeClock::at(now());
    let mut attempt = Attempt {
        credential: "broker-data",
        statics: &statics,
        tokens: None,
        trigger: Trigger::NoToken,
        last_renewed: None,
        timing: &timing,
        store: &MemoryOnly,
        clock: &mut clock,
    };

    let result = wait_for_approval(&mut attempt, probe);
    let moved = clock
        .now()
        .duration_since(now())
        .expect("the clock only moves on");
    (result, moved)
}

#[test]
fn wait_for_approval_follows_the_probe() {
    assert_eq!(wait(|| Ok(Probe::Approved(7))), (Ok(7), Duration::ZERO));

    let mut answers = VecDeque::from([
        Probe::Pending,
        Probe::Pending,
        Probe::Pending,
        Probe::Approved(7),
    ]);
    assert_eq!(
        wait(move || Ok(answers.pop_front().expect("an answer"))),
        (Ok(7), Duration::from_secs(15))
    );

    assert_eq!(
        wait(|| Ok(Probe::Refused)),
        (Err(RenewError::ApprovalRefused), Duration::ZERO)
    );

    let request_failed = RenewError::Request { status: Some(503) };
    assert_eq!(
        wait(|| Err(request_failed.clone())),
        (Err(request_failed.clone()), Duration::ZERO)
    );

    // the whole limit passes on the fake clock, in no time on the wall clock
    let started = Instant::now();
    let (result, moved) = wait(|| Ok(Probe::Pending));
    assert!(started.elapsed() < Duration::from_secs(1));
    assert_eq!(
        result,
        Err(RenewError::ApprovalUnanswered {
            limit: Duration::from_mins(5)
        })
    );
    let latest = Duration::from_mins(5) + Duration::from_secs(5);
    assert!(
        (Duration::from_mins(5)..=latest).contains(&moved),
        "{moved:?}"
    );
}

/// An access token `value` expiring at `expires`.
fn access(value: &str, expires: SystemTime) -> Fields {
    let mut tokens = Fields::default();
    tokens.insert(label::ACCESS, field(value, Some(expires)));
    tokens
}

/// One row of `refresh_or_login`'s decision table.
struct Row {
    /// The expiry of the attempt's `refresh` field, `None` for no field.
    refresh_expires: Option<SystemTime>,
    /// What the refresh request returns.
    refreshed: Result<Fields, RenewError>,
    trigger: Trigger,
    /// How long ago the last renewal succeeded.
    renewed_ago: Option<Duration>,
    /// The access token in the store, expiring an hour after the attempt's.
    stored: Option<&'static str>,
}

/// A refreshable attempt whose refresh succeeds.
fn row() -> Row {
    Row {
        refresh_expires: Some(now() + Duration::from_hours(30 * 24)),
        refreshed: Ok(access("tok-refreshed", now() + Duration::from_hours(2))),
        trigger: Trigger::Expiring,
        renewed_ago: None,
        stored: None,
    }
}

/// The access token `refresh_or_login` returns for `row`, and the requests it
/// made.
fn decide(row: Row) -> (Result<String, RenewError>, Vec<&'static str>) {
    let access_expires = now() + Duration::from_mins(20);
    let mut tokens = access("tok-1", access_expires);
    if let Some(expires) = row.refresh_expires {
        tokens.insert(label::REFRESH, field("ref-1", Some(expires)));
    }
    let store = match row.stored {
        Some(value) => TestStore::holding(
            "broker-data",
            access(value, access_expires + Duration::from_hours(1)),
        ),
        None => TestStore::default(),
    };
    let statics = Fields::default();
    let timing = Timing::default();
    let mut clock = FakeClock::at(now());
    let mut attempt = Attempt {
        credential: "broker-data",
        statics: &statics,
        tokens: Some(&tokens),
        trigger: row.trigger,
        last_renewed: row.renewed_ago.map(|ago| now() - ago),
        timing: &timing,
        store: &store,
        clock: &mut clock,
    };
    let requests = RefCell::new(Vec::new());

    let result = refresh_or_login(
        &mut attempt,
        |_| {
            requests.borrow_mut().push("refresh");
            row.refreshed
        },
        |_| {
            requests.borrow_mut().push("login");
            Ok(access("tok-login", now() + Duration::from_hours(2)))
        },
    );

    let access = result.map(|fields| {
        let access = fields.get(label::ACCESS).expect("an access token");
        access.value.expose().to_owned()
    });
    (access, requests.into_inner())
}

/// A refresh the provider refuses, the last renewal `renewed_ago`.
fn refused_after(renewed_ago: Option<Duration>) -> Row {
    Row {
        refreshed: Err(RenewError::RefreshRefused),
        renewed_ago,
        ..row()
    }
}

/// No refresh field and a refused token, the last renewal `mins` ago.
fn token_refused_after(mins: u64) -> Row {
    Row {
        refresh_expires: None,
        trigger: Trigger::Refused,
        renewed_ago: Some(Duration::from_mins(mins)),
        ..row()
    }
}

#[test]
fn refresh_or_login_follows_its_decision_table() {
    let ago = |mins| Some(Duration::from_mins(mins));
    let refreshed = || Ok("tok-refreshed".to_owned());
    let logged_in = || Ok("tok-login".to_owned());
    let replaced = || Err(RenewError::SessionReplaced);
    let request_failed = RenewError::Request { status: Some(503) };
    let rows = [
        ("refreshed", row(), refreshed(), vec!["refresh"]),
        (
            "expired refresh",
            Row {
                refresh_expires: Some(now() - Duration::from_hours(1)),
                ..row()
            },
            logged_in(),
            vec!["login"],
        ),
        (
            "no refresh",
            Row {
                refresh_expires: None,
                ..row()
            },
            logged_in(),
            vec!["login"],
        ),
        (
            "newer stored",
            Row {
                stored: Some("tok-stored"),
                ..refused_after(None)
            },
            Ok("tok-stored".to_owned()),
            vec!["refresh"],
        ),
        (
            "refused, 11 min",
            refused_after(ago(11)),
            logged_in(),
            vec!["refresh", "login"],
        ),
        (
            "refused, 9 min",
            refused_after(ago(9)),
            replaced(),
            vec!["refresh"],
        ),
        (
            "token refused, 9 min",
            token_refused_after(9),
            replaced(),
            vec![],
        ),
        (
            "token refused, 11 min",
            token_refused_after(11),
            logged_in(),
            vec!["login"],
        ),
        (
            "refused, first",
            refused_after(None),
            logged_in(),
            vec!["refresh", "login"],
        ),
        (
            "refused, 10 min",
            refused_after(ago(10)),
            logged_in(),
            vec!["refresh", "login"],
        ),
        (
            "request failed",
            Row {
                refreshed: Err(request_failed.clone()),
                ..row()
            },
            Err(request_failed),
            vec!["refresh"],
        ),
    ];

    for (name, row, access, requests) in rows {
        assert_eq!(decide(row), (access, requests), "{name}");
    }
}
