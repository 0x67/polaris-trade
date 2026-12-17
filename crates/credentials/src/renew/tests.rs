use std::{
    collections::VecDeque,
    time::{Instant, UNIX_EPOCH},
};

use super::*;
use crate::{
    label,
    test_support::{FakeClock, field},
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
        timing: &timing,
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
        timing: &timing,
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
