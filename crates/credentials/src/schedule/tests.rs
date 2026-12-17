use std::{sync::Arc, time::UNIX_EPOCH};

use super::*;
use crate::{Fields, handle::Tokens, label, test_support::field};

/// When the test tokens are published, in Unix seconds.
const PUBLISHED_UNIX_SECONDS: u64 = 1_797_379_200;

fn published() -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(PUBLISHED_UNIX_SECONDS)
}

/// Tokens published at [`published`], one field per label and expiry.
fn tokens(expiries: &[(&str, Option<SystemTime>)]) -> Tokens {
    let mut fields = Fields::default();
    for (label, expires) in expiries {
        fields.insert(*label, field("tok-1", *expires));
    }
    Tokens {
        fields: Arc::new(fields),
        generation: 1,
        published_at: published(),
    }
}

/// When valid tokens with an access field that expires at `expiry` are due,
/// asked at [`published`].
fn due_with_access_expiring(expiry: SystemTime) -> Due {
    let state = TokenState::Valid(tokens(&[(label::ACCESS, Some(expiry))]));
    Schedule::default().due(&state, published(), &Timing::default())
}

/// The wait after each of `errors`, each failing at the previous retry time.
fn waits(schedule: &mut Schedule, errors: &[RenewError]) -> Vec<Duration> {
    let timing = Timing::default();
    let mut at = published();
    errors
        .iter()
        .map(|error| {
            let retry_at = schedule.failed(error, at, &timing);
            let wait = retry_at
                .duration_since(at)
                .expect("retry after the failure");
            at = retry_at;
            wait
        })
        .collect()
}

fn first_wait(error: RenewError) -> Duration {
    waits(&mut Schedule::default(), &[error])[0]
}

fn request() -> RenewError {
    RenewError::Request { status: Some(503) }
}

fn unanswered() -> RenewError {
    RenewError::ApprovalUnanswered {
        limit: Duration::from_mins(5),
    }
}

#[test]
fn due_at_margin_before_earliest_expiry() {
    let expiry = published() + Duration::from_hours(2);
    let state = TokenState::Valid(tokens(&[(label::ACCESS, Some(expiry))]));
    let renew_at = expiry - Duration::from_mins(30);
    let second = Duration::from_secs(1);
    let schedule = Schedule::default();
    let timing = Timing::default();

    assert_eq!(
        schedule.due(&state, renew_at - second, &timing),
        Due::At(renew_at)
    );
    assert_eq!(
        schedule.due(&state, renew_at, &timing),
        Due::Now(Trigger::Expiring)
    );
    assert_eq!(
        schedule.due(&state, renew_at + second, &timing),
        Due::Now(Trigger::Expiring)
    );
}

#[test]
fn short_token_is_due_at_half_its_lifetime() {
    let short = published() + Duration::from_mins(15);
    assert_eq!(
        due_with_access_expiring(short),
        Due::At(short - Duration::from_mins(7) - Duration::from_secs(30))
    );

    let twice_the_margin = published() + Duration::from_hours(1);
    assert_eq!(
        due_with_access_expiring(twice_the_margin),
        Due::At(twice_the_margin - Duration::from_mins(30))
    );
}

#[test]
fn earliest_field_sets_the_due_time() {
    let access = published() + Duration::from_hours(1);
    let refresh = published() + Duration::from_hours(30 * 24);
    let state = TokenState::Valid(tokens(&[
        (label::ACCESS, Some(access)),
        (label::REFRESH, Some(refresh)),
    ]));

    assert_eq!(
        Schedule::default().due(&state, published(), &Timing::default()),
        Due::At(access - Duration::from_mins(30))
    );
}

#[test]
fn tokens_without_expiry_are_never_due() {
    let state = TokenState::Valid(tokens(&[(label::ACCESS, None), (label::REFRESH, None)]));
    let schedule = Schedule::default();

    for now in [published(), published() + Duration::from_hours(365 * 24)] {
        assert_eq!(schedule.due(&state, now, &Timing::default()), Due::Never);
    }
}

#[test]
fn missing_and_refused_tokens_are_due_now() {
    let schedule = Schedule::default();
    let timing = Timing::default();
    // refused tokens that would otherwise not be due for a day
    let refused = TokenState::Refused(tokens(&[(
        label::ACCESS,
        Some(published() + Duration::from_hours(24)),
    )]));

    assert_eq!(
        schedule.due(&TokenState::Missing, published(), &timing),
        Due::Now(Trigger::NoToken)
    );
    assert_eq!(
        schedule.due(&refused, published(), &timing),
        Due::Now(Trigger::Refused)
    );
}

#[test]
fn backoff_holds_a_due_renewal_until_its_retry_time() {
    let mut schedule = Schedule::default();
    let timing = Timing::default();
    let retry_at = schedule.failed(&request(), published(), &timing);

    assert_eq!(
        schedule.due(
            &TokenState::Missing,
            retry_at - Duration::from_secs(1),
            &timing
        ),
        Due::At(retry_at)
    );
    assert_eq!(
        schedule.due(&TokenState::Missing, retry_at, &timing),
        Due::Now(Trigger::NoToken)
    );
}

#[test]
fn retry_wait_doubles_to_its_maximum() {
    assert_eq!(
        waits(&mut Schedule::default(), &vec![request(); 8]),
        [
            Duration::from_secs(15),
            Duration::from_secs(30),
            Duration::from_mins(1),
            Duration::from_mins(2),
            Duration::from_mins(4),
            Duration::from_mins(8),
            Duration::from_mins(15),
            Duration::from_mins(15),
        ]
    );
}

#[test]
fn missed_prompt_waits_from_the_longer_minimum() {
    assert_eq!(
        waits(&mut Schedule::default(), &vec![unanswered(); 5]),
        [
            Duration::from_mins(15),
            Duration::from_mins(30),
            Duration::from_hours(1),
            Duration::from_hours(2),
            Duration::from_hours(2),
        ]
    );
    assert_eq!(
        first_wait(RenewError::ApprovalRefused),
        Duration::from_mins(15)
    );
    assert_eq!(
        first_wait(RenewError::LoginRefused),
        Duration::from_mins(15)
    );
}

#[test]
fn request_failure_after_a_missed_prompt_keeps_its_cap() {
    // min(max(30 min, 15 s), 15 min)
    assert_eq!(
        waits(&mut Schedule::default(), &[unanswered(), request()]),
        [Duration::from_mins(15), Duration::from_mins(15)]
    );
}

#[test]
fn a_success_resets_the_wait() {
    let mut schedule = Schedule::default();
    assert_eq!(
        waits(&mut schedule, &[request(), request(), request()]),
        [
            Duration::from_secs(15),
            Duration::from_secs(30),
            Duration::from_mins(1),
        ]
    );

    schedule.renewed(published());

    // the last retry time no longer holds a due renewal back
    assert_eq!(
        schedule.due(&TokenState::Missing, published(), &Timing::default()),
        Due::Now(Trigger::NoToken)
    );
    assert_eq!(
        waits(&mut schedule, &[request()]),
        [Duration::from_secs(15)]
    );
}

#[test]
fn replaced_session_waits_from_the_longer_minimum() {
    assert_eq!(
        first_wait(RenewError::SessionReplaced),
        Duration::from_mins(15)
    );
}

#[test]
fn refresh_refused_and_missing_field_use_the_retry_wait() {
    assert_eq!(
        first_wait(RenewError::RefreshRefused),
        Duration::from_secs(15)
    );
    assert_eq!(
        first_wait(RenewError::MissingField {
            label: label::ACCESS
        }),
        Duration::from_secs(15)
    );
}
