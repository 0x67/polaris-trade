use std::time::UNIX_EPOCH;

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
    let mut clock = FakeClock::at(now());

    let with_tokens = Attempt::new(
        "broker-data",
        &statics,
        Some(&tokens),
        Trigger::Expiring,
        &mut clock,
    );
    assert_eq!(value(&with_tokens, label::ACCESS).as_deref(), Some("tok-1"));
    assert_eq!(
        value(&with_tokens, label::USERNAME).as_deref(),
        Some("user-1")
    );
    assert_eq!(value(&with_tokens, label::PIN), None);

    let without_tokens = Attempt::new("broker-data", &statics, None, Trigger::NoToken, &mut clock);
    assert_eq!(
        value(&without_tokens, label::ACCESS).as_deref(),
        Some("static-1")
    );
}
