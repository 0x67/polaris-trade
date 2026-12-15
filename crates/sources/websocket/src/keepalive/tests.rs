use std::time::{Duration, Instant};

use super::{KeepaliveAction, KeepaliveState};
use crate::config::{ClientMessage, Keepalive};

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

/// One nanosecond short of `n` milliseconds.
fn just_under_ms(n: u64) -> Duration {
    ms(n).saturating_sub(Duration::from_nanos(1))
}

fn keepalive(interval: Duration, timeout: Duration) -> Keepalive {
    Keepalive {
        message: ClientMessage::Text("ping".to_string()),
        interval,
        timeout,
    }
}

#[test]
fn first_send_waits_one_interval() {
    let ka = keepalive(ms(50), ms(100));
    let t0 = Instant::now();
    let mut state = KeepaliveState::started(t0, &ka);

    assert_eq!(
        state.step(t0 + just_under_ms(50), false, true, &ka),
        KeepaliveAction::Wait
    );
    assert_eq!(
        state.step(t0 + ms(50), false, true, &ka),
        KeepaliveAction::Send
    );
}

#[test]
fn sends_again_one_interval_after_each_send() {
    let ka = keepalive(ms(50), ms(100));
    let t0 = Instant::now();
    let t1 = t0 + ms(50);
    let mut state = KeepaliveState::started(t0, &ka);
    state.sent(t1, &ka);

    assert_eq!(
        state.step(t1 + just_under_ms(50), true, true, &ka),
        KeepaliveAction::Wait
    );
    assert_eq!(
        state.step(t1 + ms(50), true, true, &ka),
        KeepaliveAction::Send
    );
}

#[test]
fn expires_at_the_deadline_not_before() {
    let ka = keepalive(ms(1000), ms(100));
    let t1 = Instant::now();
    let mut state = KeepaliveState::started(t1, &ka);
    state.sent(t1, &ka);

    assert_eq!(
        state.step(t1 + just_under_ms(100), false, true, &ka),
        KeepaliveAction::Wait
    );
    assert_eq!(
        state.step(t1 + ms(100), false, true, &ka),
        KeepaliveAction::Expired { waited: ms(100) }
    );
}

#[test]
fn busy_poll_is_not_judged() {
    let ka = keepalive(ms(1000), ms(100));
    let t1 = Instant::now();
    let mut state = KeepaliveState::started(t1, &ka);
    state.sent(t1, &ka);

    assert_eq!(
        state.step(t1 + ms(200), false, false, &ka),
        KeepaliveAction::Wait
    );
}

#[test]
fn a_delivered_message_clears_the_wait() {
    let ka = keepalive(ms(1000), ms(100));
    let t1 = Instant::now();
    let mut state = KeepaliveState::started(t1, &ka);
    state.sent(t1, &ka);

    assert_eq!(
        state.step(t1 + ms(200), true, true, &ka),
        KeepaliveAction::Wait
    );
    assert_eq!(
        state.step(t1 + ms(250), false, true, &ka),
        KeepaliveAction::Wait
    );
}

#[test]
fn deadline_counts_from_the_first_unanswered_send() {
    let ka = keepalive(ms(50), ms(120));
    let t1 = Instant::now();
    let mut state = KeepaliveState::started(t1, &ka);
    state.sent(t1, &ka);
    state.sent(t1 + ms(50), &ka);

    assert_eq!(
        state.step(t1 + just_under_ms(120), false, true, &ka),
        KeepaliveAction::Send
    );
    assert_eq!(
        state.step(t1 + ms(120), false, true, &ka),
        KeepaliveAction::Expired { waited: ms(120) }
    );
}

#[test]
fn a_queued_keepalive_blocks_the_next_send() {
    let ka = keepalive(ms(50), ms(1000));
    let t1 = Instant::now();
    let mut state = KeepaliveState::started(t1, &ka);
    state.sent(t1, &ka);
    state.blocked();

    assert_eq!(
        state.step(t1 + ms(120), false, true, &ka),
        KeepaliveAction::Flush
    );

    state.flushed();

    assert_eq!(
        state.step(t1 + ms(121), false, true, &ka),
        KeepaliveAction::Send
    );
}
