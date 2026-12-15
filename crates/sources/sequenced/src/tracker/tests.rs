use md_pipeline::StreamId;
use prost::bytes::Bytes;

use super::{Loss, Tracker, Verdict};
use crate::v1::{Cursor, FeedMessage, Kind};

const A: StreamId = StreamId(1);
const B: StreamId = StreamId(2);

fn message(stream: StreamId, session: &str, seq: u64, kind: Kind, payloads: usize) -> FeedMessage {
    FeedMessage {
        stream: u32::from(stream.0),
        session: session.into(),
        seq,
        kind: kind.into(),
        payloads: vec![Bytes::from_static(b"x"); payloads],
        snapshot_last: false,
    }
}

fn data(stream: StreamId, seq: u64, payloads: usize) -> FeedMessage {
    message(stream, "day1", seq, Kind::Data, payloads)
}

fn image(stream: StreamId, seq: u64, last: bool) -> FeedMessage {
    FeedMessage {
        snapshot_last: last,
        ..message(stream, "day1", seq, Kind::Snapshot, 2)
    }
}

fn heartbeat(stream: StreamId, seq: u64) -> FeedMessage {
    message(stream, "day1", seq, Kind::Heartbeat, 0)
}

fn deliver(skip: usize, first_seq: u64) -> Verdict {
    Verdict::Deliver { skip, first_seq }
}

fn losses(tracker: &mut Tracker) -> Vec<Loss> {
    let mut out = Vec::new();
    tracker.drain_losses(&mut out);
    out
}

/// A tracker on stream `A` that has delivered every sequence below `next`.
fn in_order(next: u64) -> Tracker {
    let mut tracker = Tracker::new(&[A]);
    assert_eq!(tracker.accept(&data(A, 1, 1)), deliver(0, 1));
    if next > 2 {
        tracker.accept(&data(
            A,
            2,
            usize::try_from(next - 2).expect("small test sequence"),
        ));
    }
    tracker
}

/// A tracker on stream `A` that found a gap at `next` and opened a fresh
/// subscription.
fn answering(next: u64) -> Tracker {
    let mut tracker = in_order(next);
    assert_eq!(tracker.accept(&data(A, next + 5, 1)), Verdict::Resubscribe);
    tracker.subscribed();
    tracker
}

/// The first message of a stream starts it wherever the server does, with no
/// reset and no loss, and a batch moves the expected sequence past each payload.
#[test]
fn first_message_starts_the_stream() {
    let mut tracker = Tracker::new(&[A]);
    assert_eq!(tracker.accept(&data(A, 500, 3)), deliver(0, 500));
    assert_eq!(tracker.accept(&data(A, 503, 1)), deliver(0, 503));
    assert!(!tracker.take_reset());
    assert_eq!(losses(&mut tracker), []);
    assert_eq!(tracker.cursors()[0].next_seq, 504);
}

/// A new session id asks for one reset and restarts the count at the message's
/// sequence, even below the old one.
#[test]
fn session_change_resets_and_restarts() {
    let mut tracker = in_order(900);
    let next_day = message(A, "day2", 1, Kind::Data, 2);
    assert_eq!(tracker.accept(&next_day), deliver(0, 1));
    assert!(tracker.take_reset());
    assert!(!tracker.take_reset());
    assert_eq!(
        tracker.accept(&message(A, "day2", 3, Kind::Data, 1)),
        deliver(0, 3)
    );
    assert_eq!(tracker.counters().session_changes, 1);
    assert_eq!(losses(&mut tracker), []);
}

/// A message whose payloads were all delivered is skipped and counted.
#[test]
fn full_duplicate_is_skipped() {
    let mut tracker = in_order(10);
    assert_eq!(tracker.accept(&data(A, 6, 3)), Verdict::Skip);
    assert_eq!(tracker.counters().duplicates, 3);
    assert_eq!(tracker.accept(&data(A, 10, 1)), deliver(0, 10));
}

/// A message that overlaps the delivered range emits only its new payloads.
#[test]
fn overlap_is_trimmed() {
    let mut tracker = in_order(10);
    assert_eq!(tracker.accept(&data(A, 8, 5)), deliver(2, 10));
    assert_eq!(tracker.counters().duplicates, 2);
    assert_eq!(tracker.accept(&data(A, 13, 1)), deliver(0, 13));
}

/// A sequence above the expected one asks for a fresh subscription from the
/// expected sequence, and nothing is lost yet.
#[test]
fn gap_asks_for_a_fresh_subscription() {
    let mut tracker = in_order(10);
    assert_eq!(tracker.accept(&data(A, 12, 1)), Verdict::Resubscribe);
    assert_eq!(tracker.counters().rerequests, 1);
    assert_eq!(
        tracker.cursors(),
        [Cursor {
            stream: 1,
            session: "day1".into(),
            next_seq: 10,
        }]
    );
    assert_eq!(losses(&mut tracker), []);
}

/// An answer that restarts at the expected sequence heals the gap.
#[test]
fn answer_at_the_cursor_heals() {
    let mut tracker = answering(10);
    assert_eq!(tracker.accept(&data(A, 10, 2)), deliver(0, 10));
    assert_eq!(losses(&mut tracker), []);
    assert_eq!(tracker.counters().lost, 0);
}

/// An answer above the expected sequence is delivered with its true sequence
/// and the missing run is accepted as lost, so a broker with no replay window
/// costs one fresh subscription per gap and no loop.
#[test]
fn answer_above_the_cursor_is_a_loss() {
    let mut tracker = answering(10);
    assert_eq!(tracker.accept(&data(A, 15, 1)), deliver(0, 15));
    assert_eq!(
        losses(&mut tracker),
        [Loss {
            stream: A,
            first_seq: 10,
            count: Some(5),
        }]
    );
    assert_eq!(tracker.counters().lost, 5);
    assert_eq!(tracker.accept(&data(A, 18, 1)), Verdict::Resubscribe);
}

/// An answer that replays from below the cursor drops what was delivered.
#[test]
fn answer_below_the_cursor_is_trimmed() {
    let mut tracker = answering(10);
    assert_eq!(tracker.accept(&data(A, 8, 4)), deliver(2, 10));
    assert_eq!(losses(&mut tracker), []);
}

/// An image arrives in chunks: one reset before the first, every chunk emitted
/// unsequenced, and the next `DATA` expected one past the image's sequence.
#[test]
fn image_chunks_reset_once_and_set_the_next_sequence() {
    let mut tracker = Tracker::new(&[A]);
    assert_eq!(
        tracker.accept(&image(A, 40, false)),
        Verdict::Image { last: false }
    );
    assert!(tracker.take_reset());
    assert_eq!(
        tracker.accept(&image(A, 40, false)),
        Verdict::Image { last: false }
    );
    assert_eq!(
        tracker.accept(&image(A, 40, true)),
        Verdict::Image { last: true }
    );
    assert!(!tracker.take_reset());
    assert_eq!(tracker.accept(&data(A, 41, 1)), deliver(0, 41));
    assert_eq!(tracker.counters().snapshots, 1);
}

/// The first image of a stream replaces nothing it had, so it loses nothing.
/// An image over a stream that had a position loses the updates it folds in.
#[test]
fn image_over_a_position_is_a_loss() {
    let mut fresh = Tracker::new(&[A]);
    fresh.accept(&image(A, 40, true));
    assert_eq!(losses(&mut fresh), []);

    let mut tracker = answering(10);
    assert_eq!(
        tracker.accept(&image(A, 40, true)),
        Verdict::Image { last: true }
    );
    assert!(tracker.take_reset());
    assert_eq!(
        losses(&mut tracker),
        [Loss {
            stream: A,
            first_seq: 10,
            count: Some(31),
        }]
    );
}

/// `DATA` before the image's last chunk breaks the contract: it is skipped and
/// counted, and the image goes on.
#[test]
fn data_inside_an_image_is_a_fault() {
    let mut tracker = Tracker::new(&[A]);
    tracker.accept(&image(A, 40, false));
    assert_eq!(tracker.accept(&data(A, 41, 1)), Verdict::Skip);
    assert_eq!(tracker.counters().protocol_faults, 1);
    tracker.accept(&image(A, 40, true));
    assert_eq!(tracker.accept(&data(A, 41, 1)), deliver(0, 41));
}

/// A fresh subscription opened in the middle of an image cuts it short, which
/// loses an unknown part of the state at the image's sequence.
#[test]
fn image_cut_by_a_fresh_subscription_is_a_loss() {
    let mut tracker = Tracker::new(&[A, B]);
    tracker.accept(&image(A, 40, false));
    tracker.accept(&data(B, 1, 1));
    assert_eq!(tracker.accept(&data(B, 9, 1)), Verdict::Resubscribe);
    tracker.subscribed();
    assert_eq!(
        losses(&mut tracker),
        [Loss {
            stream: A,
            first_seq: 40,
            count: None,
        }]
    );
    assert_eq!(tracker.cursors()[0].next_seq, 41);
}

/// A heartbeat at or past the expected sequence shows a lost tail on a quiet
/// stream and asks for a fresh subscription; one below it is skipped.
#[test]
fn heartbeat_finds_a_tail_gap() {
    let mut tracker = in_order(10);
    assert_eq!(tracker.accept(&heartbeat(A, 9)), Verdict::Skip);
    assert_eq!(tracker.accept(&heartbeat(A, 11)), Verdict::Resubscribe);
    assert_eq!(tracker.cursors()[0].next_seq, 10);
}

/// A heartbeat that answers a fresh subscription means the server will not
/// replay the tail, so the tail is accepted as lost and not asked for again.
#[test]
fn heartbeat_answer_accepts_the_tail_as_lost() {
    let mut tracker = answering(10);
    assert_eq!(tracker.accept(&heartbeat(A, 11)), Verdict::Skip);
    assert_eq!(
        losses(&mut tracker),
        [Loss {
            stream: A,
            first_seq: 10,
            count: Some(2),
        }]
    );
    assert_eq!(tracker.accept(&heartbeat(A, 11)), Verdict::Skip);
    assert_eq!(tracker.accept(&data(A, 12, 1)), deliver(0, 12));
}

/// After the end of a session the next message starts a new one with a reset.
/// A second stream moving to the same session does not reset again, so a
/// two-stream venue rebuilds once per trading day.
#[test]
fn end_of_session_then_one_reset_per_new_session() {
    let mut tracker = Tracker::new(&[A, B]);
    tracker.accept(&data(A, 1, 5));
    tracker.accept(&data(B, 1, 5));
    for stream in [A, B] {
        tracker.accept(&message(stream, "day1", 5, Kind::EndOfSession, 0));
    }
    assert_eq!(
        tracker.cursors()[0],
        Cursor {
            stream: 1,
            session: String::new(),
            next_seq: 0,
        }
    );

    assert_eq!(
        tracker.accept(&message(A, "day2", 1, Kind::Data, 1)),
        deliver(0, 1)
    );
    assert!(tracker.take_reset());
    assert_eq!(
        tracker.accept(&message(B, "day2", 1, Kind::Data, 1)),
        deliver(0, 1)
    );
    assert!(!tracker.take_reset());
    assert_eq!(tracker.counters().session_changes, 2);
}

/// Each stream keeps its own sequence: a gap on one leaves the other in order,
/// and the cursors resume each where it stood.
#[test]
fn streams_keep_their_own_sequences() {
    let mut tracker = Tracker::new(&[A, B]);
    assert_eq!(tracker.accept(&data(A, 100, 1)), deliver(0, 100));
    assert_eq!(tracker.accept(&data(B, 7, 1)), deliver(0, 7));
    assert_eq!(tracker.accept(&data(B, 8, 1)), deliver(0, 8));
    assert_eq!(tracker.accept(&data(A, 103, 1)), Verdict::Resubscribe);
    tracker.subscribed();
    assert_eq!(tracker.accept(&data(B, 9, 1)), deliver(0, 9));
    assert_eq!(tracker.accept(&data(A, 101, 1)), deliver(0, 101));
    let next: Vec<u64> = tracker.cursors().iter().map(|c| c.next_seq).collect();
    assert_eq!(next, [102, 10]);
}

/// Messages the contract forbids, or on a stream the tracker was not built
/// with, emit nothing and move no stream.
#[test]
fn malformed_and_undeclared_messages_are_skipped() {
    let mut tracker = in_order(10);
    assert_eq!(tracker.accept(&data(A, 0, 1)), Verdict::Skip);
    assert_eq!(tracker.accept(&data(A, 10, 0)), Verdict::Skip);
    assert_eq!(tracker.accept(&data(A, u64::MAX, 2)), Verdict::Skip);
    assert_eq!(
        tracker.accept(&message(A, "day1", 10, Kind::Unspecified, 1)),
        Verdict::Skip
    );
    assert_eq!(tracker.counters().protocol_faults, 4);
    assert_eq!(tracker.accept(&data(B, 10, 1)), Verdict::Skip);
    assert_eq!(tracker.accept(&data(A, 10, 1)), deliver(0, 10));
    let mut wide = data(A, 11, 1);
    wide.stream = 1 << 16 | 1;
    assert_eq!(tracker.accept(&wide), Verdict::Skip);
    assert_eq!(tracker.counters().undeclared, 2);
}
