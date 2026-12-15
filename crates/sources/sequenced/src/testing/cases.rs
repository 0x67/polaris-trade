//! Scenarios every [`SequencedLink`] passes under a [`SequencedSource`]: frame
//! numbering, the gap answer, the reset gate, and the reconnect schedule. Each
//! waits for frames with a deadline, so a link over a real network passes too.

use std::{
    thread,
    time::{Duration, Instant},
};

use bytes::Bytes;
use md_pipeline::{IngestError, IngestFrame, IngestSource, StreamId};

use super::{Script, SubscribeLog};
use crate::{
    frame::SequencedFrame,
    source::{SequencedConfig, SequencedLink, SequencedSource},
    tracker::Loss,
    v1::{Cursor, FeedMessage, Kind},
};

const STREAM: StreamId = StreamId(0);
const DEADLINE: Duration = Duration::from_secs(5);
const HOLD: Duration = Duration::from_millis(50);

/// One scenario of [`run_link_cases`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LinkCase {
    /// The payloads of one message become frames numbered from its sequence.
    BatchNumbering,
    /// A gap is answered by one subscribe at the expected sequence.
    GapAnswer,
    /// Frames after an image wait until the session takes the reset.
    ImageWaitsForReset,
    /// After the subscription ends, the next subscribe resumes at the cursor.
    ResumesAtTheCursor,
    /// Refused subscribes count as failed, and the source retries past them.
    RefusalsRetried,
    /// An attempt limit closes the source after that many failures in a row.
    AttemptLimitCloses,
    /// Silence past the idle bound subscribes again.
    IdleResubscribes,
}

impl LinkCase {
    /// Every scenario. A link whose subscribe cannot fail, such as one the
    /// broker dials into, leaves out `RefusalsRetried` and
    /// `AttemptLimitCloses`.
    pub const ALL: [LinkCase; 7] = [
        LinkCase::BatchNumbering,
        LinkCase::GapAnswer,
        LinkCase::ImageWaitsForReset,
        LinkCase::ResumesAtTheCursor,
        LinkCase::RefusalsRetried,
        LinkCase::AttemptLimitCloses,
        LinkCase::IdleResubscribes,
    ];
}

/// Run `cases` over links that `build` makes, one link per case. `build`
/// returns a link that meets its subscribes with the given scripts in order,
/// and a log of the subscribes its server accepted.
///
/// # Panics
///
/// When a case fails, with a message that names it.
pub fn run_link_cases<L, B>(cases: &[LinkCase], build: B)
where
    L: SequencedLink,
    B: Fn(Vec<Script>) -> (L, SubscribeLog),
{
    for case in cases {
        match case {
            LinkCase::BatchNumbering => every_payload_gets_its_sequence(&build),
            LinkCase::GapAnswer => gap_subscribes_once_at_the_expected_sequence(&build),
            LinkCase::ImageWaitsForReset => frames_behind_an_image_wait_for_the_reset(&build),
            LinkCase::ResumesAtTheCursor => lost_link_resumes_at_the_cursor(&build),
            LinkCase::RefusalsRetried => refused_subscribes_are_retried(&build),
            LinkCase::AttemptLimitCloses => attempt_limit_closes_the_source(&build),
            LinkCase::IdleResubscribes => silence_past_the_idle_bound_subscribes_again(&build),
        }
    }
}

fn message(seq: u64, kind: Kind, payloads: &[&'static [u8]]) -> FeedMessage {
    FeedMessage {
        stream: u32::from(STREAM.0),
        session: "s1".into(),
        seq,
        kind: kind.into(),
        payloads: payloads.iter().map(|p| Bytes::from_static(p)).collect(),
        snapshot_last: false,
    }
}

fn data(seq: u64) -> FeedMessage {
    message(seq, Kind::Data, &[b"d"])
}

fn image(seq: u64, last: bool) -> FeedMessage {
    FeedMessage {
        snapshot_last: last,
        ..message(seq, Kind::Snapshot, &[b"i", b"j"])
    }
}

fn serve(messages: Vec<FeedMessage>, then_fail: bool) -> Script {
    Script::Serve {
        messages,
        then_fail,
    }
}

fn quick() -> SequencedConfig {
    SequencedConfig {
        backoff_initial: Duration::from_millis(1),
        backoff_max: Duration::from_millis(4),
        idle_timeout: Duration::from_hours(1),
        ..SequencedConfig::default()
    }
}

fn source<L: SequencedLink>(link: L, config: SequencedConfig) -> SequencedSource<L> {
    SequencedSource::new(link, &[STREAM], config)
}

/// Poll until `want` frames arrived or the source closed.
fn read<L: SequencedLink>(src: &mut SequencedSource<L>, want: usize) -> Vec<SequencedFrame> {
    let mut out = Vec::new();
    let start = Instant::now();
    while out.len() < want {
        if let Err(IngestError::Closed) = src.recv_batch(&mut out, 64) {
            break;
        }
        assert!(
            start.elapsed() < DEADLINE,
            "got {} of {want} frames",
            out.len()
        );
        thread::sleep(Duration::from_millis(1));
    }
    out
}

fn seqs(frames: &[SequencedFrame]) -> Vec<u64> {
    frames.iter().map(IngestFrame::venue_seq).collect()
}

fn cursor(session: &str, next_seq: u64) -> Cursor {
    Cursor {
        stream: u32::from(STREAM.0),
        session: session.into(),
        next_seq,
    }
}

/// A batch of n payloads yields n frames numbered from the message's sequence,
/// sharing one receive time, as the same payloads sent one by one would.
fn every_payload_gets_its_sequence<L: SequencedLink>(
    build: &impl Fn(Vec<Script>) -> (L, SubscribeLog),
) {
    let batch = message(2, Kind::Data, &[b"b", b"c", b"d"]);
    let (link, _) = build(vec![serve(vec![data(1), batch], false)]);
    let frames = read(&mut source(link, quick()), 4);
    assert_eq!(seqs(&frames), [1, 2, 3, 4], "batch numbering");
    let payloads: Vec<&[u8]> = frames.iter().map(IngestFrame::payload).collect();
    assert_eq!(payloads, [b"d", b"b", b"c", b"d"], "batch payloads");
    assert!(
        frames[1..]
            .iter()
            .all(|f| f.ts_recv() == frames[1].ts_recv()),
        "a batch shares its receive time"
    );
    assert!(frames.iter().all(|f| f.stream() == STREAM), "batch stream");
}

/// A gap drops the rest of the subscription and subscribes once, at the
/// expected sequence; the answer fills the gap with nothing repeated.
fn gap_subscribes_once_at_the_expected_sequence<L: SequencedLink>(
    build: &impl Fn(Vec<Script>) -> (L, SubscribeLog),
) {
    let first = serve(vec![data(1), data(2), data(5), data(6)], false);
    let answer = serve((3..=6).map(data).collect(), false);
    let (link, log) = build(vec![first, answer]);
    let frames = read(&mut source(link, quick()), 6);
    assert_eq!(seqs(&frames), [1, 2, 3, 4, 5, 6], "gap answer");
    assert_eq!(
        log.calls(),
        [vec![cursor("", 0)], vec![cursor("s1", 3)]],
        "gap subscribes"
    );
}

/// Frames after an image start wait until the session takes the reset: the
/// call that meets the image returns what came before it, later calls return
/// `Ok(0)`, and the image and what follows it come out after the reset.
fn frames_behind_an_image_wait_for_the_reset<L: SequencedLink>(
    build: &impl Fn(Vec<Script>) -> (L, SubscribeLog),
) {
    let script = serve(
        vec![data(1), image(10, false), image(10, true), data(11)],
        false,
    );
    let mut src = source(build(vec![script]).0, quick());
    assert_eq!(seqs(&read(&mut src, 1)), [1], "frames before the image");
    // the image arrives within this window on a loopback link, and nothing may
    // come out until the reset is taken
    let start = Instant::now();
    while start.elapsed() < HOLD {
        assert_eq!(
            src.recv_batch(&mut Vec::new(), 64),
            Ok(0),
            "held behind the reset"
        );
        thread::sleep(Duration::from_millis(1));
    }
    assert!(src.take_reset(), "the image asks for a reset");
    assert!(!src.take_reset(), "a reset is taken once");
    assert_eq!(
        seqs(&read(&mut src, 5)),
        [0, 0, 0, 0, 11],
        "frames after the reset"
    );
    let mut losses = Vec::new();
    src.drain_losses(&mut losses);
    assert_eq!(
        losses,
        [Loss {
            stream: STREAM,
            first_seq: 2,
            count: Some(9),
        }],
        "loss under the image"
    );
}

/// A subscription that ends is followed by one that resumes at the cursor.
fn lost_link_resumes_at_the_cursor<L: SequencedLink>(
    build: &impl Fn(Vec<Script>) -> (L, SubscribeLog),
) {
    let scripts = vec![
        serve(vec![data(1), data(2)], true),
        serve(vec![data(3)], false),
    ];
    let (link, log) = build(scripts);
    let mut src = source(link, quick());
    assert_eq!(seqs(&read(&mut src, 3)), [1, 2, 3], "frames across the end");
    assert_eq!(
        log.calls().last(),
        Some(&vec![cursor("s1", 3)]),
        "resume cursor"
    );
}

/// With no attempt limit, refused subscribes count as failed and the source
/// retries past them.
fn refused_subscribes_are_retried<L: SequencedLink>(
    build: &impl Fn(Vec<Script>) -> (L, SubscribeLog),
) {
    let scripts = vec![
        serve(vec![data(1), data(2)], true),
        Script::Refuse,
        Script::Refuse,
        serve(vec![data(3)], false),
    ];
    let mut src = source(build(scripts).0, quick());
    assert_eq!(
        seqs(&read(&mut src, 3)),
        [1, 2, 3],
        "frames across the refusals"
    );
    assert_eq!(src.failed_reconnects(), 2, "refused subscribes");
}

/// With an attempt limit, the source reports `Closed` after that many failures
/// in a row, and still hands out every frame it read before.
fn attempt_limit_closes_the_source<L: SequencedLink>(
    build: &impl Fn(Vec<Script>) -> (L, SubscribeLog),
) {
    let scripts = vec![
        serve(vec![data(1)], true),
        Script::Refuse,
        Script::Refuse,
        serve(vec![data(2)], false),
    ];
    let config = SequencedConfig {
        reconnect_attempts: Some(2),
        ..quick()
    };
    let mut src = source(build(scripts).0, config);
    assert_eq!(seqs(&read(&mut src, 2)), [1], "frames before the limit");
    assert_eq!(
        src.recv_batch(&mut Vec::new(), 64),
        Err(IngestError::Closed),
        "closed at the limit"
    );
}

/// A subscription that stays silent past the idle bound counts as lost.
fn silence_past_the_idle_bound_subscribes_again<L: SequencedLink>(
    build: &impl Fn(Vec<Script>) -> (L, SubscribeLog),
) {
    let scripts = vec![serve(vec![data(1)], false), serve(vec![data(2)], false)];
    // wide enough that a busy machine delivers the first message in time
    let config = SequencedConfig {
        idle_timeout: Duration::from_millis(250),
        ..quick()
    };
    let (link, log) = build(scripts);
    assert_eq!(
        seqs(&read(&mut source(link, config), 2)),
        [1, 2],
        "frames across the silence"
    );
    assert_eq!(log.calls()[1], [cursor("s1", 2)], "idle resubscribe cursor");
}
