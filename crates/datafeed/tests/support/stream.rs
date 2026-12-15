//! The reference fixture as replays and as polaris feed contract messages,
//! and a sink that keeps what a session publishes, for the stream source
//! tests.

use std::{cell::RefCell, fs, mem, ops::RangeInclusive, path::Path, rc::Rc};

use datafeed::{
    FeedError, FeedSession, FeedSessionBuilder, SinkSession,
    config::{ReplayFormat, SourceConfig},
    venue::NASDAQ,
};
use md_events::{Control, RecordHeader, decode_prefix, rtype};
use md_pipeline::{OutputSink, RecordRef, SinkError, StreamId};
use source_sequenced::v1::{FeedMessage, Kind};

use super::{record::header_bytes, reference_parity::binary_dump};

const STREAM_HEX: &str = include_str!("../fixtures/orderbook-reference/stream.hex");
pub const VENUE_ID: u16 = 2;
/// The session id of a feed that does not change sessions.
pub const SESSION: &str = "s1";

/// One published record with its egress stamp cleared: a stream run and a
/// replay stamp egress on their own clocks and counters.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Published {
    pub stream: StreamId,
    pub header: RecordHeader,
    pub body: Vec<u8>,
}

impl Published {
    pub fn control(&self) -> Control {
        let bytes = [header_bytes(&self.header), &self.body].concat();
        decode_prefix::<Control>(&bytes)
            .expect("a control record decodes")
            .0
    }
}

#[derive(Clone, Default)]
pub struct Collect(Rc<RefCell<Vec<Published>>>);

impl Collect {
    pub fn take(&self) -> Vec<Published> {
        mem::take(&mut self.0.borrow_mut())
    }
}

impl OutputSink for Collect {
    fn publish(&mut self, rec: RecordRef<'_>) -> Result<(), SinkError> {
        let mut header = *rec.header;
        header.ts_egress = 0;
        header.egress_seq = 0;
        self.0.borrow_mut().push(Published {
            stream: rec.stream,
            header,
            body: rec.body.to_vec(),
        });
        Ok(())
    }
}

/// Removes the control records and returns each with the index the next
/// record has in what remains.
pub fn take_controls(published: &mut Vec<Published>) -> Vec<(usize, Control)> {
    let mut controls = Vec::new();
    let mut kept = Vec::with_capacity(published.len());
    for rec in published.drain(..) {
        if rec.header.rtype == rtype::CONTROL {
            controls.push((kept.len(), rec.control()));
        } else {
            kept.push(rec);
        }
    }
    *published = kept;
    controls
}

/// How many messages the fixture holds; message `n` is its `n`th line.
pub fn message_count() -> usize {
    lines().len()
}

fn lines() -> Vec<&'static str> {
    STREAM_HEX
        .lines()
        .filter(|line| !line.trim().is_empty())
        .collect()
}

/// Message `n` of the fixture, counted from 1.
pub fn message(n: usize) -> Vec<u8> {
    let line = lines()[n - 1];
    (0..line.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&line[at..at + 2], 16).expect("fixture hex"))
        .collect()
}

/// The fixture messages `numbers` as a BinaryFILE dump.
pub fn dump(numbers: &[usize]) -> Vec<u8> {
    let lines = lines();
    let picked: Vec<&str> = numbers.iter().map(|&n| lines[n - 1]).collect();
    binary_dump(&picked.join("\n"))
}

/// Runs a session until the source ends, then finishes it.
pub fn run<S: OutputSink>(mut session: SinkSession<S>) {
    loop {
        match session.poll() {
            Ok(()) => {}
            Err(FeedError::Closed) => break,
            Err(err) => panic!("the session failed: {err}"),
        }
    }
    session.close().expect("close with no capture tap");
}

/// What a replay of the fixture messages `numbers` publishes, received from
/// `base_ts` one nanosecond apart and anchored at `anchor`.
pub fn replay(numbers: &[usize], base_ts: u64, anchor: u64) -> Vec<Published> {
    let path = std::env::temp_dir().join(format!(
        "datafeed_stream_source_{}_{}.bin",
        std::process::id(),
        numbers.len()
    ));
    fs::write(&path, dump(numbers)).expect("write replay dump");
    let source = SourceConfig::Replay {
        path: path.clone(),
        format: ReplayFormat::Binary,
        base_ts,
        step_ns: 1,
        load: Default::default(),
        pacing: Default::default(),
    };
    let published = collect(FeedSession::builder(&NASDAQ, source).session_midnight_ns(anchor));
    let _ = fs::remove_file(path);
    published
}

/// What a replay of the capture file at `path` publishes, anchored from its
/// header's date.
pub fn replay_capture(path: &Path) -> Vec<Published> {
    let source = SourceConfig::Replay {
        path: path.to_path_buf(),
        format: ReplayFormat::Capture,
        base_ts: 0,
        step_ns: 0,
        load: Default::default(),
        pacing: Default::default(),
    };
    collect(FeedSession::builder(&NASDAQ, source))
}

fn collect(builder: FeedSessionBuilder) -> Vec<Published> {
    let sink = Collect::default();
    let session = builder
        .venue_id(VENUE_ID)
        .build_with_sink(sink.clone())
        .expect("the replay builds");
    run(session);
    sink.take()
}

/// A `DATA` message of `session` on stream 0 carrying the fixture messages
/// `numbers`, sequenced as their numbers.
pub fn data(session: &str, numbers: RangeInclusive<usize>) -> FeedMessage {
    message_of(session, Kind::Data, *numbers.start() as u64, numbers, false)
}

/// One chunk of an image at sequence `seq` that restates the fixture
/// messages `numbers`.
pub fn image(seq: u64, numbers: RangeInclusive<usize>, last: bool) -> FeedMessage {
    message_of(SESSION, Kind::Snapshot, seq, numbers, last)
}

fn message_of(
    session: &str,
    kind: Kind,
    seq: u64,
    numbers: RangeInclusive<usize>,
    snapshot_last: bool,
) -> FeedMessage {
    FeedMessage {
        stream: 0,
        session: session.to_string(),
        seq,
        kind: kind as i32,
        payloads: numbers.map(|n| message(n).into()).collect(),
        snapshot_last,
    }
}
