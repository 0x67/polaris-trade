//! Stream sources through a feed session, compared with replays of the
//! reference fixture: a source a host builds itself, and with the broker
//! source features on, the gRPC and WebSocket sources against scripted
//! servers.

mod support;

use std::{
    collections::VecDeque,
    fs,
    io::Cursor,
    mem,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use datafeed::{
    FeedSession,
    config::{SourceConfig, TapConfig},
    stream::{Loss, StreamSource},
    venue::NASDAQ,
};
use md_events::ControlKind;
use md_pipeline::{IngestError, IngestFrame, IngestSource, StreamId};
use md_replay::{BinaryFileFrame, BinaryFileReplay};
use support::{
    capture_tree::{assert_manifests_verify, output_tree},
    stream::{Collect, VENUE_ID, dump, message_count, replay, replay_capture, run, take_controls},
};

/// Receive time of the first message: 2024-01-02 09:30 in New York.
const RECV_BASE: u64 = 1_704_205_800_000_000_000;
/// New York midnight of that trade date, where a live source anchors it.
const ANCHOR: u64 = 1_704_171_600_000_000_000;

fn first(count: usize) -> Vec<usize> {
    (1..=count).collect()
}

/// The first `count` fixture messages as the frames a replay reads.
fn frames(count: usize) -> Vec<BinaryFileFrame> {
    frames_from(count, RECV_BASE)
}

/// As [`frames`], received from `base_ts` one nanosecond apart.
fn frames_from(count: usize, base_ts: u64) -> Vec<BinaryFileFrame> {
    let mut replay = BinaryFileReplay::new(Cursor::new(dump(&first(count))), base_ts, 1);
    let mut frames = Vec::new();
    while replay.recv_batch(&mut frames, usize::MAX) != Err(IngestError::Closed) {}
    frames
}

enum Event {
    Frame(BinaryFileFrame),
    Reset,
    Loss(Loss),
}

/// A transport a host brings, playing a script. A reset or a loss ends the
/// batch, so the session takes it before the frames after it. Once the
/// script runs out it sets `done`, the session's stop flag.
struct ScriptedSource {
    events: VecDeque<Event>,
    reset: bool,
    losses: Vec<Loss>,
    done: Arc<AtomicBool>,
}

impl IngestSource for ScriptedSource {
    type Frame = BinaryFileFrame;

    fn recv_batch(
        &mut self,
        out: &mut Vec<BinaryFileFrame>,
        max: usize,
    ) -> Result<usize, IngestError> {
        let mut n = 0;
        while n < max && !self.reset && self.losses.is_empty() {
            match self.events.pop_front() {
                Some(Event::Frame(frame)) => {
                    out.push(frame);
                    n += 1;
                }
                Some(Event::Reset) => self.reset = true,
                Some(Event::Loss(loss)) => self.losses.push(loss),
                None => {
                    self.done.store(true, Ordering::Relaxed);
                    break;
                }
            }
        }
        Ok(n)
    }
}

impl StreamSource for ScriptedSource {
    fn take_reset(&mut self) -> bool {
        mem::take(&mut self.reset)
    }

    fn drain_losses(&mut self, out: &mut Vec<Loss>) {
        out.append(&mut self.losses);
    }
}

// The source serves 20 messages, resets, then serves the session again from
// its first message, as an image that restates it would. After the 25th
// message of that second pass it reports two messages lost, though none are
// missing. The session must publish two replays back to back, the first ended
// by the reset, plus one gap record before the 26th message's records.
#[test]
fn host_source_runs_like_two_replays_and_publishes_its_loss() {
    const BEFORE_RESET: usize = 20;
    const LAST_BEFORE_LOSS: u64 = 25;
    let total = message_count();

    let mut events: VecDeque<Event> = frames(BEFORE_RESET).into_iter().map(Event::Frame).collect();
    events.push_back(Event::Reset);
    for frame in frames(total) {
        let seq = frame.venue_seq();
        events.push_back(Event::Frame(frame));
        if seq == LAST_BEFORE_LOSS {
            events.push_back(Event::Loss(Loss {
                stream: StreamId(0),
                first_seq: LAST_BEFORE_LOSS + 1,
                count: Some(2),
            }));
        }
    }
    let done = Arc::new(AtomicBool::new(false));
    let source = ScriptedSource {
        events,
        reset: false,
        losses: Vec::new(),
        done: Arc::clone(&done),
    };
    let sink = Collect::default();
    let session = FeedSession::builder(&NASDAQ, SourceConfig::Host)
        .venue_id(VENUE_ID)
        .stop(done)
        .build_with_source(source, sink.clone())
        .expect("a host source builds");
    run(session);
    let mut published = sink.take();
    let controls = take_controls(&mut published);

    let [(at, control)] = controls[..] else {
        panic!("one control record expected, got {}", controls.len());
    };
    assert_eq!(
        (
            control.kind,
            control.hdr.venue,
            control.hdr.venue_seq,
            control.aux
        ),
        (ControlKind::GapDetected, VENUE_ID, LAST_BEFORE_LOSS + 1, 2),
    );
    let first_pass = replay(&first(BEFORE_RESET), RECV_BASE, ANCHOR);
    let full = replay(&first(total), RECV_BASE, ANCHOR);
    let after_loss = full
        .iter()
        .position(|rec| rec.header.venue_seq > LAST_BEFORE_LOSS)
        .expect("the fixture has records past the loss");
    assert_eq!(
        at,
        first_pass.len() + after_loss,
        "the gap record comes right before the records of the message after the loss"
    );
    assert_eq!(published, [first_pass, full].concat());
}

// With capture on, a reset closes the open file, so a run with one reset
// leaves two parts of one window. Each replays alone to what the session
// routed while it was open, the first to a replay of the messages before the
// reset. The second pass is received later, as it would be live.
#[test]
fn capture_starts_a_new_part_at_each_reset() {
    const BEFORE_RESET: usize = 20;
    let total = message_count();
    let dir = std::env::temp_dir().join(format!(
        "datafeed_stream_source_capture_{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);

    let mut events: VecDeque<Event> = frames(BEFORE_RESET).into_iter().map(Event::Frame).collect();
    events.push_back(Event::Reset);
    events.extend(
        frames_from(total, RECV_BASE + 1_000)
            .into_iter()
            .map(Event::Frame),
    );
    let done = Arc::new(AtomicBool::new(false));
    let source = ScriptedSource {
        events,
        reset: false,
        losses: Vec::new(),
        done: Arc::clone(&done),
    };
    let sink = Collect::default();
    let session = FeedSession::builder(&NASDAQ, SourceConfig::Host)
        .venue_id(VENUE_ID)
        .taps(TapConfig {
            raw_dir: Some(dir.clone()),
            ..TapConfig::default()
        })
        .stop(done)
        .build_with_source(source, sink.clone())
        .expect("a host source builds");
    run(session);
    let published = sink.take();

    assert_eq!(
        assert_manifests_verify(&dir),
        2,
        "the manifest lists both parts"
    );
    let mut parts: Vec<String> = output_tree(&dir)
        .into_iter()
        .map(|(path, _)| path)
        .filter(|path| path.ends_with(".mdc1.zst"))
        .collect();
    parts.sort();
    let [first_part, second_part] = &parts[..] else {
        panic!("two capture parts expected: {parts:?}");
    };
    assert!(second_part.contains("_r1"), "{second_part}");
    let first_replay = replay_capture(&dir.join(first_part));
    let second_replay = replay_capture(&dir.join(second_part));
    let _ = fs::remove_dir_all(&dir);

    assert_eq!(
        first_replay,
        replay(&first(BEFORE_RESET), RECV_BASE, ANCHOR)
    );
    assert_eq!(published, [first_replay, second_replay].concat());
}

// Each case runs over both broker transports. A case serves scripted
// subscriptions of the fixture and compares what the session publishes with
// replays of the same messages, anchored where the live run anchored itself.
// Receive times differ, so both sides clear `ts_recv`.
#[cfg(all(feature = "source-websocket", feature = "source-grpc"))]
mod broker {
    use std::{
        collections::BTreeMap,
        fs,
        path::{Path, PathBuf},
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        time::{Duration, Instant, SystemTime, UNIX_EPOCH},
    };

    use bytes::Bytes;
    use datafeed::{
        FeedSession,
        config::{Framing, ReconnectConfig, SourceConfig, TapConfig, WebSocketChannel},
        stream::{Loss, StreamSource},
        venue::NASDAQ,
    };
    use md_events::{Control, ControlKind, RecordFlags, rtype};
    use md_pipeline::{BundledTzdb, IngestError, IngestFrame, IngestSource, StreamId};
    use md_replay::CaptureReplay;
    use source_grpc::testing::ScriptedServer;
    use source_sequenced::testing::{Script, SubscribeLog};
    use source_websocket::{
        WebSocketConfig, WebSocketFrame, WebSocketSource,
        testing::{Server, feed_server},
    };

    use super::{
        first,
        support::{
            capture_tree::{assert_manifests_verify, output_tree},
            stream::{
                Collect, Published, SESSION, data, image, message, message_count, replay,
                replay_capture, run, take_controls,
            },
        },
    };

    #[derive(Clone, Copy, Debug)]
    enum Transport {
        Grpc,
        WebSocket,
    }

    const BOTH: [Transport; 2] = [Transport::Grpc, Transport::WebSocket];
    const DEADLINE: Duration = Duration::from_secs(10);

    /// A finished stream run: its records with `ts_recv` cleared and its
    /// control records taken out, the anchor it rolled to, and the cursors of
    /// every subscribe the server accepted.
    struct Run {
        records: Vec<Published>,
        controls: Vec<(usize, Control)>,
        anchor: u64,
        log: SubscribeLog,
    }

    impl Run {
        /// A replay of `numbers` as this run would publish it.
        fn replay(&self, numbers: &[usize]) -> Vec<Published> {
            without_recv(replay(numbers, 0, self.anchor))
        }

        /// The one gap record, as its index and its `venue_seq` and count.
        fn gap(&self) -> (usize, u64, u64) {
            let [(at, control)] = self.controls[..] else {
                panic!("one gap record expected, got {}", self.controls.len());
            };
            assert_eq!(control.kind, ControlKind::GapDetected);
            (at, control.hdr.venue_seq, control.aux)
        }
    }

    fn without_recv(mut records: Vec<Published>) -> Vec<Published> {
        for rec in &mut records {
            rec.header.ts_recv = 0;
        }
        records
    }

    /// `records` as an image delivers them: an image's payloads go out at
    /// `venue_seq` 0, so the records of messages up to `last` carry 0.
    fn imaged(mut records: Vec<Published>, last: u64) -> Vec<Published> {
        for rec in &mut records {
            if rec.header.venue_seq <= last {
                rec.header.venue_seq = 0;
            }
        }
        records
    }

    fn reconnect() -> ReconnectConfig {
        ReconnectConfig {
            attempts: None,
            backoff_initial: Duration::from_millis(1),
            backoff_max: Duration::from_millis(10),
            connect_timeout: Duration::from_secs(2),
        }
    }

    fn channel(url: String) -> WebSocketChannel {
        WebSocketChannel {
            url,
            header_env: BTreeMap::new(),
            subscribe: Vec::new(),
        }
    }

    /// Runs the session until it has fed `frames` frames since its last
    /// reset, then stops it.
    fn run_source(source: SourceConfig, frames: u64, log: SubscribeLog) -> Run {
        let stop = Arc::new(AtomicBool::new(false));
        let sink = Collect::default();
        let mut session = FeedSession::builder(&NASDAQ, source)
            .venue_id(super::VENUE_ID)
            .stop(Arc::clone(&stop))
            .build_with_sink(sink.clone())
            .expect("the stream session builds");
        let deadline = Instant::now() + DEADLINE;
        while session.stats().frames < frames {
            assert!(
                Instant::now() < deadline,
                "fed {} of {frames} frames",
                session.stats().frames
            );
            session.poll().expect("the stream runs");
        }
        stop.store(true, Ordering::Relaxed);
        run(session);

        let mut records = sink.take();
        let tzdb = BundledTzdb::new();
        let recv = records.first().expect("the run published").header.ts_recv;
        let anchor = NASDAQ
            .session
            .session_label(recv, &tzdb)
            .and_then(|date| NASDAQ.session.resolve_anchor(date, &tzdb))
            .expect("the receive date resolves");
        let controls = take_controls(&mut records);
        Run {
            records: without_recv(records),
            controls,
            anchor,
            log,
        }
    }

    /// Serves `scripts`, one per subscribe, over `transport`, and runs the
    /// session until it has fed `frames` frames since its last reset.
    fn stream(transport: Transport, scripts: Vec<Script>, frames: u64) -> Run {
        let idle_timeout = Duration::from_secs(5);
        match transport {
            Transport::Grpc => {
                let server = ScriptedServer::start(scripts).expect("the grpc server starts");
                let source = SourceConfig::Grpc {
                    endpoint: server.endpoint().to_string(),
                    metadata_env: BTreeMap::new(),
                    reconnect: reconnect(),
                    idle_timeout,
                };
                run_source(source, frames, server.log())
            }
            Transport::WebSocket => {
                let (link, log) = feed_server(false, scripts);
                let source = SourceConfig::WebSocket {
                    framing: Framing::Sequenced,
                    channels: vec![channel(link.url)],
                    reconnect: reconnect(),
                    idle_timeout,
                };
                run_source(source, frames, log)
            }
        }
    }

    fn serve(messages: Vec<source_sequenced::v1::FeedMessage>) -> Script {
        Script::Serve {
            messages,
            then_fail: false,
        }
    }

    fn all() -> Vec<usize> {
        first(message_count())
    }

    #[test]
    fn single_messages_match_the_replay() {
        let total = message_count();
        for transport in BOTH {
            let messages = (1..=total).map(|n| data(SESSION, n..=n)).collect();
            let run = stream(transport, vec![serve(messages)], total as u64);
            assert!(run.controls.is_empty(), "{transport:?}");
            assert_eq!(run.records, run.replay(&all()), "{transport:?}");
        }
    }

    #[test]
    fn batches_of_mixed_size_match_the_replay() {
        let total = message_count();
        let mut messages = Vec::new();
        let mut next = 1;
        for size in [1, 4, 2, 7, 1, 3].into_iter().cycle() {
            if next > total {
                break;
            }
            let last = (next + size - 1).min(total);
            messages.push(data(SESSION, next..=last));
            next = last + 1;
        }
        for transport in BOTH {
            let run = stream(transport, vec![serve(messages.clone())], total as u64);
            assert!(run.controls.is_empty(), "{transport:?}");
            assert_eq!(run.records, run.replay(&all()), "{transport:?}");
        }
    }

    // Ten messages, then an image at sequence 20 in two chunks that restates
    // messages 1 to 20, then deltas from 21. The image folds in messages 11
    // to 20, so they count as lost; the reset rebuilds the book from the
    // image, and the deltas then apply as in the replay.
    #[test]
    fn an_image_after_data_rebuilds_and_the_deltas_follow() {
        let total = message_count();
        let messages = vec![
            data(SESSION, 1..=10),
            image(20, 1..=12, false),
            image(20, 13..=20, true),
            data(SESSION, 21..=total),
        ];
        for transport in BOTH {
            let run = stream(transport, vec![serve(messages.clone())], total as u64);
            let before = run.replay(&first(10));
            assert_eq!(run.gap(), (before.len(), 11, 10), "{transport:?}");
            let expected = [before, imaged(run.replay(&all()), 20)].concat();
            assert_eq!(run.records, expected, "{transport:?}");
        }
    }

    #[test]
    fn a_gap_healed_by_replay_matches_the_replay() {
        let total = message_count();
        let scripts = vec![
            serve(vec![data(SESSION, 1..=12), data(SESSION, 15..=15)]),
            serve(vec![data(SESSION, 13..=total)]),
        ];
        for transport in BOTH {
            let run = stream(transport, scripts.clone(), total as u64);
            assert!(run.controls.is_empty(), "{transport:?}");
            assert_eq!(run.records, run.replay(&all()), "{transport:?}");
            let calls = run.log.calls();
            assert_eq!(calls.len(), 2, "{transport:?}");
            assert_eq!(calls[1][0].next_seq, 13, "{transport:?}");
        }
    }

    // The re-request at 13 is answered with an image at 20, which folds in
    // messages 13 to 20.
    #[test]
    fn a_gap_answered_with_an_image_rebuilds_and_records_the_loss() {
        let total = message_count();
        let scripts = vec![
            serve(vec![data(SESSION, 1..=12), data(SESSION, 15..=15)]),
            serve(vec![
                image(20, 1..=12, false),
                image(20, 13..=20, true),
                data(SESSION, 21..=total),
            ]),
        ];
        for transport in BOTH {
            let run = stream(transport, scripts.clone(), total as u64);
            let before = run.replay(&first(12));
            assert_eq!(run.gap(), (before.len(), 13, 8), "{transport:?}");
            let expected = [before, imaged(run.replay(&all()), 20)].concat();
            assert_eq!(run.records, expected, "{transport:?}");
        }
    }

    // The re-request at 31 is answered from 33: messages 31 and 32, two
    // deletes nothing later refers to, are lost. The replay leaves them out,
    // so its sequences past 30 run two short of the stream's.
    #[test]
    fn a_gap_answered_with_a_later_sequence_flags_the_next_frame() {
        let total = message_count();
        let scripts = vec![
            serve(vec![data(SESSION, 1..=30), data(SESSION, 33..=33)]),
            serve(vec![data(SESSION, 33..=total)]),
        ];
        let kept: Vec<usize> = (1..=30).chain(33..=total).collect();
        for transport in BOTH {
            let mut run = stream(transport, scripts.clone(), kept.len() as u64);
            let mut expected = run.replay(&kept);
            for rec in &mut expected {
                if rec.header.venue_seq > 30 {
                    rec.header.venue_seq += 2;
                }
            }
            let after = expected
                .iter()
                .position(|rec| rec.header.venue_seq > 30)
                .expect("records past the loss");
            assert_eq!(run.gap(), (after, 31, 2), "{transport:?}");
            // the adapter flags the records it builds; the book views the
            // session derives from them carry no flag
            for rec in &mut run.records {
                let flagged = rec.header.flags.contains(RecordFlags::GAP_SUSPECT);
                let derived = matches!(rec.header.rtype, rtype::MBP10 | rtype::BBO);
                assert_eq!(
                    flagged,
                    rec.header.venue_seq == 33 && !derived,
                    "{transport:?}: rtype {:#x} at {}",
                    rec.header.rtype,
                    rec.header.venue_seq
                );
                rec.header.flags = RecordFlags(rec.header.flags.0 & !RecordFlags::GAP_SUSPECT.0);
            }
            assert_eq!(run.records, expected, "{transport:?}");
        }
    }

    // Twenty messages of one session, then a new session that starts again
    // at 1: the session rebuilds, and nothing counts as lost.
    #[test]
    fn a_session_change_rebuilds_without_a_loss() {
        let total = message_count();
        let messages = vec![data("a", 1..=20), data("b", 1..=total)];
        for transport in BOTH {
            let run = stream(transport, vec![serve(messages.clone())], total as u64);
            assert!(run.controls.is_empty(), "{transport:?}");
            let expected = [run.replay(&first(20)), run.replay(&all())].concat();
            assert_eq!(run.records, expected, "{transport:?}");
        }
    }

    // One ITCH message per binary frame, numbered by the channel.
    #[test]
    fn an_opaque_websocket_feed_matches_the_replay() {
        let total = message_count();
        let server = Server::start(false, 1, move |_, conn| {
            for n in 1..=total {
                conn.send_binary(&message(n));
            }
            conn.hold();
        });
        let source = SourceConfig::WebSocket {
            framing: Framing::Opaque,
            channels: vec![channel(server.url().to_string())],
            reconnect: reconnect(),
            idle_timeout: Duration::from_secs(5),
        };
        let run = run_source(source, total as u64, SubscribeLog::default());
        assert!(run.controls.is_empty());
        assert_eq!(run.records, run.replay(&all()));
    }

    /// A source a host builds over a `WebSocketSource`, as one that fetches
    /// part of the feed over HTTP would: its own frames go into the inner
    /// source's batch, and the inner reconnects become its losses.
    struct HostWrapper {
        inner: WebSocketSource,
        /// Frames to add once the inner source has delivered `after` frames.
        added: Vec<WebSocketFrame>,
        after: usize,
        delivered: usize,
        losses: Vec<Loss>,
    }

    impl HostWrapper {
        fn new(config: WebSocketConfig, added: Vec<WebSocketFrame>, after: usize) -> Self {
            Self {
                inner: WebSocketSource::connect(config).expect("connect"),
                added,
                after,
                delivered: 0,
                losses: Vec::new(),
            }
        }
    }

    impl IngestSource for HostWrapper {
        type Frame = WebSocketFrame;

        fn recv_batch(
            &mut self,
            out: &mut Vec<WebSocketFrame>,
            max: usize,
        ) -> Result<usize, IngestError> {
            let read = self.inner.recv_batch(out, max)?;
            StreamSource::drain_losses(&mut self.inner, &mut self.losses);
            self.delivered += read;

            let mut added = 0;
            if self.delivered >= self.after {
                added = self.added.len().min(max - read);
                out.extend(self.added.drain(..added));
            }
            Ok(read + added)
        }
    }

    impl StreamSource for HostWrapper {
        fn drain_losses(&mut self, out: &mut Vec<Loss>) {
            out.append(&mut self.losses);
        }

        fn failed_reconnects(&self) -> u64 {
            StreamSource::failed_reconnects(&self.inner)
        }
    }

    fn now_ns() -> u64 {
        let since = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock after the epoch");
        u64::try_from(since.as_nanos()).expect("time fits in u64")
    }

    fn capture_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "datafeed_stream_source_{name}_{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        dir
    }

    /// Runs a capturing session over `source` until it has fed `frames`
    /// frames, then stops it. Returns what it published and its one capture
    /// part.
    fn run_host(source: HostWrapper, frames: u64, dir: &Path) -> (Vec<Published>, PathBuf) {
        let stop = Arc::new(AtomicBool::new(false));
        let sink = Collect::default();
        let mut session = FeedSession::builder(&NASDAQ, SourceConfig::Host)
            .venue_id(super::VENUE_ID)
            .taps(TapConfig {
                raw_dir: Some(dir.to_path_buf()),
                ..TapConfig::default()
            })
            .stop(Arc::clone(&stop))
            .build_with_source(source, sink.clone())
            .expect("a host source builds");
        let deadline = Instant::now() + DEADLINE;
        while session.stats().frames < frames {
            assert!(
                Instant::now() < deadline,
                "fed {} of {frames} frames",
                session.stats().frames
            );
            session.poll().expect("the host source runs");
        }
        stop.store(true, Ordering::Relaxed);
        run(session);

        assert_eq!(assert_manifests_verify(dir), 1, "one capture part");
        let [(part, _)] = &output_tree(dir)
            .into_iter()
            .filter(|(path, _)| path.ends_with(".mdc1.zst"))
            .collect::<Vec<_>>()[..]
        else {
            panic!("one capture part expected");
        };
        (sink.take(), dir.join(part))
    }

    /// Every row of the capture at `path`, as its stream and payload.
    fn captured(path: &Path) -> Vec<(StreamId, Vec<u8>)> {
        let mut source = CaptureReplay::from_reader(fs::File::open(path).expect("open capture"))
            .expect("the capture decodes");
        let mut frames = Vec::new();
        while source.recv_batch(&mut frames, usize::MAX) != Err(IngestError::Closed) {}
        frames
            .iter()
            .map(|frame| (frame.stream(), frame.payload().to_vec()))
            .collect()
    }

    // The server sends all but the fixture's last two messages. The host then
    // adds an empty frame and those two messages on the same stream, numbered
    // on from the source's counter, as it would add a fetched response. The
    // session taps and feeds them like the socket's frames, so the capture
    // replays to what it published.
    #[test]
    fn host_wrapper_frames_reach_the_capture_and_replay_like_socket_frames() {
        let total = message_count();
        let socket = total - 2;
        let server = Server::start(false, 1, move |_, conn| {
            for n in 1..=socket {
                conn.send_binary(&message(n));
            }
            conn.hold();
        });
        let mut payloads = vec![Vec::new(), message(total - 1), message(total)];
        let added = payloads
            .iter()
            .zip(socket as u64 + 1..)
            .map(|(payload, seq)| {
                WebSocketFrame::new(Bytes::from(payload.clone()), now_ns(), StreamId(0), seq)
            })
            .collect();
        let source = HostWrapper::new(server.config(&[]), added, socket);
        let dir = capture_dir("host_frames");

        let (mut published, part) = run_host(source, total as u64 + 1, &dir);
        let rows = captured(&part);
        let replayed = replay_capture(&part);
        let _ = fs::remove_dir_all(&dir);

        assert!(take_controls(&mut published).is_empty());
        let expected: Vec<(StreamId, Vec<u8>)> = (1..=socket)
            .map(message)
            .chain(payloads.drain(..))
            .map(|payload| (StreamId(0), payload))
            .collect();
        assert_eq!(rows, expected);
        assert!(
            published
                .iter()
                .any(|rec| rec.header.venue_seq > socket as u64 + 1),
            "the added messages publish records"
        );
        assert_eq!(published, replayed);
    }

    // Connection 0 sends messages 1 to 3 and drops, and connection 1 sends 4
    // to 6 numbered from 5. The wrapper hands the inner reconnect on as its
    // loss, so the gap record comes before the new connection's records, and
    // the capture keeps one part since nothing asked for a rebuild.
    #[test]
    fn host_wrapper_publishes_inner_reconnect_as_a_loss() {
        let server = Server::start(false, 2, |index, conn| {
            let numbers = if index == 0 { 1..=3 } else { 4..=6 };
            for n in numbers {
                conn.send_binary(&message(n));
            }
            if index == 1 {
                conn.hold();
            }
        });
        let mut config = server.config(&[]);
        config.reconnect_attempts = Some(3);
        config.backoff_initial = Duration::from_millis(1);
        let source = HostWrapper::new(config, Vec::new(), 0);
        let dir = capture_dir("host_loss");

        let (mut published, _) = run_host(source, 6, &dir);
        let _ = fs::remove_dir_all(&dir);

        let control_streams: Vec<StreamId> = published
            .iter()
            .filter(|rec| rec.header.rtype == rtype::CONTROL)
            .map(|rec| rec.stream)
            .collect();
        let controls = take_controls(&mut published);
        let [(at, control)] = controls[..] else {
            panic!("one control record expected, got {}", controls.len());
        };
        assert_eq!(control_streams, [StreamId(0)]);
        assert_eq!(
            (control.kind, control.hdr.venue_seq, control.aux),
            (ControlKind::GapDetected, 4, 0)
        );
        let reconnected = published
            .iter()
            .position(|rec| rec.header.venue_seq > 4)
            .expect("records from the new connection");
        assert_eq!(at, reconnected);
        assert!(published[..at].iter().all(|rec| rec.header.venue_seq < 4));
    }
}
