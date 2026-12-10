use std::{
    fmt::{Debug, Write as _},
    fs,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU8, Ordering},
    },
};

use md_pipeline::DynAdapter;
use tracing::{
    Event, Level, Metadata, Subscriber,
    field::{Field, Visit},
    span,
};

use super::*;
use crate::{
    FeedError, FeedSession, FeedSessionBuilder,
    app::reconcile_replay_capture,
    config::{
        DatafeedConfig, LoadMode, PacingConfig, ReplayFormat, SinkKind, SourceConfig, TapConfig,
        default_resolution_tokens,
    },
    venue::NASDAQ,
};

// Entry 6 has no effective date on purpose: a lookup by date must pass over it.
const TABLE: &[Iteration] = &[
    Iteration {
        id: 4,
        doc_version: "4.0",
        effective: 20250918,
    },
    Iteration {
        id: 5,
        doc_version: "5.0",
        effective: 20260422,
    },
    Iteration {
        id: 6,
        doc_version: "6.0",
        effective: 0,
    },
    Iteration {
        id: 7,
        doc_version: "7.0",
        effective: 20261014,
    },
];

static FOUR: VenueDescriptor = VenueDescriptor {
    name: "test-four-iterations",
    iterations: TABLE,
    ..NASDAQ
};

// The order is the contract: the config wins over the capture, the tag over
// the date, and the date over the default. A date lookup takes the newest
// dated entry on or before the day, both at a boundary and before the first.
#[test]
fn resolve_cases() {
    use IterationSource::{CaptureDate, CaptureTag, Config, Latest};

    let cases = [
        ((5, 7, 20261101), (5, Config)),
        ((0, 5, 20261101), (5, CaptureTag)),
        ((0, 0, 20260421), (4, CaptureDate)),
        ((0, 0, 20260422), (5, CaptureDate)),
        ((0, 0, 20261013), (5, CaptureDate)),
        ((0, 0, 20261014), (7, CaptureDate)),
        ((0, 0, 20250101), (4, CaptureDate)),
        ((0, 0, 0), (7, Latest)),
        ((0, 6, 20260601), (6, CaptureTag)),
    ];
    for ((configured, tag, date), want) in cases {
        let got = resolve(&FOUR, configured, tag, date).expect("resolves");
        assert_eq!(got, want, "configured {configured}, tag {tag}, date {date}");
    }

    // NASDAQ's one entry has no date, so a capture date cannot pick it
    for date in [0, 20200130, 20261101] {
        assert_eq!(resolve(&NASDAQ, 0, 0, date).expect("resolves"), (1, Latest));
    }
}

// The operator fixes a wrong `iteration` from this message alone, so it has
// to list what the venue does have, each id beside its document version.
#[test]
fn unknown_configured_id_lists_known() {
    let err = resolve(&FOUR, 9, 0, 0).expect_err("9 is not in the table");
    assert!(
        matches!(err, ConfigError::IterationUnknown { iteration: 9, .. }),
        "{err:?}"
    );

    let text = err.to_string();
    for known in [
        "4 (document 4.0)",
        "5 (document 5.0)",
        "6 (document 6.0)",
        "7 (document 7.0)",
    ] {
        assert!(text.contains(known), "{text}");
    }
}

// A capture tagged by a newer build than this one must stop the run. The date
// is ignored on purpose: falling back to it would decode under a guess.
#[test]
fn unknown_capture_tag_fails() {
    let err = resolve(&FOUR, 0, 9, 20261101).expect_err("9 is not in the table");
    assert!(
        matches!(
            err,
            ConfigError::CaptureIterationUnknown {
                iteration: 9,
                newest: Iteration { id: 7, .. },
                ..
            }
        ),
        "{err:?}"
    );
}

#[test]
fn live_takes_the_newest_and_refuses_a_configured_id() {
    assert_eq!(live(&FOUR, 0).expect("resolves"), 7);

    let err = live(&FOUR, 7).expect_err("even the newest id is refused");
    assert!(
        matches!(err, ConfigError::LiveIterationSet { iteration: 7 }),
        "{err:?}"
    );
}

// The refusal has to come from the session build, for both live sources, so
// no host or config file can start a pinned live session.
#[test]
fn live_config_with_iteration_is_refused() {
    let endpoint = "127.0.0.1:1".parse().expect("socket address");
    let sources = [
        SourceConfig::Live {
            endpoint,
            soupbin: Default::default(),
        },
        SourceConfig::LiveDual {
            primary_endpoint: endpoint,
            secondary_endpoint: endpoint,
            soupbin: Default::default(),
        },
    ];
    for source in sources {
        let Err(err) = FeedSession::builder(&FOUR, source).iteration(5).build() else {
            panic!("a live session with an iteration set must not build");
        };
        assert!(
            matches!(
                err,
                FeedError::Config(ConfigError::LiveIterationSet { iteration: 5 })
            ),
            "{err}"
        );
    }
}

/// Collects each event's level and its fields as `name=value` text.
struct Capture(Arc<Mutex<Vec<(Level, String)>>>);

struct FieldText(String);

impl Visit for FieldText {
    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        let _ = write!(self.0, "{}={value:?} ", field.name());
    }
}

impl Subscriber for Capture {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
        span::Id::from_u64(1)
    }

    fn record(&self, _: &span::Id, _: &span::Record<'_>) {}

    fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}

    fn event(&self, event: &Event<'_>) {
        let mut fields = FieldText(String::new());
        event.record(&mut fields);
        self.0
            .lock()
            .expect("capture lock")
            .push((*event.metadata().level(), fields.0));
    }

    fn enter(&self, _: &span::Id) {}

    fn exit(&self, _: &span::Id) {}
}

/// the events `replay` logs for one input, and the id it returns
fn replay_logged(
    venue: &VenueDescriptor,
    configured: u8,
    tag: u8,
    date: u32,
) -> (u8, Vec<(Level, String)>) {
    let events = Arc::new(Mutex::new(Vec::new()));
    let id = tracing::subscriber::with_default(Capture(Arc::clone(&events)), || {
        replay(venue, configured, tag, date).expect("resolves")
    });
    let events = events.lock().expect("capture lock").clone();
    (id, events)
}

// A run that guessed its iteration says so once, and a run that was told
// stays quiet. Operators filter on these fields, so the test reads them.
#[test]
fn replay_logs_once_when_the_iteration_is_a_guess() {
    let (id, events) = replay_logged(&FOUR, 0, 0, 20260501);
    assert_eq!(id, 5);
    let [(level, fields)] = events.as_slice() else {
        panic!("a date lookup logs one line, got {events:?}");
    };
    assert_eq!(*level, Level::INFO);
    for field in [
        "venue=\"test-four-iterations\"",
        "iteration=5",
        "doc_version=\"5.0\"",
        "source=\"capture_date\"",
    ] {
        assert!(fields.contains(field), "{fields}");
    }

    let (id, events) = replay_logged(&FOUR, 0, 0, 0);
    assert_eq!(id, 7);
    let [(level, fields)] = events.as_slice() else {
        panic!("a default to the newest logs one line, got {events:?}");
    };
    assert_eq!(*level, Level::WARN);
    assert!(fields.contains("source=\"latest\""), "{fields}");

    for (configured, tag, date) in [(5, 0, 0), (5, 7, 20250101), (0, 5, 20260501), (0, 6, 0)] {
        let (_, events) = replay_logged(&FOUR, configured, tag, date);
        assert!(events.is_empty(), "{configured} {tag} {date}: {events:?}");
    }
}

// A tag that disagrees with the date marks a mislabelled capture. The tag is
// still used, and the line names the iteration the date would have picked.
#[test]
fn tag_and_date_disagreement_warns() {
    let (id, events) = replay_logged(&FOUR, 0, 4, 20261101);
    assert_eq!(id, 4);

    let [(level, fields)] = events.as_slice() else {
        panic!("a disagreement logs one line, got {events:?}");
    };
    assert_eq!(*level, Level::WARN);
    for field in ["iteration=4", "source=\"capture_tag\"", "by_date=7"] {
        assert!(fields.contains(field), "{fields}");
    }
}

// Every NASDAQ replay defaults to its one iteration. A warning there would
// fire on each run and teach operators to ignore the line.
#[test]
fn venue_with_one_iteration_does_not_warn() {
    let (id, events) = replay_logged(&NASDAQ, 0, 0, 20200130);
    assert_eq!(id, 1);
    assert!(events.is_empty(), "{events:?}");
}

fn replay_config(path: &Path, iteration: u8) -> DatafeedConfig {
    replay_config_for(&FOUR, path, iteration)
}

fn replay_config_for(
    venue: &'static VenueDescriptor,
    path: &Path,
    iteration: u8,
) -> DatafeedConfig {
    DatafeedConfig {
        venue,
        plugin: None,
        venue_id: 0,
        session_midnight_ns: 0,
        iteration,
        source: SourceConfig::Replay {
            path: path.to_path_buf(),
            format: ReplayFormat::Auto,
            base_ts: 0,
            step_ns: 1,
            load: LoadMode::default(),
            pacing: PacingConfig::default(),
        },
        sink: SinkKind::Null,
        taps: TapConfig::default(),
        ohlcv_resolutions: default_resolution_tokens(),
        order_capacity: 0,
        observability: None,
    }
}

/// an MDC1 capture with no rows, tagged `iteration` and dated `date`
fn capture_file(name: &str, iteration: u8, date: u32) -> PathBuf {
    let meta = md_capture::CaptureMeta {
        venue: 3,
        date,
        schema: 1,
        feed: FOUR.feed_id,
        iteration,
    };
    let bytes = md_capture::RawWriter::new(Vec::new(), meta)
        .expect("open capture writer")
        .finish()
        .expect("finish capture writer");

    let path = std::env::temp_dir().join(format!("datafeed_iteration_{name}.mdc"));
    fs::write(&path, bytes).expect("write capture fixture");
    path
}

// The reconcile step is what a session build runs, so these go through real
// headers on disk: the tag, a capture written before the tag existed, a file
// with no header at all, and a config that overrides a tagged capture.
#[test]
fn replay_takes_its_iteration_from_the_capture_header() {
    let tagged = capture_file("tagged", 5, 20261101);
    let untagged = capture_file("untagged", md_capture::ITERATION_UNSPECIFIED, 20260501);
    let headerless = std::env::temp_dir().join("datafeed_iteration_headerless.bin");
    fs::write(&headerless, [0u8, 1, b'S']).expect("write binary fixture");

    let cases = [
        (&tagged, 0, 5),
        (&untagged, 0, 5),
        (&headerless, 0, 7),
        (&tagged, 4, 4),
    ];
    for (path, configured, want) in cases {
        let mut config = replay_config(path, configured);
        reconcile_replay_capture(&mut config).expect("reconciles");
        assert_eq!(
            config.iteration,
            want,
            "{} configured {configured}",
            path.display()
        );
    }

    let mut config = replay_config(&tagged, 9);
    let err = reconcile_replay_capture(&mut config).expect_err("9 is not in the table");
    assert!(
        matches!(err, ConfigError::IterationUnknown { iteration: 9, .. }),
        "{err:?}"
    );
}

static ADAPTER_SAW: AtomicU8 = AtomicU8::new(0);

fn make_recording(config: &DatafeedConfig) -> Result<Box<dyn DynAdapter>, FeedError> {
    ADAPTER_SAW.store(config.iteration, Ordering::Relaxed);
    (NASDAQ.make)(config)
}

// An adapter that picks a layout or a value table does it once, when it is
// built, from the config it is handed. That config must hold the resolved id
// by then, not the 0 the file left.
#[test]
fn adapter_reads_config_iteration() {
    static RECORDING: VenueDescriptor = VenueDescriptor {
        name: "test-recording",
        iterations: TABLE,
        make: &make_recording,
        ..NASDAQ
    };
    let path = capture_file("adapter", 5, 20261101);

    let built = FeedSessionBuilder::from(replay_config_for(&RECORDING, &path, 0)).build();
    assert!(built.is_ok(), "{:?}", built.err());
    assert_eq!(ADAPTER_SAW.load(Ordering::Relaxed), 5);
}

fn first_capture_under(dir: &Path) -> Option<PathBuf> {
    for entry in fs::read_dir(dir).ok()?.flatten() {
        let path = entry.path();
        if path.is_dir() {
            if let Some(found) = first_capture_under(&path) {
                return Some(found);
            }
        } else if path.to_string_lossy().ends_with(".mdc1.zst") {
            return Some(path);
        }
    }
    None
}

// A capture re-recorded from a replay must keep the iteration it was first
// recorded under. Stamping the venue's newest (7 here) or leaving the byte 0
// would make the copy decode differently from its source.
#[test]
fn replay_of_a_tagged_capture_rerecords_its_tag() {
    let meta = md_capture::CaptureMeta {
        venue: 3,
        date: 20261101,
        schema: 1,
        feed: FOUR.feed_id,
        iteration: 5,
    };
    let open = FOUR
        .session
        .resolve_anchor(meta.date, &md_pipeline::BundledTzdb::new())
        .expect("New York anchor resolves");
    // `S` system event, start of messages: locate, tracking, 6-byte time, code
    let event = [b'S', 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, b'O'];
    let mut writer = md_capture::RawWriter::new(Vec::new(), meta).expect("open capture writer");
    writer.write_row(0, open + 10, &event).expect("write row");
    let source = std::env::temp_dir().join("datafeed_iteration_rerecord.mdc");
    fs::write(&source, writer.finish().expect("finish capture writer")).expect("write fixture");
    let raw_dir = std::env::temp_dir().join("datafeed_iteration_rerecord_raw");
    let _ = fs::remove_dir_all(&raw_dir);

    let mut config = replay_config(&source, 0);
    config.taps.raw_dir = Some(raw_dir.clone());
    let mut session = FeedSessionBuilder::from(config)
        .build()
        .unwrap_or_else(|err| panic!("session builds: {err}"));
    let mut records = Vec::new();
    loop {
        match session.poll(&mut records, 64) {
            Ok(_) => {}
            Err(FeedError::Closed) => break,
            Err(err) => panic!("replay faults: {err}"),
        }
    }
    session.close().expect("tap finishes");

    let written = first_capture_under(&raw_dir).expect("the tap wrote a capture");
    let (_, rerecorded) = md_capture::RawReader::new(std::io::Cursor::new(
        fs::read(&written).expect("read the written capture"),
    ))
    .expect("open the written capture");
    assert_eq!(rerecorded.iteration, 5);

    let _ = fs::remove_dir_all(&raw_dir);
}
