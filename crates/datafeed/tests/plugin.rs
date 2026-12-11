//! Venue adapters loaded from shared libraries, the test plugins under
//! `tests/plugins/`, through the config a deployment writes and through
//! `plugin::load`.

mod support;

use std::{
    env, fs,
    path::{Path, PathBuf},
    process,
};

use datafeed::{
    ConfigError, FeedError, FeedSession, FeedSessionBuilder, OwnedRecord,
    app::{CliOverrides, load_config},
    config::{DatafeedConfig, SourceConfig},
    plugin::{self, PluginLoadError},
    session::SessionError,
    venue::{Iteration, VenueRegistry},
};
use md_pipeline::{AdapterFault, ClosureModel, OutputSink, RollModel, SessionModel, StreamId};
use polaris_plugin::{POLARIS_PLUGIN_ABI_VERSION, POLARIS_PLUGIN_ERR_CONFIG, PluginError};
use serde_json::json;
use support::{
    digest::{DigestSink, digest_lines, expected_digests},
    plugins::plugin,
    reference_parity::binary_dump,
};

const FIXTURE: &str = "nasdaq-orderbook-reference";
const STREAM_HEX: &str = include_str!("fixtures/orderbook-reference/stream.hex");
// venue id every NASDAQ test uses; a BinaryFILE has no header to adopt one from
const NASDAQ_VENUE: u16 = 2;
const NASDAQ_PLUGIN: &str = "test-nasdaq-plugin";
const PANICKING_PLUGIN: &str = "test-panicking-plugin";

/// Writes the order book reference fixture where a replay source can open it.
fn reference_dump(name: &str) -> PathBuf {
    let path = env::temp_dir().join(format!("datafeed_plugin_{name}_{}.bin", process::id()));
    fs::write(&path, binary_dump(STREAM_HEX)).expect("write replay dump");
    path
}

/// Writes a capture for the panicking plugin with one frame, on its second
/// stream. Only a capture can replay into a venue that has two.
fn stream_1_capture(name: &str, venue: u16) -> PathBuf {
    let meta = md_capture::CaptureMeta {
        venue,
        date: 20260521,
        schema: 1,
        feed: 200, // the feed id that plugin declares
        iteration: md_capture::ITERATION_UNSPECIFIED,
    };
    let mut writer = md_capture::RawWriter::new(Vec::new(), meta).expect("open capture writer");
    writer.write_row(1, 0, b"frame").expect("write capture row");
    let path = env::temp_dir().join(format!("datafeed_plugin_{name}_{}.mdc1", process::id()));
    fs::write(&path, writer.finish().expect("finish capture")).expect("write capture");
    path
}

/// A replay of `dump` by `venue` of the plugin at `library`.
fn config_json(library: &Path, venue: &str, venue_id: u16, dump: &Path) -> String {
    json!({
        "plugin": library,
        "venue": venue,
        "venue_id": venue_id,
        "session_midnight_ns": 0,
        "source": {"kind": "replay", "path": dump, "format": "auto"},
    })
    .to_string()
}

fn decode(json: &str) -> Result<DatafeedConfig, FeedError> {
    DatafeedConfig::from_json(json, VenueRegistry::default())
}

/// Why a config that names the plugin at `library` did not load.
fn load_error(library: &Path) -> PluginLoadError {
    match decode(&config_json(library, NASDAQ_PLUGIN, 1, Path::new("x.bin"))) {
        Err(FeedError::Plugin(err)) => err,
        other => panic!("expected a plugin error, got: {other:?}"),
    }
}

/// Polls a replay to its end.
fn replay(mut session: FeedSession) -> Vec<OwnedRecord> {
    let mut records = Vec::new();
    loop {
        match session.poll(&mut records, usize::MAX) {
            Ok(_) => {}
            Err(FeedError::Closed) => break,
            Err(err) => panic!("replay failed: {err}"),
        }
    }
    session.close().expect("close with no capture tap");
    records
}

// A plugin's records are the built-in adapter's: from a config file, and from
// a host that loads the plugin and builds the session in code.
// @lat: [[tests#Plugin loading#Plugin replay matches the seam baseline]]
#[test]
fn a_plugin_venue_replays_to_the_seam_baseline() {
    let library = plugin("datafeed_test_plugin_nasdaq");
    let dump = reference_dump("parity");
    let file = dump.with_extension("yaml");
    let yaml = format!(
        "plugin: '{}'\nvenue: {NASDAQ_PLUGIN}\nvenue_id: {NASDAQ_VENUE}\nsession_midnight_ns: 0\n\
         source: {{ kind: replay, path: '{}' }}\n",
        library.display(),
        dump.display()
    );
    fs::write(&file, yaml).expect("write config");
    let config = load_config(&file, &CliOverrides::default(), VenueRegistry::default())
        .expect("the plugin config loads");
    let source: SourceConfig = config.source.clone();
    // SAFETY: the library is this package's own test plugin.
    let venue = unsafe { plugin::load(&library) }.expect("the plugin loads");

    let builders = [
        FeedSessionBuilder::from(config),
        FeedSession::builder(venue, source).venue_id(NASDAQ_VENUE),
    ];
    for builder in builders {
        let mut sink = DigestSink::default();
        for record in replay(builder.build().expect("the session builds")) {
            sink.publish(record.as_record_ref())
                .expect("a digest sink cannot fail");
        }
        assert_eq!(digest_lines(FIXTURE, &sink), expected_digests(FIXTURE));
    }
    let _ = (fs::remove_file(dump), fs::remove_file(file));
}

// A wrong session rolls the plugin's captures at the wrong time. Wrong streams
// or a wrong `soupbin_live` make the host refuse a source the plugin supports.
// @lat: [[tests#Plugin loading#Declared venue]]
#[test]
fn a_descriptor_takes_session_streams_and_soupbin_live_from_its_plugin() {
    let library = plugin("datafeed_test_plugin_panicking");
    // SAFETY: the library is this package's own test plugin.
    let venue = unsafe { plugin::load(&library) }.expect("the plugin loads");

    assert_eq!(
        venue.session,
        SessionModel {
            roll: RollModel::DailyZoned {
                tz: "Asia/Singapore",
                local_ns: -7 * 3_600_000_000_000,
            },
            closure: ClosureModel::Weekend {
                close_dow: 5,
                open_dow: 0,
            },
        }
    );
    assert_eq!(venue.streams, [StreamId(0), StreamId(1)]);
    assert!(venue.soupbin_live);
    assert_eq!(
        venue.iterations,
        [
            Iteration {
                id: 3,
                doc_version: "3.0",
                effective: 0,
            },
            Iteration {
                id: 4,
                doc_version: "3.1",
                effective: 0,
            },
        ]
    );
}

// The frame is on stream 1, so a session that loses the plugin's second stream
// ends before the plugin sees it.
// @lat: [[tests#Plugin loading#Plugin panic]]
#[test]
fn a_plugin_panic_ends_the_session_and_the_host_survives() {
    let capture = stream_1_capture("panic", 1);
    let library = plugin("datafeed_test_plugin_panicking");
    let config = decode(&config_json(&library, PANICKING_PLUGIN, 1, &capture))
        .expect("the plugin config loads");
    let mut session = FeedSessionBuilder::from(config)
        .build()
        .expect("the session builds");

    let fault = session.poll(&mut Vec::new(), usize::MAX);
    assert!(
        matches!(
            fault,
            Err(FeedError::Session(SessionError::Adapter(
                AdapterFault::Panicked
            )))
        ),
        "got: {fault:?}"
    );
    let end = session.poll(&mut Vec::new(), usize::MAX);
    assert!(matches!(end, Err(FeedError::Closed)), "got: {end:?}");
    session.close().expect("close frees the poisoned adapter");

    let dump = reference_dump("after_panic");
    let library = plugin("datafeed_test_plugin_nasdaq");
    let config = decode(&config_json(&library, NASDAQ_PLUGIN, 1, &dump)).expect("config loads");
    let session = FeedSessionBuilder::from(config).build();
    let records = replay(session.expect("the next session builds"));
    assert!(
        !records.is_empty(),
        "the host runs another plugin after the panic"
    );
    let _ = (fs::remove_file(capture), fs::remove_file(dump));
}

#[test]
fn a_plugin_that_refuses_its_config_fails_the_build() {
    let capture = stream_1_capture("refused", 0);
    let library = plugin("datafeed_test_plugin_panicking");
    let config = decode(&config_json(&library, PANICKING_PLUGIN, 0, &capture))
        .expect("the plugin itself loads");
    let err = FeedSessionBuilder::from(config).build().err();
    assert!(
        matches!(
            &err,
            Some(FeedError::Plugin(PluginLoadError::Refused {
                path,
                source: PluginError::Failed {
                    entry: "create",
                    status: POLARIS_PLUGIN_ERR_CONFIG,
                },
            })) if *path == library
        ),
        "got: {err:?}"
    );
    let _ = fs::remove_file(capture);
}

// @lat: [[tests#Plugin loading#Another ABI version]]
#[test]
fn a_plugin_of_another_abi_version_is_refused_with_both_versions() {
    let library = plugin("datafeed_test_plugin_other_abi");
    let err = load_error(&library);
    assert!(
        matches!(
            &err,
            PluginLoadError::Refused {
                path,
                source: PluginError::AbiVersion { found, expected },
            } if *path == library
                && *found == POLARIS_PLUGIN_ABI_VERSION + 1
                && *expected == POLARIS_PLUGIN_ABI_VERSION
        ),
        "got: {err:?}"
    );
}

// Each refusal names the absolute path, which tells an operator where a
// relative one was looked up.
// @lat: [[tests#Plugin loading#Not a plugin]]
#[test]
fn a_file_that_is_no_plugin_is_refused() {
    let library = plugin("datafeed_test_plugin_no_entry");
    let err = load_error(&library);
    assert!(
        matches!(
            &err,
            PluginLoadError::MissingSymbol {
                path,
                symbol: "polaris_adapter_entry",
                ..
            } if *path == library
        ),
        "got: {err:?}"
    );

    let cwd = env::current_dir().expect("current directory");
    for name in ["Cargo.toml", "no-such-plugin"] {
        let err = load_error(Path::new(name));
        assert!(
            matches!(&err, PluginLoadError::Open { path, .. } if *path == cwd.join(name)),
            "{name}: {err:?}"
        );
    }
    let err = load_error(Path::new(""));
    assert!(matches!(err, PluginLoadError::Path { .. }), "got: {err:?}");
}

// Either mistake would run a venue the operator did not mean: a config that
// loads a plugin and selects another venue, or two venues under one name.
// @lat: [[tests#Plugin loading#Venue name]]
#[test]
fn a_config_selects_its_plugins_venue_and_the_name_is_free() {
    let library = plugin("datafeed_test_plugin_nasdaq");
    let config = |venue| config_json(&library, venue, 1, Path::new("x.bin"));

    let err = decode(&config("nasdaq")).expect_err("the built-in venue is not the plugin's");
    assert!(
        matches!(
            &err,
            FeedError::Config(ConfigError::PluginVenueMismatch {
                path,
                declared: NASDAQ_PLUGIN,
                venue,
            }) if *path == library && venue == "nasdaq"
        ),
        "got: {err:?}"
    );

    // SAFETY: the library is this package's own test plugin.
    let venue = unsafe { plugin::load(&library) }.expect("the plugin loads");
    let mut venues = VenueRegistry::default();
    venues.register(venue).expect("no built-in has the name");
    let err = DatafeedConfig::from_json(&config(NASDAQ_PLUGIN), venues)
        .expect_err("the host registered the name first");
    assert!(
        matches!(
            err,
            FeedError::Config(ConfigError::DuplicateVenue {
                name: NASDAQ_PLUGIN
            })
        ),
        "got: {err:?}"
    );
}
