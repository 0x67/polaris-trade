//! The deployed path: runs the built `datafeed` binary on the NASDAQ order book
//! reference fixture with a raw capture tap and compares what it leaves on disk
//! with the library path and the committed seam baseline.
//!
//! The binary's sink discards records and the tap stores raw frames, so what
//! the binary normalizes is not observed. The digest check proves the capture
//! holds the baseline frames: replaying them through an adapter built here from
//! the same config values must reproduce the baseline digests.

mod support;

use std::{
    fs,
    path::{Path, PathBuf},
    process::Command,
    sync::{Arc, atomic::AtomicBool},
};
#[cfg(unix)]
use std::{process::Stdio, thread::sleep, time::Duration};

use datafeed::{
    app::{CliOverrides, load_config, run_config},
    venue::VenueRegistry,
};
use md_replay::CaptureReplay;
use polaris_plugin::POLARIS_PLUGIN_ABI_VERSION;
use serde_json::{Value, json};
#[cfg(unix)]
use support::capture_tree::wait_until;
use support::{
    capture_tree::{assert_manifests_verify, output_tree},
    digest::{config, digest_lines, expected_digests, replay_digest},
    plugins::plugin,
    reference_parity::binary_dump,
};

const STREAM_HEX: &str = include_str!("fixtures/orderbook-reference/stream.hex");
const CAPTURE_DATE: u32 = 20260521;
/// 2026-05-21 14:00 UTC, which is 10:00 in New York.
const TEN_IN_NEW_YORK: u64 = 1_779_372_000_000_000_000;

/// A scratch directory holding configs and capture trees. Removed when dropped.
struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let dir =
            std::env::temp_dir().join(format!("datafeed_deploy_{name}_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("create scratch dir");
        Scratch(dir)
    }

    /// Writes the reference fixture as a length-prefixed dump and returns its path.
    fn reference_dump(&self) -> PathBuf {
        let path = self.0.join("stream.bin");
        fs::write(&path, binary_dump(STREAM_HEX)).expect("write replay dump");
        path
    }

    /// Writes `<name>.json`: a replay of `dump` with its tap under `<name>_out`.
    fn config(&self, name: &str, dump: &Path, pacing: Value, step_ns: u64) -> (PathBuf, PathBuf) {
        let out = self.0.join(format!("{name}_out"));
        let config = json!({
            "venue": "nasdaq",
            "venue_id": 2,
            "session_midnight_ns": 0,
            "source": {
                "kind": "replay",
                "path": dump,
                "base_ts": 0,
                "step_ns": step_ns,
                "pacing": pacing,
            },
            "taps": {"raw_dir": out, "capture_date": CAPTURE_DATE, "partition": "1d"},
        });
        let path = self.0.join(format!("{name}.json"));
        fs::write(&path, config.to_string()).expect("write config");
        (path, out)
    }
}

/// Rewrites the config at `path` with `edit`.
fn edit_config(path: &Path, edit: impl FnOnce(&mut Value)) {
    let json = fs::read(path).expect("read config");
    let mut config: Value = serde_json::from_slice(&json).expect("config parses");
    edit(&mut config);
    fs::write(path, config.to_string()).expect("write config");
}

/// Makes the config at `path` run `venue` of the plugin at `library`.
fn select_plugin(path: &Path, library: &Path, venue: &str) {
    edit_config(path, |config| {
        config["plugin"] = json!(library);
        config["venue"] = json!(venue);
    });
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn binary(config: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_datafeed"));
    command.arg(config);
    command
}

/// Runs the config in process, the way a host embedding the library would.
fn run_library(config: &Path) {
    let config = load_config(config, &CliOverrides::default(), VenueRegistry::default())
        .expect("config loads");
    run_config(config, Arc::new(AtomicBool::new(false))).expect("library run");
}

fn only_leaf(tree: &[(String, Vec<u8>)]) -> PathBuf {
    let leaves: Vec<_> = tree
        .iter()
        .filter(|(p, _)| p.ends_with(".mdc1.zst"))
        .collect();
    assert_eq!(leaves.len(), 1, "one capture leaf, got {leaves:?}");
    PathBuf::from(&leaves[0].0)
}

// @lat: [[tests#Deployed binary#Binary capture matches the library and the baseline]]
#[test]
fn binary_capture_tree_matches_the_library_path_and_the_seam_baseline() {
    let scratch = Scratch::new("parity");
    let dump = scratch.reference_dump();
    let (bin_config, bin_out) = scratch.config("bin", &dump, json!({}), 1);
    let (lib_config, lib_out) = scratch.config("lib", &dump, json!({}), 1);

    let run = binary(&bin_config).output().expect("run datafeed");
    assert!(
        run.status.success(),
        "datafeed exited {}: {}",
        run.status,
        String::from_utf8_lossy(&run.stderr)
    );
    run_library(&lib_config);

    let tree = output_tree(&bin_out);
    assert_eq!(
        tree,
        output_tree(&lib_out),
        "binary and library trees differ"
    );
    assert_eq!(
        assert_manifests_verify(&bin_out),
        1,
        "one listed capture file"
    );

    assert_capture_matches_baseline(
        &bin_out.join(only_leaf(&tree)),
        "nasdaq-orderbook-reference",
    );
}

// The plugin declares NASDAQ's tag, version, feed id and session under another
// name, so its run must leave a built-in run's tree. The file name has the hours
// since the session opened: 10, or 14 from UTC midnight. The bare library name
// must open in the binary's start directory, which Linux does not search.
// @lat: [[tests#Deployed binary#Binary runs a plugin venue]]
#[test]
fn binary_captures_a_plugin_venue_under_the_data_it_declares() {
    let scratch = Scratch::new("plugin");
    let dump = scratch.reference_dump();
    let (bin_config, bin_out) = scratch.config("bin", &dump, json!({}), 1);
    let library = plugin("datafeed_test_plugin_nasdaq");
    let file = Path::new(library.file_name().expect("a library file name"));
    fs::copy(&library, scratch.0.join(file)).expect("copy the plugin");
    select_plugin(&bin_config, file, "test-nasdaq-plugin");
    let (lib_config, lib_out) = scratch.config("lib", &dump, json!({}), 1);
    for path in [&bin_config, &lib_config] {
        edit_config(path, |config| {
            config["source"]["base_ts"] = json!(TEN_IN_NEW_YORK);
            config["taps"]["partition"] = json!("1h");
        });
    }

    let run = binary(&bin_config)
        .current_dir(&scratch.0)
        .output()
        .expect("run datafeed");
    assert!(
        run.status.success(),
        "datafeed exited {}: {}",
        run.status,
        String::from_utf8_lossy(&run.stderr)
    );
    run_library(&lib_config);

    assert_eq!(output_tree(&bin_out), output_tree(&lib_out));
    assert_eq!(assert_manifests_verify(&bin_out), 1);
}

// An operator has only this line to tell which library to rebuild, and against
// which version.
// @lat: [[tests#Deployed binary#Binary names a refused plugin]]
#[test]
fn binary_names_a_refused_plugin_and_both_abi_versions() {
    let scratch = Scratch::new("refused");
    let (config, out) = scratch.config("refused", Path::new("x.bin"), json!({}), 1);
    let library = plugin("datafeed_test_plugin_other_abi");
    select_plugin(&config, &library, "nasdaq");

    let run = binary(&config).output().expect("run datafeed");
    assert!(!run.status.success(), "a refused plugin must fail the run");
    assert_eq!(
        String::from_utf8_lossy(&run.stderr).trim_end(),
        format!(
            "datafeed: plugin {}: plugin ABI version {}, host plugin ABI version {}",
            library.display(),
            POLARIS_PLUGIN_ABI_VERSION + 1,
            POLARIS_PLUGIN_ABI_VERSION
        )
    );
    assert!(!out.exists(), "nothing is captured");
}

// A deployment that asks for metrics never runs without them, so a recorder
// that cannot install fails the run before the session starts.
// @lat: [[tests#Deployed binary#Binary exits when the metrics recorder cannot install]]
#[cfg(feature = "exporter")]
#[test]
fn binary_exits_when_the_metrics_endpoint_cannot_bind() {
    let scratch = Scratch::new("metrics_bind");
    let dump = scratch.reference_dump();
    let (config, out) = scratch.config("metrics_bind", &dump, json!({}), 1);
    // held through the run, so the binary finds the port taken
    let taken = std::net::TcpListener::bind("127.0.0.1:0").expect("bind a local port");
    let bind = taken.local_addr().expect("local addr");
    edit_config(&config, |config| {
        config["observability"] = json!({"exporter": {"kind": "prometheus", "bind": bind}});
    });

    let run = binary(&config).output().expect("run datafeed");
    assert!(
        !run.status.success(),
        "a failed recorder install must fail the run"
    );
    // the same bind from here fails with the OS error the exporter got
    let cause = std::net::TcpListener::bind(bind).expect_err("port is taken");
    assert_eq!(
        String::from_utf8_lossy(&run.stderr).trim_end(),
        format!(
            "datafeed: observability init: the required metrics recorder failed to install: \
             failed to bind metrics exporter socket: {cause}"
        )
    );
    assert!(!out.exists(), "nothing is captured");
}

// @lat: [[tests#Deployed binary#Binary sends metrics and logs to an OTLP collector]]
#[cfg(feature = "exporter")]
#[test]
fn binary_sends_metrics_and_logs_to_an_otlp_collector() {
    use support::otlp::{Collector, holds};

    let scratch = Scratch::new("otlp");
    let dump = scratch.reference_dump();
    let run = |name: &str, logs: bool| {
        let collector = Collector::start();
        let (config, _) = scratch.config(name, &dump, json!({}), 1);
        edit_config(&config, |config| {
            config["observability"] = json!({"exporter": {
                "kind": "otlp",
                "endpoint": collector.endpoint(),
                "logs": logs,
            }});
        });
        let run = binary(&config).output().expect("run datafeed");
        assert!(
            run.status.success(),
            "{}",
            String::from_utf8_lossy(&run.stderr)
        );
        collector
    };

    let with_logs = run("otlp_logs", true);
    // both exports flush when the binary drops its exporter at exit
    assert!(
        with_logs
            .bodies("/v1/metrics")
            .iter()
            .any(|body| holds(body, "pipeline.records")),
        "the routed-record counter reaches the collector"
    );
    let logs = with_logs.bodies("/v1/logs");
    for line in ["feed session started", "feed session closed"] {
        assert!(
            logs.iter().any(|body| holds(body, line)),
            "`{line}` reaches the collector"
        );
    }

    let metrics_only = run("otlp_metrics_only", false);
    assert!(!metrics_only.bodies("/v1/metrics").is_empty());
    assert!(
        metrics_only.bodies("/v1/logs").is_empty(),
        "without `logs` the log lines stay on stdout"
    );
}

// @lat: [[tests#Deployed binary#Binary sends the error that ends a run to the collector]]
#[cfg(feature = "exporter")]
#[test]
fn binary_sends_the_error_that_ends_a_run_to_the_otlp_collector() {
    use support::otlp::{Collector, holds};

    let scratch = Scratch::new("otlp_error");
    let missing = scratch.0.join("missing.bin");
    let (config, _) = scratch.config("otlp_error", &missing, json!({}), 1);
    let collector = Collector::start();
    edit_config(&config, |config| {
        config["observability"] = json!({"exporter": {
            "kind": "otlp",
            "endpoint": collector.endpoint(),
            "logs": true,
        }});
    });

    let run = binary(&config).output().expect("run datafeed");
    assert!(!run.status.success(), "a missing replay file fails the run");
    let stderr = String::from_utf8_lossy(&run.stderr);
    assert_eq!(stderr.lines().count(), 1, "one fatal line: {stderr}");
    let error = stderr
        .trim_end()
        .strip_prefix("datafeed: ")
        .expect("the fatal line names the binary");
    assert!(
        collector
            .bodies("/v1/logs")
            .iter()
            .any(|body| holds(body, "feed run failed") && holds(body, error)),
        "the collector gets the error stderr shows: {error}"
    );
}

// @lat: [[tests#Deployed binary#Binary refuses OTLP headers from the environment unless told to merge]]
#[cfg(feature = "exporter")]
#[test]
fn binary_refuses_otlp_headers_from_the_environment_unless_told_to_merge() {
    use support::otlp::Collector;

    let scratch = Scratch::new("otlp_env_headers");
    let dump = scratch.reference_dump();
    let collector = Collector::start();
    let run = |name: &str, extra: Value| {
        let (config, out) = scratch.config(name, &dump, json!({}), 1);
        edit_config(&config, |config| {
            let mut exporter = json!({"kind": "otlp", "endpoint": collector.endpoint()});
            exporter
                .as_object_mut()
                .expect("an object")
                .extend(extra.as_object().expect("an object").clone());
            config["observability"] = json!({"exporter": exporter});
        });
        let run = binary(&config)
            .env("OTEL_EXPORTER_OTLP_HEADERS", "x-from-env=env-secret")
            .output()
            .expect("run datafeed");
        (run, out)
    };

    let (rejected, out) = run("otlp_env_reject", json!({}));
    let stderr = String::from_utf8_lossy(&rejected.stderr);
    assert!(
        !rejected.status.success(),
        "the default refuses the variable"
    );
    assert!(stderr.contains("OTEL_EXPORTER_OTLP_HEADERS"), "{stderr}");
    assert!(!stderr.contains("env-secret"), "{stderr}");
    assert!(!out.exists(), "nothing is captured");

    // the other new keys ride along, so a value they do not take fails the run
    let (merged, _) = run(
        "otlp_env_merge",
        json!({"env_headers": "merge", "temporality": "delta", "export_interval": "10s"}),
    );
    assert!(
        merged.status.success(),
        "{}",
        String::from_utf8_lossy(&merged.stderr)
    );
    assert!(!collector.bodies("/v1/metrics").is_empty());
}

// @lat: [[tests#Deployed binary#Binary logs the source of the SoupBinTCP password]]
#[test]
fn binary_logs_where_the_soupbin_password_came_from() {
    let scratch = Scratch::new("password_env");
    let config = scratch.0.join("live.json");
    // A set anchor fails a live run after the config has loaded and before
    // the first dial, so the binary exits on its own.
    let live = json!({
        "venue": "nasdaq",
        "venue_id": 2,
        "session_midnight_ns": 1,
        "source": {
            "kind": "live",
            "endpoint": "127.0.0.1:9",
            "password_env": "FEED_PASSWORD",
            "soupbin": {"username": "FEED01"},
        },
    });
    fs::write(&config, live.to_string()).expect("write config");
    let run = |rust_log: Option<&str>| {
        let mut command = binary(&config);
        command
            .env("FEED_PASSWORD", "pw-cli")
            .env_remove("RUST_LOG");
        if let Some(filter) = rust_log {
            command.env("RUST_LOG", filter);
        }
        let run = command.output().expect("run datafeed");
        let stderr = String::from_utf8_lossy(&run.stderr).into_owned();
        assert!(
            !run.status.success(),
            "a set anchor fails the run: {stderr}"
        );
        assert!(stderr.contains("session_midnight_ns"), "{stderr}");
        stderr
    };

    let stderr = run(None);
    assert!(
        stderr
            .lines()
            .any(|line| line.contains("FEED_PASSWORD") && line.contains("environment")),
        "{stderr}"
    );
    assert!(!stderr.contains("pw-cli"), "{stderr}");

    let quiet = run(Some("error"));
    assert!(!quiet.contains("FEED_PASSWORD"), "{quiet}");
}

/// The prefix spans many 64-frame batches, which the reference fixture does
/// not, so this checks the capture across batch boundaries. Needs
/// `NASDAQ_ITCH_PREFIX`; see the `seam_parity` module doc.
// @lat: [[tests#Deployed binary#Binary capture of the prefix matches the baseline]]
#[test]
#[ignore = "needs NASDAQ_ITCH_PREFIX; see the seam_parity module doc"]
fn binary_capture_of_the_itch_prefix_matches_the_seam_baseline() {
    let prefix = PathBuf::from(
        std::env::var_os("NASDAQ_ITCH_PREFIX").expect("NASDAQ_ITCH_PREFIX must be set"),
    );
    let scratch = Scratch::new("prefix");
    let (config, out) = scratch.config("prefix", &prefix, json!({}), 1);

    let run = binary(&config).output().expect("run datafeed");
    assert!(
        run.status.success(),
        "datafeed exited {}: {}",
        run.status,
        String::from_utf8_lossy(&run.stderr)
    );

    assert_manifests_verify(&out);
    assert_capture_matches_baseline(
        &out.join(only_leaf(&output_tree(&out))),
        "nasdaq-itch-prefix",
    );
}

/// Replays the capture leaf through the NASDAQ adapter and requires the
/// fixture's committed digest lines.
fn assert_capture_matches_baseline(leaf: &Path, fixture: &str) {
    let source = CaptureReplay::from_reader(fs::File::open(leaf).expect("open leaf"))
        .expect("capture decodes");
    let config = config("nasdaq", 2, 0);
    let mut adapter = (config.venue.make)(&config).expect("the adapter builds");
    let (sink, _) = replay_digest(&config, &mut *adapter, source);
    assert_eq!(
        digest_lines(fixture, &sink),
        expected_digests(fixture),
        "records rebuilt from the binary's capture differ from the committed baseline"
    );
}

// A replay ignores the stop flag (see `app::run_config`), so a SIGINT in the
// middle of one must neither kill the process nor cut the capture short: the
// run finishes, closes its tap, and leaves the tree an undisturbed run leaves.
// @lat: [[tests#Deployed binary#SIGINT during a replay changes nothing]]
#[cfg(unix)]
#[test]
fn sigint_during_a_replay_leaves_the_tree_of_an_undisturbed_run() {
    let scratch = Scratch::new("sigint");
    // 33 steps of 100 ms in real time keep the run alive for about 3 s.
    let pacing = json!({"default_mode": {"mode": "real-time"}});
    let dump = scratch.reference_dump();
    let (slow_config, slow_out) = scratch.config("slow", &dump, pacing, 100_000_000);
    let (ref_config, ref_out) = scratch.config("ref", &dump, json!({}), 100_000_000);

    let mut child = binary(&slow_config)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn datafeed");
    // Frames reach the tap only when the paced batch completes, so no file
    // marks the middle of the run; give the handlers time to install instead.
    sleep(Duration::from_secs(1));
    // An exited child still receives `kill` while unreaped, so a finished run
    // must fail here, before the signal.
    assert!(
        child.try_wait().expect("poll child").is_none(),
        "the run ended before SIGINT was sent"
    );
    // SAFETY: `kill` takes a pid and a signal number and touches no memory.
    let rc = unsafe { libc::kill(child.id() as libc::pid_t, libc::SIGINT) };
    assert_eq!(rc, 0, "SIGINT not delivered");
    wait_until("the binary to exit", || {
        child.try_wait().expect("poll child").is_some()
    });
    let run = child.wait_with_output().expect("collect output");
    assert!(
        run.status.success(),
        "datafeed exited {}: {}",
        run.status,
        String::from_utf8_lossy(&run.stderr)
    );

    run_library(&ref_config);
    assert_eq!(output_tree(&slow_out), output_tree(&ref_out));
    assert_eq!(assert_manifests_verify(&slow_out), 1);
}
