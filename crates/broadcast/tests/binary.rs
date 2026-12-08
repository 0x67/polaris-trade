//! The built `polaris-broadcast` binary: its command line, exit codes and
//! shutdown signals.

mod support;

use std::{
    fs,
    io::Read,
    net::{SocketAddr, TcpListener, TcpStream},
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    thread,
    time::{Duration, Instant},
};

use support::net::Downstream;

const BINARY: &str = env!("CARGO_BIN_EXE_polaris-broadcast");
const FIXTURE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../venues/nasdaq/tests/fixtures/nasdaq_itch_v5_prefix.bin"
);

fn scratch(name: &str, text: &str) -> PathBuf {
    let path = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    fs::write(&path, text).expect("scratch file");
    path
}

fn run(args: &[&Path]) -> Output {
    Command::new(BINARY)
        .args(args)
        .output()
        .expect("run the binary")
}

#[test]
fn wrong_command_lines_and_refused_configs_exit_non_zero() {
    let unknown_key = scratch(
        "unknown-key.yaml",
        "
upstream: { kind: live, endpoint: 127.0.0.1:9000, login: { username: USER01, password: up-pass } }
listen: 127.0.0.1:0
accounts: [{ username: DESK01, password: desk-pass }]
listen_backlog: 5
",
    );
    let missing = Path::new(env!("CARGO_TARGET_TMPDIR")).join("no-such-config.yaml");
    let no_replay_file = scratch(
        "no-replay-file.yaml",
        "
upstream: { kind: replay, path: /no/such/replay.bin }
listen: 127.0.0.1:0
accounts: [{ username: DESK01, password: desk-pass }]
",
    );
    let rows: [(&[&Path], i32, &str); 5] = [
        (&[], 2, "usage: polaris-broadcast <config.yaml>"),
        (
            &[&unknown_key, &unknown_key],
            2,
            "usage: polaris-broadcast <config.yaml>",
        ),
        (
            &[&unknown_key],
            1,
            "invalid config: unknown field `listen_backlog`",
        ),
        (&[&missing], 1, "cannot read config"),
        (&[&no_replay_file], 1, "cannot replay /no/such/replay.bin"),
    ];

    for (args, code, message) in rows {
        let output = run(args);

        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(code), "{args:?}: {stderr}");
        assert!(stderr.contains(message), "{args:?}: {stderr}");
        assert!(
            !stderr.contains("up-pass") && !stderr.contains("desk-pass"),
            "{stderr}"
        );
    }
}

#[test]
fn version_flag_prints_the_package_version() {
    let output = run(&[Path::new("--version")]);

    assert!(output.status.success());
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        concat!("polaris-broadcast ", env!("CARGO_PKG_VERSION"), "\n")
    );
}

// A running server that is killed if the test ends first.
struct Server {
    child: Child,
    addr: SocketAddr,
}

impl Server {
    /// Start the binary on a replay of the fixture, with `extra` config lines,
    /// and wait until it listens.
    fn start(name: &str, extra: &str) -> Self {
        // a port that was free a moment ago
        let addr = TcpListener::bind("127.0.0.1:0")
            .and_then(|listener| listener.local_addr())
            .expect("free port");
        let config = scratch(
            name,
            &format!(
                "
upstream: {{ kind: replay, path: '{FIXTURE}' }}
listen: {addr}
accounts: [{{ username: DESK01, password: desk-pass }}]
capacity: {{ messages: 20000, bytes: 2000000 }}
{extra}
"
            ),
        );
        let child = Command::new(BINARY)
            .arg(config)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("start the binary");
        let mut server = Self { child, addr };

        let deadline = Instant::now() + Duration::from_secs(20);
        while TcpStream::connect(addr).is_err() {
            let exited = server.child.try_wait().expect("poll the binary");
            assert!(exited.is_none(), "the binary exited: {exited:?}");
            assert!(Instant::now() < deadline, "the binary never listened");
            thread::sleep(Duration::from_millis(10));
        }
        server
    }

    /// Wait for the exit and return its code with what was printed to stderr.
    fn exit(mut self) -> (Option<i32>, String) {
        let deadline = Instant::now() + Duration::from_secs(20);
        let status = loop {
            if let Some(status) = self.child.try_wait().expect("poll the binary") {
                break status;
            }
            assert!(Instant::now() < deadline, "the binary kept running");
            thread::sleep(Duration::from_millis(10));
        };

        let mut stderr = String::new();
        self.child
            .stderr
            .take()
            .expect("piped stderr")
            .read_to_string(&mut stderr)
            .expect("stderr");
        (status.code(), stderr)
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

// Start a replay server with `extra` config lines, read the end of the
// fixture through it, send `signal` and return the exit code and stderr.
#[cfg(unix)]
fn serve_until(name: &str, extra: &str, signal: libc::c_int) -> (Option<i32>, String) {
    let server = Server::start(name, extra);
    let mut client = Downstream::login(server.addr, "DESK01", "desk-pass", 14_000, None);
    let deadline = Instant::now() + Duration::from_secs(20);
    for expected in 14_000..=14_348 {
        assert_eq!(client.next_message(deadline).0, expected);
    }

    let pid = libc::pid_t::try_from(server.child.id()).expect("pid");
    // SAFETY: `kill` takes a pid and a signal number and touches no memory.
    let sent = unsafe { libc::kill(pid, signal) };
    assert_eq!(sent, 0, "signal not delivered");
    server.exit()
}

#[cfg(unix)]
#[test]
fn replay_serves_a_client_until_a_signal() {
    for (name, signal) in [
        ("sigint.yaml", libc::SIGINT),
        ("sigterm.yaml", libc::SIGTERM),
    ] {
        let (code, stderr) = serve_until(name, "", signal);

        assert_eq!(code, Some(0), "{stderr}");
    }
}

const OBSERVABILITY: &str = "observability: { exporter: { kind: prometheus, bind: 127.0.0.1:0 } }";

#[cfg(all(unix, feature = "exporter"))]
#[test]
fn observability_block_starts_the_exporter() {
    let (code, stderr) = serve_until("exporter.yaml", OBSERVABILITY, libc::SIGINT);

    assert_eq!(code, Some(0), "{stderr}");
}

#[cfg(not(feature = "exporter"))]
#[test]
fn observability_block_is_refused_without_the_exporter() {
    let config = scratch(
        "no-exporter.yaml",
        &format!(
            "
upstream: {{ kind: replay, path: '{FIXTURE}' }}
listen: 127.0.0.1:0
accounts: [{{ username: DESK01, password: desk-pass }}]
{OBSERVABILITY}
"
        ),
    );

    let output = run(&[&config]);

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{stderr}");
    assert!(
        stderr.contains("built without the `exporter` feature"),
        "{stderr}"
    );
}
