//! The built `polaris-broadcast` binary: its command line, exit codes and
//! shutdown signals.

mod support;

use std::{
    fs,
    path::{Path, PathBuf},
    process::{Command, Output},
};

const BINARY: &str = env!("CARGO_BIN_EXE_polaris-broadcast");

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
upstream: { kind: live, endpoint: 127.0.0.1:9000, login: { username: USER01, password_env: UPSTREAM_PASSWORD } }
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
    let rows: [(&[&Path], i32, &str); 6] = [
        (&[], 2, "usage: polaris-broadcast <config.yaml>"),
        (
            &[Path::new("--verbose")],
            2,
            "usage: polaris-broadcast <config.yaml>",
        ),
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

#[cfg(not(feature = "exporter"))]
#[test]
fn observability_block_is_refused_without_the_exporter() {
    let config = scratch(
        "no-exporter.yaml",
        "
upstream: { kind: replay, path: /data/session.bin }
listen: 127.0.0.1:0
accounts: [{ username: DESK01, password: desk-pass }]
observability: { exporter: { kind: prometheus, bind: 127.0.0.1:0 } }
",
    );

    let output = run(&[&config]);

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{stderr}");
    assert!(
        stderr.contains("built without the `exporter` feature"),
        "{stderr}"
    );
}

// The duplicate account is refused after the upstream password is looked up,
// so each run ends on its own once the lookup has logged.
#[test]
fn binary_logs_where_the_upstream_password_came_from() {
    let config = scratch(
        "password-source.yaml",
        "
upstream: { kind: live, endpoint: 127.0.0.1:9, login: { username: USER01, password_env: UPSTREAM_PASSWORD } }
listen: 127.0.0.1:0
accounts: [{ username: DESK01, password: desk-pass }, { username: desk01, password: other-pass }]
",
    );
    let run_with = |filter: Option<&str>| {
        let mut command = Command::new(BINARY);
        command
            .arg(&config)
            .env("UPSTREAM_PASSWORD", "up-pass")
            .env_remove("RUST_LOG");
        if let Some(filter) = filter {
            command.env("RUST_LOG", filter);
        }
        command.output().expect("run the binary")
    };

    let default = run_with(None);
    let stderr = String::from_utf8_lossy(&default.stderr);
    assert_eq!(default.status.code(), Some(1), "{stderr}");
    assert!(
        stderr.contains("user name is already in the list"),
        "{stderr}"
    );
    assert!(
        stderr
            .lines()
            .any(|line| line.contains("UPSTREAM_PASSWORD") && line.contains("environment")),
        "{stderr}"
    );
    assert!(!stderr.contains("up-pass"), "{stderr}");

    let quiet = run_with(Some("error"));
    let stderr = String::from_utf8_lossy(&quiet.stderr);
    assert!(
        stderr.contains("user name is already in the list"),
        "{stderr}"
    );
    assert!(!stderr.contains("UPSTREAM_PASSWORD"), "{stderr}");
}

// Tests that stop the server with a signal or start it through `sh`.
#[cfg(unix)]
mod served {
    use std::{
        io::{self, BufRead, BufReader, Read, Write},
        net::{SocketAddr, TcpStream},
        process::{Child, Command, Stdio},
        sync::mpsc::{self, Receiver},
        thread,
        time::{Duration, Instant},
    };

    use super::{BINARY, scratch};
    use crate::support::{net::Downstream, rig::LOGIN_ACCEPTED_LEN, soup::login_request};

    const FIXTURE: &str = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../venues/nasdaq/tests/fixtures/nasdaq_itch_v5_prefix.bin"
    );
    // a step that takes longer has failed
    const PATIENCE: Duration = Duration::from_secs(20);

    // A running server that is killed if the test ends first.
    struct Server {
        child: Child,
        addr: SocketAddr,
        // every line the server prints, from both of its streams
        log: Receiver<String>,
    }

    impl Server {
        /// Start the binary on a replay of the fixture, with `extra` config
        /// lines, and wait until it listens.
        fn start(name: &str, extra: &str) -> Self {
            Self::launch(Command::new(BINARY), name, extra)
        }

        /// [`start`](Self::start) through `launcher`, which gets the config
        /// path as its last argument.
        fn launch(mut launcher: Command, name: &str, extra: &str) -> Self {
            let config = scratch(
                name,
                &format!(
                    "
upstream: {{ kind: replay, path: '{FIXTURE}' }}
listen: 127.0.0.1:0
accounts: [{{ username: DESK01, password: desk-pass }}]
capacity: {{ messages: 20000, bytes: 2000000 }}
{extra}
"
                ),
            );
            let mut child = launcher
                .arg(config)
                .env("RUST_LOG", "info")
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .expect("start the binary");

            // text on stderr, or JSON on stdout with an `observability` block
            let (lines, log) = mpsc::channel();
            let streams: [Box<dyn Read + Send>; 2] = [
                Box::new(child.stdout.take().expect("piped stdout")),
                Box::new(child.stderr.take().expect("piped stderr")),
            ];
            for stream in streams {
                let lines = lines.clone();
                thread::spawn(move || {
                    for line in BufReader::new(stream).lines().map_while(Result::ok) {
                        if lines.send(line).is_err() {
                            break;
                        }
                    }
                });
            }

            let mut server = Self {
                child,
                addr: SocketAddr::from(([127, 0, 0, 1], 0)),
                log,
            };
            // the port the system picked is in the `listening` event
            let line = server.wait_for_log("listening");
            let port = line
                .split("127.0.0.1:")
                .nth(1)
                .and_then(|rest| rest.split(|c: char| !c.is_ascii_digit()).next())
                .and_then(|digits| digits.parse().ok())
                .unwrap_or_else(|| panic!("no address in {line:?}"));
            server.addr.set_port(port);
            server
        }

        /// The next printed line that contains `text`.
        fn wait_for_log(&self, text: &str) -> String {
            let mut seen = Vec::new();
            loop {
                match self.log.recv_timeout(PATIENCE) {
                    Ok(line) if line.contains(text) => return line,
                    Ok(line) => seen.push(line),
                    Err(err) => panic!("the binary never printed {text:?} ({err}): {seen:#?}"),
                }
            }
        }

        fn signal(&self, signal: libc::c_int) {
            let pid = libc::pid_t::try_from(self.child.id()).expect("pid");
            // SAFETY: `kill` takes a pid and a signal number and touches no
            // memory.
            let sent = unsafe { libc::kill(pid, signal) };
            assert_eq!(sent, 0, "signal not delivered");
        }

        /// Wait for the exit and return its code with what was printed.
        fn exit(mut self) -> (Option<i32>, String) {
            let deadline = Instant::now() + PATIENCE;
            let status = loop {
                if let Some(status) = self.child.try_wait().expect("poll the binary") {
                    break status;
                }
                assert!(Instant::now() < deadline, "the binary kept running");
                thread::sleep(Duration::from_millis(10));
            };

            // ends when both streams are closed
            let printed: Vec<String> = self.log.iter().collect();
            (status.code(), printed.join("\n"))
        }
    }

    impl Drop for Server {
        fn drop(&mut self) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }

    #[test]
    fn replay_serves_a_client_until_a_signal() {
        for (name, signal) in [
            ("sigint.yaml", libc::SIGINT),
            ("sigterm.yaml", libc::SIGTERM),
        ] {
            let server = Server::start(name, "");
            let mut client = Downstream::login(server.addr, "DESK01", "desk-pass", 14_000, None);
            let deadline = Instant::now() + PATIENCE;
            for expected in 14_000..=14_348 {
                assert_eq!(client.next_message(deadline).0, expected);
            }

            server.signal(signal);

            let (code, printed) = server.exit();
            assert_eq!(code, Some(0), "{printed}");
        }
    }

    // The listener reports a burst once, so after an accept that failed the
    // connections still queued get no report of their own. Out of
    // descriptors, Linux leaves a connection queued, and it is served once
    // descriptors are free. macOS resets it with the failed accept.
    #[test]
    fn no_connection_waits_behind_a_failed_accept() {
        let mut limited = Command::new("sh");
        limited.args(["-c", "ulimit -n 40 && exec \"$0\" \"$@\"", BINARY]);
        let server = Server::launch(limited, "descriptor-limit.yaml", "");
        // more connections than the server has descriptors for
        let mut queued: Vec<TcpStream> = (0..60)
            .map(|_| TcpStream::connect(server.addr).expect("connect"))
            .collect();
        server.wait_for_log("accept failed");

        // the server took the oldest ones; closing them frees its descriptors
        queued.drain(..30);

        let mut answered = 0;
        for (index, stream) in queued.iter_mut().enumerate() {
            stream
                .set_read_timeout(Some(Duration::from_secs(10)))
                .expect("read timeout");
            let mut answer = [0; LOGIN_ACCEPTED_LEN];
            let read = stream
                .write_all(&login_request("DESK01", "desk-pass", "", 0))
                .and_then(|()| stream.read_exact(&mut answer));
            match read {
                Ok(()) => {
                    assert_eq!(answer[2], b'A', "connection {index}");
                    answered += 1;
                }
                Err(err)
                    if matches!(
                        err.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                    ) =>
                {
                    panic!("connection {index} was left waiting: {err}")
                }
                // reset by the system
                Err(_) => {}
            }
        }
        if cfg!(target_os = "linux") {
            assert_eq!(answered, queued.len(), "connections served");
        }
    }

    #[cfg(feature = "exporter")]
    #[test]
    fn observability_block_exports_the_metrics() {
        use std::net::TcpListener;

        // a port that was free a moment ago
        let metrics = TcpListener::bind("127.0.0.1:0")
            .and_then(|listener| listener.local_addr())
            .expect("free port");
        let server = Server::start(
            "exporter.yaml",
            &format!("observability: {{ exporter: {{ kind: prometheus, bind: {metrics} }} }}"),
        );
        let _client = Downstream::login(server.addr, "DESK01", "desk-pass", 14_000, None);

        // the exporter may still be starting
        let deadline = Instant::now() + PATIENCE;
        loop {
            let mut scraped = String::new();
            if let Ok(mut stream) = TcpStream::connect(metrics) {
                stream
                    .write_all(
                        b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
                    )
                    .expect("request");
                let _ = stream.read_to_string(&mut scraped);
            }
            let counted = scraped.lines().any(|line| {
                line.starts_with("broadcast_logins{")
                    && line.contains("outcome=\"accepted\"")
                    && line.ends_with(" 1")
            });
            if counted {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "no accepted login in {scraped:?}"
            );
            thread::sleep(Duration::from_millis(20));
        }

        server.signal(libc::SIGINT);
        let (code, printed) = server.exit();
        assert_eq!(code, Some(0), "{printed}");
    }
}
