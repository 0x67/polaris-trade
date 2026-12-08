//! The YAML config: what loads, what is refused, and what it prints.

use std::{path::Path, time::Duration};

use polaris_broadcast::{
    Capacity, ServerLimits, SessionLimits,
    config::{BroadcastConfig, Upstream},
};

const EXAMPLE: &str = include_str!("../config.example.yaml");

const MINIMAL: &str = "
upstream: { kind: replay, path: /data/session.bin }
listen: 127.0.0.1:9100
accounts:
  - { username: DESK01, password: desk-pass }
";

#[test]
fn example_file_loads_with_the_documented_defaults() {
    let config = BroadcastConfig::from_yaml(EXAMPLE).expect("example config");

    let Upstream::Live {
        endpoint,
        config: upstream,
    } = &config.upstream
    else {
        panic!("the example connects to an exchange: {:?}", config.upstream);
    };
    assert_eq!(endpoint.to_string(), "10.0.0.1:9000");
    assert_eq!(upstream.login.username, "USER01");
    assert_eq!(upstream.login.password, "change-me");
    assert_eq!(config.listen.to_string(), "0.0.0.0:9100");
    assert!(config.accounts.check("desk01", "change-me").is_some());
    assert!(config.accounts.check("DESK02", "change-me2").is_some());

    // the file says its optional values are the defaults; a config without
    // them must load the same
    let minimal = BroadcastConfig::from_yaml(MINIMAL).expect("minimal config");
    assert_eq!(config.limits, ServerLimits::default());
    assert_eq!(config.capacity, Capacity::default());
    assert_eq!(upstream.session_retry, Duration::from_secs(30));
    assert_eq!(minimal.limits, config.limits);
    assert_eq!(minimal.capacity, config.capacity);
    assert!(config.observability.is_none());
}

#[test]
fn every_optional_key_reaches_its_setting() {
    let config = BroadcastConfig::from_yaml(
        "
upstream:
  kind: live
  endpoint: 127.0.0.1:9000
  login: { username: USER01, password: up-pass }
listen: 127.0.0.1:9100
accounts:
  - { username: DESK01, password: desk-pass }
capacity: { messages: 1000, bytes: 64000 }
max_connections: 8
heartbeat_interval: 2s
client_timeout: 7s
login_timeout: 11s
session_retry: 500ms
",
    )
    .expect("config");

    assert_eq!(
        config.limits,
        ServerLimits {
            max_connections: 8,
            session: SessionLimits {
                heartbeat_interval: Duration::from_secs(2),
                client_timeout: Duration::from_secs(7),
                login_timeout: Duration::from_secs(11),
                ..SessionLimits::default()
            },
        }
    );
    assert_eq!(
        config.capacity,
        Capacity {
            messages: 1000,
            bytes: 64000
        }
    );
    let Upstream::Live {
        config: upstream, ..
    } = config.upstream
    else {
        panic!("live upstream expected");
    };
    assert_eq!(upstream.session_retry, Duration::from_millis(500));
}

#[test]
fn replay_upstream_needs_no_login() {
    let config = BroadcastConfig::from_yaml(MINIMAL).expect("minimal config");

    let Upstream::Replay { path } = config.upstream else {
        panic!("replay upstream expected");
    };
    assert_eq!(path, Path::new("/data/session.bin"));
}

// What the message must name, for an operator who reads only the message.
#[test]
fn invalid_configs_are_refused() {
    let live = "upstream: { kind: live, endpoint: 127.0.0.1:9000, login: { username: USER01, password: up-pass } }";
    let listen = "listen: 127.0.0.1:9100";
    let accounts = "accounts: [{ username: DESK01, password: desk-pass }]";
    let rows = [
        (format!("{live}\n{accounts}"), "listen"),
        (format!("{live}\n{listen}"), "accounts"),
        (format!("{listen}\n{accounts}"), "upstream"),
        (
            format!("{live}\n{listen}\n{accounts}\nlisten_backlog: 5"),
            "listen_backlog",
        ),
        (
            format!(
                "{live}\n{listen}\naccounts: [{{ username: DESK01, password: desk-pass, role: admin }}]"
            ),
            "role",
        ),
        (
            format!(
                "upstream: {{ kind: live, endpoint: 127.0.0.1:9000, login: {{ username: USER01, password: up-pass }}, tls: true }}\n{listen}\n{accounts}"
            ),
            "tls",
        ),
        (
            format!("upstream: {{ kind: pcap, path: /data/a.pcap }}\n{listen}\n{accounts}"),
            "pcap",
        ),
        (
            format!(
                "upstream: {{ kind: live, endpoint: 127.0.0.1:9000, login: {{ username: USER001, password: up-pass }} }}\n{listen}\n{accounts}"
            ),
            "upstream.login.username is longer than 6 bytes",
        ),
        (
            format!(
                "upstream: {{ kind: live, endpoint: 127.0.0.1:9000, login: {{ username: USER01, password: up-pass-too-long }} }}\n{listen}\n{accounts}"
            ),
            "upstream.login.password is longer than 10 bytes",
        ),
        (
            format!("{live}\n{listen}\naccounts: [{{ username: DESK001, password: desk-pass }}]"),
            "user name is longer than 6 bytes",
        ),
        (
            format!(
                "{live}\n{listen}\naccounts: [{{ username: DESK01, password: desk-pass }}, {{ username: desk01, password: other-pass }}]"
            ),
            "user name is already in the list",
        ),
        (
            format!("{live}\n{listen}\n{accounts}\nmax_connections: 1"),
            "max_connections must be above the number of accounts",
        ),
        (
            format!("{live}\n{listen}\n{accounts}\nheartbeat_interval: 0s"),
            "heartbeat_interval must be above zero",
        ),
        (
            format!("{live}\n{listen}\n{accounts}\nclient_timeout: 0s"),
            "client_timeout must be above zero",
        ),
        (
            format!("{live}\n{listen}\n{accounts}\nlogin_timeout: 0s"),
            "login_timeout must be above zero",
        ),
        (
            format!("{live}\n{listen}\n{accounts}\nsession_retry: 0s"),
            "session_retry must be above zero",
        ),
        (
            format!("{live}\n{listen}\n{accounts}\nclient_timeout: soon"),
            "client_timeout",
        ),
    ];

    for (yaml, names) in rows {
        let error = BroadcastConfig::from_yaml(&yaml)
            .expect_err(&yaml)
            .to_string();

        assert!(error.contains(names), "{error:?} does not name {names:?}");
        for password in ["up-pass", "desk-pass", "other-pass"] {
            assert!(!error.contains(password), "{error:?} shows a password");
        }
    }
}

#[test]
fn debug_output_has_no_password() {
    let config = BroadcastConfig::from_yaml(
        "
upstream:
  kind: live
  endpoint: 127.0.0.1:9000
  login: { username: USER01, password: up-pass }
listen: 127.0.0.1:9100
accounts:
  - { username: DESK01, password: desk-pass }
",
    )
    .expect("config");

    let printed = format!("{config:?}");

    assert!(
        printed.contains("USER01") && printed.contains("DESK01"),
        "{printed}"
    );
    assert!(
        !printed.contains("up-pass") && !printed.contains("desk-pass"),
        "{printed}"
    );
}
