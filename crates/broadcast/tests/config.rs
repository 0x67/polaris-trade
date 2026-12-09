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
    let Upstream::Replay { path } = minimal.upstream else {
        panic!("replay upstream expected");
    };
    assert_eq!(path, Path::new("/data/session.bin"));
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

#[cfg(feature = "compressed")]
#[test]
fn zlib_compression_reaches_the_sessions() {
    let config =
        BroadcastConfig::from_yaml(&format!("{MINIMAL}compression: zlib\n")).expect("config");

    assert_eq!(
        config.limits.session.compression,
        polaris_broadcast::Compression::Zlib
    );
}

// The key is known to every build, so the message can say what is missing.
#[cfg(not(feature = "compressed"))]
#[test]
fn zlib_compression_is_refused_without_the_feature() {
    let error = BroadcastConfig::from_yaml(&format!("{MINIMAL}compression: zlib\n"))
        .expect_err("zlib without the feature")
        .to_string();

    assert_eq!(
        error,
        "invalid config: compression zlib needs a binary built with the `compressed` feature"
    );
}

const ZLIB_UPSTREAM: &str = "
upstream: { kind: live, endpoint: 127.0.0.1:9000, login: { username: USER01, password: up-pass }, compression: zlib }
listen: 127.0.0.1:9100
accounts:
  - { username: DESK01, password: desk-pass }
";

// The upstream key is apart from the listener's: clients stay on plain.
#[cfg(feature = "compressed")]
#[test]
fn zlib_upstream_reaches_the_exchange_login() {
    let config = BroadcastConfig::from_yaml(ZLIB_UPSTREAM).expect("config");

    let Upstream::Live {
        config: upstream, ..
    } = config.upstream
    else {
        panic!("live upstream expected");
    };
    assert_eq!(
        upstream.login.compression,
        client_soupbintcp::Compression::Zlib
    );
    assert_eq!(
        config.limits.session.compression,
        polaris_broadcast::Compression::Plain
    );
}

// Refused at load: a host that started would fail every exchange login.
#[cfg(not(feature = "compressed"))]
#[test]
fn zlib_upstream_is_refused_without_the_feature() {
    let error = BroadcastConfig::from_yaml(ZLIB_UPSTREAM)
        .expect_err("zlib without the feature")
        .to_string();

    assert_eq!(
        error,
        "invalid config: upstream.compression zlib needs a binary built with the `compressed` feature"
    );
}

// YAML types an unquoted scalar; a password is its text either way.
#[test]
fn unquoted_scalar_passwords_load_as_written() {
    let config = BroadcastConfig::from_yaml(
        "
upstream: { kind: live, endpoint: 127.0.0.1:9000, login: { username: 123456, password: 8675309 } }
listen: 127.0.0.1:9100
accounts:
  - { username: DESK01, password: 0x1F2E }
  - { username: DESK02, password: true }
",
    )
    .expect("config");

    let Upstream::Live {
        config: upstream, ..
    } = config.upstream
    else {
        panic!("live upstream expected");
    };
    assert_eq!(upstream.login.username, "123456");
    assert_eq!(upstream.login.password, "8675309");
    assert!(config.accounts.check("DESK01", "0x1F2E").is_some());
    assert!(config.accounts.check("DESK02", "true").is_some());
}

const LIVE: &str = "upstream: { kind: live, endpoint: 127.0.0.1:9000, login: { username: USER01, password: up-pass } }";
const LISTEN: &str = "listen: 127.0.0.1:9100";
const ACCOUNTS: &str = "accounts: [{ username: DESK01, password: desk-pass }]";

// Each config is refused with a message that has `names` and no password:
// what the message must say to an operator who reads only the message.
fn assert_refused(rows: &[(String, &str)]) {
    for (yaml, names) in rows {
        let error = BroadcastConfig::from_yaml(yaml)
            .expect_err(yaml)
            .to_string();

        assert!(error.contains(names), "{error:?} does not name {names:?}");
        for password in ["up-pass", "desk-pass", "other-pass", "8675309"] {
            assert!(!error.contains(password), "{error:?} shows a password");
        }
    }
}

#[test]
fn invalid_configs_are_refused() {
    let with = |line: &str| format!("{LIVE}\n{LISTEN}\n{ACCOUNTS}\n{line}");
    let accounts = |list: &str| format!("{LIVE}\n{LISTEN}\naccounts: {list}");

    assert_refused(&[
        (format!("{LIVE}\n{ACCOUNTS}"), "listen"),
        (format!("{LIVE}\n{LISTEN}"), "accounts"),
        (format!("{LISTEN}\n{ACCOUNTS}"), "upstream"),
        (with("listen_backlog: 5"), "listen_backlog"),
        (
            accounts("[{ username: DESK01, password: desk-pass, role: admin }]"),
            "role",
        ),
        (
            accounts("[{ username: DESK001, password: desk-pass }]"),
            "user name is longer than 6 bytes",
        ),
        (
            accounts(
                "[{ username: DESK01, password: desk-pass }, { username: desk01, password: other-pass }]",
            ),
            "user name is already in the list",
        ),
        (accounts("[]"), "accounts needs at least one account"),
        (
            with("max_connections: 1"),
            "max_connections must be above the number of accounts",
        ),
        (
            with("heartbeat_interval: 0s"),
            "heartbeat_interval must be above zero",
        ),
        (
            with("client_timeout: 0s"),
            "client_timeout must be above zero",
        ),
        (
            with("login_timeout: 0s"),
            "login_timeout must be above zero",
        ),
        (
            with("session_retry: 0s"),
            "session_retry must be above zero",
        ),
        (with("client_timeout: soon"), "client_timeout"),
    ]);
}

#[test]
fn invalid_upstreams_are_refused() {
    let upstream = |block: &str| format!("upstream: {block}\n{LISTEN}\n{ACCOUNTS}");
    let login = |login: &str| {
        upstream(&format!(
            "{{ kind: live, endpoint: 127.0.0.1:9000, login: {login} }}"
        ))
    };

    assert_refused(&[
        (upstream("{ kind: pcap, path: /data/a.pcap }"), "pcap"),
        (
            upstream(
                "{ kind: live, endpoint: 127.0.0.1:9000, login: { username: USER01, password: up-pass }, tls: true }",
            ),
            "tls",
        ),
        (
            upstream("{ kind: live, endpoint: 127.0.0.1:9000 }"),
            "upstream of kind live takes `endpoint` and `login`",
        ),
        (
            upstream(
                "{ kind: live, endpoint: 127.0.0.1:9000, login: { username: USER01, password: up-pass }, path: /data/a.bin }",
            ),
            "upstream of kind live takes `endpoint` and `login`",
        ),
        (
            upstream("{ kind: replay, path: /data/a.bin, endpoint: 127.0.0.1:9000 }"),
            "upstream of kind replay takes `path`",
        ),
        (
            upstream("{ kind: replay }"),
            "upstream of kind replay takes `path`",
        ),
        (
            upstream("{ kind: replay, path: /data/a.bin, compression: plain }"),
            "upstream of kind replay takes `path`",
        ),
        (
            login("{ username: USER001, password: up-pass }"),
            "upstream.login.username is longer than 6 bytes",
        ),
        (
            login("{ username: USER01, password: up-pass-too-long }"),
            "upstream.login.password is longer than 10 bytes",
        ),
        (
            login("{ username: USER01, password: 86753098675 }"),
            "upstream.login.password is longer than 10 bytes",
        ),
        (
            login("{ username: USER01, password: [up-pass, 8675309] }"),
            "upstream.login.password",
        ),
        (
            login("{ username: USER01, password: { value: up-pass } }"),
            "upstream.login.password",
        ),
    ]);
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
