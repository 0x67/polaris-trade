use std::{collections::BTreeMap, path::PathBuf, time::Duration};

use crate::{
    ConfigError, FeedError, FeedSession,
    config::{Framing, ReconnectConfig, SourceConfig, TapConfig, WebSocketChannel},
    venue::NASDAQ,
};

// nothing listens on port 1, so a connect there fails at once
fn websocket(framing: Framing, channels: Vec<WebSocketChannel>) -> SourceConfig {
    SourceConfig::WebSocket {
        framing,
        channels,
        reconnect: ReconnectConfig::default(),
        idle_timeout: Duration::from_secs(15),
    }
}

fn channel() -> WebSocketChannel {
    WebSocketChannel {
        url: "ws://127.0.0.1:1/".to_string(),
        header_env: BTreeMap::new(),
        subscribe: Vec::new(),
    }
}

fn build_error(source: SourceConfig) -> FeedError {
    match FeedSession::builder(&NASDAQ, source).build() {
        Ok(_) => panic!("the session built"),
        Err(err) => err,
    }
}

// A stream source dates its run from receive time, as a live one does. Every
// build refuses each setting, with or without a broker source feature.
#[test]
fn a_set_anchor_iteration_or_capture_date_is_refused() {
    let source = || websocket(Framing::Sequenced, vec![channel()]);

    let anchor = FeedSession::builder(&NASDAQ, source())
        .session_midnight_ns(1)
        .build()
        .err()
        .expect("a set anchor is refused");
    assert!(
        matches!(
            anchor,
            FeedError::Config(ConfigError::LiveAnchorSet {
                session_midnight_ns: 1
            })
        ),
        "{anchor:?}"
    );

    let iteration = FeedSession::builder(&NASDAQ, source())
        .iteration(1)
        .build()
        .err()
        .expect("a set iteration is refused");
    assert!(
        matches!(
            iteration,
            FeedError::Config(ConfigError::LiveIterationSet { iteration: 1 })
        ),
        "{iteration:?}"
    );

    let taps = TapConfig {
        raw_dir: Some(PathBuf::from("never-created")),
        capture_date: 20260101,
        ..TapConfig::default()
    };
    let date = FeedSession::builder(&NASDAQ, source())
        .taps(taps)
        .build()
        .err()
        .expect("a set capture date is refused");
    assert!(
        matches!(
            date,
            FeedError::Config(ConfigError::LiveTapDateSet { date: 20260101 })
        ),
        "{date:?}"
    );
}

#[test]
fn a_host_source_needs_build_with_source() {
    assert!(matches!(
        build_error(SourceConfig::Host),
        FeedError::Config(ConfigError::HostSourceMismatch { kind: "host" })
    ));
}

#[cfg(not(feature = "source-grpc"))]
#[test]
fn a_broker_source_this_build_lacks_is_refused() {
    let grpc = SourceConfig::Grpc {
        endpoint: "http://127.0.0.1:1".to_string(),
        metadata_env: BTreeMap::new(),
        reconnect: ReconnectConfig::default(),
        idle_timeout: Duration::from_secs(15),
    };
    assert!(matches!(
        build_error(grpc),
        FeedError::Config(ConfigError::SourceUnavailable {
            kind: "grpc",
            feature: "source-grpc"
        })
    ));
}

#[cfg(feature = "source-websocket")]
mod websocket {
    use super::*;
    use crate::config::SubscribeMessage;

    #[test]
    fn channel_counts_that_do_not_fit_the_venue_are_refused() {
        // NASDAQ reads one stream: opaque framing takes a channel per stream,
        // sequenced framing takes one channel
        for (framing, name) in [
            (Framing::Opaque, "opaque"),
            (Framing::Sequenced, "sequenced"),
        ] {
            let err = build_error(websocket(framing, vec![channel(), channel()]));
            assert!(
                matches!(
                    err,
                    FeedError::Config(ConfigError::StreamChannelMismatch {
                        framing,
                        channels: 2,
                        expected: 1,
                        ..
                    }) if framing == name
                ),
                "{name}: {err}"
            );
        }
    }

    #[test]
    fn an_unset_credential_variable_is_refused() {
        let var = "POLARIS_DATAFEED_TEST_UNSET_HEADER";
        let mut with_header = channel();
        with_header
            .header_env
            .insert("authorization".to_string(), var.to_string());
        let err = build_error(websocket(Framing::Opaque, vec![with_header]));
        // `NotFound`, or on a macOS host whose Keychain can't be read
        // `Keychain`; both name the variable
        assert!(
            matches!(&err, FeedError::Config(ConfigError::Secret(_)))
                && err.to_string().contains(var),
            "{err}"
        );
    }

    #[test]
    fn header_env_value_comes_from_the_lookup() {
        // every test environment sets PATH
        let names = BTreeMap::from([("x-path".to_string(), "PATH".to_string())]);

        let pairs = crate::stream::any::secret_pairs(&names).expect("PATH is set");

        let path = std::env::var("PATH").expect("PATH is set");
        assert_eq!(pairs, [("x-path".to_string(), path)]);
    }

    #[test]
    fn a_subscribe_message_that_is_not_hex_is_refused() {
        let mut bad = channel();
        bad.subscribe = vec![SubscribeMessage::BinaryHex("0g".to_string())];
        let err = build_error(websocket(Framing::Opaque, vec![bad]));
        assert!(
            matches!(err, FeedError::Config(ConfigError::BinaryHexInvalid { .. })),
            "{err}"
        );
    }
}

#[cfg(feature = "source-grpc")]
mod grpc {
    use std::time::Instant;

    use super::*;
    use crate::source::SourceError;

    fn grpc(attempts: Option<u32>) -> SourceConfig {
        SourceConfig::Grpc {
            endpoint: "http://127.0.0.1:1".to_string(),
            metadata_env: BTreeMap::new(),
            reconnect: ReconnectConfig {
                attempts,
                backoff_initial: Duration::from_millis(1),
                backoff_max: Duration::from_millis(2),
                connect_timeout: Duration::from_millis(200),
            },
            idle_timeout: Duration::from_secs(15),
        }
    }

    #[test]
    fn a_grpc_feed_for_nasdaq_builds_and_polls_while_the_broker_is_away() {
        let mut session = FeedSession::builder(&NASDAQ, grpc(None))
            .build()
            .expect("the session builds without reaching the broker");
        let mut out = Vec::new();
        for _ in 0..20 {
            assert_eq!(session.poll(&mut out, 8).map_err(|e| e.to_string()), Ok(0));
        }
    }

    #[test]
    fn a_feed_that_gives_up_ends_with_feed_lost() {
        let mut session = FeedSession::builder(&NASDAQ, grpc(Some(2)))
            .build()
            .expect("builds");
        let mut out = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(5);
        let err = loop {
            assert!(Instant::now() < deadline, "the source never gave up");
            match session.poll(&mut out, 8) {
                Ok(_) => {}
                Err(err) => break err,
            }
        };
        assert!(
            matches!(
                err,
                FeedError::Source(SourceError::FeedLost { kind: "grpc" })
            ),
            "{err}"
        );
        assert!(matches!(session.poll(&mut out, 8), Err(FeedError::Closed)));
    }
}
