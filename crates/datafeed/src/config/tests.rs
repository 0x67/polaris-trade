use super::*;
use crate::venue::NASDAQ;

fn decode(json: &str) -> Result<DatafeedConfig, FeedError> {
    DatafeedConfig::from_json(json, VenueRegistry::default())
}

#[test]
fn live_source_round_trips() {
    let cfg = DatafeedConfig {
        venue: &NASDAQ,
        plugin: None,
        venue_id: 1,
        session_midnight_ns: 0,
        source: SourceConfig::Live {
            endpoint: "127.0.0.1:18001".parse().unwrap(),
            soupbin: SoupBinClientConfig::default(),
            password_env: None,
        },
        sink: SinkKind::Null,
        taps: TapConfig::default(),
        ohlcv_resolutions: default_resolution_tokens(),
        iteration: 0,
        order_capacity: 0,
        observability: None,
    };
    let json = serde_json::to_string(&cfg).expect("serialize live config");
    // the client writes an empty password, which the block lets through
    assert!(json.contains(r#""password":"""#), "{json}");
    assert!(!json.contains("password_env"), "{json}");
    let back = decode(&json).expect("deserialize live config");
    assert_eq!(back.venue.name, NASDAQ.name);
    match back.source {
        SourceConfig::Live { endpoint, .. } => {
            assert_eq!(endpoint, "127.0.0.1:18001".parse().unwrap());
        }
        other => panic!("expected Live, got {other:?}"),
    }
}

#[test]
fn replay_source_round_trips() {
    let cfg = DatafeedConfig {
        venue: &NASDAQ,
        plugin: None,
        venue_id: 2,
        session_midnight_ns: 1_000,
        source: SourceConfig::Replay {
            path: PathBuf::from("/tmp/sample.bin"),
            format: ReplayFormat::Binary,
            base_ts: 0,
            step_ns: 1,
            load: LoadMode::Eager,
            pacing: PacingConfig {
                default_mode: PacingModeConfig::Unthrottled,
                windows: vec![PaceWindowConfig {
                    from_ts: 1_000,
                    to_ts: 2_000,
                    mode: PacingModeConfig::Scaled { scale: 2.0 },
                }],
            },
        },
        sink: SinkKind::Null,
        taps: TapConfig {
            raw_dir: Some(PathBuf::from("/tmp/raw")),
            normalized_dir: Some(PathBuf::from("/tmp/normalized")),
            capture_date: 20260101,
            ..TapConfig::default()
        },
        ohlcv_resolutions: default_resolution_tokens(),
        iteration: 0,
        order_capacity: 0,
        observability: None,
    };
    let json = serde_json::to_string(&cfg).expect("serialize replay config");
    let back = decode(&json).expect("deserialize replay config");
    assert_eq!(back.venue.name, NASDAQ.name);
    assert!(back.taps.raw_dir.is_some() && back.taps.normalized_dir.is_some());
    match back.source {
        SourceConfig::Replay {
            path,
            format,
            load,
            pacing,
            ..
        } => {
            assert_eq!(path, PathBuf::from("/tmp/sample.bin"));
            assert_eq!(format, ReplayFormat::Binary);
            assert_eq!(load, LoadMode::Eager);
            assert_eq!(pacing.windows.len(), 1);
            assert_eq!(
                pacing.windows[0].mode,
                PacingModeConfig::Scaled { scale: 2.0 }
            );
        }
        other => panic!("expected Replay, got {other:?}"),
    }
}

// Replay config written before `load`/`pacing` existed must still parse,
// defaulting to streaming load and unthrottled fixed pacing.
#[test]
fn missing_replay_fields_default_stream_unthrottled() {
    let json = r#"{
            "venue": "nasdaq",
            "venue_id": 1,
            "session_midnight_ns": 0,
            "source": {
                "kind": "replay",
                "path": "/tmp/sample.bin"
            }
        }"#;
    let cfg = decode(json).expect("deserialize legacy config");
    match cfg.source {
        SourceConfig::Replay {
            format,
            load,
            pacing,
            ..
        } => {
            assert_eq!(format, ReplayFormat::Binary);
            assert_eq!(load, LoadMode::Stream);
            assert_eq!(pacing, PacingConfig::default());
        }
        other => panic!("expected Replay, got {other:?}"),
    }
}

// Config JSON written before `sink` existed has no such key; it must
// still load and default to `Null` (discard), not fail to parse.
#[test]
fn missing_sink_field_defaults_to_null() {
    let json = r#"{
            "venue": "nasdaq",
            "venue_id": 1,
            "session_midnight_ns": 0,
            "source": {
                "kind": "live",
                "endpoint": "127.0.0.1:18001"
            }
        }"#;
    let cfg = decode(json).expect("deserialize legacy config");
    assert_eq!(cfg.sink, SinkKind::Null);
}

// Each config venue name resolves to the storage tag, version, and MDC1 feed
// id the capture tree on disk already uses; an unknown name fails the load.
#[test]
fn venue_names_resolve_to_on_disk_identity() {
    let load = |venue: &str| {
        decode(&format!(
            r#"{{"venue": "{venue}", "venue_id": 1, "session_midnight_ns": 0,
                    "source": {{"kind": "live", "endpoint": "127.0.0.1:18001"}}}}"#
        ))
        .map(|cfg| (cfg.venue.tag, cfg.venue.version, cfg.venue.feed_id))
    };
    assert_eq!(load("nasdaq").unwrap(), ("nasdaq", "v5", 3));
    let err = load("nasdaq-v6").expect_err("unknown venue must not load");
    assert!(
        matches!(
            &err,
            FeedError::Config(ConfigError::UnknownVenue { name, known })
                if name == "nasdaq-v6" && known == &["nasdaq"]
        ),
        "got: {err}"
    );
}

// The default resolution set is the seven sub-day intervals, resolving to
// their nanosecond widths in ascending order.
#[test]
fn default_resolutions_are_seven() {
    let tokens = default_resolution_tokens();
    assert_eq!(tokens.len(), 7);
    let ns = resolve_resolutions(&tokens).expect("defaults resolve");
    assert_eq!(
        ns,
        vec![
            1_000_000_000,     // 1s
            60_000_000_000,    // 1m
            300_000_000_000,   // 5m
            600_000_000_000,   // 10m
            900_000_000_000,   // 15m
            1_800_000_000_000, // 30m
            3_600_000_000_000, // 1h
        ]
    );
}

// Config JSON written before `ohlcv_resolutions` existed has no such key; it
// must still load and default to the seven intervals.
#[test]
fn missing_ohlcv_resolutions_defaults_to_seven() {
    let json = r#"{
            "venue": "nasdaq",
            "venue_id": 1,
            "session_midnight_ns": 0,
            "source": { "kind": "live", "endpoint": "127.0.0.1:18001" }
        }"#;
    let cfg = decode(json).expect("deserialize legacy config");
    assert_eq!(cfg.ohlcv_resolutions.len(), 7);
}

// Each duration unit maps to the right nanosecond width; a bad unit, a bare
// number, or a unit with no magnitude is rejected.
#[test]
fn parse_resolution_units() {
    assert_eq!(parse_resolution("1s").unwrap(), 1_000_000_000);
    assert_eq!(parse_resolution("1m").unwrap(), 60_000_000_000);
    assert_eq!(parse_resolution("1h").unwrap(), 3_600_000_000_000);
    assert_eq!(parse_resolution("2h").unwrap(), 7_200_000_000_000);
    assert_eq!(parse_resolution("1d").unwrap(), 86_400_000_000_000);
    assert!(parse_resolution("5x").is_err());
    assert!(parse_resolution("m").is_err());
    assert!(parse_resolution("100").is_err());
}

// Broker feed sources decode from YAML and JSON in every build: the kind tags
// are `websocket` and `grpc`, durations are humantime strings, and an absent
// attempt limit means retry until stopped.
#[test]
fn broker_feed_sources_decode() {
    let yaml = r#"
kind: websocket
framing: opaque
channels:
  - url: wss://feed.example/md
    header_env: { x-api-key: FEED_KEY }
    subscribe:
      - text: '{"op":"subscribe"}'
      - text_env: FEED_LOGIN
      - binary_hex: 0a0b
idle_timeout: 30s
reconnect: { backoff_max: 2s }
"#;
    let SourceConfig::WebSocket {
        framing,
        channels,
        reconnect,
        idle_timeout,
    } = serde_norway::from_str(yaml).expect("websocket source decodes")
    else {
        panic!("expected the websocket variant");
    };
    assert_eq!(framing, Framing::Opaque);
    assert_eq!(idle_timeout, Duration::from_secs(30));
    assert_eq!(reconnect.attempts, None);
    assert_eq!(reconnect.backoff_max, Duration::from_secs(2));
    assert_eq!(
        reconnect.backoff_initial,
        ReconnectConfig::default().backoff_initial
    );
    assert_eq!(channels[0].header_env["x-api-key"], "FEED_KEY");
    assert_eq!(
        channels[0].subscribe,
        [
            SubscribeMessage::Text(r#"{"op":"subscribe"}"#.into()),
            SubscribeMessage::TextEnv("FEED_LOGIN".into()),
            SubscribeMessage::BinaryHex("0a0b".into()),
        ]
    );

    let json = r#"{"kind": "grpc", "endpoint": "https://feed.example:443",
            "reconnect": {"attempts": 3, "connect_timeout": "500ms"}}"#;
    let SourceConfig::Grpc {
        reconnect,
        idle_timeout,
        ..
    } = serde_json::from_str(json).expect("grpc source decodes")
    else {
        panic!("expected the grpc variant");
    };
    assert_eq!(reconnect.attempts, Some(3));
    assert_eq!(reconnect.connect_timeout, Duration::from_millis(500));
    assert_eq!(idle_timeout, default_idle_timeout());

    let yaml = r#"
kind: grpc-listen
bind: 0.0.0.0:50051
token_env: FEED_TOKEN
tls: { cert_path: /etc/feed/cert.pem, key_path: /etc/feed/key.pem }
"#;
    let SourceConfig::GrpcListen {
        bind,
        token_env,
        tls,
        reconnect,
        ..
    } = serde_norway::from_str(yaml).expect("grpc-listen source decodes")
    else {
        panic!("expected the grpc-listen variant");
    };
    assert_eq!(bind.port(), 50051);
    assert_eq!(token_env.as_deref(), Some("FEED_TOKEN"));
    assert_eq!(
        tls.map(|tls| tls.key_path),
        Some(PathBuf::from("/etc/feed/key.pem"))
    );
    assert_eq!(reconnect, ReconnectConfig::default());
}

// A broker feed source loads only in a build with its feature; without it,
// the error names the kind and the feature to turn on.
#[test]
fn broker_feed_needs_its_feature() {
    let load = |source: &str| {
        decode(&format!(
            r#"{{"venue": "nasdaq", "venue_id": 1, "session_midnight_ns": 0,
                    "source": {source}}}"#
        ))
    };
    let websocket =
        load(r#"{"kind": "websocket", "framing": "sequenced", "channels": [{"url": "ws://x"}]}"#);
    let grpc = load(r#"{"kind": "grpc", "endpoint": "http://x"}"#);
    let grpc_listen = load(r#"{"kind": "grpc-listen", "bind": "127.0.0.1:0"}"#);
    let refused = |result: &Result<DatafeedConfig, FeedError>, want: (&str, &str)| {
        matches!(
            result,
            Err(FeedError::Config(ConfigError::SourceUnavailable { kind, feature }))
                if (*kind, *feature) == want
        )
    };

    if cfg!(feature = "source-websocket") {
        assert!(websocket.is_ok(), "{:?}", websocket.err());
    } else {
        assert!(refused(&websocket, ("websocket", "source-websocket")));
    }
    if cfg!(feature = "source-grpc") {
        assert!(grpc.is_ok(), "{:?}", grpc.err());
    } else {
        assert!(refused(&grpc, ("grpc", "source-grpc")));
    }
    if cfg!(feature = "source-grpc-listen") {
        assert!(grpc_listen.is_ok(), "{:?}", grpc_listen.err());
    } else {
        assert!(refused(&grpc_listen, ("grpc-listen", "source-grpc-listen")));
    }
}

// A zero-width token is rejected; duplicates collapse and the result is
// ascending; an empty list is rejected.
#[test]
fn resolve_rejects_zero_dedups_sorts() {
    assert!(matches!(
        resolve_resolutions(&["0s".to_string()]),
        Err(ResolutionParseError::Zero { .. })
    ));
    let ns = resolve_resolutions(&[
        "1h".to_string(),
        "1s".to_string(),
        "1s".to_string(),
        "5m".to_string(),
    ])
    .expect("valid tokens resolve");
    assert_eq!(ns, vec![1_000_000_000, 300_000_000_000, 3_600_000_000_000]);
    assert!(matches!(
        resolve_resolutions(&[]),
        Err(ResolutionParseError::Empty)
    ));
}

/// A YAML config file with `source` as its source block.
fn yaml_config(source: &str) -> String {
    let source: String = source.lines().map(|line| format!("  {line}\n")).collect();
    format!("venue: nasdaq\nvenue_id: 1\nsession_midnight_ns: 0\nsource:\n{source}")
}

/// The message of the YAML parse error `source` fails with.
fn yaml_refusal(source: &str) -> String {
    let err = serde_norway::from_str::<ConfigFile>(&yaml_config(source))
        .map(drop)
        .map_err(ConfigError::from)
        .expect_err("the config is refused");
    assert!(matches!(err, ConfigError::Yaml(_)), "{err:?}");
    err.to_string()
}

const LIVE: &str = "kind: live\nendpoint: 127.0.0.1:1";
const LIVE_DUAL: &str =
    "kind: live-dual\nprimary_endpoint: 127.0.0.1:1\nsecondary_endpoint: 127.0.0.1:2";

#[test]
fn inline_soupbin_password_is_refused() {
    for kind in [LIVE, LIVE_DUAL] {
        let message = yaml_refusal(&format!(
            "{kind}\nsoupbin: {{ username: FEED01, password: inline-1 }}"
        ));
        assert!(message.contains("source.password_env"), "{message}");
        assert!(!message.contains("inline-1"), "{message}");
    }

    let json = r#"{"venue": "nasdaq", "venue_id": 1, "session_midnight_ns": 0,
        "source": {"kind": "live", "endpoint": "127.0.0.1:1",
                   "soupbin": {"username": "FEED01", "password": "inline-1"}}}"#;
    let err = serde_json::from_str::<ConfigFile>(json)
        .map(drop)
        .map_err(ConfigError::from)
        .expect_err("the config is refused");
    let message = err.to_string();
    assert!(matches!(err, ConfigError::Json(_)), "{err:?}");
    assert!(message.contains("source.password_env"), "{message}");
    assert!(!message.contains("inline-1"), "{message}");
}

// a typed read of an unquoted number prints it, so the block is checked first
#[test]
fn numeric_inline_password_is_refused_without_its_value() {
    let message = yaml_refusal(&format!(
        "{LIVE}\nsoupbin: {{ username: FEED01, password: 8675309 }}"
    ));

    assert!(message.contains("source.password_env"), "{message}");
    assert!(!message.contains("8675309"), "{message}");
}

#[test]
fn password_env_fills_the_soupbin_password() {
    for kind in [LIVE, LIVE_DUAL] {
        let yaml = yaml_config(&format!(
            "{kind}\npassword_env: FEED_PASSWORD\nsoupbin: {{ username: FEED01 }}"
        ));
        let mut config: ConfigFile = serde_norway::from_str(&yaml).expect("the config decodes");

        soupbin_password(&mut config.source, |name| {
            assert_eq!(name, "FEED_PASSWORD");
            Ok(Secret::new("pw-1".to_owned()))
        })
        .expect("the secret is found");

        let (SourceConfig::Live { soupbin, .. } | SourceConfig::LiveDual { soupbin, .. }) =
            &config.source
        else {
            panic!("a live source: {:?}", config.source);
        };
        assert_eq!(soupbin.username, "FEED01");
        assert_eq!(soupbin.password, "pw-1");
    }
}

#[test]
fn missing_password_secret_names_it() {
    let mut source = SourceConfig::Live {
        endpoint: "127.0.0.1:1".parse().expect("socket address"),
        soupbin: SoupBinClientConfig::default(),
        password_env: Some("FEED_PASSWORD".to_owned()),
    };

    let err = soupbin_password(&mut source, |name| {
        Err(CredentialError::NotFound {
            name: name.to_owned(),
        })
    })
    .expect_err("a missing secret fails the load");

    assert!(matches!(err, ConfigError::Secret(_)), "{err:?}");
    assert!(err.to_string().contains("FEED_PASSWORD"), "{err}");
}

#[test]
fn live_source_without_a_password_still_loads() {
    let config = decode(
        r#"{"venue": "nasdaq", "venue_id": 1, "session_midnight_ns": 0,
            "source": {"kind": "live", "endpoint": "127.0.0.1:1"}}"#,
    )
    .expect("the config loads");

    let SourceConfig::Live {
        soupbin,
        password_env,
        ..
    } = config.source
    else {
        panic!("a live source: {:?}", config.source);
    };
    assert_eq!(password_env, None);
    assert_eq!(soupbin.password, "");
}
