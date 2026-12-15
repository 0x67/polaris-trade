//! Deployment config: which venue adapter to run, where frames come from
//! (live socket, broker feed or replay file), and which capture taps are on.
//! Same shape drives both live and replay deployments; only `SourceConfig`
//! changes.

use std::{collections::BTreeMap, net::SocketAddr, path::PathBuf, time::Duration};

use client_soupbintcp::SoupBinClientConfig;
pub use polaris_exporter::{MetricsExporterConfig, ObservabilityConfig};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::{
    ConfigError, FeedError, plugin,
    venue::{VenueDescriptor, VenueRegistry},
};

/// On-disk replay container format. `Binary`/`BinaryGz` read
/// `md_replay::BinaryFileReplay`; `Capture` reads `md_replay::CaptureReplay`
/// (the only format that carries per-row stream ids, so dual-channel
/// replay needs this one); `Pcap` reads `md_replay::PcapReplay` (packets
/// reach the adapter verbatim, no L2/L3/L4 strip); `Auto` sniffs the
/// container via `md_replay::detect_container` (magic bytes, extension
/// fallback) and refuses startup on unrecognized input.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ReplayFormat {
    #[default]
    Binary,
    BinaryGz,
    Capture,
    Pcap,
    Auto,
}

/// How a replay file is materialized. `Stream` reads incrementally in
/// constant memory; `Eager` slurps (and for gzip fully inflates) the whole
/// file up front, isolating pipeline cost from io and inflate cost.
/// `Eager` is only implemented for `Binary`/`BinaryGz`; combining it with
/// `Capture`/`Pcap` is a wiring-time error.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum LoadMode {
    #[default]
    Stream,
    Eager,
}

/// Replay pacing mode at the config edge; mirrors `md_replay::PacingMode`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", tag = "mode")]
pub enum PacingModeConfig {
    /// Release delay equals the raw `ts_recv` delta between frames.
    RealTime,
    /// `ts_recv` delta divided by `scale`; `2.0` plays back twice as fast.
    Scaled { scale: f64 },
    /// No pacing; frames release back to back.
    #[default]
    Unthrottled,
}

/// One pacing window over `ts_recv`, half-open; mirrors
/// `md_replay::PaceWindow`.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct PaceWindowConfig {
    /// Window start `ts_recv`, inclusive, nanoseconds.
    pub from_ts: u64,
    /// Window end `ts_recv`, exclusive, nanoseconds.
    pub to_ts: u64,
    /// Mode governing frames inside the window.
    pub mode: PacingModeConfig,
}

/// Replay release pacing: a default mode plus optional scheduled windows
/// (sorted, non-overlapping; gaps fall back to the default mode). Empty
/// `windows` paces the whole replay at `default_mode`. Pacing only changes
/// release delay; every frame is still processed.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct PacingConfig {
    #[serde(default)]
    pub default_mode: PacingModeConfig,
    #[serde(default)]
    pub windows: Vec<PaceWindowConfig>,
}

/// Where a session pulls venue frames from. `Live`/`LiveDual` connect a
/// SoupBinTCP client over TCP; `WebSocket`, `Grpc` and `GrpcListen` read a
/// broker's feed; `Replay` reads a capture file; `Host` runs a source the host
/// builds itself. Swapping this is the only wiring difference between a live
/// and a replay deployment.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", tag = "kind")]
pub enum SourceConfig {
    /// Single-channel live venue: one SoupBinTCP session.
    Live {
        endpoint: SocketAddr,
        #[serde(default)]
        soupbin: SoupBinClientConfig,
    },
    /// Dual-channel live venue: primary + secondary channel, each its own TCP session.
    LiveDual {
        primary_endpoint: SocketAddr,
        secondary_endpoint: SocketAddr,
        #[serde(default)]
        soupbin: SoupBinClientConfig,
    },
    /// Replay from a capture file on disk.
    Replay {
        path: PathBuf,
        #[serde(default)]
        format: ReplayFormat,
        /// Synthetic `ts_recv` of the first message, nanoseconds. Only used
        /// by `Binary`/`BinaryGz`; `Capture` rows carry their own `ts_recv`.
        #[serde(default)]
        base_ts: u64,
        /// Synthetic per-message `ts_recv` step, nanoseconds. See `base_ts`.
        #[serde(default = "default_step_ns")]
        step_ns: u64,
        /// Materialization mode; `Eager` only for `Binary`/`BinaryGz`.
        #[serde(default)]
        load: LoadMode,
        /// Release pacing; defaults to unthrottled with no windows.
        #[serde(default)]
        pacing: PacingConfig,
    },
    /// A broker feed over WebSocket. Needs the `source-websocket` feature.
    #[serde(rename = "websocket")]
    WebSocket {
        framing: Framing,
        channels: Vec<WebSocketChannel>,
        #[serde(default)]
        reconnect: ReconnectConfig,
        /// Sequenced framing only: silence longer than this is a lost
        /// connection.
        #[serde(default = "default_idle_timeout", with = "humantime_serde")]
        idle_timeout: Duration,
    },
    /// A broker feed over gRPC, always in the polaris feed contract. Needs the
    /// `source-grpc` feature.
    Grpc {
        /// `http://` or `https://` URL of the `polaris.feed.v1.Feed` server.
        endpoint: String,
        /// Metadata key to the environment variable that holds its value.
        #[serde(default)]
        metadata_env: BTreeMap<String, String>,
        #[serde(default)]
        reconnect: ReconnectConfig,
        /// Silence longer than this is a lost connection.
        #[serde(default = "default_idle_timeout", with = "humantime_serde")]
        idle_timeout: Duration,
    },
    /// A broker that opens a gRPC call to this host and streams the polaris
    /// feed contract into it. Needs the `source-grpc-listen` feature.
    GrpcListen {
        /// Address to listen on. An address off loopback needs `token_env`.
        bind: SocketAddr,
        /// Environment variable that holds the `authorization` value every
        /// call must carry, such as `Bearer <secret>`.
        #[serde(default)]
        token_env: Option<String>,
        /// Serve TLS; absent serves plaintext.
        #[serde(default)]
        tls: Option<ListenTlsConfig>,
        /// When to log and count a broker that stays away; `connect_timeout`
        /// does not apply, since the broker opens the call.
        #[serde(default)]
        reconnect: ReconnectConfig,
        /// Silence longer than this is a lost call.
        #[serde(default = "default_idle_timeout", with = "humantime_serde")]
        idle_timeout: Duration,
    },
    /// A source the host passes to
    /// [`FeedSessionBuilder::build_with_source`](crate::FeedSessionBuilder::build_with_source),
    /// run under the live rules. No config file can name it.
    #[serde(skip)]
    Host,
}

impl SourceConfig {
    /// The `kind` tag this variant carries in config files.
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Live { .. } => "live",
            Self::LiveDual { .. } => "live-dual",
            Self::Replay { .. } => "replay",
            Self::WebSocket { .. } => "websocket",
            Self::Grpc { .. } => "grpc",
            Self::GrpcListen { .. } => "grpc-listen",
            Self::Host => "host",
        }
    }

    /// The cargo feature this build lacks to run the source, if any.
    pub(crate) fn missing_feature(&self) -> Option<&'static str> {
        match self {
            Self::WebSocket { .. } if cfg!(not(feature = "source-websocket")) => {
                Some("source-websocket")
            }
            Self::Grpc { .. } if cfg!(not(feature = "source-grpc")) => Some("source-grpc"),
            Self::GrpcListen { .. } if cfg!(not(feature = "source-grpc-listen")) => {
                Some("source-grpc-listen")
            }
            _ => None,
        }
    }
}

fn default_step_ns() -> u64 {
    1
}

fn default_idle_timeout() -> Duration {
    Duration::from_secs(15)
}

/// How a broker feed frames its messages.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Framing {
    /// Each message is a `polaris.feed.v1.FeedMessage` with a stream, a
    /// session and a sequence number, so the source finds and heals gaps.
    Sequenced,
    /// Each message goes to the venue adapter unchanged, in the broker's own
    /// shape. The source numbers messages per channel and skips a number
    /// after a reconnect.
    Opaque,
}

/// One WebSocket connection of a broker feed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WebSocketChannel {
    /// `ws://` or `wss://` URL.
    pub url: String,
    /// Header name to the environment variable that holds its value.
    #[serde(default)]
    pub header_env: BTreeMap<String, String>,
    /// Opaque framing only: messages sent after every connect.
    #[serde(default)]
    pub subscribe: Vec<SubscribeMessage>,
}

/// One message a WebSocket channel sends after every connect.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SubscribeMessage {
    /// Sent as text, as written.
    Text(String),
    /// Sent as text: the whole value of the named environment variable, for
    /// a login message that holds a credential.
    TextEnv(String),
    /// Sent as binary: the bytes this hex string spells.
    BinaryHex(String),
}

/// The certificate chain and private key a listening source serves TLS with,
/// both PEM files.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListenTlsConfig {
    pub cert_path: PathBuf,
    pub key_path: PathBuf,
}

/// Retry schedule for a broker feed that drops. Each failed attempt doubles
/// the wait from `backoff_initial` up to `backoff_max`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ReconnectConfig {
    /// Unset: retry until the session is stopped. Set: give up after that many
    /// failures in a row.
    pub attempts: Option<u32>,
    #[serde(with = "humantime_serde")]
    pub backoff_initial: Duration,
    #[serde(with = "humantime_serde")]
    pub backoff_max: Duration,
    /// Bound on one connect attempt.
    #[serde(with = "humantime_serde")]
    pub connect_timeout: Duration,
}

impl Default for ReconnectConfig {
    /// No attempt limit, 100 ms to 5 s backoff, 5 s per connect.
    fn default() -> Self {
        ReconnectConfig {
            attempts: None,
            backoff_initial: Duration::from_millis(100),
            backoff_max: Duration::from_secs(5),
            connect_timeout: Duration::from_secs(5),
        }
    }
}

/// Which in-process `OutputSink` a session publishes through, matching
/// `crate::sink::AnySink`'s variants. `Null` discards every record (the
/// binary's default deployment); `Collecting` buffers them in memory
/// (capture-only/test mode; no same-host or cross-host transport sink
/// exists yet).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SinkKind {
    #[default]
    Null,
    Collecting,
}

/// Capture tap output directory: the raw pre-adapter stream. A bucket root, not
/// a file; the tap lays out `<venue>/<version>/<YYYY-MM-DD>/` beneath and derives
/// self-describing leaf names, so a run never names its own output. `raw_dir`
/// drives the tap: unset runs the `NoopTap`, set runs `MdCaptureTap`. A key a
/// file leaves out takes its [`Default`] value, so a block built in code with
/// `..TapConfig::default()` matches the same block in a file.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct TapConfig {
    /// Retired. Normalized capture had no reader and was removed; raw capture is
    /// the replay source of truth and reproduces it. Kept only to reject a stale
    /// config loudly: it used to gate the whole tap, so ignoring it would turn
    /// capture off silently on every config that still sets it.
    pub normalized_dir: Option<PathBuf>,
    pub raw_dir: Option<PathBuf>,
    /// Trade date in the derived filename and the container header (`YYYYMMDD`).
    /// Unused when the tap is off. Live leaves it `0`: the tap takes the first
    /// frame's session label, and a set value is a startup error, since it goes
    /// stale once a restart lands on a later day. On MDC1 replay `0` adopts the
    /// capture header's date and a nonzero value that disagrees is a startup
    /// error; any other replay with the tap on must set it.
    pub capture_date: u32,
    /// Time-partition window as a duration token (`1d` default, `1h`, `30m`, ...),
    /// parsed by [`parse_resolution`] and counted from the venue session's open,
    /// not from UTC. `1d` is one file per session (23h, 24h, or 25h across DST)
    /// and never rolls intra-session; sub-day tokens roll on each boundary and
    /// label windows by their offset from the open, so a 25h session ends `T24`.
    ///
    /// WARNING: sub-day partitions need `ts_recv` monotonic across a boundary.
    /// A dual-channel source polls primary, then secondary, so `ts_recv` can step back
    /// and the tap aborts the run with a window regression. Sub-day partitions
    /// on a dual-channel source are unsupported; the default `1d` is always
    /// safe.
    pub partition: String,
}

impl Default for TapConfig {
    /// No capture, and a `1d` partition for when a raw dir is set.
    fn default() -> Self {
        TapConfig {
            normalized_dir: None,
            raw_dir: None,
            capture_date: 0,
            partition: "1d".to_string(),
        }
    }
}

/// Full session config: venue, session-anchoring fields the adapters need,
/// source, and tap toggles. `V` is a [`VenueDescriptor`] once the config is
/// loaded, and the venue's name while its file is being decoded, so
/// [`from_json`](Self::from_json) and [`crate::app::load_config`] are the ways
/// to decode one.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DatafeedConfig<V = &'static VenueDescriptor> {
    /// The venue, written by name (`nasdaq`) and resolved through a
    /// [`VenueRegistry`] when the config loads. With [`plugin`](Self::plugin)
    /// set it must be the name that plugin declares.
    pub venue: V,
    /// Path of a venue adapter plugin, a shared library that exports
    /// `polaris_adapter_entry`; a relative path resolves against the current
    /// directory. Loading runs the library's code in this process, so name
    /// only one you trust. It loads when the config does. A host that fills
    /// this struct in code leaves it unset and sets `venue` to what
    /// [`plugin::load`] returns.
    #[serde(default)]
    pub plugin: Option<PathBuf>,
    /// Venue registry id stamped on every record's `RecordHeader.venue`. On
    /// MDC1 replay `0` adopts the capture header's venue; a nonzero value that
    /// disagrees with the header is a startup error.
    pub venue_id: u16,
    /// Epoch-ns UTC of the trade-date midnight in the venue's reference
    /// timezone; adapters add each message's within-day offset to this. `0`
    /// leaves it unset: MDC1 replay derives it from the capture date, and a live
    /// session installs each trade date's anchor from frame receive time,
    /// rolling it at every session end. A nonzero value wins on replay; a live
    /// source refuses one at startup, since it would go stale at the first roll.
    pub session_midnight_ns: u64,
    /// Iteration of the venue's document the session runs under, an id from
    /// [`VenueDescriptor::iterations`]. `0`, the default, resolves it: a
    /// replay takes the tag in an MDC1 capture header, then the iteration in
    /// effect on the capture's date, then the venue's newest; a live source
    /// takes the newest. A nonzero value wins on replay, for a capture whose
    /// tag or date is wrong or missing. A live source refuses one at startup.
    #[serde(default)]
    pub iteration: u8,
    pub source: SourceConfig,
    /// In-process sink selection. Defaults to `SinkKind::Null` (discard).
    #[serde(default)]
    pub sink: SinkKind,
    #[serde(default)]
    pub taps: TapConfig,
    /// OHLCV bar bucket widths as duration tokens (e.g. `"1s"`, `"5m"`, `"1h"`),
    /// resolved to nanoseconds by `resolve_resolutions`. Defaults to the seven
    /// sub-day intervals; `--ohlcv-resolutions` overrides at startup.
    #[serde(default = "default_resolution_tokens")]
    pub ohlcv_resolutions: Vec<String>,
    /// Resting orders to reserve room for when the session starts, so the
    /// book's slot pool does not grow mid-session. A venue adapter that keeps
    /// its own order table can size it from this too; the NASDAQ adapter
    /// reserves its table for twice this count. `0` (the default) reserves
    /// nothing and the pool grows as orders arrive.
    #[serde(default)]
    pub order_capacity: usize,
    /// Runtime observability. `None` (default) runs blind. Only the `datafeed`
    /// binary honors it, through its `telemetry` module, and only when built
    /// `--features exporter`; without the feature a config that sets it fails
    /// at start. [`crate::app::run_config`] ignores the block, so an embedding
    /// host installs its own recorder.
    #[serde(default)]
    pub observability: Option<ObservabilityConfig>,
}

/// A config as its file writes it: the venue is still a name, and its plugin
/// is not loaded.
pub(crate) type ConfigFile = DatafeedConfig<String>;

impl ConfigFile {
    /// Loads the plugin, if any, into `venues` and resolves the venue name
    /// there. A plugin whose venue the config does not select is refused: the
    /// session would otherwise decode the feed with another venue's adapter.
    /// A live source that asks for a zlib stream the client cannot read, and a
    /// broker feed whose source this build left out, are refused before
    /// anything loads.
    pub(crate) fn resolve(self, mut venues: VenueRegistry) -> Result<DatafeedConfig, FeedError> {
        if let SourceConfig::Live { soupbin, .. } | SourceConfig::LiveDual { soupbin, .. } =
            &self.source
            && !soupbin.compression.is_available()
        {
            return Err(ConfigError::CompressionUnavailable.into());
        }
        if let Some(feature) = self.source.missing_feature() {
            return Err(ConfigError::SourceUnavailable {
                kind: self.source.kind(),
                feature,
            }
            .into());
        }

        if let Some(path) = &self.plugin {
            // SAFETY: the config's author names the library and vouches for it, as the field's
            // doc asks.
            let declared = unsafe { plugin::load(path) }?;
            if declared.name != self.venue {
                return Err(ConfigError::PluginVenueMismatch {
                    path: path.clone(),
                    declared: declared.name,
                    venue: self.venue,
                }
                .into());
            }
            venues.register(declared)?;
        }
        Ok(DatafeedConfig {
            venue: venues.find(&self.venue)?,
            plugin: self.plugin,
            venue_id: self.venue_id,
            session_midnight_ns: self.session_midnight_ns,
            iteration: self.iteration,
            source: self.source,
            sink: self.sink,
            taps: self.taps,
            ohlcv_resolutions: self.ohlcv_resolutions,
            order_capacity: self.order_capacity,
            observability: self.observability,
        })
    }
}

impl DatafeedConfig {
    /// Decodes a JSON config, loads the plugin it names, and resolves its
    /// venue among `venues` and the plugin's. A plugin's code runs in this
    /// process, so decode only a config you trust.
    ///
    /// # Errors
    ///
    /// [`FeedError::Config`] for JSON that is no config, an unknown venue
    /// name, or a plugin whose venue the config does not select or whose name
    /// is taken; [`FeedError::Plugin`] for a plugin that does not load.
    pub fn from_json(json: &str, venues: VenueRegistry) -> Result<Self, FeedError> {
        let file: ConfigFile = serde_json::from_str(json).map_err(ConfigError::from)?;
        file.resolve(venues)
    }
}

/// The seven default OHLCV resolutions, as duration tokens. Day-scale widths are
/// intentionally excluded: epoch-modulo bucketing anchors them to UTC midnight,
/// not the exchange session.
pub(crate) fn default_resolution_tokens() -> Vec<String> {
    ["1s", "1m", "5m", "10m", "15m", "30m", "1h"]
        .into_iter()
        .map(String::from)
        .collect()
}

/// Rejection reasons for an OHLCV resolution token or list.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ResolutionParseError {
    #[error("malformed resolution token {token:?} (want <n>{{s|m|h|d}}, e.g. 5m)")]
    BadToken { token: String },
    #[error("resolution token {token:?} has zero width")]
    Zero { token: String },
    #[error("resolution token {token:?} overflows u64 nanoseconds")]
    Overflow { token: String },
    #[error("no OHLCV resolutions configured")]
    Empty,
}

/// Parse a duration token (`^[0-9]+(s|m|h|d)$`) to nanoseconds. `d` is accepted
/// (the engine is width-agnostic) though it is not a default; a zero magnitude,
/// missing/unknown unit, non-digit body, or u64 overflow is rejected.
pub fn parse_resolution(tok: &str) -> Result<u64, ResolutionParseError> {
    let bad = || ResolutionParseError::BadToken {
        token: tok.to_string(),
    };
    let split = tok.find(|c: char| !c.is_ascii_digit()).ok_or_else(bad)?;
    let (num, unit) = tok.split_at(split);
    let scale: u64 = match unit {
        "s" => 1_000_000_000,
        "m" => 60_000_000_000,
        "h" => 3_600_000_000_000,
        "d" => 86_400_000_000_000,
        _ => return Err(bad()),
    };
    let value: u64 = num.parse().map_err(|_| bad())?;
    if value == 0 {
        return Err(ResolutionParseError::Zero {
            token: tok.to_string(),
        });
    }
    value
        .checked_mul(scale)
        .ok_or(ResolutionParseError::Overflow {
            token: tok.to_string(),
        })
}

/// Parse every token, then dedup and sort ascending. Rejects an empty result so
/// a session never runs with no resolutions. Shared by config load and the CLI
/// override so both enforce the same well-formed, ordered list.
pub fn resolve_resolutions(tokens: &[String]) -> Result<Vec<u64>, ResolutionParseError> {
    let mut out = tokens
        .iter()
        .map(|t| parse_resolution(t))
        .collect::<Result<Vec<_>, _>>()?;
    out.sort_unstable();
    out.dedup();
    if out.is_empty() {
        return Err(ResolutionParseError::Empty);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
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
            },
            sink: SinkKind::Null,
            taps: TapConfig::default(),
            ohlcv_resolutions: default_resolution_tokens(),
            iteration: 0,
            order_capacity: 0,
            observability: None,
        };
        let json = serde_json::to_string(&cfg).expect("serialize live config");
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
        let websocket = load(
            r#"{"kind": "websocket", "framing": "sequenced", "channels": [{"url": "ws://x"}]}"#,
        );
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
}
