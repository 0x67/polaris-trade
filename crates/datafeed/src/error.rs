//! Typed failures returned by the library entry points.
//!
//! A host branches on the [`FeedError`] variant and reads the structured
//! fields of the inner error, never the message text.

use std::{io, path::PathBuf};

use md_replay::{ContainerKind, PacingScheduleError};

use crate::{
    config::ResolutionParseError, plugin::PluginLoadError, session::SessionError,
    source::SourceError, tap::CaptureTapError, venue::Iteration,
};

/// Failure of a feed run, from config load to session end.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum FeedError {
    /// The deployment config is unreadable, invalid, or contradicts its capture.
    #[error(transparent)]
    Config(#[from] ConfigError),
    /// A venue adapter plugin did not load or did not build its adapter. One
    /// that fails later ends the session with [`Session`](Self::Session).
    #[error(transparent)]
    Plugin(#[from] PluginLoadError),
    /// A live or replay source could not be opened or failed while open.
    #[error(transparent)]
    Source(#[from] SourceError),
    /// The session loop stopped on a sink fault, a tap fault, an unresolved anchor, or a
    /// venue adapter fault.
    #[error(transparent)]
    Session(#[from] SessionError),
    /// Closing the capture tap failed after the session ended.
    #[error(transparent)]
    Tap(#[from] CaptureTapError),
    /// The tokio runtime for the live connect, or the thread a live dial runs
    /// on, did not start.
    #[error("tokio runtime: {0}")]
    Runtime(#[source] io::Error),
    /// The metrics exporter did not install.
    #[cfg(feature = "exporter")]
    #[error(transparent)]
    Observability(#[from] polaris_exporter::InstallError),
    /// The source has ended and [`crate::FeedSession::poll`] has handed out
    /// every record, or [`crate::SinkSession::poll`] has published it; every
    /// later poll returns this.
    #[error("feed session closed")]
    Closed,
}

impl From<ResolutionParseError> for FeedError {
    fn from(err: ResolutionParseError) -> Self {
        FeedError::Config(err.into())
    }
}

/// Why a deployment config was refused, before or while a session starts.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ConfigError {
    #[error("read config {}: {source}", path.display())]
    Read { path: PathBuf, source: io::Error },
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Yaml(#[from] serde_norway::Error),
    #[error("unknown venue {name:?}, expected one of {known:?}")]
    UnknownVenue {
        name: String,
        known: Vec<&'static str>,
    },
    #[error("venue {name:?} is already registered")]
    DuplicateVenue { name: &'static str },
    #[error("venue {name:?} lists no document iteration")]
    VenueWithoutIterations { name: &'static str },
    #[error(
        "config iteration {iteration} is not an iteration of venue {venue:?}; it has {}",
        list_iterations(known)
    )]
    IterationUnknown {
        venue: &'static str,
        iteration: u8,
        known: &'static [Iteration],
    },
    #[error(
        "the capture is tagged with iteration {iteration}, which venue {venue:?} does not have; \
         the newest this build knows is {} (document {})",
        newest.id, newest.doc_version
    )]
    CaptureIterationUnknown {
        venue: &'static str,
        iteration: u8,
        newest: Iteration,
    },
    #[error(
        "iteration {iteration} is set on a live source; leave it unset, a live session always \
         runs under the venue's newest iteration"
    )]
    LiveIterationSet { iteration: u8 },
    #[error(
        "config venue {venue:?} is not {declared:?}, the venue of its plugin {}",
        path.display()
    )]
    PluginVenueMismatch {
        path: PathBuf,
        declared: &'static str,
        venue: String,
    },
    #[error(transparent)]
    Resolution(#[from] ResolutionParseError),
    #[error(transparent)]
    Pacing(#[from] PacingScheduleError),
    #[error("config taps.capture_date {config} disagrees with capture header {header}")]
    CaptureDateMismatch { config: u32, header: u32 },
    #[error("capture date {date} names no real YYYYMMDD day")]
    CaptureDateInvalid { date: u32 },
    #[error("config venue_id {config} disagrees with capture header {header}")]
    VenueIdMismatch { config: u16, header: u16 },
    #[error(
        "capture feed id {header} disagrees with configured venue `{venue_tag}-{venue_version}` \
         (feed {expected}): wrong capture for this venue?"
    )]
    CaptureFeedMismatch {
        header: u8,
        expected: u8,
        venue_tag: &'static str,
        venue_version: &'static str,
    },
    #[error(
        "replay capture `{found_tag}_{found_version}` disagrees with configured venue \
         `{venue_tag}_{venue_version}`: wrong capture for this venue?"
    )]
    ReplayPathFeedMismatch {
        found_tag: String,
        found_version: String,
        venue_tag: &'static str,
        venue_version: &'static str,
    },
    #[error("{venue} replay needs the capture container, got {container:?}")]
    ReplayNeedsCapture {
        venue: &'static str,
        container: ContainerKind,
    },
    #[error("eager load unsupported for {container:?} replay")]
    EagerLoadUnsupported { container: ContainerKind },
    #[error(
        "session_midnight_ns {session_midnight_ns} is set on a live source; leave it unset, \
         live installs each trade date's anchor from frame receive time"
    )]
    LiveAnchorSet { session_midnight_ns: u64 },
    #[error("unsupported venue/source combination: {venue:?} / {source_kind}")]
    UnsupportedSource {
        venue: &'static str,
        source_kind: &'static str,
    },
    #[error("taps.normalized_dir was removed with normalized capture; use taps.raw_dir")]
    RetiredNormalizedDir,
    #[error("taps.capture_date must resolve to a nonzero YYYYMMDD when a replay tap is on")]
    ReplayTapDateUnset,
    #[error(
        "taps.capture_date {date} is set on a live source; leave it unset, live capture takes \
         the trade date from the first frame's session"
    )]
    LiveTapDateSet { date: u32 },
    #[error("config requests observability but the crate was built without the `exporter` feature")]
    ObservabilityUnavailable,
    #[error(
        "source.soupbin.compression is zlib, and the SoupBinTCP client was built without its \
         `compressed` feature"
    )]
    CompressionUnavailable,
    #[error("source kind {kind} needs a datafeed build with the `{feature}` feature")]
    SourceUnavailable {
        kind: &'static str,
        feature: &'static str,
    },
    /// The config names an environment variable for a credential, and the
    /// variable is unset or not valid unicode.
    #[error("environment variable {var} is unset or not valid unicode")]
    EnvUnset { var: String },
    /// A broker feed has the wrong number of channels: opaque framing takes
    /// one per venue stream, and sequenced framing takes one.
    #[error(
        "{venue} {framing} websocket feed needs {expected} channels, the config has {channels}"
    )]
    StreamChannelMismatch {
        venue: &'static str,
        framing: &'static str,
        channels: usize,
        expected: usize,
    },
    /// `SourceConfig::Host` and `FeedSessionBuilder::build_with_source` go
    /// together, and the session was built with one but not the other.
    #[error(
        "source kind {kind} does not fit the build call: only build_with_source runs kind host, and it runs nothing else"
    )]
    HostSourceMismatch { kind: &'static str },
    /// A `binary_hex` subscribe message is not an even-length hex string.
    #[error("binary_hex subscribe message of channel {url} is not an even-length hex string")]
    BinaryHexInvalid { url: String },
}

/// every id of a venue's table with its document version, for the error an
/// operator reads to pick a valid `iteration`.
fn list_iterations(known: &[Iteration]) -> String {
    known
        .iter()
        .map(|iteration| format!("{} (document {})", iteration.id, iteration.doc_version))
        .collect::<Vec<_>>()
        .join(", ")
}
