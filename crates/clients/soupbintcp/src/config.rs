//! `SoupBinClientConfig`: login, heartbeat cadence and frame limits.
//! Durations use `humantime_serde`, so config files write `"30s"`, not nanos.

use core::fmt;
use std::time::Duration;

use serde::{Deserialize, Serialize};

/// How the server writes its stream to this client. The client's own packets
/// are plain either way.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Compression {
    /// `SoupBinTCP` packets as they are.
    #[default]
    Plain,
    /// The compressed variant: one zlib stream per connection. Needs the
    /// `compressed` feature; without it the session fails to start with
    /// [`SoupBinError::CompressionUnavailable`](crate::SoupBinError::CompressionUnavailable).
    Zlib,
}

impl Compression {
    /// Whether this build reads the stream: zlib needs the `compressed`
    /// feature. A host can refuse a config with this before it connects.
    #[must_use]
    pub const fn is_available(self) -> bool {
        matches!(self, Self::Plain) || cfg!(feature = "compressed")
    }
}

/// Config for one `SoupBinClient` session. Every field defaults, so config
/// file may omit any subset. `Debug` prints `[REDACTED]` for the password.
#[derive(Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct SoupBinClientConfig {
    /// Login user name, up to 6 ASCII bytes.
    pub username: String,
    /// Login password, up to 10 ASCII bytes.
    pub password: String,
    /// Session to join; empty joins current session.
    pub requested_session: String,
    /// Sequence to request first at login. `1` replays session from start
    /// (default); `0` starts at newest message (live tail); on reconnect set
    /// it to `next_expected_sequence()` to resume where dropped socket left off.
    pub requested_sequence_number: u64,

    /// Bound on login handshake. Default 30 s.
    #[serde(with = "humantime_serde")]
    pub login_timeout: Duration,
    /// Client heartbeat sent after this much send silence. Default 1 s.
    #[serde(with = "humantime_serde")]
    pub heartbeat_interval: Duration,
    /// Session times out after this much server silence. Default 15 s.
    #[serde(with = "humantime_serde")]
    pub heartbeat_timeout: Duration,

    /// Max total packet size (2-byte length prefix plus body) before `FrameTooLarge`.
    pub max_frame_size: usize,
    /// Bytes reserved per receive, and the most one inflate step produces
    /// from a zlib stream.
    pub decode_buf_capacity: usize,
    /// The stream the server sends. Default plain.
    pub compression: Compression,
}

impl fmt::Debug for SoupBinClientConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SoupBinClientConfig")
            .field("username", &self.username)
            .field("password", &"[REDACTED]")
            .field("requested_session", &self.requested_session)
            .field("requested_sequence_number", &self.requested_sequence_number)
            .field("login_timeout", &self.login_timeout)
            .field("heartbeat_interval", &self.heartbeat_interval)
            .field("heartbeat_timeout", &self.heartbeat_timeout)
            .field("max_frame_size", &self.max_frame_size)
            .field("decode_buf_capacity", &self.decode_buf_capacity)
            .field("compression", &self.compression)
            .finish()
    }
}

impl Default for SoupBinClientConfig {
    fn default() -> Self {
        Self {
            username: String::new(),
            password: String::new(),
            requested_session: String::new(),
            requested_sequence_number: 1,
            login_timeout: Duration::from_secs(30),
            heartbeat_interval: Duration::from_secs(1),
            heartbeat_timeout: Duration::from_secs(15),
            max_frame_size: 64 * 1024,
            decode_buf_capacity: 64 * 1024,
            compression: Compression::Plain,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_config_debug_redacts_password() {
        let shown = format!(
            "{:?}",
            SoupBinClientConfig {
                username: "user01".into(),
                password: "hunter2pw".into(),
                ..Default::default()
            }
        );
        assert!(shown.contains("user01"), "{shown}");
        assert!(shown.contains("[REDACTED]"), "{shown}");
        assert!(!shown.contains("hunter2pw"), "{shown}");
    }
}
