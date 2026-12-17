//! The binary's YAML config, checked while it loads.

use std::{
    fs, io,
    net::SocketAddr,
    path::{Path, PathBuf},
    time::Duration,
};

// the client's enum has both values in every build, so it reads both keys
use client_soupbintcp::{Compression as Stream, SoupBinClientConfig};
use polaris_credentials::{CredentialError, Secret};
use polaris_exporter::ObservabilityConfig;
use serde::Deserialize;

use crate::{
    Account, Accounts, BroadcastError, Capacity, Compression, ServerLimits, SessionLimits,
    UpstreamConfig,
};

// field widths of a `SoupBinTCP` Login Request
const USERNAME_LEN: usize = 6;
const PASSWORD_LEN: usize = 10;
const NEEDS_COMPRESSED: &str = "zlib needs a binary built with the `compressed` feature";

/// Why a config was refused. No message contains a password.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ConfigError {
    /// The file could not be read.
    #[error("cannot read config {}: {source}", path.display())]
    Read {
        /// The path given.
        path: PathBuf,
        /// The read failure.
        source: io::Error,
    },
    /// The text is not YAML of the config's shape: a missing or unknown key,
    /// or a value of the wrong type.
    #[error("invalid config: {0}")]
    Parse(#[from] serde_norway::Error),
    /// An entry of `accounts` was refused.
    #[error("invalid config: {0}")]
    Account(#[from] BroadcastError),
    /// A value parsed but cannot be used.
    #[error("invalid config: {key} {reason}")]
    Invalid {
        /// The key in the file.
        key: &'static str,
        /// What is wrong with its value.
        reason: &'static str,
    },
    /// The secret a key names can't be read; the error names it.
    #[error("invalid config: {key}: {source}")]
    Secret {
        /// The key in the file.
        key: &'static str,
        /// Why the lookup failed.
        #[source]
        source: CredentialError,
    },
}

/// Where the stored session comes from.
#[derive(Clone, Debug)]
pub enum Upstream {
    /// A `SoupBinTCP` server, logged in to with the exchange credentials.
    Live {
        /// Address to connect to.
        endpoint: SocketAddr,
        /// The login and the wait between sessions.
        config: UpstreamConfig,
    },
    /// A file of messages, stored once from its first message to its last.
    Replay {
        /// The file.
        path: PathBuf,
    },
}

/// A loaded config. `Debug` prints no password: the account list prints its
/// user names and the upstream login prints `[REDACTED]`.
#[derive(Debug)]
pub struct BroadcastConfig {
    /// Source of the stored session.
    pub upstream: Upstream,
    /// Address clients connect to.
    pub listen: SocketAddr,
    /// Downstream logins.
    pub accounts: Accounts,
    /// Memory reserved for one session.
    pub capacity: Capacity,
    /// Connection limit and session timers.
    pub limits: ServerLimits,
    /// Metrics exporter; a binary built without its `exporter` feature
    /// refuses a config that has one.
    pub observability: Option<ObservabilityConfig>,
}

impl BroadcastConfig {
    /// Read and check the YAML file at `path`, reading the upstream password
    /// through `polaris_credentials::lookup`.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Read`] when the file cannot be read, and every error of
    /// [`from_yaml`](Self::from_yaml).
    pub fn load(path: &Path) -> Result<Self, ConfigError> {
        let raw = fs::read_to_string(path).map_err(|source| ConfigError::Read {
            path: path.to_path_buf(),
            source,
        })?;
        Self::from_yaml(&raw, polaris_credentials::lookup)
    }

    /// Parse and check a config, reading the upstream password through
    /// `lookup`.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Secret`] when `lookup` can't read the secret
    /// `upstream.login.password_env` names;
    /// [`ConfigError::Parse`] for a missing key, an unknown key or a value of
    /// the wrong type, an inline `upstream.login.password` included;
    /// [`ConfigError::Account`] for an account the server
    /// cannot check a login against; [`ConfigError::Invalid`] for an upstream
    /// list with no account, an upstream whose keys do not fit its kind, an
    /// upstream login that does not fit a Login Request, a timer of zero, a
    /// connection limit that is not above the number of accounts, or `zlib`
    /// for any `compression` key in a build without the `compressed`
    /// feature.
    pub fn from_yaml(
        raw: &str,
        lookup: impl Fn(&str) -> Result<Secret, CredentialError>,
    ) -> Result<Self, ConfigError> {
        let file: File = serde_norway::from_str(raw)?;

        let compression = client_stream(file.compression)
            .map_err(|reason| ConfigError::Invalid {
                key: "compression",
                reason,
            })?
            .unwrap_or_default();
        let defaults = ServerLimits::default();
        let limits = ServerLimits {
            max_connections: file.max_connections.unwrap_or(defaults.max_connections),
            session: SessionLimits {
                heartbeat_interval: timer("heartbeat_interval", file.heartbeat_interval)?
                    .unwrap_or(defaults.session.heartbeat_interval),
                client_timeout: timer("client_timeout", file.client_timeout)?
                    .unwrap_or(defaults.session.client_timeout),
                login_timeout: timer("login_timeout", file.login_timeout)?
                    .unwrap_or(defaults.session.login_timeout),
                compression,
                ..defaults.session
            },
        };
        if file.accounts.is_empty() {
            return Err(ConfigError::Invalid {
                key: "accounts",
                reason: "needs at least one account",
            });
        }
        // the limit is checked before a login, so at the limit a client could
        // not replace its own dead connection
        if limits.max_connections <= file.accounts.len() {
            return Err(ConfigError::Invalid {
                key: "max_connections",
                reason: "must be above the number of accounts",
            });
        }

        let accounts = file
            .accounts
            .into_iter()
            .map(Account::try_from)
            .collect::<Result<Vec<_>, _>>()?;
        let capacity = Capacity::default();
        let session_retry = timer("session_retry", file.session_retry)?;

        Ok(Self {
            upstream: upstream(file.upstream, session_retry, lookup)?,
            listen: file.listen,
            accounts: Accounts::new(&accounts)?,
            capacity: Capacity {
                messages: file.capacity.messages.unwrap_or(capacity.messages),
                bytes: file.capacity.bytes.unwrap_or(capacity.bytes),
            },
            limits,
            observability: file.observability,
        })
    }
}

// The stream a client `compression` key names, or why this build refuses it.
// `zlib` parses in every build, so the refusal can name the feature.
#[cfg_attr(
    feature = "compressed",
    expect(
        clippy::unnecessary_wraps,
        reason = "only a build without `compressed` refuses a value"
    )
)]
fn client_stream(stream: Option<Stream>) -> Result<Option<Compression>, &'static str> {
    match stream {
        None => Ok(None),
        Some(Stream::Plain) => Ok(Some(Compression::Plain)),
        #[cfg(feature = "compressed")]
        Some(Stream::Zlib) => Ok(Some(Compression::Zlib)),
        #[cfg(not(feature = "compressed"))]
        Some(Stream::Zlib) => Err(NEEDS_COMPRESSED),
    }
}

fn timer(key: &'static str, value: Option<Duration>) -> Result<Option<Duration>, ConfigError> {
    match value {
        Some(Duration::ZERO) => Err(ConfigError::Invalid {
            key,
            reason: "must be above zero",
        }),
        value => Ok(value),
    }
}

fn upstream(
    entry: UpstreamEntry,
    session_retry: Option<Duration>,
    lookup: impl Fn(&str) -> Result<Secret, CredentialError>,
) -> Result<Upstream, ConfigError> {
    let (endpoint, login, compression) = match entry {
        UpstreamEntry {
            kind: Kind::Replay,
            endpoint: None,
            login: None,
            path: Some(path),
            compression: None,
        } => return Ok(Upstream::Replay { path }),
        UpstreamEntry {
            kind: Kind::Live,
            endpoint: Some(endpoint),
            login: Some(login),
            path: None,
            compression,
        } => (endpoint, login, compression.unwrap_or_default()),
        UpstreamEntry {
            kind: Kind::Replay, ..
        } => {
            return Err(ConfigError::Invalid {
                key: "upstream",
                reason: "of kind replay takes `path` and no other key",
            });
        }
        UpstreamEntry {
            kind: Kind::Live, ..
        } => {
            return Err(ConfigError::Invalid {
                key: "upstream",
                reason: "of kind live takes `endpoint` and `login`, optionally `compression`, and no `path`",
            });
        }
    };
    // the client cuts a longer field to its width, which would log in as
    // someone else
    if login.username.len() > USERNAME_LEN {
        return Err(ConfigError::Invalid {
            key: "upstream.login.username",
            reason: "is longer than 6 bytes",
        });
    }

    // asked of the client crate, which reads the stream
    if !compression.is_available() {
        return Err(ConfigError::Invalid {
            key: "upstream.compression",
            reason: NEEDS_COMPRESSED,
        });
    }

    let password = lookup(&login.password_env).map_err(|source| ConfigError::Secret {
        key: "upstream.login.password_env",
        source,
    })?;
    if password.expose().len() > PASSWORD_LEN {
        return Err(ConfigError::Invalid {
            key: "upstream.login.password_env",
            reason: "names a password longer than 10 bytes",
        });
    }

    let defaults = UpstreamConfig::default();
    Ok(Upstream::Live {
        endpoint,
        config: UpstreamConfig {
            login: SoupBinClientConfig {
                username: login.username,
                password: password.expose().to_owned(),
                compression,
                ..defaults.login
            },
            session_retry: session_retry.unwrap_or(defaults.session_retry),
        },
    })
}

// The file as written. It derives no `Debug`, so no password in it can be
// printed.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct File {
    upstream: UpstreamEntry,
    listen: SocketAddr,
    accounts: Vec<AccountEntry>,
    #[serde(default)]
    capacity: CapacityEntry,
    max_connections: Option<usize>,
    #[serde(default, with = "humantime_serde::option")]
    heartbeat_interval: Option<Duration>,
    #[serde(default, with = "humantime_serde::option")]
    client_timeout: Option<Duration>,
    #[serde(default, with = "humantime_serde::option")]
    login_timeout: Option<Duration>,
    #[serde(default, with = "humantime_serde::option")]
    session_retry: Option<Duration>,
    compression: Option<Stream>,
    observability: Option<ObservabilityConfig>,
}

// One struct for both kinds, checked in `upstream`. A serde enum tagged by
// `kind` would read the block through a buffer that types every scalar, and
// its error for an unquoted numeric password would print the number.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UpstreamEntry {
    kind: Kind,
    endpoint: Option<SocketAddr>,
    login: Option<Credentials>,
    path: Option<PathBuf>,
    compression: Option<Stream>,
}

#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
enum Kind {
    Live,
    Replay,
}

// An inline `password` is an unknown field, and serde's message for it lists
// `password_env` without printing the value.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Credentials {
    username: String,
    password_env: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AccountEntry {
    username: String,
    password: String,
    compression: Option<Stream>,
}

impl TryFrom<AccountEntry> for Account {
    type Error = ConfigError;

    fn try_from(entry: AccountEntry) -> Result<Self, ConfigError> {
        Ok(Self {
            username: entry.username,
            password: entry.password,
            compression: client_stream(entry.compression).map_err(|reason| {
                ConfigError::Invalid {
                    key: "accounts.compression",
                    reason,
                }
            })?,
        })
    }
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct CapacityEntry {
    messages: Option<u64>,
    bytes: Option<u64>,
}
