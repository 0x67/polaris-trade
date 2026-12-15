//! Loads venue adapter plugins: shared libraries that export
//! `polaris_adapter_entry`, each as one [`VenueDescriptor`]. A config names one
//! in its `plugin` key; a host that builds a session in code calls [`load`].
//!
//! [`polaris_plugin`] defines the ABI. A plugin of another ABI version is
//! refused: there is no negotiation.

use std::{
    error::Error as _,
    ffi::CString,
    io,
    path::{self, Path, PathBuf},
};

use libloading::Library;
use md_pipeline::{BundledTzdb, DynAdapter};
use polaris_plugin::{Plugin, PluginError, PluginVenue, PolarisAdapterEntry};

use crate::{FeedError, config::DatafeedConfig, session::SOURCE_STREAM, venue::VenueDescriptor};

/// The one symbol a plugin exports.
const ENTRY: &str = "polaris_adapter_entry";

/// The date a declared session must resolve on. Any valid date shows whether
/// its zone is known.
const SESSION_CHECK_DATE: u32 = 20260102;

/// Why a plugin did not load, or did not build its adapter. Every variant but
/// [`Path`](Self::Path) holds the absolute path.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum PluginLoadError {
    /// The path is empty, or it is relative and the current directory cannot
    /// be read.
    #[error("plugin path {:?}: {source}", path.display())]
    Path { path: PathBuf, source: io::Error },
    /// The file is missing, is not a shared library for this platform, or
    /// needs a library the system cannot find.
    #[error("load plugin {}: {}", path.display(), system_text(source))]
    Open {
        path: PathBuf,
        source: libloading::Error,
    },
    /// The library is no plugin: it does not export `symbol`, or exports it
    /// as NULL, which leaves no `source`.
    #[error("plugin {} exports no {symbol}", path.display())]
    MissingSymbol {
        path: PathBuf,
        symbol: &'static str,
        source: Option<libloading::Error>,
    },
    /// At load, a plugin of another ABI version ([`PluginError::AbiVersion`]
    /// holds both), a NULL vtable ([`PluginError::Invalid`] names the symbol
    /// that returned it), or one with a missing entry or bad data. When a
    /// session builds, an adapter the plugin did not create.
    #[error("plugin {}: {source}", path.display())]
    Refused { path: PathBuf, source: PluginError },
    /// The venue the plugin declares cannot run here.
    #[error("plugin {} declares {reason}", path.display())]
    Venue { path: PathBuf, reason: &'static str },
}

/// `libloading` keeps the system's own text in the source of its error.
fn system_text(err: &libloading::Error) -> String {
    err.source()
        .map_or_else(|| err.to_string(), ToString::to_string)
}

/// Loads the plugin at `path` and returns the venue it declares, for
/// [`FeedSession::builder`](crate::FeedSession::builder) or
/// [`VenueRegistry::register`](crate::venue::VenueRegistry::register). A
/// relative path resolves against the current directory.
///
/// The library stays loaded until the process exits, also when the plugin is
/// refused, and the descriptor is never freed. Load a plugin once and reuse
/// its descriptor.
///
/// # Safety
///
/// Loading runs the library's initializers, which must be sound to run here.
/// A `polaris_adapter_entry` it exports must be a [`PolarisAdapterEntry`]
/// whose vtable keeps the contract `polaris_abi.h` documents. That includes
/// its thread rules: the descriptor is `Sync`, so safe code can call `create`
/// from any thread, and its calls may overlap each other and calls on any
/// handle.
///
/// # Errors
///
/// See [`PluginLoadError`].
pub unsafe fn load(path: &Path) -> Result<&'static VenueDescriptor, PluginLoadError> {
    let path = path::absolute(path).map_err(|source| PluginLoadError::Path {
        path: path.to_path_buf(),
        source,
    })?;
    // SAFETY: the caller vouches for the library.
    let plugin = unsafe { open(&path) }?;

    check_venue(plugin.venue()).map_err(|reason| PluginLoadError::Venue {
        path: path.clone(),
        reason,
    })?;
    // The descriptor borrows the plugin's iteration table and lives as long as the process.
    let plugin: &'static Plugin = Box::leak(Box::new(plugin));
    let venue = plugin.venue();

    Ok(Box::leak(Box::new(VenueDescriptor {
        name: venue.name,
        tag: venue.tag,
        version: venue.version,
        feed_id: venue.feed_id,
        session: venue.session,
        streams: venue.streams,
        soupbin_live: venue.soupbin_live,
        iterations: &venue.iterations,
        is_live: None,
        order_table: venue.order_table,
        make: Box::leak(Box::new(move |config: &DatafeedConfig| {
            make_adapter(plugin, &path, config)
        })),
    })))
}

/// # Safety
///
/// As [`load`].
unsafe fn open(path: &Path) -> Result<Plugin, PluginLoadError> {
    let missing = |source| PluginLoadError::MissingSymbol {
        path: path.to_path_buf(),
        symbol: ENTRY,
        source,
    };

    // SAFETY: the caller vouches for the library's initializers.
    let library = unsafe { Library::new(path) }.map_err(|source| PluginLoadError::Open {
        path: path.to_path_buf(),
        source,
    })?;
    // The vtable, the venue's strings and every adapter's code are inside the library. This leaks
    // its only owner, so nothing can unload it while they are in use.
    let library: &'static Library = Box::leak(Box::new(library));

    // SAFETY: the caller vouches for the symbol's type; the `Option` takes a NULL one.
    let entry = unsafe { library.get::<Option<PolarisAdapterEntry>>(ENTRY) }
        .map_err(|source| missing(Some(source)))?;
    let entry = (*entry).ok_or_else(|| missing(None))?;

    // SAFETY: the caller vouches for the entry.
    let vtable = unsafe { entry() };
    // SAFETY: the caller vouches for the vtable, and the library is never unloaded.
    unsafe { Plugin::new(vtable) }.map_err(|source| PluginLoadError::Refused {
        path: path.to_path_buf(),
        source,
    })
}

/// Builds one plugin adapter. The ABI promises `create` these three keys.
fn make_adapter(
    plugin: &Plugin,
    path: &Path,
    config: &DatafeedConfig,
) -> Result<Box<dyn DynAdapter>, FeedError> {
    let json = serde_json::json!({
        "venue_id": config.venue_id,
        "session_midnight_ns": config.session_midnight_ns,
        "iteration": config.iteration,
    });
    let json = CString::new(json.to_string()).expect("JSON of three integers holds no NUL");

    match plugin.create(&json) {
        Ok(adapter) => Ok(Box::new(adapter)),
        Err(source) => Err(PluginLoadError::Refused {
            path: path.to_path_buf(),
            source,
        }
        .into()),
    }
}

/// What the rest of the crate takes for granted about a descriptor. Tests hold
/// the built-in ones to it; a plugin's is data from outside the build.
fn check_venue(venue: &PluginVenue) -> Result<(), &'static str> {
    // Both name a directory of the capture tree, and `_` separates the fields of its file names.
    let is_token = |text: &str| {
        !text.is_empty()
            && text
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    };

    if !is_token(venue.tag) {
        return Err("a tag that is not lowercase letters, digits and hyphens");
    }
    if !is_token(venue.version) {
        return Err("a version that is not lowercase letters, digits and hyphens");
    }
    if venue.feed_id == md_capture::FEED_UNSPECIFIED {
        return Err("feed id 0, which would let any venue replay its captures");
    }
    if venue.streams.first() != Some(&SOURCE_STREAM) {
        return Err("a first stream other than 0, the one whose trades feed the bars");
    }
    if venue
        .session
        .resolve_anchor(SESSION_CHECK_DATE, &BundledTzdb::new())
        .is_none()
    {
        return Err("a session that does not resolve, such as one in an unknown time zone");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use md_pipeline::{OrderTable, RollModel, SessionModel, StreamId};

    use super::*;
    use crate::venue::NASDAQ;

    const USABLE: PluginVenue = PluginVenue {
        name: "test-plugin",
        tag: "my-venue2",
        version: "v1",
        feed_id: 7,
        soupbin_live: false,
        streams: &[StreamId(0), StreamId(1)],
        session: NASDAQ.session,
        // the plugin host refuses a bad table before this check runs
        iterations: Vec::new(),
        order_table: OrderTable::InAdapter,
    };

    // A tag or version outside the rule would write captures outside their
    // root or under names replay cannot read back, feed id 0 turns the replay
    // feed check off, trades that lead on another stream reach no bar, and a
    // capture replays from anchor 0 when its session does not resolve.
    #[test]
    fn a_declared_venue_the_session_cannot_run_is_refused() {
        assert_eq!(check_venue(&USABLE), Ok(()));

        let tag = |tag| PluginVenue { tag, ..USABLE };
        let version = |version| PluginVenue { version, ..USABLE };
        let refused = [
            (tag(""), "a tag"),
            (tag("../captures"), "a tag"),
            (tag("my_venue"), "a tag"),
            (version("/v1"), "a version"),
            (
                PluginVenue {
                    feed_id: 0,
                    ..USABLE
                },
                "feed id 0",
            ),
            (
                PluginVenue {
                    streams: &[StreamId(1), StreamId(0)],
                    ..USABLE
                },
                "a first stream",
            ),
            (
                PluginVenue {
                    session: SessionModel {
                        roll: RollModel::DailyZoned {
                            tz: "America/New_Yrok",
                            local_ns: 0,
                        },
                        ..NASDAQ.session
                    },
                    ..USABLE
                },
                "a session",
            ),
        ];
        for (venue, what) in refused {
            let reason = check_venue(&venue).expect_err(what);
            assert!(reason.starts_with(what), "{venue:?}: {reason}");
        }
    }
}
