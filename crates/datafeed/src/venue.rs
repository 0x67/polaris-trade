//! Venue registry: the per-venue metadata the datafeed needs, as data keyed by
//! the config name rather than a closed enum. Adding a built-in venue adds a
//! descriptor here and touches no other module; [`crate::plugin`] builds one
//! for a venue loaded at run time.

use std::fmt;

use md_pipeline::{
    ClosureModel, DynAdapter, OrderTable, RollModel, SessionModel, StreamId, VenueAdapter, VenueId,
};
pub use proto_common::Iteration;
use proto_nasdaq::adapter::{self as nasdaq, NasdaqAdapter};
use serde::{Serialize, Serializer};

use crate::{ConfigError, FeedError, config::DatafeedConfig};

/// Builds a venue's adapter for one session from the deployment config.
/// `&function` coerces to a reference to it, and a loaded plugin's closure
/// holds the plugin. Only a plugin's fails today, with [`FeedError::Plugin`].
pub type MakeAdapter =
    dyn Fn(&DatafeedConfig) -> Result<Box<dyn DynAdapter>, FeedError> + Send + Sync;

/// One venue the datafeed can run, found by its config `name`. Identity is the
/// name: no `PartialEq`, since comparing the `make` pointer is unpredictable.
pub struct VenueDescriptor {
    /// Config-facing name, the `venue:` value in a deployment config.
    pub name: &'static str,
    /// Lowercase venue tag for the storage tree and derived filenames.
    pub tag: &'static str,
    /// Feed version token for the storage tree. Proto-independent, so a
    /// dual-channel venue is one version (its output merges both channels).
    pub version: &'static str,
    /// MDC1 header feed id, owned by each venue crate. The tap stamps it and
    /// replay reconcile checks a capture's own feed against it; two feeds of
    /// one venue can share a venue_id, so this is what separates them.
    pub feed_id: u8,
    /// Trading-day model: the session anchor windows floor from and when the
    /// capture date dir rolls. Must match what the venue's adapter declares.
    pub session: SessionModel,
    /// Ingest streams the venue's adapter consumes, one per wire channel. A
    /// replay container that carries stream 0 only cannot feed more than one.
    /// Order is part of the contract: the first stream is the one whose trades
    /// feed the session's bars, VWAP, and trade memo (`session::SOURCE_STREAM`),
    /// and a two-stream live venue tags its primary leg with the first and its secondary
    /// leg with the second.
    pub streams: &'static [StreamId],
    /// Whether a live run dials the venue over SoupBinTCP, one session per
    /// stream. NASDAQ TotalView publishes over MoldUDP64, which has no live
    /// source here.
    pub soupbin_live: bool,
    /// Revisions of the venue's document inside this protocol major, oldest
    /// first and never empty. A live session speaks the last one.
    pub iterations: &'static [Iteration],
    /// Whether the stream carries that message type byte in that iteration,
    /// as `(stream, msg_type, iteration)`. `None` when every iteration has
    /// the same message types.
    pub is_live: Option<fn(StreamId, u8, u8) -> bool>,
    /// Where the venue's resting orders are stored, and so which book its
    /// sessions run: `BookEngine` when the adapter stores them, a book that
    /// stores them and fills in the adapter's records otherwise.
    pub order_table: OrderTable,
    /// Builds the venue's adapter, once per session and again when a live
    /// reconnect replays from sequence 1.
    pub make: &'static MakeAdapter,
}

impl fmt::Debug for VenueDescriptor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VenueDescriptor")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

/// A descriptor serializes as the name a config selects it by.
impl Serialize for VenueDescriptor {
    fn serialize<S: Serializer>(&self, ser: S) -> Result<S::Ok, S::Error> {
        ser.serialize_str(self.name)
    }
}

/// NASDAQ TotalView-ITCH 5.0, single channel.
pub const NASDAQ: VenueDescriptor = VenueDescriptor {
    name: "nasdaq",
    tag: "nasdaq",
    version: "v5",
    feed_id: proto_nasdaq::FEED_NASDAQ,
    // ET midnight moves between 04:00 and 05:00 UTC with DST, so the anchor
    // resolves per trade date through a zone database.
    session: SessionModel {
        roll: RollModel::DailyZoned {
            tz: "America/New_York",
            local_ns: 0,
        },
        closure: ClosureModel::None,
    },
    streams: &[StreamId(0)],
    soupbin_live: false,
    iterations: proto_nasdaq::itch_v5::ITERATIONS,
    is_live: None,
    // ITCH lifecycle messages carry the stock locate beside the order
    // reference, so the book finds the order under its instrument
    order_table: OrderTable::PerInstrument,
    make: &make_nasdaq,
};

fn make_nasdaq(config: &DatafeedConfig) -> Result<Box<dyn DynAdapter>, FeedError> {
    Ok(Box::new(NasdaqAdapter::new(nasdaq::Config {
        venue: VenueId(config.venue_id),
        session_midnight_ns: config.session_midnight_ns,
    })))
}

/// Every venue this binary ships, found by config name.
pub const VENUES: &[VenueDescriptor] = &[NASDAQ];

/// The venues a config can name: the built-in ones, any a host registers, and
/// the one a config's plugin declares. No two share a name.
#[derive(Clone, Debug)]
pub struct VenueRegistry(Vec<&'static VenueDescriptor>);

impl Default for VenueRegistry {
    /// The built-in venues, [`VENUES`].
    fn default() -> Self {
        VenueRegistry(VENUES.iter().collect())
    }
}

impl VenueRegistry {
    /// Adds `venue` under its name.
    ///
    /// # Errors
    ///
    /// [`ConfigError::DuplicateVenue`] when a registered venue has that name.
    /// [`ConfigError::VenueWithoutIterations`] when its iteration table is
    /// empty.
    pub fn register(&mut self, venue: &'static VenueDescriptor) -> Result<(), ConfigError> {
        if self.0.iter().any(|known| known.name == venue.name) {
            return Err(ConfigError::DuplicateVenue { name: venue.name });
        }
        if venue.iterations.is_empty() {
            return Err(ConfigError::VenueWithoutIterations { name: venue.name });
        }
        self.0.push(venue);
        Ok(())
    }

    pub(crate) fn find(&self, name: &str) -> Result<&'static VenueDescriptor, ConfigError> {
        self.0
            .iter()
            .copied()
            .find(|venue| venue.name == name)
            .ok_or_else(|| ConfigError::UnknownVenue {
                name: name.to_string(),
                known: self.0.iter().map(|venue| venue.name).collect(),
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    static NASDAQ_NEXT: VenueDescriptor = VenueDescriptor {
        name: "test-nasdaq-next",
        ..NASDAQ
    };

    fn config_json(venue: &str) -> String {
        format!(
            r#"{{"venue":"{venue}","venue_id":1,"session_midnight_ns":0,
                "source":{{"kind":"live","endpoint":"127.0.0.1:1"}}}}"#
        )
    }

    // A host that links its own venue selects it by name in a config, and
    // cannot hide a venue that is already registered behind the same name.
    #[test]
    fn a_registered_venue_resolves_and_its_name_stays_unique() {
        let mut venues = VenueRegistry::default();
        venues.register(&NASDAQ_NEXT).expect("a new name registers");
        for taken in [&NASDAQ_NEXT, &NASDAQ] {
            let err = venues.register(taken).expect_err("a taken name is refused");
            assert!(
                matches!(err, ConfigError::DuplicateVenue { name } if name == taken.name),
                "got: {err}"
            );
        }

        let config = DatafeedConfig::from_json(&config_json("test-nasdaq-next"), venues)
            .expect("the registered name resolves");
        assert_eq!(config.venue.name, NASDAQ_NEXT.name);
    }

    // A session resolves its revision from this table, and a live one takes
    // the last entry, so a venue with an empty table could not start.
    #[test]
    fn registry_rejects_empty_iteration_table() {
        static NO_ITERATIONS: VenueDescriptor = VenueDescriptor {
            name: "test-no-iterations",
            iterations: &[],
            ..NASDAQ
        };

        let mut venues = VenueRegistry::default();
        let err = venues
            .register(&NO_ITERATIONS)
            .expect_err("an empty table is refused");
        assert!(
            matches!(err, ConfigError::VenueWithoutIterations { name } if name == NO_ITERATIONS.name),
            "got: {err}"
        );
        assert!(venues.find(NO_ITERATIONS.name).is_err());
    }

    // The tap windows on the descriptor's session and dispatch reads its streams,
    // so both must match what the venue's adapter declares. An adapter's
    // `streams()` is a set while descriptor order carries its own contract, so
    // the streams compare as sorted lists.
    #[test]
    fn builtin_descriptors_agree_with_their_adapters() {
        for venue in VENUES {
            let config =
                DatafeedConfig::from_json(&config_json(venue.name), VenueRegistry::default())
                    .expect("config parses");
            let adapter = (venue.make)(&config).expect("a built-in adapter builds");
            assert_eq!(adapter.session(), venue.session, "{} session", venue.name);
        }
        let sorted = |streams: &[StreamId]| {
            let mut sorted = streams.to_vec();
            sorted.sort();
            sorted
        };
        assert_eq!(sorted(NASDAQ.streams), sorted(NasdaqAdapter::streams()));
    }

    // The session feeds bars, the VWAP, and the trade memo from `SOURCE_STREAM`
    // alone, and a live dual venue tags its primary leg with the first stream. A
    // venue leading with another id would publish trades that reach no bar, or
    // tag primary frames as secondary.
    #[test]
    fn every_venue_leads_with_the_aggregate_stream() {
        for venue in VENUES {
            assert_eq!(
                venue.streams.first(),
                Some(&crate::session::SOURCE_STREAM),
                "{}",
                venue.name
            );
        }
    }
}
