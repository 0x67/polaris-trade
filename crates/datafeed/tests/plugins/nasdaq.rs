//! Test plugin: the NASDAQ adapter under a venue name of its own, with the
//! rest of the built-in descriptor's data.

use md_pipeline::{ClosureModel, OrderTable, RollModel, SessionModel, VenueId};
use polaris_plugin::export::Venue;
use proto_nasdaq::adapter::{Config, NasdaqAdapter};

polaris_plugin::export_adapter!(
    adapter: NasdaqAdapter,
    venue: Venue {
        name: c"test-nasdaq-plugin",
        tag: c"nasdaq",
        version: c"v5",
        feed_id: proto_nasdaq::FEED_NASDAQ,
        soupbin_live: false,
        session: SessionModel {
            roll: RollModel::DailyZoned {
                tz: "America/New_York",
                local_ns: 0,
            },
            closure: ClosureModel::None,
        },
        iterations: proto_nasdaq::itch_v5::ITERATIONS,
        order_table: OrderTable::PerInstrument,
    },
    config: config,
);

fn config(json: &str) -> Option<Config> {
    let value: serde_json::Value = serde_json::from_str(json).ok()?;
    Some(Config {
        venue: VenueId(u16::try_from(value["venue_id"].as_u64()?).ok()?),
        session_midnight_ns: value["session_midnight_ns"].as_u64()?,
    })
}
