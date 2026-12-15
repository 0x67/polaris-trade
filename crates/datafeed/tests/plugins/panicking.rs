//! Test plugin whose adapter panics on every frame, and which refuses a config
//! whose `venue_id` is 0 or whose `iteration` is not the newest it declares.
//! Its streams, session, `soupbin_live` and iterations differ from NASDAQ's, so
//! a loader that does not copy them from the plugin is caught.

use md_pipeline::{
    AdapterStats, ClosureModel, CoverageMatrix, MarketEvent, OrderTable, RollModel, SessionModel,
    StreamId, VenueAdapter,
};
use polaris_plugin::{Iteration, export::Venue};

const SESSION: SessionModel = SessionModel {
    roll: RollModel::DailyZoned {
        tz: "Asia/Singapore",
        local_ns: -7 * 3_600_000_000_000,
    },
    closure: ClosureModel::Weekend {
        close_dow: 5,
        open_dow: 0,
    },
};

struct PanickingAdapter(AdapterStats);

impl VenueAdapter for PanickingAdapter {
    type Config = ();

    fn new((): ()) -> Self {
        PanickingAdapter(AdapterStats::default())
    }

    fn streams() -> &'static [StreamId] {
        &[StreamId(0), StreamId(1)]
    }

    fn coverage(_stream: StreamId) -> CoverageMatrix {
        CoverageMatrix::new()
    }

    fn record_types() -> &'static [u8] {
        &[]
    }

    fn session(&self) -> SessionModel {
        SESSION
    }

    fn feed(&mut self, _stream: StreamId, _payload: &[u8], _ts_recv: u64, _venue_seq: u64) {
        panic!("the panicking test plugin panics on every frame");
    }

    fn drain(&mut self) -> impl Iterator<Item = MarketEvent> + '_ {
        std::iter::empty()
    }

    fn stats(&self) -> &AdapterStats {
        &self.0
    }
}

polaris_plugin::export_adapter!(
    adapter: PanickingAdapter,
    venue: Venue {
        name: c"test-panicking-plugin",
        tag: c"panicking",
        version: c"v1",
        feed_id: 200,
        soupbin_live: true,
        session: SESSION,
        iterations: &[
            Iteration {
                id: 3,
                doc_version: "3.0",
                effective: 0,
            },
            Iteration {
                id: 4,
                doc_version: "3.1",
                effective: 0,
            },
        ],
        order_table: OrderTable::InAdapter,
    },
    config: config,
);

// No entry has a date and the captures the tests replay have no iteration
// tag, so the host resolves the newest.
fn config(json: &str) -> Option<()> {
    let value: serde_json::Value = serde_json::from_str(json).ok()?;
    (value["venue_id"] != 0 && value["iteration"] == 4).then_some(())
}
