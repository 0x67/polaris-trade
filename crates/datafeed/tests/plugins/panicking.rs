//! Test plugin whose adapter panics on every frame, and which refuses a config
//! whose `venue_id` is 0.

use md_pipeline::{
    AdapterStats, ClosureModel, CoverageMatrix, MarketEvent, RollModel, SessionModel, StreamId,
    VenueAdapter,
};
use polaris_plugin::export::Venue;

const SESSION: SessionModel = SessionModel {
    roll: RollModel::Continuous,
    closure: ClosureModel::None,
};

struct PanickingAdapter(AdapterStats);

impl VenueAdapter for PanickingAdapter {
    type Config = ();

    fn new((): ()) -> Self {
        PanickingAdapter(AdapterStats::default())
    }

    fn streams() -> &'static [StreamId] {
        &[StreamId(0)]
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
        soupbin_live: false,
        session: SESSION,
    },
    config: config,
);

fn config(json: &str) -> Option<()> {
    let value: serde_json::Value = serde_json::from_str(json).ok()?;
    (value["venue_id"] != 0).then_some(())
}
