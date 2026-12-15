//! The NASDAQ adapter's records filled in through `OrderIndex` and `complete`,
//! the steps a session takes with its book, for tests that read the fields the
//! adapter leaves to the book.

use md_events::partial::{NEEDS_COMPLETE, NEEDS_COMPLETE_BYTE};
use md_pipeline::{MarketEvent, VenueAdapter};
use orderbook_engine::OrderIndex;
use proto_nasdaq::adapter::NasdaqAdapter;

/// Drains the records of the frame fed last, fills each `Mbo` in from
/// `index`, and lets the adapter complete the records after a marked one.
pub fn drain_completed(adapter: &mut NasdaqAdapter, index: &mut OrderIndex) -> Vec<MarketEvent> {
    let mut events: Vec<MarketEvent> = adapter.drain().collect();
    for i in 0..events.len() {
        let MarketEvent::Mbo(mbo) = &mut events[i] else {
            continue;
        };
        let marked = mbo._pad[NEEDS_COMPLETE_BYTE] == NEEDS_COMPLETE;
        mbo._pad[NEEDS_COMPLETE_BYTE] = 0;
        index.apply_mbo(mbo);
        if marked {
            adapter.complete(&mut events, i);
        }
    }
    events
}
