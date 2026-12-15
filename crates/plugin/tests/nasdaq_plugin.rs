//! The NASDAQ adapter exported through `export_adapter!` and driven through
//! the host's `PluginAdapter`, in process, against the same adapter as a
//! native `DynAdapter`, over the committed NASDAQ fixtures.

mod support;

use md_events::{
    Side,
    partial::{NEEDS_COMPLETE, NEEDS_COMPLETE_BYTE},
};
use md_pipeline::{DynAdapter, MarketEvent, StreamId};
use orderbook_engine::OrderIndex;

// 2026-05-21 00:00 New York, in UTC nanoseconds
const NEW_YORK_MIDNIGHT: u64 = 1_779_336_000_000_000_000;

// @lat: [[plugin#Tests#NASDAQ parity]]
#[test]
fn nasdaq_through_the_plugin_matches_the_native_adapter() {
    let (json, native) = support::configs();
    let mut plugin = support::plugin().create(&json).expect("the adapter builds");
    let mut native: Box<dyn DynAdapter> = Box::new(native);
    assert_eq!(plugin.session(), native.session());
    assert_eq!(plugin.record_types(), native.record_types());

    let prefix = support::prefix_frames();
    let book = support::book_frames();
    let frames: Vec<&[u8]> = prefix.iter().chain(&book).map(Vec::as_slice).collect();
    let mut events: (Vec<MarketEvent>, Vec<MarketEvent>) = (Vec::new(), Vec::new());
    let mut indexes = (OrderIndex::new(), OrderIndex::new());
    for (seq, payload) in (1..).zip(&frames) {
        if seq == prefix.len() as u64 {
            plugin.set_session_anchor(NEW_YORK_MIDNIGHT);
            native.set_session_anchor(NEW_YORK_MIDNIGHT);
        }
        plugin.feed(StreamId(0), payload, seq * 10, seq);
        native.feed(StreamId(0), payload, seq * 10, seq);
        drain_completed(&mut plugin, &mut indexes.0, &mut events.0);
        drain_completed(&mut *native, &mut indexes.1, &mut events.1);
    }

    assert_eq!(plugin.fault(), None);
    assert_eq!(events.0.len(), events.1.len(), "event count");
    let first_diff = events.0.iter().zip(&events.1).position(|(a, b)| a != b);
    assert_eq!(first_diff, None, "first event that differs");
    assert_eq!(plugin.stats(), native.stats());
    assert_eq!(
        plugin.stats().decoded,
        frames.len() as u64,
        "every frame decoded"
    );
    let mbo = events
        .0
        .iter()
        .filter(|e| matches!(e, MarketEvent::Mbo(_)))
        .count();
    assert!(mbo > 0, "the book frames emit order events");
    let completed = events
        .0
        .iter()
        .filter(|e| matches!(e, MarketEvent::Trade(t) if t.aggressor != Side::None))
        .count();
    assert!(
        completed > 0,
        "complete set the aggressor through the plugin"
    );
}

/// Appends the records of the frame fed last to `out`, fills each `Mbo` in
/// from `index`, and lets the adapter complete the records after a marked
/// one, as a session does with its book.
fn drain_completed(
    adapter: &mut dyn DynAdapter,
    index: &mut OrderIndex,
    out: &mut Vec<MarketEvent>,
) {
    let start = out.len();
    adapter.drain_into(out);
    let frame = &mut out[start..];
    for i in 0..frame.len() {
        let MarketEvent::Mbo(mbo) = &mut frame[i] else {
            continue;
        };
        let marked = mbo._pad[NEEDS_COMPLETE_BYTE] == NEEDS_COMPLETE;
        mbo._pad[NEEDS_COMPLETE_BYTE] = 0;
        index.apply_mbo(mbo);
        if marked {
            adapter.complete(frame, i);
        }
    }
}
