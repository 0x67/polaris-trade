use md_pipeline::{VenueAdapter, VenueId};

use super::{Config, NasdaqAdapter};

// reserving only the peak brings back the mid-session rehashes, so the
// factor of two is the contract here, not the reserve call
#[test]
fn reserve_orders_leaves_room_for_twice_the_peak() {
    let mut adapter = NasdaqAdapter::new(Config {
        venue: VenueId(2),
        session_midnight_ns: 0,
    });
    adapter.reserve_orders(1_000);
    assert!(adapter.orders.capacity() >= 2_000);
}
