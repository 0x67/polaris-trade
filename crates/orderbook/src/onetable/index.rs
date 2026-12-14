//! The order table alone, for code that completes records without a book.

use std::collections::HashMap;

use md_events::{Action, Mbo, Side, partial::INHERIT};
use rustc_hash::FxBuildHasher;

use super::{clear_delete_all, fill_in, ladders::Order};

/// A venue's order table without levels or queues. It fills in partial
/// records as [`VenueTableBook`](super::VenueTableBook) does, for a venue
/// whose order ids are unique across its instruments, so code that drains an
/// adapter without a book still gets complete records.
pub struct OrderIndex {
    orders: HashMap<u64, IndexEntry, FxBuildHasher>,
    // clear epoch per instrument id; registry ids start at 1 and run upward,
    // so the vector is as long as the instrument count
    epochs: Vec<u32>,
    // instrument, side and participant of the order the last lookup found,
    // for the add half of a replace
    last: (u32, Side, [u8; 7]),
}

#[derive(Clone, Copy)]
struct IndexEntry {
    price: i64,
    qty: u64,
    instrument: u32,
    epoch: u32,
    side: Side,
    participant: [u8; 7],
}

impl OrderIndex {
    /// Empty index.
    pub fn new() -> Self {
        OrderIndex {
            orders: HashMap::with_hasher(FxBuildHasher),
            epochs: Vec::new(),
            last: (0, Side::None, [0; 7]),
        }
    }

    /// Reserves room for `orders` more resting orders, exactly that many.
    pub fn reserve_orders(&mut self, orders: usize) {
        self.orders.reserve(orders);
    }

    /// Number of resting orders, counting none from before its instrument's
    /// last reset.
    pub fn order_count(&self) -> usize {
        self.orders
            .values()
            .filter(|entry| entry.epoch == self.epoch(entry.instrument))
            .count()
    }

    fn epoch(&self, instrument: u32) -> u32 {
        self.epochs.get(instrument as usize).copied().unwrap_or(0)
    }

    /// Writes what the adapter left out into `ev` and tracks the order it
    /// names.
    pub fn apply_mbo(&mut self, ev: &mut Mbo) {
        match ev.action {
            Action::Reset => {
                let instrument = ev.hdr.instrument_id as usize;
                if instrument >= self.epochs.len() {
                    self.epochs.resize(instrument + 1, 0);
                }
                self.epochs[instrument] = self.epochs[instrument].wrapping_add(1);
            }
            Action::Add => self.add(ev),
            Action::Modify | Action::Cancel | Action::Fill | Action::FillWithPrice => {
                self.apply_lifecycle(ev);
            }
            Action::Trade => {}
        }
    }

    fn add(&mut self, ev: &mut Mbo) {
        if ev._pad[0] == INHERIT {
            ev._pad[0] = 0;
            (ev.hdr.instrument_id, ev.side, ev.participant) = self.last;
        }
        let entry = IndexEntry {
            price: ev.price,
            qty: ev.qty,
            instrument: ev.hdr.instrument_id,
            epoch: self.epoch(ev.hdr.instrument_id),
            side: ev.side,
            participant: ev.participant,
        };
        self.orders.insert(ev.order_id, entry);
    }

    fn apply_lifecycle(&mut self, ev: &mut Mbo) {
        let epochs = &self.epochs;
        let current = |instrument: u32| epochs.get(instrument as usize).copied().unwrap_or(0);
        // whether the order stays after the event, or `None` when the index
        // has no current order under the id
        let stays = match self.orders.get_mut(&ev.order_id) {
            Some(entry) if entry.epoch == current(entry.instrument) => {
                self.last = (entry.instrument, entry.side, entry.participant);
                ev.hdr.instrument_id = entry.instrument;
                let resting = Order::new(entry.price, entry.qty, 0, entry.side, entry.participant);
                fill_in(ev, &resting);
                if ev.action == Action::Modify {
                    (entry.price, entry.qty) = (ev.price, ev.qty);
                    Some(true)
                } else if ev.qty < entry.qty {
                    entry.qty -= ev.qty;
                    Some(true)
                } else {
                    Some(false)
                }
            }
            _ => None,
        };

        match stays {
            Some(true) => {}
            Some(false) => {
                self.orders.remove(&ev.order_id);
            }
            None => {
                // an order from before its instrument's last reset leaves here
                self.orders.remove(&ev.order_id);
                self.last = (0, Side::None, [0; 7]);
                clear_delete_all(ev);
            }
        }
    }
}

impl Default for OrderIndex {
    fn default() -> Self {
        OrderIndex::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // A doubled reserve made the index slower than the adapter table it
    // replaces, so it reserves what it is asked for.
    #[test]
    fn reserve_does_not_double() {
        let mut index = OrderIndex::new();
        index.reserve_orders(1_000);
        let capacity = index.orders.capacity();
        assert!((1_000..2_000).contains(&capacity), "capacity {capacity}");
    }
}
