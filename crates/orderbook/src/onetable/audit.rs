//! Read-only order and level state for tests and parity tooling, with
//! `BookEngine`'s signatures.

use md_events::Side;

use super::{
    InstrumentTableBook, VenueTableBook,
    ladders::{Ladders, Pool, slot_of},
    per_venue::instrument_of,
};
use crate::{
    engine::{AuditLevelState, AuditOrderState},
    level::LevelBook,
    policy::VenuePolicy,
};

impl<P: VenuePolicy, L: LevelBook> VenueTableBook<P, L> {
    // the slot of a live order resting on `instrument`'s `side`
    fn live_slot(&self, instrument: u32, side: Side, order_id: u64) -> Option<u32> {
        let slot = *self.orders.get(&order_id)?;
        let order = self.pool.get(slot);
        (instrument_of(order.tag) == instrument && order.side == side && self.is_live(order.tag))
            .then_some(slot)
    }

    /// One resting order.
    pub fn order_state(
        &self,
        instrument: u32,
        side: Side,
        order_id: u64,
    ) -> Option<AuditOrderState> {
        let order = self.pool.get(self.live_slot(instrument, side, order_id)?);
        Some(AuditOrderState {
            price: order.price,
            qty: order.qty,
        })
    }

    /// One price level's aggregate and its queue's length.
    pub fn level_state(&self, instrument: u32, side: Side, price: i64) -> Option<AuditLevelState> {
        level_state(
            &self.books.get(&instrument)?.ladders,
            &self.pool,
            side,
            price,
        )
    }

    /// Zero-based queue position of an order at its price level.
    pub fn queue_position(&self, instrument: u32, side: Side, order_id: u64) -> Option<usize> {
        let slot = self.live_slot(instrument, side, order_id)?;
        queue_position(&self.books.get(&instrument)?.ladders, &self.pool, slot)
    }

    /// Number of resting orders for one instrument.
    pub fn instrument_order_count(&self, instrument: u32) -> usize {
        self.orders
            .values()
            .filter(|&&slot| {
                let tag = self.pool.get(slot).tag;
                instrument_of(tag) == instrument && self.is_live(tag)
            })
            .count()
    }
}

impl<P: VenuePolicy, L: LevelBook> InstrumentTableBook<P, L> {
    // the slot of an order resting on `instrument`'s `side`
    fn resting_slot(&self, instrument: u32, side: Side, order_id: u64) -> Option<u32> {
        let slot = *self.books.get(&instrument)?.orders.get(&order_id)?;
        (self.pool.get(slot).side == side).then_some(slot)
    }

    /// One resting order.
    pub fn order_state(
        &self,
        instrument: u32,
        side: Side,
        order_id: u64,
    ) -> Option<AuditOrderState> {
        let order = self
            .pool
            .get(self.resting_slot(instrument, side, order_id)?);
        Some(AuditOrderState {
            price: order.price,
            qty: order.qty,
        })
    }

    /// One price level's aggregate and its queue's length.
    pub fn level_state(&self, instrument: u32, side: Side, price: i64) -> Option<AuditLevelState> {
        level_state(
            &self.books.get(&instrument)?.ladders,
            &self.pool,
            side,
            price,
        )
    }

    /// Zero-based queue position of an order at its price level.
    pub fn queue_position(&self, instrument: u32, side: Side, order_id: u64) -> Option<usize> {
        let slot = self.resting_slot(instrument, side, order_id)?;
        queue_position(&self.books.get(&instrument)?.ladders, &self.pool, slot)
    }

    /// Number of resting orders for one instrument.
    pub fn instrument_order_count(&self, instrument: u32) -> usize {
        self.books
            .get(&instrument)
            .map_or(0, |book| book.orders.len())
    }
}

fn level_state<L: LevelBook>(
    ladders: &Ladders<L>,
    pool: &Pool,
    side: Side,
    price: i64,
) -> Option<AuditLevelState> {
    let levels = ladders.side(side);
    let qty = levels.quantity_at(price)?;
    let mut current = levels.queue_ends(price)?.0.map(|s| s as u32);
    let mut count = 0u32;
    while let Some(slot) = current {
        count += 1;
        current = slot_of(pool.get(slot).next);
    }
    Some(AuditLevelState { qty, count })
}

fn queue_position<L: LevelBook>(ladders: &Ladders<L>, pool: &Pool, target: u32) -> Option<usize> {
    let order = pool.get(target);
    let (head, _) = ladders.side(order.side).queue_ends(order.price)?;
    let mut current = head.map(|s| s as u32);
    let mut position = 0;
    while let Some(slot) = current {
        if slot == target {
            return Some(position);
        }
        current = slot_of(pool.get(slot).next);
        position += 1;
    }
    None
}
