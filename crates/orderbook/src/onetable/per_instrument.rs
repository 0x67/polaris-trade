//! The one-table book for a venue whose lifecycle messages identify the
//! instrument.

use std::{collections::HashMap, hint::black_box};

use md_events::{Action, Mbo, Side, TradingState, partial::INHERIT};
use rustc_hash::FxBuildHasher;

use super::{
    States, fill_in, gate,
    ladders::{Ladders, Order, Pool},
    outcome, unknown,
};
use crate::{
    engine::{ApplyResult, BookOutcome},
    level::{LevelBook, SoaLevelBook},
    policy::VenuePolicy,
};

/// A book that keeps the venue's only order table, one order map per
/// instrument. It fills in the side, price, quantity and participant of every
/// order event from the resting order it finds through the record's
/// instrument.
pub struct InstrumentTableBook<P: VenuePolicy, L: LevelBook = SoaLevelBook> {
    pub(super) policy: P,
    pub(super) books: HashMap<u32, InstrumentOrders<L>, FxBuildHasher>,
    pub(super) pool: Pool,
    pub(super) states: States,
    // side and participant of the order the last lookup found, for the add
    // half of a replace
    last: (Side, [u8; 7]),
}

/// One instrument's ladders and the pool slot of each order resting there.
pub(super) struct InstrumentOrders<L> {
    pub(super) ladders: Ladders<L>,
    pub(super) orders: HashMap<u64, u32, FxBuildHasher>,
}

impl<P: VenuePolicy, L: LevelBook> InstrumentTableBook<P, L> {
    /// Empty book.
    pub fn new(policy: P) -> Self {
        InstrumentTableBook {
            policy,
            books: HashMap::with_hasher(FxBuildHasher),
            pool: Pool::default(),
            states: HashMap::with_hasher(FxBuildHasher),
            last: (Side::None, [0; 7]),
        }
    }

    /// Reserves the slot pool for `orders` more resting orders. Each
    /// instrument's order map grows on its own.
    pub fn reserve_orders(&mut self, orders: usize) {
        self.pool.slots.reserve(orders);
    }

    /// Sets an instrument's trading state. Absent instruments are
    /// `Continuous`.
    pub fn set_state(&mut self, instrument: u32, state: TradingState) {
        self.states.insert(instrument, state);
    }

    /// Warms the instrument entry, the order-map bucket, the pooled order and
    /// one end of its side's ladder for an imminent
    /// [`apply_mbo`](Self::apply_mbo) of `ev`.
    pub fn prefetch_mbo(&self, ev: &Mbo) {
        let Some(book) = self.books.get(&ev.hdr.instrument_id) else {
            return;
        };
        let side = match book.orders.get(&ev.order_id) {
            Some(&slot) => self.pool.get(slot).side,
            None => ev.side,
        };
        black_box(book.ladders.side(side).best(side));
    }

    /// Applies one order event and writes what the adapter left out into it.
    /// A `Gate::Drop` event is filled in too, and leaves the book unchanged.
    pub fn apply_mbo(&mut self, ev: &mut Mbo) -> BookOutcome {
        let (result, suspect) = match ev.action {
            Action::Reset => {
                if let Some(book) = self.books.remove(&ev.hdr.instrument_id) {
                    self.pool.free.extend(book.orders.values());
                }
                (ApplyResult::Applied, false)
            }
            Action::Add => self.add(ev),
            Action::Modify | Action::Cancel | Action::Fill | Action::FillWithPrice => {
                self.apply_lifecycle(ev)
            }
            Action::Trade => match gate(&self.policy, &self.states, ev) {
                Some(suspect) => (ApplyResult::Applied, suspect),
                None => (ApplyResult::Dropped, false),
            },
        };
        outcome(&self.policy, ev, result, suspect)
    }

    fn add(&mut self, ev: &mut Mbo) -> (ApplyResult, bool) {
        if ev._pad[0] == INHERIT {
            ev._pad[0] = 0;
            (ev.side, ev.participant) = self.last;
        }
        let Some(suspect) = gate(&self.policy, &self.states, ev) else {
            return (ApplyResult::Dropped, false);
        };

        let book = self
            .books
            .entry(ev.hdr.instrument_id)
            .or_insert_with(|| InstrumentOrders {
                ladders: Ladders::new(),
                orders: HashMap::with_hasher(FxBuildHasher),
            });
        // an id the instrument already stores: the old order leaves first
        if let Some(old) = book.orders.remove(&ev.order_id) {
            let resting = self.pool.get(old);
            book.ladders.take(&mut self.pool, old, resting);
            self.pool.free.push(old);
        }
        let slot = self
            .pool
            .allocate(Order::new(ev.price, ev.qty, 0, ev.side, ev.participant));
        book.orders.insert(ev.order_id, slot);
        book.ladders.rest(&mut self.pool, slot);
        (ApplyResult::Applied, suspect)
    }

    // An event naming a resting order: fill it in, then change the book.
    fn apply_lifecycle(&mut self, ev: &mut Mbo) -> (ApplyResult, bool) {
        let found = self.books.get_mut(&ev.hdr.instrument_id).and_then(|book| {
            book.orders
                .get(&ev.order_id)
                .copied()
                .map(|slot| (book, slot))
        });
        let Some((book, slot)) = found else {
            self.last = (Side::None, [0; 7]);
            return unknown(&self.policy, &self.states, ev);
        };

        let resting = self.pool.get(slot);
        self.last = (resting.side, resting.participant);
        fill_in(ev, &resting);
        let Some(suspect) = gate(&self.policy, &self.states, ev) else {
            return (ApplyResult::Dropped, false);
        };

        if ev.action == Action::Modify {
            book.ladders.take(&mut self.pool, slot, resting);
            self.pool.slots[slot as usize] =
                Order::new(ev.price, ev.qty, 0, resting.side, resting.participant);
            book.ladders.rest(&mut self.pool, slot);
        } else if ev.qty < resting.qty {
            book.ladders.reduce(&mut self.pool, slot, ev.qty);
        } else {
            book.orders.remove(&ev.order_id);
            book.ladders.take(&mut self.pool, slot, resting);
            self.pool.free.push(slot);
        }
        (ApplyResult::Applied, suspect)
    }

    /// Best (price, aggregate qty) for a side.
    pub fn best(&self, instrument: u32, side: Side) -> Option<(i64, u64)> {
        self.books
            .get(&instrument)
            .and_then(|book| book.ladders.side(side).best(side))
    }

    /// Number of resting orders across all instruments.
    pub fn order_count(&self) -> usize {
        self.books.values().map(|book| book.orders.len()).sum()
    }
}
