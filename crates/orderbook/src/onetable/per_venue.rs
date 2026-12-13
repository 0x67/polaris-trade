//! The one-table book for a venue whose order ids are unique across its
//! instruments and whose lifecycle messages do not identify the instrument.

use std::{collections::HashMap, hint::black_box};

use md_events::{Action, Mbo, Side, TradingState, partial::INHERIT};
use rustc_hash::FxBuildHasher;

use super::{
    fill_in, gate,
    ladders::{Ladders, Order, Pool},
    outcome, unknown,
};
use crate::{
    engine::{ApplyResult, BookOutcome},
    level::{LevelBook, SoaLevelBook},
    policy::VenuePolicy,
};

/// A book that keeps the venue's only order table, one map from order id to
/// pooled order. It fills in the instrument, side, price, quantity and
/// participant of every order event from the resting order.
///
/// A reset bumps the instrument's clear epoch instead of walking the table:
/// an order from an earlier epoch reads as unknown, and the book drops it the
/// next time an event names it.
pub struct VenueTableBook<P: VenuePolicy, L: LevelBook = SoaLevelBook> {
    pub(super) policy: P,
    pub(super) books: HashMap<u32, EpochLadders<L>, FxBuildHasher>,
    pub(super) orders: HashMap<u64, u32, FxBuildHasher>,
    pub(super) pool: Pool,
    pub(super) states: HashMap<u32, TradingState, FxBuildHasher>,
    // instrument, side and participant of the order the last lookup found,
    // for the add half of a replace
    last: (u32, Side, [u8; 7]),
}

/// One instrument's ladders and the number of resets it has had.
pub(super) struct EpochLadders<L> {
    pub(super) ladders: Ladders<L>,
    pub(super) epoch: u32,
}

#[inline]
fn tag_of(instrument: u32, epoch: u32) -> u64 {
    u64::from(instrument) << 32 | u64::from(epoch)
}

#[inline]
pub(super) fn instrument_of(tag: u64) -> u32 {
    (tag >> 32) as u32
}

#[inline]
fn epoch_of(tag: u64) -> u32 {
    tag as u32
}

impl<P: VenuePolicy, L: LevelBook> VenueTableBook<P, L> {
    /// Empty book.
    pub fn new(policy: P) -> Self {
        VenueTableBook {
            policy,
            books: HashMap::with_hasher(FxBuildHasher),
            orders: HashMap::with_hasher(FxBuildHasher),
            pool: Pool::default(),
            states: HashMap::with_hasher(FxBuildHasher),
            last: (0, Side::None, [0; 7]),
        }
    }

    /// Reserves the order map and the slot pool for `orders` more resting
    /// orders.
    pub fn reserve_orders(&mut self, orders: usize) {
        self.orders.reserve(orders);
        self.pool.slots.reserve(orders);
    }

    /// Sets an instrument's trading state. Absent instruments are
    /// `Continuous`.
    pub fn set_state(&mut self, instrument: u32, state: TradingState) {
        self.states.insert(instrument, state);
    }

    /// Warms the order-map bucket, the pooled order and one end of its side's
    /// ladder for an imminent [`apply_mbo`](Self::apply_mbo) of `ev`.
    pub fn prefetch_mbo(&self, ev: &Mbo) {
        let (instrument, side) = match self.orders.get(&ev.order_id) {
            Some(&slot) => {
                let order = self.pool.get(slot);
                (instrument_of(order.tag), order.side)
            }
            None => (ev.hdr.instrument_id, ev.side),
        };
        if let Some(book) = self.books.get(&instrument) {
            black_box(book.ladders.side(side).best(side));
        }
    }

    /// Applies one order event and writes what the adapter left out into it.
    /// A `Gate::Drop` event is filled in too, and leaves the book unchanged.
    pub fn apply_mbo(&mut self, ev: &mut Mbo) -> BookOutcome {
        let (result, suspect) = match ev.action {
            Action::Reset => {
                if let Some(book) = self.books.get_mut(&ev.hdr.instrument_id) {
                    book.ladders.clear();
                    book.epoch = book.epoch.wrapping_add(1);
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
            (ev.hdr.instrument_id, ev.side, ev.participant) = self.last;
        }
        let Some(suspect) = gate(&self.policy, &self.states, ev) else {
            return (ApplyResult::Dropped, false);
        };

        let instrument = ev.hdr.instrument_id;
        let slot = self
            .pool
            .allocate(Order::new(ev.price, ev.qty, 0, ev.side, ev.participant));
        // an id the book already stores: the old order leaves first
        if let Some(old) = self.orders.insert(ev.order_id, slot) {
            let resting = self.pool.get(old);
            if let Some(book) = self.books.get_mut(&instrument_of(resting.tag))
                && book.epoch == epoch_of(resting.tag)
            {
                book.ladders.take(&mut self.pool, old, resting);
            }
            self.pool.free.push(old);
        }
        let book = self
            .books
            .entry(instrument)
            .or_insert_with(|| EpochLadders {
                ladders: Ladders::new(),
                epoch: 0,
            });
        self.pool.slots[slot as usize].tag = tag_of(instrument, book.epoch);
        book.ladders.rest(&mut self.pool, slot);
        (ApplyResult::Applied, suspect)
    }

    // An event naming a resting order: fill it in, then change the book. An
    // order from before its instrument's last reset leaves the table here and
    // reads as unknown.
    fn apply_lifecycle(&mut self, ev: &mut Mbo) -> (ApplyResult, bool) {
        let Some(&slot) = self.orders.get(&ev.order_id) else {
            self.last = (0, Side::None, [0; 7]);
            return unknown(&self.policy, &self.states, ev);
        };
        let resting = self.pool.get(slot);
        let instrument = instrument_of(resting.tag);
        let book = match self.books.get_mut(&instrument) {
            Some(book) if book.epoch == epoch_of(resting.tag) => book,
            _ => {
                self.orders.remove(&ev.order_id);
                self.pool.free.push(slot);
                self.last = (0, Side::None, [0; 7]);
                return unknown(&self.policy, &self.states, ev);
            }
        };

        self.last = (instrument, resting.side, resting.participant);
        ev.hdr.instrument_id = instrument;
        fill_in(ev, &resting);
        // the gate reads the filled-in instrument's state
        let Some(suspect) = gate(&self.policy, &self.states, ev) else {
            return (ApplyResult::Dropped, false);
        };

        if ev.action == Action::Modify {
            book.ladders.take(&mut self.pool, slot, resting);
            self.pool.slots[slot as usize] = Order::new(
                ev.price,
                ev.qty,
                resting.tag,
                resting.side,
                resting.participant,
            );
            book.ladders.rest(&mut self.pool, slot);
        } else if ev.qty < resting.qty {
            book.ladders.reduce(&mut self.pool, slot, ev.qty);
        } else {
            self.orders.remove(&ev.order_id);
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

    /// Number of resting orders. Walks the table to leave out the orders of
    /// earlier epochs.
    pub fn order_count(&self) -> usize {
        self.orders
            .values()
            .filter(|&&slot| self.is_live(self.pool.get(slot).tag))
            .count()
    }

    // whether an order tagged `tag` rests in its instrument's current epoch
    pub(super) fn is_live(&self, tag: u64) -> bool {
        self.books
            .get(&instrument_of(tag))
            .is_some_and(|book| book.epoch == epoch_of(tag))
    }
}
