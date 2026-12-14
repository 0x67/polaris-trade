//! The price ladders, the order pool and the time-priority queues both
//! one-table books share. The queue linking repeats `engine::SideBook`'s with
//! 32-bit slots.

use std::num::NonZeroU32;

use md_events::Side;

use crate::level::LevelBook;

/// Queue link: pooled slot index plus one, `None` at a queue end.
pub(super) type SlotLink = Option<NonZeroU32>;

#[inline]
pub(super) fn link(slot: u32) -> SlotLink {
    NonZeroU32::new(
        slot.checked_add(1)
            .expect("order slot pool exceeds u32 range"),
    )
}

#[inline]
pub(super) fn slot_of(link: SlotLink) -> Option<u32> {
    link.map(|l| l.get() - 1)
}

// the level container stores queue ends as `usize` slots
#[inline]
fn link_from(slot: Option<usize>) -> SlotLink {
    slot.and_then(|s| link(u32::try_from(s).expect("order slot pool exceeds u32 range")))
}

#[inline]
fn as_usize(slot: Option<u32>) -> Option<usize> {
    slot.map(|s| s as usize)
}

/// One resting order: `BookEngine`'s order plus the side and participant a
/// venue adapter used to keep, 40 bytes.
#[derive(Clone, Copy)]
pub(super) struct Order {
    pub(super) price: i64,
    pub(super) qty: u64,
    /// Instrument << 32 | clear epoch in `VenueTableBook`; 0 in
    /// `InstrumentTableBook`, whose order maps already sit under the
    /// instrument.
    pub(super) tag: u64,
    pub(super) prev: SlotLink,
    pub(super) next: SlotLink,
    pub(super) side: Side,
    pub(super) participant: [u8; 7],
}

impl Order {
    pub(super) fn new(price: i64, qty: u64, tag: u64, side: Side, participant: [u8; 7]) -> Self {
        Order {
            price,
            qty,
            tag,
            prev: None,
            next: None,
            side,
            participant,
        }
    }
}

/// Dense order store. A freed slot keeps stale bytes and is reachable only
/// through `free`.
#[derive(Default)]
pub(super) struct Pool {
    pub(super) slots: Vec<Order>,
    pub(super) free: Vec<u32>,
}

impl Pool {
    pub(super) fn allocate(&mut self, order: Order) -> u32 {
        match self.free.pop() {
            Some(slot) => {
                self.slots[slot as usize] = order;
                slot
            }
            None => {
                self.slots.push(order);
                u32::try_from(self.slots.len() - 1).expect("order slot pool exceeds u32 range")
            }
        }
    }

    #[inline]
    pub(super) fn get(&self, slot: u32) -> Order {
        self.slots[slot as usize]
    }
}

/// One instrument's price levels per side, each level holding the ends of its
/// queue. `none` holds orders whose side the feed never named.
pub(super) struct Ladders<L> {
    bid: L,
    ask: L,
    none: L,
}

impl<L: LevelBook> Ladders<L> {
    pub(super) fn new() -> Self {
        Ladders {
            bid: L::for_side(Side::Bid),
            ask: L::for_side(Side::Ask),
            none: L::for_side(Side::None),
        }
    }

    pub(super) fn clear(&mut self) {
        self.bid.clear();
        self.ask.clear();
        self.none.clear();
    }

    pub(super) fn side(&self, side: Side) -> &L {
        match side {
            Side::Bid => &self.bid,
            Side::Ask => &self.ask,
            Side::None => &self.none,
        }
    }

    fn side_mut(&mut self, side: Side) -> &mut L {
        match side {
            Side::Bid => &mut self.bid,
            Side::Ask => &mut self.ask,
            Side::None => &mut self.none,
        }
    }

    /// Rests the order in `slot` at the tail of its level.
    pub(super) fn rest(&mut self, pool: &mut Pool, slot: u32) {
        let order = pool.get(slot);
        // the level must exist before the queue append reads its ends
        self.side_mut(order.side).add(order.price, order.qty);
        self.append(pool, slot, order);
    }

    /// Takes the order in `slot`, still linked as `order`, off its level.
    pub(super) fn take(&mut self, pool: &mut Pool, slot: u32, order: Order) {
        // unlink while the level exists; the reduce may drop it
        self.unlink(pool, slot, order);
        self.side_mut(order.side)
            .reduce(order.price, order.qty, true);
    }

    /// Takes `qty`, less than the resting quantity, off the order in `slot`;
    /// the order keeps its place.
    pub(super) fn reduce(&mut self, pool: &mut Pool, slot: u32, qty: u64) {
        let resting = &mut pool.slots[slot as usize];
        resting.qty -= qty;
        let (side, price) = (resting.side, resting.price);
        self.side_mut(side).reduce(price, qty, false);
    }

    fn append(&mut self, pool: &mut Pool, slot: u32, order: Order) {
        let levels = self.side_mut(order.side);
        let (head, tail) = levels
            .queue_ends(order.price)
            .expect("level present when appending to its queue");
        if let Some(tail_slot) = tail {
            pool.slots[tail_slot].next = link(slot);
        }
        let new_order = &mut pool.slots[slot as usize];
        new_order.prev = link_from(tail);
        new_order.next = None;
        levels.set_queue_ends(
            order.price,
            head.or(Some(slot as usize)),
            Some(slot as usize),
        );
    }

    fn unlink(&mut self, pool: &mut Pool, slot: u32, order: Order) {
        if let Some(prev) = slot_of(order.prev) {
            pool.slots[prev as usize].next = order.next;
        }
        if let Some(next) = slot_of(order.next) {
            pool.slots[next as usize].prev = order.prev;
        }
        let levels = self.side_mut(order.side);
        if let Some((head, tail)) = levels.queue_ends(order.price) {
            let me = Some(slot as usize);
            let new_head = if head == me {
                as_usize(slot_of(order.next))
            } else {
                head
            };
            let new_tail = if tail == me {
                as_usize(slot_of(order.prev))
            } else {
                tail
            };
            levels.set_queue_ends(order.price, new_head, new_tail);
        }
    }
}
