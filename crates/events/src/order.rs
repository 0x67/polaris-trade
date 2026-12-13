//! Order identity for the trading records, whose order fields store an
//! [`OrderId`] as a plain `u64`.

use core::num::NonZeroU64;

/// Internal order id: the strategy id in the top 16 bits and that strategy's
/// order sequence, from 1, in the low 48. Strategy id 0 numbers the orders that
/// no strategy made (operator and gateway orders) from one host counter. A
/// replace keeps the order's id.
#[repr(transparent)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct OrderId(NonZeroU64);

impl OrderId {
    /// Width of the sequence part.
    pub const SEQ_BITS: u32 = 48;
    /// Largest sequence an id holds.
    pub const MAX_SEQ: u64 = (1 << Self::SEQ_BITS) - 1;

    /// Packs `strategy_id` and `seq`. `None` when `seq` is 0 or above
    /// [`Self::MAX_SEQ`].
    #[must_use]
    pub const fn new(strategy_id: u16, seq: u64) -> Option<OrderId> {
        if seq > Self::MAX_SEQ {
            return None;
        }
        Self::from_raw(((strategy_id as u64) << Self::SEQ_BITS) | seq)
    }

    /// Reads an id from a record field. `None` for 0, which a field uses for
    /// "no order", and for any value whose sequence part is 0, which
    /// [`Self::new`] never produces.
    #[must_use]
    pub const fn from_raw(raw: u64) -> Option<OrderId> {
        if raw & Self::MAX_SEQ == 0 {
            return None;
        }
        match NonZeroU64::new(raw) {
            Some(raw) => Some(OrderId(raw)),
            None => None,
        }
    }

    /// The value a record field stores.
    pub const fn raw(self) -> u64 {
        self.0.get()
    }

    /// Strategy that made the order, 0 when no strategy did.
    pub const fn strategy_id(self) -> u16 {
        (self.0.get() >> Self::SEQ_BITS) as u16
    }

    /// The order's place in its strategy's sequence, from 1.
    pub const fn seq(self) -> u64 {
        self.0.get() & Self::MAX_SEQ
    }
}

#[cfg(test)]
mod tests;
