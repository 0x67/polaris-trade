//! Marks a venue adapter puts on a partial [`Mbo`] for the book that fills it in.
//!
//! On a venue whose lifecycle messages leave out an order's side and price, the
//! book can keep the only order table: the adapter emits what the wire contains,
//! and the book fills in the rest from the resting order. These values live in a
//! record only between the adapter and the book. A session clears them before it
//! publishes, so no stored or sent record contains one.

use crate::Mbo;

/// `qty` of an order event that removes the whole resting order. The book writes
/// the resting quantity in its place, or 0 for an order it does not store.
pub const DELETE_ALL: u64 = u64::MAX;

/// Index of the `Mbo::_pad` byte for [`INHERIT`].
pub const INHERIT_BYTE: usize = 0;

/// Mark on an `Add` that replaces the order the previous event referenced. The
/// book gives it that order's side and participant, and its instrument when the
/// venue's lifecycle messages do not identify one. The book clears the mark.
pub const INHERIT: u8 = 1;

/// Index of the `Mbo::_pad` byte for [`NEEDS_COMPLETE`].
pub const NEEDS_COMPLETE_BYTE: usize = 1;

/// Mark on an order event whose following records the adapter finishes once the
/// book has filled this one in (see `md_pipeline::VenueAdapter::complete`). The
/// caller clears the mark before the book applies the record.
pub const NEEDS_COMPLETE: u8 = 1;

const fn pad_len<const N: usize>(_: fn(&Mbo) -> &[u8; N]) -> usize {
    N
}

const _: () = {
    let len = pad_len(|mbo| &mbo._pad);
    assert!(INHERIT_BYTE < len);
    assert!(NEEDS_COMPLETE_BYTE < len);
    assert!(INHERIT_BYTE != NEEDS_COMPLETE_BYTE);
};

/// Whether `mbo` contains no mark: every pad byte is zero and `qty` is not
/// [`DELETE_ALL`]. Every published `Mbo` is clean.
#[must_use]
#[inline]
pub fn is_clean(mbo: &Mbo) -> bool {
    mbo._pad.iter().all(|&byte| byte == 0) && mbo.qty != DELETE_ALL
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Action, RecordFlags, RecordHeader, Side, rtype};

    fn add() -> Mbo {
        Mbo {
            hdr: RecordHeader {
                length: (size_of::<Mbo>() / 4) as u8,
                rtype: rtype::MBO,
                venue: 1,
                instrument_id: 7,
                ts_event: 1,
                ts_recv: 2,
                ts_egress: 0,
                venue_seq: 3,
                egress_seq: 0,
                flags: RecordFlags::NONE,
                _pad: [0; 6],
            },
            order_id: 42,
            price: 100,
            qty: 5,
            action: Action::Add,
            side: Side::Bid,
            participant: [0; 7],
            _pad: [0; 7],
        }
    }

    #[test]
    fn each_mark_makes_a_record_unclean() {
        let clean = add();
        assert!(is_clean(&clean));

        let mut inherit = clean;
        inherit._pad[INHERIT_BYTE] = INHERIT;
        assert!(!is_clean(&inherit));

        let mut needs_complete = clean;
        needs_complete._pad[NEEDS_COMPLETE_BYTE] = NEEDS_COMPLETE;
        assert!(!is_clean(&needs_complete));

        let mut delete_all = clean;
        delete_all.qty = DELETE_ALL;
        assert!(!is_clean(&delete_all));
    }
}
