//! Books that keep a venue's only order table.
//!
//! On a venue whose lifecycle messages leave out an order's side and price,
//! the adapter emits what the wire contains and one of these books writes the
//! rest into each record from the resting order (see `md_events::partial` for
//! the marks an adapter leaves). They give `BookEngine`'s results from that
//! partial input, so the adapter needs no table of its own.

#[cfg(any(test, feature = "testing"))]
mod audit;
mod depth;
mod index;
mod ladders;
mod per_instrument;
mod per_venue;
#[cfg(test)]
mod tests;

use std::collections::HashMap;

pub use index::OrderIndex;
use md_events::{Action, Mbo, RecordFlags, TradingState, partial::DELETE_ALL};
pub use per_instrument::InstrumentTableBook;
pub use per_venue::VenueTableBook;
use rustc_hash::FxBuildHasher;

use self::ladders::Order;
use crate::{
    engine::{ApplyResult, BookOutcome},
    policy::{Gate, VenuePolicy},
};

type States = HashMap<u32, TradingState, FxBuildHasher>;

// Writes the resting order's side and participant into an event that names
// it, and for a cancel or fill its price and the quantity a delete leaves out.
// A modify brings its own price and quantity, and `FillWithPrice` its own
// price.
fn fill_in(ev: &mut Mbo, resting: &Order) {
    ev.side = resting.side;
    if ev.participant == [0; 7] {
        ev.participant = resting.participant;
    }
    if ev.action == Action::Modify {
        return;
    }
    if ev.action != Action::FillWithPrice {
        ev.price = resting.price;
    }
    if ev.qty == DELETE_ALL {
        ev.qty = resting.qty;
    }
}

// The policy's gate for `ev`'s instrument: `None` when it drops the event,
// otherwise whether the event applies as suspect.
fn gate<P: VenuePolicy>(policy: &P, states: &States, ev: &Mbo) -> Option<bool> {
    let state = states
        .get(&ev.hdr.instrument_id)
        .copied()
        .unwrap_or(TradingState::Continuous);
    match policy.book_gate(state, ev.action) {
        Gate::Drop => None,
        Gate::Flag => Some(true),
        Gate::Accept => Some(false),
    }
}

// A delete of an order the table does not store removed nothing.
fn clear_delete_all(ev: &mut Mbo) {
    if ev.qty == DELETE_ALL {
        ev.qty = 0;
    }
}

// An event naming an order the book does not store.
fn unknown<P: VenuePolicy>(policy: &P, states: &States, ev: &mut Mbo) -> (ApplyResult, bool) {
    clear_delete_all(ev);
    match gate(policy, states, ev) {
        Some(suspect) => (ApplyResult::UnknownOrder, suspect),
        None => (ApplyResult::Dropped, false),
    }
}

fn outcome<P: VenuePolicy>(
    policy: &P,
    ev: &Mbo,
    result: ApplyResult,
    suspect: bool,
) -> BookOutcome {
    let printable = !ev.hdr.flags.contains(RecordFlags::NON_PRINTABLE);
    let tape = matches!(
        ev.action,
        Action::Fill | Action::FillWithPrice | Action::Trade
    ) && policy.tape_gate(printable, ev.action)
        && result == ApplyResult::Applied;
    BookOutcome {
        result,
        tape,
        snapshot: false,
        suspect,
    }
}
