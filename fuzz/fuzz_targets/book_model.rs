//! Fuzz `orderbook_engine::BookEngine::apply_mbo` against an independent
//! reference book. `arbitrary` draws a bounded op sequence (add / modify /
//! cancel / fill / trade / reset) built as `Mbo` events. After every op the
//! engine's resting orders, per-level aggregates, and best bid/ask must match
//! a plain `BTreeMap` model that tracks the same state without ever calling
//! the engine. A mismatch is an engine conservation bug.
//!
//! The same ops drive `VenueTableBook` and `InstrumentTableBook` with the
//! partial records a venue without the adapter's table sends: lifecycle events
//! name the order alone (and the instrument, for the second book), and a
//! cancel of the whole order carries `DELETE_ALL`. Their outcomes must equal
//! the engine's, the fields they fill in must equal the resting order's, and
//! their state must match the same model.
//!
//! Reads `AuditOrderState` / `AuditLevelState` via the engine's `testing`
//! feature. Policy gating is not under test here: the target supplies a local
//! accept-all `VenuePolicy`, matching the pattern of
//! `crates/orderbook/benches/book_ops.rs`.
#![no_main]

use std::collections::{BTreeMap, btree_map::Entry};

use arbitrary::{Arbitrary, Unstructured};
use libfuzzer_sys::fuzz_target;
use md_events::{
    Action, BreakRefKind, Mbo, RecordFlags, RecordHeader, Side, TradingState, partial::DELETE_ALL,
    rtype,
};
use orderbook_engine::{
    AuditLevelState, AuditOrderState, BoardId, BookEngine, BookOutcome, BreakScope, Gate,
    InstrumentTableBook, PurposeSet, VenuePolicy, VenueTableBook,
};

const INST: u32 = 1;
const PRICE_BASE: i64 = 1_000_000;
const MAX_OPS: usize = 256;

/// Accept-everything policy; gating is out of scope for the conservation model.
struct AcceptAll;

impl VenuePolicy for AcceptAll {
    fn book_gate(&self, _state: TradingState, _action: Action) -> Gate {
        Gate::Accept
    }
    fn purposes(&self, _board: BoardId) -> PurposeSet {
        PurposeSet::BOOK
    }
    fn tape_gate(&self, printable: bool, _action: Action) -> bool {
        printable
    }
    fn on_trade_break(&self, _kind: BreakRefKind) -> BreakScope {
        BreakScope::AggregatesOnly
    }
}

/// One drawn op. Bounded field widths keep order-id and price pools small so
/// modify / cancel / fill land on existing orders and levels collide.
#[derive(Arbitrary, Debug)]
enum Op {
    Add {
        ask: bool,
        id: u8,
        price: u8,
        qty: u16,
    },
    Modify {
        ask: bool,
        id: u8,
        price: u8,
        qty: u16,
    },
    Cancel {
        ask: bool,
        id: u8,
        qty: u16,
    },
    Fill {
        ask: bool,
        id: u8,
        qty: u16,
    },
    Trade {
        ask: bool,
        price: u8,
        qty: u16,
    },
    Reset,
}

fn side_of(ask: bool) -> Side {
    if ask { Side::Ask } else { Side::Bid }
}

fn price_of(p: u8) -> i64 {
    PRICE_BASE + i64::from(p)
}

// resting quantity stays >= 1: keeps a level's aggregate nonzero while any
// order rests, so an emptied level always drops rather than lingering at 0.
fn qty_of(q: u16) -> u64 {
    u64::from(q) + 1
}

fn mbo(action: Action, side: Side, id: u64, price: i64, qty: u64) -> Mbo {
    Mbo {
        hdr: RecordHeader {
            length: 0,
            rtype: rtype::MBO,
            venue: 1,
            instrument_id: INST,
            ts_event: 0,
            ts_recv: 0,
            ts_egress: 0,
            venue_seq: 0,
            egress_seq: 0,
            flags: RecordFlags::NONE,
            _pad: [0u8; 6],
        },
        order_id: id,
        price,
        qty,
        action,
        side,
        participant: [0; 7],
        _pad: [0u8; 7],
    }
}

// The table books key orders by id alone, so the side goes into the id.
fn table_id(ask: bool, id: u64) -> u64 {
    id << 1 | u64::from(ask)
}

/// The reads `Reference::check` compares, from any of the books.
trait Audited {
    fn orders(&self) -> usize;
    fn order(&self, ask: bool, id: u64) -> Option<AuditOrderState>;
    fn level(&self, ask: bool, price: i64) -> Option<AuditLevelState>;
    fn best_of(&self, side: Side) -> Option<(i64, u64)>;
}

impl Audited for BookEngine<AcceptAll> {
    fn orders(&self) -> usize {
        self.order_count()
    }
    fn order(&self, ask: bool, id: u64) -> Option<AuditOrderState> {
        self.order_state(INST, side_of(ask), id)
    }
    fn level(&self, ask: bool, price: i64) -> Option<AuditLevelState> {
        self.level_state(INST, side_of(ask), price)
    }
    fn best_of(&self, side: Side) -> Option<(i64, u64)> {
        self.best(INST, side)
    }
}

/// A one-table book and the instrument its venue's lifecycle records carry.
trait TableBook: Audited {
    const WIRE_INSTRUMENT: u32;
    fn apply(&mut self, ev: &mut Mbo) -> BookOutcome;
}

macro_rules! table_book {
    ($book:ident, $wire_instrument:expr) => {
        impl Audited for $book<AcceptAll> {
            fn orders(&self) -> usize {
                self.order_count()
            }
            fn order(&self, ask: bool, id: u64) -> Option<AuditOrderState> {
                self.order_state(INST, side_of(ask), table_id(ask, id))
            }
            fn level(&self, ask: bool, price: i64) -> Option<AuditLevelState> {
                self.level_state(INST, side_of(ask), price)
            }
            fn best_of(&self, side: Side) -> Option<(i64, u64)> {
                self.best(INST, side)
            }
        }

        impl TableBook for $book<AcceptAll> {
            const WIRE_INSTRUMENT: u32 = $wire_instrument;
            fn apply(&mut self, ev: &mut Mbo) -> BookOutcome {
                self.apply_mbo(ev)
            }
        }
    };
}

table_book!(VenueTableBook, 0);
table_book!(InstrumentTableBook, INST);

/// Independent book model. Key `(ask, order_id)` mirrors the engine's
/// `(instrument, side, order_id)` with instrument fixed and side as a bool.
/// Level aggregates derive from the order map, never from the engine.
#[derive(Default)]
struct Reference {
    orders: BTreeMap<(bool, u64), (i64, u64)>,
}

impl Reference {
    // Add always replaces any order at the same key (engine `remove_existing`).
    fn add(&mut self, ask: bool, id: u64, price: i64, qty: u64) {
        self.orders.insert((ask, id), (price, qty));
    }

    // Modify only a resting order; an absent key is UnknownOrder, no change.
    fn modify(&mut self, ask: bool, id: u64, price: i64, qty: u64) {
        if let Entry::Occupied(mut e) = self.orders.entry((ask, id)) {
            e.insert((price, qty));
        }
    }

    // Cancel and fill both decrement by min(req, resting); full removal at zero.
    fn reduce(&mut self, ask: bool, id: u64, req: u64) {
        if let Some((_price, qty)) = self.orders.get_mut(&(ask, id)) {
            let dq = req.min(*qty);
            let remaining = *qty - dq;
            if remaining == 0 {
                self.orders.remove(&(ask, id));
            } else {
                *qty = remaining;
            }
        }
    }

    fn reset(&mut self) {
        self.orders.clear();
    }

    // Per-level aggregate qty and resting-order count, summed from the orders.
    fn levels(&self) -> BTreeMap<(bool, i64), (u64, u32)> {
        let mut out = BTreeMap::new();
        for (&(ask, _id), &(price, qty)) in &self.orders {
            let e = out.entry((ask, price)).or_insert((0u64, 0u32));
            e.0 += qty;
            e.1 += 1;
        }
        out
    }

    // Best price per side: highest bid, lowest ask.
    fn best(&self, ask: bool) -> Option<(i64, u64)> {
        let levels = self.levels();
        let sided = levels
            .iter()
            .filter(|((a, _), _)| *a == ask)
            .map(|((_, p), (q, _))| (*p, *q));
        if ask {
            sided.min_by_key(|(p, _)| *p)
        } else {
            sided.max_by_key(|(p, _)| *p)
        }
    }

    fn check(&self, book: &impl Audited) {
        assert_eq!(book.orders(), self.orders.len(), "order count");
        for (&(ask, id), &(price, qty)) in &self.orders {
            assert_eq!(
                book.order(ask, id),
                Some(AuditOrderState { price, qty }),
                "order state ask={ask} id={id}"
            );
        }
        for ((ask, price), (qty, count)) in self.levels() {
            assert_eq!(
                book.level(ask, price),
                Some(AuditLevelState { qty, count }),
                "level state ask={ask} price={price}"
            );
        }
        assert_eq!(book.best_of(Side::Bid), self.best(false), "best bid");
        assert_eq!(book.best_of(Side::Ask), self.best(true), "best ask");
    }
}

// The engine and the two table books, driven with the same ops.
struct Books {
    engine: BookEngine<AcceptAll>,
    venue: VenueTableBook<AcceptAll>,
    instrument: InstrumentTableBook<AcceptAll>,
}

// A record every book takes whole, under the table books' order id.
fn apply_whole(books: &mut Books, ev: Mbo, ask: bool) {
    books.engine.apply_mbo(&ev);
    let mut table_ev = ev;
    table_ev.order_id = table_id(ask, ev.order_id);
    books.venue.apply(&mut table_ev.clone());
    books.instrument.apply(&mut table_ev);
}

// Applies the complete record to the engine and to each table book the
// partial one its venue sends: no side, price unless the event brings its
// own, and `wire_qty`. The outcomes must match, and a found order's side,
// price and quantity must be filled in.
fn apply_lifecycle(
    books: &mut Books,
    complete: &Mbo,
    ask: bool,
    wire_qty: u64,
    resting: Option<(Side, i64, u64)>,
) {
    let outcome = books.engine.apply_mbo(complete);
    fill_in(&mut books.venue, outcome, complete, ask, wire_qty, resting);
    fill_in(
        &mut books.instrument,
        outcome,
        complete,
        ask,
        wire_qty,
        resting,
    );
}

fn fill_in<B: TableBook>(
    table: &mut B,
    outcome: BookOutcome,
    complete: &Mbo,
    ask: bool,
    wire_qty: u64,
    resting: Option<(Side, i64, u64)>,
) {
    let wire_price = match complete.action {
        Action::Modify => complete.price,
        _ => 0,
    };
    let mut partial = mbo(
        complete.action,
        Side::None,
        table_id(ask, complete.order_id),
        wire_price,
        wire_qty,
    );
    partial.hdr.instrument_id = B::WIRE_INSTRUMENT;

    assert_eq!(table.apply(&mut partial), outcome, "outcome");
    match resting {
        Some((side, price, qty)) => {
            assert_eq!(partial.hdr.instrument_id, INST, "filled instrument");
            assert_eq!(partial.side, side, "filled side");
            if complete.action != Action::Modify {
                assert_eq!(partial.price, price, "filled price");
            }
            if complete.action == Action::Cancel && qty <= complete.qty {
                assert_eq!(partial.qty, qty, "filled delete quantity");
            }
        }
        None => assert_ne!(partial.qty, DELETE_ALL, "unknown order keeps the mark"),
    }
}

fn apply(op: &Op, books: &mut Books, reference: &mut Reference) {
    match *op {
        Op::Add {
            ask,
            id,
            price,
            qty,
        } => {
            let (s, i, p, q) = (side_of(ask), u64::from(id), price_of(price), qty_of(qty));
            apply_whole(books, mbo(Action::Add, s, i, p, q), ask);
            reference.add(ask, i, p, q);
        }
        Op::Modify {
            ask,
            id,
            price,
            qty,
        } => {
            let (s, i, p, q) = (side_of(ask), u64::from(id), price_of(price), qty_of(qty));
            let resting = reference.orders.get(&(ask, i)).map(|&(rp, rq)| (s, rp, rq));
            apply_lifecycle(books, &mbo(Action::Modify, s, i, p, q), ask, q, resting);
            reference.modify(ask, i, p, q);
        }
        Op::Cancel { ask, id, qty } => {
            let (s, i, q) = (side_of(ask), u64::from(id), qty_of(qty));
            let resting = reference.orders.get(&(ask, i)).map(|&(rp, rq)| (s, rp, rq));
            // the venue sends a cancel of the whole order without its quantity
            let wire_qty = match resting {
                Some((_, _, rq)) if rq <= q => DELETE_ALL,
                _ => q,
            };
            // engine reads the resting price from the order, ignores this one
            apply_lifecycle(
                books,
                &mbo(Action::Cancel, s, i, 0, q),
                ask,
                wire_qty,
                resting,
            );
            reference.reduce(ask, i, q);
        }
        Op::Fill { ask, id, qty } => {
            let (s, i, q) = (side_of(ask), u64::from(id), qty_of(qty));
            let resting = reference.orders.get(&(ask, i)).map(|&(rp, rq)| (s, rp, rq));
            apply_lifecycle(books, &mbo(Action::Fill, s, i, 0, q), ask, q, resting);
            reference.reduce(ask, i, q);
        }
        Op::Trade { ask, price, qty } => {
            // off-book print: engine applies but the book stays unchanged
            let (s, p, q) = (side_of(ask), price_of(price), qty_of(qty));
            apply_whole(books, mbo(Action::Trade, s, 0, p, q), ask);
        }
        Op::Reset => {
            apply_whole(books, mbo(Action::Reset, Side::Bid, 0, 0, 0), false);
            reference.reset();
        }
    }
}

fuzz_target!(|data: &[u8]| {
    let mut u = Unstructured::new(data);
    let mut books = Books {
        engine: BookEngine::new(AcceptAll),
        venue: VenueTableBook::new(AcceptAll),
        instrument: InstrumentTableBook::new(AcceptAll),
    };
    let mut reference = Reference::default();
    for _ in 0..MAX_OPS {
        if u.is_empty() {
            break;
        }
        let Ok(op) = Op::arbitrary(&mut u) else { break };
        apply(&op, &mut books, &mut reference);
        reference.check(&books.engine);
        reference.check(&books.venue);
        reference.check(&books.instrument);
    }
});
