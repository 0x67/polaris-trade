use std::collections::BTreeMap;

use md_events::{
    Action, BreakRefKind, Mbo, RecordFlags, RecordHeader, Side, TradingState,
    partial::{DELETE_ALL, INHERIT, INHERIT_BYTE},
    rtype,
};

use super::*;
use crate::{
    AuditLevelState, AuditOrderState, BookDepth, BookEngine,
    policy::{BoardId, BreakScope, PurposeSet},
};

// Halt drops order events and Pause flags them, so the gate's three answers
// all occur in the streams.
fn gate_for(state: TradingState) -> Gate {
    match state {
        TradingState::Halt => Gate::Drop,
        TradingState::Pause => Gate::Flag,
        _ => Gate::Accept,
    }
}

struct StatePolicy;

impl VenuePolicy for StatePolicy {
    fn book_gate(&self, state: TradingState, _action: Action) -> Gate {
        gate_for(state)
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

/// What the tests read from a one-table book, so each test runs on every
/// book through one generic function.
trait TableBook: BookDepth {
    /// Whether the venue's lifecycle messages identify the instrument.
    const KEEPS_INSTRUMENT: bool;
    fn with_state_policy() -> Self;
    fn apply(&mut self, ev: &mut Mbo) -> BookOutcome;
    fn state(&mut self, instrument: u32, state: TradingState);
    fn best_of(&self, instrument: u32, side: Side) -> Option<(i64, u64)>;
    fn orders(&self) -> usize;
    fn order(&self, instrument: u32, side: Side, order_id: u64) -> Option<AuditOrderState>;
    fn level(&self, instrument: u32, side: Side, price: i64) -> Option<AuditLevelState>;
    fn position(&self, instrument: u32, side: Side, order_id: u64) -> Option<usize>;
    fn instrument_orders(&self, instrument: u32) -> usize;
}

macro_rules! table_book {
    ($book:ident, $keeps:expr) => {
        impl TableBook for $book<StatePolicy> {
            const KEEPS_INSTRUMENT: bool = $keeps;
            fn with_state_policy() -> Self {
                $book::new(StatePolicy)
            }
            fn apply(&mut self, ev: &mut Mbo) -> BookOutcome {
                self.apply_mbo(ev)
            }
            fn state(&mut self, instrument: u32, state: TradingState) {
                self.set_state(instrument, state);
            }
            fn best_of(&self, instrument: u32, side: Side) -> Option<(i64, u64)> {
                self.best(instrument, side)
            }
            fn orders(&self) -> usize {
                self.order_count()
            }
            fn order(&self, instrument: u32, side: Side, order_id: u64) -> Option<AuditOrderState> {
                self.order_state(instrument, side, order_id)
            }
            fn level(&self, instrument: u32, side: Side, price: i64) -> Option<AuditLevelState> {
                self.level_state(instrument, side, price)
            }
            fn position(&self, instrument: u32, side: Side, order_id: u64) -> Option<usize> {
                self.queue_position(instrument, side, order_id)
            }
            fn instrument_orders(&self, instrument: u32) -> usize {
                self.instrument_order_count(instrument)
            }
        }
    };
}

table_book!(VenueTableBook, false);
table_book!(InstrumentTableBook, true);

type VenueBook = VenueTableBook<StatePolicy>;
type InstrumentBook = InstrumentTableBook<StatePolicy>;

const P1: [u8; 7] = *b"PART001";
const P2: [u8; 7] = *b"PART002";

fn mbo(action: Action, instrument: u32, order_id: u64, side: Side, price: i64, qty: u64) -> Mbo {
    Mbo {
        hdr: RecordHeader {
            length: (size_of::<Mbo>() / 4) as u8,
            rtype: rtype::MBO,
            venue: 1,
            instrument_id: instrument,
            ts_event: 0,
            ts_recv: 0,
            ts_egress: 0,
            venue_seq: 0,
            egress_seq: 0,
            flags: RecordFlags::NONE,
            _pad: [0; 6],
        },
        order_id,
        price,
        qty,
        action,
        side,
        participant: [0; 7],
        _pad: [0; 7],
    }
}

fn add(instrument: u32, order_id: u64, side: Side, price: i64, qty: u64) -> Mbo {
    mbo(Action::Add, instrument, order_id, side, price, qty)
}

// A lifecycle event as the venue sends it: no side or price, and the
// instrument only where the venue's lifecycle messages identify it.
fn lifecycle<B: TableBook>(action: Action, instrument: u32, order_id: u64, qty: u64) -> Mbo {
    let instrument = if B::KEEPS_INSTRUMENT { instrument } else { 0 };
    mbo(action, instrument, order_id, Side::None, 0, qty)
}

// The add half of a replace: the book takes side, participant and, where the
// venue leaves it out, instrument from the order the cancel half named.
fn inherit_add<B: TableBook>(instrument: u32, order_id: u64, price: i64, qty: u64) -> Mbo {
    let mut ev = lifecycle::<B>(Action::Add, instrument, order_id, qty);
    ev.price = price;
    ev._pad[INHERIT_BYTE] = INHERIT;
    ev
}

fn apply<B: TableBook>(book: &mut B, mut ev: Mbo) -> (BookOutcome, Mbo) {
    let outcome = book.apply(&mut ev);
    (outcome, ev)
}

fn delete_all_takes_resting_qty_on<B: TableBook>() {
    let mut book = B::with_state_policy();
    apply(&mut book, add(1, 10, Side::Bid, 100, 7));

    let (outcome, filled) = apply(&mut book, lifecycle::<B>(Action::Cancel, 1, 10, DELETE_ALL));

    assert_eq!(outcome.result, ApplyResult::Applied);
    assert_eq!(
        (
            filled.hdr.instrument_id,
            filled.side,
            filled.price,
            filled.qty
        ),
        (1, Side::Bid, 100, 7)
    );
    assert_eq!(book.orders(), 0);
    assert_eq!(book.best_of(1, Side::Bid), None);
}

#[test]
fn delete_all_takes_resting_qty() {
    delete_all_takes_resting_qty_on::<VenueBook>();
    delete_all_takes_resting_qty_on::<InstrumentBook>();
}

fn record_participant_is_kept_on<B: TableBook>() {
    let mut book = B::with_state_policy();
    let mut resting = add(1, 10, Side::Ask, 100, 5);
    resting.participant = P1;
    apply(&mut book, resting);

    let mut own = lifecycle::<B>(Action::Fill, 1, 10, 1);
    own.participant = P2;
    let (_, filled_own) = apply(&mut book, own);
    let (_, filled_zero) = apply(&mut book, lifecycle::<B>(Action::Fill, 1, 10, 1));

    assert_eq!(filled_own.participant, P2);
    assert_eq!(filled_zero.participant, P1);
}

#[test]
fn record_participant_is_kept() {
    record_participant_is_kept_on::<VenueBook>();
    record_participant_is_kept_on::<InstrumentBook>();
}

fn fill_with_price_keeps_record_price_on<B: TableBook>() {
    let mut book = B::with_state_policy();
    apply(&mut book, add(1, 10, Side::Bid, 100, 5));

    let mut priced = lifecycle::<B>(Action::FillWithPrice, 1, 10, 1);
    priced.price = 103;
    let (_, filled_priced) = apply(&mut book, priced);
    let (_, filled_plain) = apply(&mut book, lifecycle::<B>(Action::Fill, 1, 10, 1));

    assert_eq!(filled_priced.price, 103);
    assert_eq!(filled_plain.price, 100);
    assert_eq!(
        book.level(1, Side::Bid, 100),
        Some(AuditLevelState { qty: 3, count: 1 })
    );
}

#[test]
fn fill_with_price_keeps_record_price() {
    fill_with_price_keeps_record_price_on::<VenueBook>();
    fill_with_price_keeps_record_price_on::<InstrumentBook>();
}

fn inherit_add_takes_previous_order_on<B: TableBook>() {
    let mut book = B::with_state_policy();
    let mut resting = add(2, 10, Side::Ask, 100, 5);
    resting.participant = P1;
    apply(&mut book, resting);
    apply(&mut book, lifecycle::<B>(Action::Cancel, 2, 10, DELETE_ALL));

    let (outcome, filled) = apply(&mut book, inherit_add::<B>(2, 11, 101, 3));

    assert_eq!(outcome.result, ApplyResult::Applied);
    assert_eq!(
        (filled.hdr.instrument_id, filled.side, filled.participant),
        (2, Side::Ask, P1)
    );
    assert!(md_events::partial::is_clean(&filled));
    assert_eq!(
        book.order(2, Side::Ask, 11),
        Some(AuditOrderState { price: 101, qty: 3 })
    );
}

#[test]
fn inherit_add_takes_previous_order() {
    inherit_add_takes_previous_order_on::<VenueBook>();
    inherit_add_takes_previous_order_on::<InstrumentBook>();
}

fn unknown_order_clears_sentinel_on<B: TableBook>() {
    let mut book = B::with_state_policy();

    let (outcome, filled) = apply(&mut book, lifecycle::<B>(Action::Cancel, 1, 99, DELETE_ALL));

    assert_eq!(outcome.result, ApplyResult::UnknownOrder);
    assert_eq!((filled.side, filled.qty), (Side::None, 0));
}

#[test]
fn unknown_order_clears_sentinel() {
    unknown_order_clears_sentinel_on::<VenueBook>();
    unknown_order_clears_sentinel_on::<InstrumentBook>();
}

fn inherit_after_unknown_rests_on_instrument_zero_on<B: TableBook>() {
    let mut book = B::with_state_policy();
    apply(&mut book, lifecycle::<B>(Action::Cancel, 3, 99, DELETE_ALL));

    let (_, filled) = apply(&mut book, inherit_add::<B>(3, 100, 101, 2));

    // the adapter-table builds rest it where the record says, side unknown
    let instrument = if B::KEEPS_INSTRUMENT { 3 } else { 0 };
    assert_eq!(
        (filled.hdr.instrument_id, filled.side, filled.participant),
        (instrument, Side::None, [0; 7])
    );
    assert_eq!(
        book.order(instrument, Side::None, 100),
        Some(AuditOrderState { price: 101, qty: 2 })
    );
}

#[test]
fn inherit_after_unknown_rests_on_instrument_zero() {
    inherit_after_unknown_rests_on_instrument_zero_on::<VenueBook>();
    inherit_after_unknown_rests_on_instrument_zero_on::<InstrumentBook>();
}

#[test]
fn reset_makes_orders_stale() {
    let mut book = VenueBook::with_state_policy();
    apply(&mut book, add(1, 10, Side::Bid, 100, 5));
    apply(&mut book, add(2, 11, Side::Bid, 100, 5));

    apply(&mut book, mbo(Action::Reset, 1, 0, Side::None, 0, 0));
    assert_eq!((book.order_count(), book.orders.len()), (1, 2));

    let (outcome, filled) = apply(
        &mut book,
        lifecycle::<VenueBook>(Action::Cancel, 1, 10, DELETE_ALL),
    );
    assert_eq!(outcome.result, ApplyResult::UnknownOrder);
    assert_eq!(filled.qty, 0);
    assert_eq!((book.order_count(), book.orders.len()), (1, 1));
    assert_eq!(book.pool.free.len(), 1);
}

#[test]
fn reset_frees_instrument_orders() {
    let mut book = InstrumentBook::with_state_policy();
    apply(&mut book, add(1, 10, Side::Bid, 100, 5));
    apply(&mut book, add(1, 11, Side::Ask, 101, 5));
    apply(&mut book, add(2, 12, Side::Bid, 100, 5));

    apply(&mut book, mbo(Action::Reset, 1, 0, Side::None, 0, 0));

    assert_eq!(book.instrument_order_count(1), 0);
    assert_eq!(book.best(1, Side::Bid), None);
    assert_eq!(book.order_count(), 1);
    assert_eq!(book.pool.free.len(), 2);
    let (outcome, _) = apply(
        &mut book,
        lifecycle::<InstrumentBook>(Action::Cancel, 1, 10, DELETE_ALL),
    );
    assert_eq!(outcome.result, ApplyResult::UnknownOrder);
}

fn reused_id_replaces_live_order_on<B: TableBook>() {
    let mut book = B::with_state_policy();
    apply(&mut book, add(1, 10, Side::Bid, 100, 5));
    apply(&mut book, add(1, 11, Side::Bid, 101, 1));

    apply(&mut book, add(1, 10, Side::Bid, 101, 3));

    assert_eq!(book.orders(), 2);
    assert_eq!(book.level(1, Side::Bid, 100), None);
    assert_eq!(
        book.level(1, Side::Bid, 101),
        Some(AuditLevelState { qty: 4, count: 2 })
    );
    assert_eq!(book.position(1, Side::Bid, 10), Some(1));
}

#[test]
fn reused_id_replaces_live_order() {
    reused_id_replaces_live_order_on::<VenueBook>();
    reused_id_replaces_live_order_on::<InstrumentBook>();
}

fn dropped_event_is_filled_on<B: TableBook>() {
    let mut book = B::with_state_policy();
    let mut resting = add(1, 10, Side::Ask, 100, 5);
    resting.participant = P1;
    apply(&mut book, resting);
    book.state(1, TradingState::Halt);

    let (outcome, filled) = apply(&mut book, lifecycle::<B>(Action::Cancel, 1, 10, DELETE_ALL));

    assert_eq!(outcome.result, ApplyResult::Dropped);
    assert_eq!(
        (
            filled.hdr.instrument_id,
            filled.side,
            filled.price,
            filled.qty,
            filled.participant
        ),
        (1, Side::Ask, 100, 5, P1)
    );
    assert_eq!(
        book.order(1, Side::Ask, 10),
        Some(AuditOrderState { price: 100, qty: 5 })
    );
}

#[test]
fn dropped_event_is_filled() {
    dropped_event_is_filled_on::<VenueBook>();
    dropped_event_is_filled_on::<InstrumentBook>();
}

// ---- differential streams against BookEngine ----

const INSTRUMENTS: u32 = 3;
const SEEDS: u64 = 10_000;
const EVENTS: usize = 100;

// splitmix64: a seeded stream with no dependency
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    fn range(&mut self, low: u64, high: u64) -> u64 {
        low + self.below(high - low + 1)
    }
}

#[derive(Clone, Copy)]
struct Resting {
    instrument: u32,
    side: Side,
    price: i64,
    qty: u64,
    participant: [u8; 7],
}

/// One step of a stream: the complete record `BookEngine` takes, and the
/// partial record a venue without the adapter's table sends.
enum Step {
    Order {
        complete: Mbo,
        partial: Mbo,
    },
    State {
        instrument: u32,
        state: TradingState,
    },
}

/// A random venue session and the orders it leaves resting.
struct Stream {
    rng: Rng,
    keeps_instrument: bool,
    live: BTreeMap<u64, Resting>,
    dead: Vec<u64>,
    next_id: u64,
    states: [TradingState; INSTRUMENTS as usize + 1],
}

impl Stream {
    fn new(seed: u64, keeps_instrument: bool) -> Self {
        Stream {
            rng: Rng(seed),
            keeps_instrument,
            live: BTreeMap::new(),
            dead: Vec::new(),
            next_id: 1,
            states: [TradingState::Continuous; INSTRUMENTS as usize + 1],
        }
    }

    fn dropped(&self, instrument: u32) -> bool {
        gate_for(self.states[instrument as usize]) == Gate::Drop
    }

    // the instrument a lifecycle record carries on this venue
    fn wire_instrument(&self, instrument: u32) -> u32 {
        if self.keeps_instrument { instrument } else { 0 }
    }

    fn steps(&mut self) -> Vec<Step> {
        let roll = self.rng.below(100);
        if self.live.is_empty() && (35..90).contains(&roll) {
            return vec![self.add_fresh()];
        }
        match roll {
            0..30 => vec![self.add_fresh()],
            30..33 => vec![self.add_reused_live()],
            33..35 => vec![self.add_reused_dead()],
            35..47 => vec![self.cancel(true)],
            47..55 => vec![self.cancel(false)],
            55..63 => vec![self.fill(Action::Fill)],
            63..68 => vec![self.fill(Action::FillWithPrice)],
            68..76 => vec![self.modify()],
            76..84 => self.replace(),
            84..88 => vec![self.unknown().0],
            88..90 => self.replace_unknown(),
            90..92 => vec![self.reset()],
            92..94 => vec![self.trade()],
            _ => vec![self.state()],
        }
    }

    fn pick_live(&mut self) -> (u64, Resting) {
        let k = self.rng.below(self.live.len() as u64) as usize;
        let (&id, &resting) = self.live.iter().nth(k).expect("k is below the live count");
        (id, resting)
    }

    fn rest(
        &mut self,
        id: u64,
        instrument: u32,
        side: Side,
        price: i64,
        qty: u64,
        participant: [u8; 7],
    ) -> Step {
        let mut ev = add(instrument, id, side, price, qty);
        ev.participant = participant;
        if !self.dropped(instrument) {
            self.live.insert(
                id,
                Resting {
                    instrument,
                    side,
                    price,
                    qty,
                    participant,
                },
            );
        }
        Step::Order {
            complete: ev,
            partial: ev,
        }
    }

    fn random_price(&mut self) -> i64 {
        1_000 + self.rng.below(12) as i64
    }

    fn random_participant(&mut self) -> [u8; 7] {
        [[0; 7], P1, P2][self.rng.below(3) as usize]
    }

    fn add_fresh(&mut self) -> Step {
        let id = self.next_id;
        self.next_id += 1;
        let instrument = self.rng.range(1, u64::from(INSTRUMENTS)) as u32;
        let side = if self.rng.below(2) == 0 {
            Side::Bid
        } else {
            Side::Ask
        };
        let price = self.random_price();
        let qty = self.rng.range(1, 50);
        let participant = self.random_participant();
        self.rest(id, instrument, side, price, qty, participant)
    }

    // an id both books store, on the same instrument and side
    fn add_reused_live(&mut self) -> Step {
        if self.live.is_empty() {
            return self.add_fresh();
        }
        let (id, old) = self.pick_live();
        let price = self.random_price();
        let qty = self.rng.range(1, 50);
        if !self.dropped(old.instrument) {
            self.live.remove(&id);
        }
        self.rest(id, old.instrument, old.side, price, qty, old.participant)
    }

    // an id that was cancelled, filled away or reset
    fn add_reused_dead(&mut self) -> Step {
        if self.dead.is_empty() {
            return self.add_fresh();
        }
        let id = self
            .dead
            .swap_remove(self.rng.below(self.dead.len() as u64) as usize);
        let instrument = self.rng.range(1, u64::from(INSTRUMENTS)) as u32;
        let price = self.random_price();
        let qty = self.rng.range(1, 50);
        let step = self.rest(id, instrument, Side::Ask, price, qty, [0; 7]);
        if self.dropped(instrument) {
            self.dead.push(id);
        }
        step
    }

    // The complete and partial records of a lifecycle event for a live order.
    fn lifecycle_pair(
        &self,
        action: Action,
        id: u64,
        old: Resting,
        price: i64,
        qty: u64,
        wire_qty: u64,
    ) -> Step {
        let mut complete = mbo(action, old.instrument, id, old.side, price, qty);
        complete.participant = old.participant;
        let wire_price = match action {
            Action::Modify | Action::FillWithPrice => price,
            _ => 0,
        };
        let partial = mbo(
            action,
            self.wire_instrument(old.instrument),
            id,
            Side::None,
            wire_price,
            wire_qty,
        );
        Step::Order { complete, partial }
    }

    // takes `qty` off a live order unless the gate drops the event
    fn take(&mut self, id: u64, old: Resting, qty: u64) {
        if self.dropped(old.instrument) {
            return;
        }
        if qty >= old.qty {
            self.live.remove(&id);
            self.dead.push(id);
        } else if let Some(resting) = self.live.get_mut(&id) {
            resting.qty -= qty;
        }
    }

    fn cancel(&mut self, whole: bool) -> Step {
        let (id, old) = self.pick_live();
        let (qty, wire_qty) = if whole || old.qty == 1 {
            (old.qty, DELETE_ALL)
        } else {
            let qty = self.rng.range(1, old.qty - 1);
            (qty, qty)
        };
        self.take(id, old, qty);
        self.lifecycle_pair(Action::Cancel, id, old, old.price, qty, wire_qty)
    }

    fn fill(&mut self, action: Action) -> Step {
        let (id, old) = self.pick_live();
        let qty = self.rng.range(1, old.qty);
        let price = match action {
            Action::FillWithPrice => old.price + self.rng.below(3) as i64 - 1,
            _ => old.price,
        };
        let mut step = self.lifecycle_pair(action, id, old, price, qty, qty);
        if self.rng.below(10) == 0
            && let Step::Order { complete, partial } = &mut step
        {
            complete.hdr.flags = RecordFlags::NON_PRINTABLE;
            partial.hdr.flags = RecordFlags::NON_PRINTABLE;
        }
        self.take(id, old, qty);
        step
    }

    fn modify(&mut self) -> Step {
        let (id, old) = self.pick_live();
        let price = self.random_price();
        let qty = self.rng.range(1, 50);
        if !self.dropped(old.instrument)
            && let Some(resting) = self.live.get_mut(&id)
        {
            (resting.price, resting.qty) = (price, qty);
        }
        self.lifecycle_pair(Action::Modify, id, old, price, qty, qty)
    }

    // A cancel of the whole order, then an add that inherits its side,
    // participant and instrument.
    fn replace(&mut self) -> Vec<Step> {
        let (id, old) = self.pick_live();
        let cancel = self.lifecycle_pair(Action::Cancel, id, old, old.price, old.qty, DELETE_ALL);
        self.take(id, old, old.qty);

        let new_id = self.next_id;
        self.next_id += 1;
        let price = self.random_price();
        let qty = self.rng.range(1, 50);
        let Step::Order { complete, .. } = self.rest(
            new_id,
            old.instrument,
            old.side,
            price,
            qty,
            old.participant,
        ) else {
            unreachable!("rest builds an order step");
        };
        let mut partial = mbo(
            Action::Add,
            self.wire_instrument(old.instrument),
            new_id,
            Side::None,
            price,
            qty,
        );
        partial._pad[INHERIT_BYTE] = INHERIT;
        vec![cancel, Step::Order { complete, partial }]
    }

    // A lifecycle event for an id no book stores, and the instrument its
    // record carries.
    fn unknown(&mut self) -> (Step, u32) {
        let id = match self.dead.len() {
            0 => self.next_id + 1_000_000,
            n => {
                let k = self.rng.below(n as u64) as usize;
                self.dead[k]
            }
        };
        let drawn = self.rng.range(1, u64::from(INSTRUMENTS)) as u32;
        let instrument = self.wire_instrument(drawn);
        let (action, wire_qty) = match self.rng.below(2) {
            0 => (Action::Cancel, DELETE_ALL),
            _ => (Action::Fill, self.rng.range(1, 9)),
        };
        let partial = mbo(action, instrument, id, Side::None, 0, wire_qty);
        let mut complete = partial;
        if complete.qty == DELETE_ALL {
            complete.qty = 0;
        }
        (Step::Order { complete, partial }, instrument)
    }

    // The replace of an order no book stores: the add rests with side `None`.
    fn replace_unknown(&mut self) -> Vec<Step> {
        let (cancel, instrument) = self.unknown();
        let new_id = self.next_id;
        self.next_id += 1;
        let price = self.random_price();
        let qty = self.rng.range(1, 50);
        let Step::Order { complete, .. } =
            self.rest(new_id, instrument, Side::None, price, qty, [0; 7])
        else {
            unreachable!("rest builds an order step");
        };
        let mut partial = complete;
        partial._pad[INHERIT_BYTE] = INHERIT;
        vec![cancel, Step::Order { complete, partial }]
    }

    fn reset(&mut self) -> Step {
        let instrument = self.rng.range(1, u64::from(INSTRUMENTS)) as u32;
        let gone: Vec<u64> = self
            .live
            .iter()
            .filter(|(_, resting)| resting.instrument == instrument)
            .map(|(&id, _)| id)
            .collect();
        for id in gone {
            self.live.remove(&id);
            self.dead.push(id);
        }
        let ev = mbo(Action::Reset, instrument, 0, Side::None, 0, 0);
        Step::Order {
            complete: ev,
            partial: ev,
        }
    }

    fn trade(&mut self) -> Step {
        let instrument = self.rng.range(1, u64::from(INSTRUMENTS)) as u32;
        let mut ev = mbo(
            Action::Trade,
            instrument,
            0,
            Side::Bid,
            self.random_price(),
            self.rng.range(1, 9),
        );
        if self.rng.below(4) == 0 {
            ev.hdr.flags = RecordFlags::NON_PRINTABLE;
        }
        Step::Order {
            complete: ev,
            partial: ev,
        }
    }

    fn state(&mut self) -> Step {
        let instrument = self.rng.range(1, u64::from(INSTRUMENTS)) as u32;
        let state = match self.rng.below(20) {
            0..12 => TradingState::Continuous,
            12..17 => TradingState::Halt,
            _ => TradingState::Pause,
        };
        self.states[instrument as usize] = state;
        Step::State { instrument, state }
    }
}

// where a stream failed, formatted only when an assertion fails
#[derive(Clone, Copy)]
struct At {
    seed: u64,
    event: usize,
}

impl std::fmt::Display for At {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "seed {} event {}", self.seed, self.event)
    }
}

// The order counts, best prices and depth of `instruments` in both books.
fn assert_same_books<B: TableBook>(
    book: &B,
    engine: &BookEngine<StatePolicy>,
    stream: &Stream,
    instruments: &[u32],
    at: At,
) {
    assert_eq!(
        engine.order_count(),
        stream.live.len(),
        "{at}: the stream's own count"
    );
    assert_eq!(book.orders(), engine.order_count(), "{at}: order count");
    for &instrument in instruments {
        assert_eq!(
            book.instrument_orders(instrument),
            engine.instrument_order_count(instrument),
            "{at}: instrument {instrument} order count"
        );
        for side in [Side::Bid, Side::Ask, Side::None] {
            assert_eq!(
                book.best_of(instrument, side),
                engine.best(instrument, side),
                "{at}: best {instrument} {side:?}"
            );
            let (mut ours, mut theirs) = ([(0, 0, 0); 10], [(0, 0, 0); 10]);
            let n = book.top_levels(instrument, side, &mut ours);
            let m = engine.top_levels(instrument, side, &mut theirs);
            assert_eq!(ours[..n], theirs[..m], "{at}: depth {instrument} {side:?}");
        }
    }
}

// One live order's state, queue position and level in both books.
fn assert_same_order<B: TableBook>(
    book: &B,
    engine: &BookEngine<StatePolicy>,
    id: u64,
    resting: &Resting,
    at: At,
) {
    let (instrument, side) = (resting.instrument, resting.side);
    assert_eq!(
        engine.order_state(instrument, side, id),
        Some(AuditOrderState {
            price: resting.price,
            qty: resting.qty
        }),
        "{at}: the stream's order {id}"
    );
    assert_eq!(
        book.order(instrument, side, id),
        engine.order_state(instrument, side, id),
        "{at}: order {id}"
    );
    assert_eq!(
        book.position(instrument, side, id),
        engine.queue_position(instrument, side, id),
        "{at}: queue position of {id}"
    );
    assert_eq!(
        book.level(instrument, side, resting.price),
        engine.level_state(instrument, side, resting.price),
        "{at}: level of {id}"
    );
}

// Runs the seeded streams through `B` with the partial records and through
// `BookEngine` with the complete ones. After every event it compares the
// outcome, the filled record, the books of the instrument the event named and
// the order it named; at the end of a stream, every instrument and order.
fn matches_engine<B: TableBook>() {
    const ALL: [u32; INSTRUMENTS as usize + 1] = [0, 1, 2, 3];
    for seed in 0..SEEDS {
        let mut stream = Stream::new(seed, B::KEEPS_INSTRUMENT);
        let mut book = B::with_state_policy();
        let mut engine = BookEngine::new(StatePolicy);
        let mut event = 0;
        while event < EVENTS {
            let mut named = Vec::with_capacity(2);
            // the stream's own orders already include both halves of a replace
            for step in stream.steps() {
                event += 1;
                match step {
                    Step::Order { complete, partial } => {
                        let (outcome, filled) = apply(&mut book, partial);
                        let at = At { seed, event };
                        assert_eq!(outcome, engine.apply_mbo(&complete), "{at}: outcome");
                        assert_eq!(filled, complete, "{at}: filled record");
                        named.push((complete.hdr.instrument_id, complete.order_id));
                    }
                    Step::State { instrument, state } => {
                        book.state(instrument, state);
                        engine.set_state(instrument, state);
                    }
                }
            }
            let at = At { seed, event };
            let instruments: Vec<u32> = named.iter().map(|&(instrument, _)| instrument).collect();
            assert_same_books(&book, &engine, &stream, &instruments, at);
            for (_, id) in named {
                if let Some(resting) = stream.live.get(&id) {
                    assert_same_order(&book, &engine, id, resting, at);
                }
            }
        }
        let at = At { seed, event };
        assert_same_books(&book, &engine, &stream, &ALL, at);
        for (&id, resting) in &stream.live {
            assert_same_order(&book, &engine, id, resting, at);
        }
    }
}

#[test]
fn venue_book_matches_engine() {
    matches_engine::<VenueBook>();
}

#[test]
fn instrument_book_matches_engine() {
    matches_engine::<InstrumentBook>();
}

// Runs the seeded venue streams through `VenueTableBook` and `OrderIndex`
// with the partial records: the index must fill in every record as the book
// does and keep the same orders. Gate changes stay out, since the index has
// no gate.
#[test]
fn order_index_fills_like_venue_book() {
    for seed in 0..SEEDS {
        let mut stream = Stream::new(seed, false);
        let mut book = VenueBook::with_state_policy();
        let mut index = OrderIndex::new();
        let mut event = 0;
        while event < EVENTS {
            for step in stream.steps() {
                event += 1;
                if let Step::Order { partial, .. } = step {
                    let (_, filled) = apply(&mut book, partial);
                    let mut indexed = partial;
                    index.apply_mbo(&mut indexed);
                    assert_eq!(indexed, filled, "{}: filled record", At { seed, event });
                }
            }
        }
        let at = At { seed, event };
        assert_eq!(index.order_count(), book.order_count(), "{at}: order count");
    }
}
