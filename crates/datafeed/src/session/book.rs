//! The order book a session runs, chosen once from where the venue stores its
//! resting orders.

use md_events::{Mbo, Side};
use md_pipeline::OrderTable;
use orderbook_engine::{
    BookDepth, BookEngine, BookOutcome, InstrumentTableBook, VenuePolicy, VenueTableBook,
};

/// `BookEngine` for a venue whose adapter stores its resting orders and emits
/// complete records, or a book that stores them itself and fills in what the
/// adapter leaves out. An enum keeps `SessionState` and the hosts that hold one
/// free of a type parameter; the `match` per call takes the same arm all
/// session long.
pub(super) enum SessionBook<P: VenuePolicy> {
    Engine(BookEngine<P>),
    PerInstrument(InstrumentTableBook<P>),
    PerVenue(VenueTableBook<P>),
}

impl<P: VenuePolicy> SessionBook<P> {
    /// The book `table` asks for. `OrderTable::InAdapter` runs `BookEngine`.
    pub(super) fn new(policy: P, table: OrderTable) -> Self {
        match table {
            OrderTable::PerInstrument => {
                SessionBook::PerInstrument(InstrumentTableBook::new(policy))
            }
            OrderTable::PerVenue => SessionBook::PerVenue(VenueTableBook::new(policy)),
            _ => SessionBook::Engine(BookEngine::new(policy)),
        }
    }

    pub(super) fn reserve_orders(&mut self, orders: usize) {
        match self {
            SessionBook::Engine(book) => book.reserve_orders(orders),
            SessionBook::PerInstrument(book) => book.reserve_orders(orders),
            SessionBook::PerVenue(book) => book.reserve_orders(orders),
        }
    }

    pub(super) fn prefetch_mbo(&self, ev: &Mbo) {
        match self {
            SessionBook::Engine(book) => book.prefetch_mbo(ev),
            SessionBook::PerInstrument(book) => book.prefetch_mbo(ev),
            SessionBook::PerVenue(book) => book.prefetch_mbo(ev),
        }
    }

    /// Applies `ev`. A table book first writes what it fills in from the
    /// resting order into `ev`; the engine leaves it as it is.
    pub(super) fn apply_mbo(&mut self, ev: &mut Mbo) -> BookOutcome {
        match self {
            SessionBook::Engine(book) => book.apply_mbo(ev),
            SessionBook::PerInstrument(book) => book.apply_mbo(ev),
            SessionBook::PerVenue(book) => book.apply_mbo(ev),
        }
    }

    #[cfg(test)]
    pub(super) fn best(&self, instrument: u32, side: Side) -> Option<(i64, u64)> {
        match self {
            SessionBook::Engine(book) => book.best(instrument, side),
            SessionBook::PerInstrument(book) => book.best(instrument, side),
            SessionBook::PerVenue(book) => book.best(instrument, side),
        }
    }
}

impl<P: VenuePolicy> BookDepth for SessionBook<P> {
    fn top_levels(&self, instrument: u32, side: Side, out: &mut [(i64, u64, u32)]) -> usize {
        match self {
            SessionBook::Engine(book) => book.top_levels(instrument, side, out),
            SessionBook::PerInstrument(book) => book.top_levels(instrument, side, out),
            SessionBook::PerVenue(book) => book.top_levels(instrument, side, out),
        }
    }
}
