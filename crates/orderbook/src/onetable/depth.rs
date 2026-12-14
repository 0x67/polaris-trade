//! Depth reads for the derived views.

use md_events::Side;

use super::{InstrumentTableBook, VenueTableBook};
use crate::{engine::BookDepth, level::LevelBook, policy::VenuePolicy};

impl<P: VenuePolicy, L: LevelBook> BookDepth for InstrumentTableBook<P, L> {
    fn top_levels(&self, instrument: u32, side: Side, out: &mut [(i64, u64, u32)]) -> usize {
        self.books
            .get(&instrument)
            .map_or(0, |book| book.ladders.side(side).top_n(side, out))
    }
}

impl<P: VenuePolicy, L: LevelBook> BookDepth for VenueTableBook<P, L> {
    fn top_levels(&self, instrument: u32, side: Side, out: &mut [(i64, u64, u32)]) -> usize {
        self.books
            .get(&instrument)
            .map_or(0, |book| book.ladders.side(side).top_n(side, out))
    }
}
