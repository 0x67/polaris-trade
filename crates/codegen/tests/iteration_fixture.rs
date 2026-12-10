//! Compiles and runs the module generated from `iteration_fixture/schema.yaml`.
//!
//! No public venue schema uses values, ranges or layouts, so this fixture is
//! where their generated code is compiled, linted and run. The module and its
//! parity test are committed; `tests/drift.rs` keeps them equal to fresh output
//! and rewrites them when asked. The generated bench stub is committed with
//! them and is not built.

// generated tests import `proto_<venue>::<ns>`, the name a venue crate has
extern crate self as proto_fixture;

#[path = "iteration_fixture/src/feed_v2/mod.rs"]
pub mod feed_v2;

#[path = "iteration_fixture/tests/parity_feed_v2.rs"]
mod parity_feed_v2;

// The datafeed counts a frame whose type byte the resolved revision does not
// have. Both ends of a kind's range are inclusive, a kind without a range is
// live in every revision, and a byte no kind owns is live in none.
#[test]
fn is_live_follows_kind_ranges() {
    let live_in = |byte: u8| -> Vec<u8> {
        feed_v2::ITERATIONS
            .iter()
            .map(|iteration| iteration.id)
            .filter(|id| feed_v2::is_live(byte, *id))
            .collect()
    };

    assert_eq!(live_in(b'Q'), [4, 5, 6]);
    assert_eq!(live_in(b'H'), [5, 6]);
    assert_eq!(live_in(b'A'), [4]);
    assert_eq!(live_in(b'N'), [5]);
    assert_eq!(live_in(b'Z'), [] as [u8; 0]);
}
