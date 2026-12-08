//! Appends inside the reserved capacity never reach the allocator. Own test
//! target: the allocation counter replaces the global allocator.

use polaris_broadcast::{Appended, Capacity, SequenceStore};

const MESSAGES: u64 = 10_000;
const PAYLOAD: [u8; 40] = [0x5a; 40];

#[test]
fn append_inside_capacity_does_not_allocate() {
    let mut store = SequenceStore::with_capacity(Capacity {
        messages: MESSAGES,
        bytes: MESSAGES * (PAYLOAD.len() as u64 + 3),
    });
    store.start_session(*b"SESSION001");

    let info = allocation_counter::measure(|| {
        for sequence in 1..=MESSAGES {
            assert!(matches!(
                store.append(sequence, &PAYLOAD),
                Ok(Appended::Stored)
            ));
        }
    });

    assert_eq!(
        info.count_total, 0,
        "{} allocations over {MESSAGES} appends",
        info.count_total
    );
    assert_eq!(store.next_sequence(), MESSAGES + 1);
}
