use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use client_soupbintcp::{SoupBinError, parse_packet};
use tracing::{Event, Level, Metadata, Subscriber, span};

use super::*;

const SESSION: [u8; 10] = *b"SESSION001";

fn payload(sequence: u64) -> Vec<u8> {
    // length varies with the sequence, so a wrong walk lands off a boundary
    let mut bytes = sequence.to_be_bytes().to_vec();
    bytes.resize(8 + usize::try_from(sequence % 7).unwrap(), 0xab);
    bytes
}

fn store_with(messages: u64) -> SequenceStore {
    let mut store = SequenceStore::with_capacity(Capacity {
        messages: 1024,
        bytes: 64 * 1024,
    });
    store.start_session(SESSION);
    for sequence in 1..=messages {
        assert_eq!(
            store.append(sequence, &payload(sequence)).expect("append"),
            Appended::Stored
        );
    }
    store
}

// payloads of the Sequenced Data packets in `bytes`
fn payloads(mut bytes: &[u8]) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    while !bytes.is_empty() {
        let (frame, used) = parse_packet(bytes)
            .expect("well-formed packet")
            .expect("whole packet");
        assert_eq!(frame.ty, PacketType::SequencedData);
        out.push(frame.payload.to_vec());
        bytes = &bytes[used..];
    }
    out
}

#[test]
fn reads_back_from_any_sequence() {
    let store = store_with(200);

    for first in [1, 64, 65, 128, 129, 200] {
        let offset = store.offset_of(first).expect("stored sequence");
        let want: Vec<_> = (first..=200).map(payload).collect();
        assert_eq!(payloads(store.read_from(offset)), want, "from {first}");
    }
    let end = store.offset_of(201).expect("next sequence");
    assert_eq!(store.read_from(end), b"");
    assert_eq!(store.offset_of(202), None);
    assert_eq!(store.offset_of(0), None);
}

#[test]
fn arena_is_sequenced_data_packets() {
    let store = store_with(3);

    let mut want = Vec::new();
    for sequence in 1..=3 {
        let payload = payload(sequence);
        want.extend_from_slice(&u16::try_from(payload.len() + 1).unwrap().to_be_bytes());
        want.push(b'S');
        want.extend_from_slice(&payload);
    }
    assert_eq!(store.read_from(0), want);
}

#[test]
fn offset_and_sequence_agree() {
    // 150 messages span three index entries
    let store = store_with(150);

    for sequence in 1..=150 {
        let offset = store.offset_of(sequence).expect("stored sequence");
        assert_eq!(store.sequence_at(offset), sequence);
    }
    assert_eq!(store.offset_of(151), Some(store.end_offset()));
    assert_eq!(store.sequence_at(store.end_offset()), 151);
    // inside message 70: the first message starting after it is 71
    let inside = store.offset_of(70).unwrap() + 1;
    assert_eq!(store.sequence_at(inside), 71);
}

#[test]
fn offsets_past_the_end_read_as_the_end() {
    let empty = store_with(0);
    let full = store_with(130);

    for (store, next) in [(&empty, 1), (&full, 131)] {
        for offset in [store.end_offset(), store.end_offset() + 1, u64::MAX] {
            assert_eq!(store.sequence_at(offset), next, "offset {offset}");
            assert_eq!(store.read_from(offset), b"", "offset {offset}");
        }
    }
    // inside the last message of an index entry, and inside the newest one
    assert_eq!(full.sequence_at(full.offset_of(64).unwrap() + 1), 65);
    assert_eq!(full.sequence_at(full.offset_of(130).unwrap() + 1), 131);
}

#[test]
fn repeat_is_dropped() {
    let mut store = store_with(10);
    let end = store.end_offset();

    assert_eq!(store.append(4, b"other bytes").unwrap(), Appended::Repeat);
    assert_eq!(store.end_offset(), end);
    assert_eq!(store.next_sequence(), 11);
    let fourth = store.offset_of(4).unwrap();
    assert_eq!(payloads(store.read_from(fourth))[0], payload(4));
}

#[test]
fn gap_is_refused() {
    let mut store = store_with(10);
    let end = store.end_offset();

    let err = store.append(12, b"x").unwrap_err();
    assert!(
        matches!(
            err,
            BroadcastError::SequenceGap {
                expected: 11,
                got: 12
            }
        ),
        "{err:?}"
    );
    assert_eq!(store.end_offset(), end);
    assert_eq!(store.next_sequence(), 11);
}

#[test]
fn append_needs_a_live_session() {
    let mut store = SequenceStore::with_capacity(Capacity {
        messages: 8,
        bytes: 256,
    });
    assert!(matches!(
        store.append(1, b"x"),
        Err(BroadcastError::NoSession)
    ));
    // ending a store that never had a session leaves it not ended
    store.end_session();
    assert!(!store.ended());

    store.start_session(SESSION);
    assert_eq!(store.append(1, b"x").unwrap(), Appended::Stored);
    store.end_session();
    assert!(store.ended());
    assert!(matches!(
        store.append(2, b"x"),
        Err(BroadcastError::NoSession)
    ));
    // the ended session stays readable
    assert_eq!(payloads(store.read_from(0)), [b"x".to_vec()]);
}

#[test]
fn oversized_payload_is_refused() {
    let mut store = store_with(0);

    let err = store.append(1, &vec![0; 65_535]).unwrap_err();
    assert!(
        matches!(
            err,
            BroadcastError::Wire(SoupBinError::FrameTooLarge { size: 65_535, .. })
        ),
        "{err:?}"
    );
    assert_eq!(store.next_sequence(), 1);
    assert_eq!(store.end_offset(), 0);

    // the refusal left no index entry behind
    for sequence in 1..=65 {
        store.append(sequence, &payload(sequence)).expect("append");
    }
    let offset = store.offset_of(65).expect("stored sequence");
    assert_eq!(payloads(store.read_from(offset)), [payload(65)]);
}

#[test]
fn new_session_restarts_at_one() {
    let mut store = store_with(100);
    let epoch = store.epoch();
    store.end_session();

    store.start_session(*b"SESSION002");
    assert_eq!(store.next_sequence(), 1);
    assert_eq!(store.end_offset(), 0);
    assert_eq!(store.session(), Some(b"SESSION002"));
    assert_eq!(store.epoch(), epoch + 1);
    assert!(!store.ended());

    // 5-byte payloads put message 65 at another offset than in the first
    // session, so an index entry left over from it would read wrong
    for sequence in 1..=70 {
        assert_eq!(store.append(sequence, b"again").unwrap(), Appended::Stored);
    }
    assert_eq!(store.offset_of(65), Some(64 * 8));
    assert_eq!(store.sequence_at(64 * 8), 65);
    assert_eq!(payloads(store.read_from(0)).len(), 70);
}

/// Counts `warn` events; the store opens no span.
struct WarnCounter(Arc<AtomicUsize>);

impl Subscriber for WarnCounter {
    fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _span: &span::Attributes<'_>) -> span::Id {
        span::Id::from_u64(1)
    }

    fn record(&self, _span: &span::Id, _values: &span::Record<'_>) {}

    fn record_follows_from(&self, _span: &span::Id, _follows: &span::Id) {}

    fn event(&self, event: &Event<'_>) {
        if *event.metadata().level() == Level::WARN {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn enter(&self, _span: &span::Id) {}

    fn exit(&self, _span: &span::Id) {}
}

// `warn` events logged while `run` executes
fn warnings_during(run: impl FnOnce()) -> usize {
    let warnings = Arc::new(AtomicUsize::new(0));
    tracing::subscriber::with_default(WarnCounter(Arc::clone(&warnings)), run);
    warnings.load(Ordering::Relaxed)
}

#[test]
fn growth_keeps_every_message() {
    let mut store = SequenceStore::with_capacity(Capacity {
        messages: 4,
        bytes: 4 * 16,
    });

    let warnings = warnings_during(|| {
        store.start_session(SESSION);
        for sequence in 1..=100 {
            store.append(sequence, &payload(sequence)).expect("append");
        }
    });
    let want: Vec<_> = (1..=100).map(payload).collect();
    assert_eq!(payloads(store.read_from(0)), want);
    assert_eq!(
        store.offset_of(100).map(|o| store.sequence_at(o)),
        Some(100)
    );
    assert_eq!(warnings, 1, "one warn per session");

    // the next session outgrows the larger store and warns once more
    let warnings = warnings_during(|| {
        store.start_session(*b"SESSION002");
        for sequence in 1..=2000 {
            store.append(sequence, &payload(sequence)).expect("append");
        }
    });
    assert_eq!(warnings, 1, "one warn in the second session");
}

#[test]
fn no_warning_inside_capacity() {
    let warnings = warnings_during(|| {
        store_with(1000);
    });
    assert_eq!(warnings, 0);
}
