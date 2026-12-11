//! The export and the host wrapper over one test plugin in this test binary.
//! Its adapter emits one `Control` per frame whose `aux` is the payload length,
//! counts an empty frame as malformed, panics on the payload `panic`, and
//! emits a record with a zero header length on the payload `bad`.

use core::{
    ffi::{CStr, c_char},
    mem::size_of,
    ptr,
};
use std::sync::OnceLock;

use md_events::{Control, ControlKind, RecordFlags, RecordHeader, rtype};
use md_pipeline::{
    AdapterFault, AdapterStats, ClosureModel, CoverageMatrix, DynAdapter, MarketEvent, RollModel,
    SessionModel, StreamId, VenueAdapter,
};

use crate::{
    Iteration, POLARIS_PLUGIN_ABI_VERSION, POLARIS_PLUGIN_ERR_CONFIG, POLARIS_PLUGIN_ERR_NULL,
    POLARIS_PLUGIN_ERR_PANIC, POLARIS_PLUGIN_OK, Plugin, PluginError, PluginVenue, PolarisAdapter,
    PolarisAdapterStats, PolarisAdapterVtable, PolarisIteration, PolarisRecord,
    PolarisSessionModel, PolarisVenue,
    export::{Venue, c_session},
    export_adapter,
    host::rust_session,
};

const STREAMS: [StreamId; 2] = [StreamId(0), StreamId(1)];

// Labels of different lengths, so an entry that points at the wrong offset of
// the label buffer reads another text.
const ITERATIONS: [Iteration; 3] = [
    Iteration {
        id: 2,
        doc_version: "1.0",
        effective: 20_240_102,
    },
    Iteration {
        id: 5,
        doc_version: "1.10-draft",
        effective: 0,
    },
    Iteration {
        id: 6,
        doc_version: "2",
        effective: 20_260_422,
    },
];

// A zoned roll the evening before and a weekend closure, so every field of the
// C session model carries a value.
const SESSION: SessionModel = SessionModel {
    roll: RollModel::DailyZoned {
        tz: "Asia/Singapore",
        local_ns: -7 * 3_600_000_000_000,
    },
    closure: ClosureModel::Weekend {
        close_dow: 5,
        open_dow: 0,
    },
};

struct TestAdapter {
    venue: u16,
    anchor_ns: u64,
    out: Vec<MarketEvent>,
    stats: AdapterStats,
}

#[expect(
    clippy::cast_possible_truncation,
    reason = "a Control is 72 bytes, 18 words"
)]
fn control(venue: u16, ts_event: u64, ts_recv: u64, venue_seq: u64, aux: u64) -> MarketEvent {
    MarketEvent::Control(Control {
        hdr: RecordHeader {
            length: (size_of::<Control>() / 4) as u8,
            rtype: rtype::CONTROL,
            venue,
            instrument_id: 0,
            ts_event,
            ts_recv,
            ts_egress: 0,
            venue_seq,
            egress_seq: 0,
            flags: RecordFlags::NONE,
            _pad: [0; 6],
        },
        aux,
        kind: ControlKind::Heartbeat,
        _pad: [0; 7],
    })
}

impl VenueAdapter for TestAdapter {
    type Config = u16;

    fn new(venue: u16) -> Self {
        TestAdapter {
            venue,
            anchor_ns: 0,
            out: Vec::new(),
            stats: AdapterStats::default(),
        }
    }

    fn streams() -> &'static [StreamId] {
        &STREAMS
    }

    fn coverage(_stream: StreamId) -> CoverageMatrix {
        CoverageMatrix::new()
    }

    fn record_types() -> &'static [u8] {
        &[rtype::CONTROL]
    }

    fn session(&self) -> SessionModel {
        SESSION
    }

    fn feed(&mut self, stream: StreamId, payload: &[u8], ts_recv: u64, venue_seq: u64) {
        if !STREAMS.contains(&stream) {
            return;
        }
        match payload {
            [] => self.stats.malformed += 1,
            b"panic" => panic!("the test adapter panics on request"),
            payload => {
                self.stats.decoded += 1;
                let mut event = control(
                    self.venue,
                    self.anchor_ns + ts_recv,
                    ts_recv,
                    venue_seq,
                    payload.len() as u64,
                );
                if payload == b"bad"
                    && let MarketEvent::Control(rec) = &mut event
                {
                    rec.hdr.length = 0;
                }
                self.out.push(event);
            }
        }
    }

    fn drain(&mut self) -> impl Iterator<Item = MarketEvent> + '_ {
        self.out.drain(..)
    }

    fn stats(&self) -> &AdapterStats {
        &self.stats
    }

    fn set_session_anchor(&mut self, anchor_ns: u64) {
        self.anchor_ns = anchor_ns;
    }
}

export_adapter!(
    adapter: TestAdapter,
    venue: Venue {
        name: c"test",
        tag: c"testvenue",
        version: c"v1",
        feed_id: 9,
        soupbin_live: true,
        session: SESSION,
        iterations: &ITERATIONS,
    },
    config: |json: &str| json.trim().parse::<u16>().ok(),
);

fn vtable() -> &'static PolarisAdapterVtable {
    // SAFETY: the entry returns the address of a static vtable.
    unsafe { &*polaris_adapter_entry() }
}

fn plugin() -> Plugin {
    // SAFETY: the entry is this binary's own export and returns its static vtable.
    unsafe { Plugin::new(polaris_adapter_entry()) }.expect("the test plugin loads")
}

/// A handle from the raw `create` entry.
fn raw_create(config: &CStr) -> (i32, *mut PolarisAdapter) {
    let mut handle = ptr::dangling_mut();
    // SAFETY: `config` is NUL-terminated and `handle` is a local.
    let status = unsafe { (vtable().create.unwrap())(config.as_ptr(), &raw mut handle) };
    (status, handle)
}

fn raw_feed(handle: *mut PolarisAdapter, stream: u16, payload: &[u8]) -> i32 {
    // SAFETY: `handle` is NULL or live, and `payload` is valid for its length.
    unsafe { (vtable().feed.unwrap())(handle, stream, payload.as_ptr(), payload.len(), 7, 1) }
}

/// The stream and `aux` of every record one raw drain hands out.
fn raw_drain(handle: *mut PolarisAdapter) -> (i32, Vec<(u16, u64)>) {
    let mut records = ptr::null();
    let mut written = usize::MAX;
    // SAFETY: `handle` is live, and `records` and `written` are locals.
    let status = unsafe { (vtable().drain.unwrap())(handle, &raw mut records, &raw mut written) };
    if status != POLARIS_PLUGIN_OK {
        return (status, Vec::new());
    }
    // SAFETY: the drain hands out `written` records, valid until the next call on `handle`.
    let records = unsafe { core::slice::from_raw_parts(records, written) };
    let decoded = records
        .iter()
        .map(|rec| {
            assert_eq!(rec.len as usize, size_of::<Control>());
            // SAFETY: each record points at `len` bytes of a `Control`.
            let bytes = unsafe { core::slice::from_raw_parts(rec.bytes, rec.len as usize) };
            let aux = u64::from_ne_bytes(bytes[56..64].try_into().unwrap());
            (rec.stream, aux)
        })
        .collect();
    (status, decoded)
}

fn raw_destroy(handle: *mut PolarisAdapter) -> i32 {
    // SAFETY: `handle` is NULL or live, and nothing uses it afterwards.
    unsafe { (vtable().destroy.unwrap())(handle) }
}

#[test]
fn the_venue_and_session_cross_as_declared() {
    let plugin = plugin();
    assert_eq!(
        *plugin.venue(),
        PluginVenue {
            name: "test",
            tag: "testvenue",
            version: "v1",
            feed_id: 9,
            soupbin_live: true,
            streams: &STREAMS,
            session: SESSION,
            iterations: ITERATIONS.to_vec(),
        }
    );
    let adapter = plugin.create(c"3").expect("the adapter builds");
    assert_eq!(adapter.session(), SESSION);
    assert_eq!(adapter.record_types(), [rtype::CONTROL]);
}

// An unknown roll or closure code reads as no model.
#[test]
fn every_session_model_crosses_unchanged() {
    let zone = Some(c"Asia/Singapore");
    let models = [
        SESSION,
        SessionModel {
            roll: RollModel::Continuous,
            closure: ClosureModel::None,
        },
        SessionModel {
            roll: RollModel::DailyFixed {
                offset_ns: 9 * 3_600_000_000_000,
            },
            closure: ClosureModel::Weekend {
                close_dow: 6,
                open_dow: 1,
            },
        },
    ];
    for model in models {
        let c = c_session(model, zone).expect("the zone is the declared one");
        // SAFETY: the zone is a static C string.
        assert_eq!(unsafe { rust_session(&c) }, Some(model));
    }
    let other_zone = SessionModel {
        roll: RollModel::DailyZoned {
            tz: "Europe/London",
            local_ns: 0,
        },
        closure: ClosureModel::None,
    };
    assert!(
        c_session(other_zone, zone).is_none(),
        "no static C string for it"
    );
    for unknown in [
        PolarisSessionModel {
            roll: 3,
            ..PolarisSessionModel::default()
        },
        PolarisSessionModel {
            closure: 2,
            ..PolarisSessionModel::default()
        },
    ] {
        // SAFETY: `tz` is NULL.
        assert_eq!(unsafe { rust_session(&unknown) }, None);
    }
}

// @lat: [[plugin#Tests#Drain buffer]]
#[test]
fn a_drain_hands_out_the_frames_fed_since_the_last_one() {
    let (status, handle) = raw_create(c"3");
    assert_eq!(status, POLARIS_PLUGIN_OK);

    assert_eq!(raw_feed(handle, 0, b"a"), POLARIS_PLUGIN_OK);
    assert_eq!(raw_feed(handle, 1, b"bb"), POLARIS_PLUGIN_OK);
    assert_eq!(raw_feed(handle, 2, b"ignored"), POLARIS_PLUGIN_OK);
    assert_eq!(raw_drain(handle), (POLARIS_PLUGIN_OK, vec![(0, 1), (1, 2)]));
    assert_eq!(raw_drain(handle), (POLARIS_PLUGIN_OK, vec![]));
    assert_eq!(raw_feed(handle, 1, b"ccc"), POLARIS_PLUGIN_OK);
    assert_eq!(raw_drain(handle), (POLARIS_PLUGIN_OK, vec![(1, 3)]));

    assert_eq!(raw_destroy(handle), POLARIS_PLUGIN_OK);
}

// Forty events outgrow the event buffer several times, which moves it. Only a
// drain may point records into it.
#[test]
fn a_drain_after_the_buffer_grew_hands_out_every_record() {
    let (_, handle) = raw_create(c"3");
    let frames: Vec<(u16, usize)> = (1..=40).map(|len| (u16::from(len % 2 == 0), len)).collect();
    for &(stream, len) in &frames {
        assert_eq!(
            raw_feed(handle, stream, &vec![b'x'; len]),
            POLARIS_PLUGIN_OK
        );
    }

    let expected = frames
        .iter()
        .map(|&(stream, len)| (stream, len as u64))
        .collect();
    assert_eq!(raw_drain(handle), (POLARIS_PLUGIN_OK, expected));
    assert_eq!(raw_destroy(handle), POLARIS_PLUGIN_OK);
}

// Events, counters and the anchor match the same adapter run natively.
#[test]
fn the_host_adapter_runs_the_plugin_adapter() {
    let mut adapter = plugin().create(c"3").expect("the adapter builds");
    let mut native = TestAdapter::new(3);
    let mut out = (Vec::new(), Vec::new());

    let frames: [(u16, &[u8], u64); 4] = [
        (0, b"a", 0),
        (1, b"bb", 0),
        (0, b"", 1_000),
        (1, b"d", 1_000),
    ];
    for (stream, payload, anchor) in frames {
        DynAdapter::set_session_anchor(&mut adapter, anchor);
        DynAdapter::set_session_anchor(&mut native, anchor);
        DynAdapter::feed(&mut adapter, StreamId(stream), payload, 5, 6);
        DynAdapter::feed(&mut native, StreamId(stream), payload, 5, 6);
        adapter.drain_into(&mut out.0);
        native.drain_into(&mut out.1);
    }

    assert_eq!(out.0, out.1);
    assert_eq!(out.0.len(), 3);
    assert_eq!(DynAdapter::stats(&adapter), DynAdapter::stats(&native));
    assert_eq!(DynAdapter::stats(&adapter).malformed, 1);
    assert_eq!(adapter.fault(), None);
}

// @lat: [[plugin#Tests#Panic poisons the handle]]
#[test]
fn a_panic_poisons_the_handle() {
    let (_, handle) = raw_create(c"3");
    assert_eq!(raw_feed(handle, 0, b"panic"), POLARIS_PLUGIN_ERR_PANIC);
    assert_eq!(raw_feed(handle, 0, b"a"), POLARIS_PLUGIN_ERR_PANIC);
    assert_eq!(raw_drain(handle).0, POLARIS_PLUGIN_ERR_PANIC);
    let mut counters = PolarisAdapterStats::default();
    // SAFETY: `handle` is live and `counters` is a local.
    let status = unsafe { (vtable().stats.unwrap())(handle, &raw mut counters) };
    assert_eq!(status, POLARIS_PLUGIN_ERR_PANIC);
    assert_eq!(raw_destroy(handle), POLARIS_PLUGIN_OK);
}

// @lat: [[plugin#Tests#Faults reach the host adapter]]
#[test]
fn a_panic_faults_the_host_adapter() {
    let mut adapter = plugin().create(c"3").expect("the adapter builds");
    let mut out = Vec::new();
    DynAdapter::feed(&mut adapter, StreamId(0), b"a", 1, 1);
    adapter.drain_into(&mut out);
    DynAdapter::feed(&mut adapter, StreamId(0), b"panic", 2, 2);
    adapter.drain_into(&mut out);
    DynAdapter::feed(&mut adapter, StreamId(0), b"c", 3, 3);
    adapter.drain_into(&mut out);

    assert_eq!(out.len(), 1);
    assert_eq!(adapter.fault(), Some(AdapterFault::Panicked));
    assert_eq!(DynAdapter::stats(&adapter), AdapterStats::default());
}

// A record the host cannot read ends the adapter after the records before it.
#[test]
fn a_malformed_record_faults_the_host_adapter() {
    let mut adapter = plugin().create(c"3").expect("the adapter builds");
    let mut out = Vec::new();
    DynAdapter::feed(&mut adapter, StreamId(0), b"a", 1, 1);
    DynAdapter::feed(&mut adapter, StreamId(0), b"bad", 2, 2);
    DynAdapter::feed(&mut adapter, StreamId(0), b"c", 3, 3);
    adapter.drain_into(&mut out);

    assert_eq!(out.len(), 1);
    assert_eq!(
        adapter.fault(),
        Some(AdapterFault::MalformedRecord {
            rtype: Some(rtype::CONTROL),
            len: size_of::<Control>(),
        })
    );
}

// A failed `stats` after a malformed record leaves the record's fault, the cause.
#[test]
fn a_later_failure_keeps_the_first_fault() {
    extern "C" fn failing_stats(_: *mut PolarisAdapter, _: *mut PolarisAdapterStats) -> i32 {
        -9
    }
    static FAILING: OnceLock<PolarisAdapterVtable> = OnceLock::new();
    let failing = FAILING.get_or_init(|| PolarisAdapterVtable {
        stats: Some(failing_stats),
        ..*vtable()
    });
    // SAFETY: every other entry is this binary's own export.
    let plugin = unsafe { Plugin::new(failing) }.expect("the plugin loads");
    let mut adapter = plugin.create(c"3").expect("the adapter builds");
    DynAdapter::feed(&mut adapter, StreamId(0), b"bad", 1, 1);
    adapter.drain_into(&mut Vec::new());

    assert_eq!(DynAdapter::stats(&adapter), AdapterStats::default());
    assert_eq!(
        adapter.fault(),
        Some(AdapterFault::MalformedRecord {
            rtype: Some(rtype::CONTROL),
            len: size_of::<Control>(),
        })
    );
}

#[test]
fn null_pointers_return_the_null_status() {
    let vt = vtable();
    let (_, handle) = raw_create(c"3");
    let null = ptr::null_mut::<PolarisAdapter>();
    let mut created = ptr::null_mut::<PolarisAdapter>();
    let mut written = 0;
    let mut records = ptr::null::<PolarisRecord>();
    let mut types = ptr::null::<u8>();

    // SAFETY: every non-NULL pointer is a local or the live `handle`, and each
    // entry checks for NULL before it writes.
    let statuses = unsafe {
        [
            (vt.venue.unwrap())(ptr::null_mut::<PolarisVenue>()),
            (vt.create.unwrap())(ptr::null::<c_char>(), &raw mut created),
            (vt.create.unwrap())(c"3".as_ptr(), ptr::null_mut()),
            (vt.record_types.unwrap())(handle, ptr::null_mut(), &raw mut written),
            (vt.record_types.unwrap())(null, &raw mut types, &raw mut written),
            (vt.session.unwrap())(handle, ptr::null_mut()),
            (vt.feed.unwrap())(handle, 0, ptr::null(), 1, 0, 0),
            (vt.feed.unwrap())(null, 0, ptr::null(), 0, 0, 0),
            (vt.drain.unwrap())(handle, ptr::null_mut(), &raw mut written),
            (vt.drain.unwrap())(handle, &raw mut records, ptr::null_mut()),
            (vt.stats.unwrap())(handle, ptr::null_mut()),
            (vt.set_session_anchor.unwrap())(null, 0),
        ]
    };
    assert_eq!(statuses, [POLARIS_PLUGIN_ERR_NULL; 12]);
    assert_eq!(raw_destroy(null), POLARIS_PLUGIN_OK, "NULL is a no-op");
    assert_eq!(raw_destroy(handle), POLARIS_PLUGIN_OK);
}

#[test]
fn a_refused_config_returns_the_config_status() {
    for config in [c"not a venue id", c"\xff"] {
        let (status, handle) = raw_create(config);
        assert_eq!(status, POLARIS_PLUGIN_ERR_CONFIG);
        assert!(handle.is_null(), "a refused create writes NULL");
    }
    assert!(matches!(
        plugin().create(c"70000"),
        Err(PluginError::Failed {
            entry: "create",
            status: POLARIS_PLUGIN_ERR_CONFIG
        })
    ));
}

// NULL entries catch an entry check run first; Miri sees a read past the bare version.
// @lat: [[plugin#Tests#Version checked first]]
#[test]
fn another_abi_version_is_refused_before_any_entry_is_read() {
    static OTHER: PolarisAdapterVtable = PolarisAdapterVtable {
        abi_version: POLARIS_PLUGIN_ABI_VERSION + 1,
        venue: None,
        create: None,
        record_types: None,
        session: None,
        feed: None,
        drain: None,
        stats: None,
        set_session_anchor: None,
        destroy: None,
    };
    static SHORT: u32 = POLARIS_PLUGIN_ABI_VERSION + 1;
    // A plugin built before the venue carried its iteration table: its
    // `polaris_venue` is 16 bytes shorter than the one this host would write.
    static BEFORE_ITERATIONS: u32 = 1;
    for (other, version) in [
        (&raw const OTHER, POLARIS_PLUGIN_ABI_VERSION + 1),
        ((&raw const SHORT).cast(), POLARIS_PLUGIN_ABI_VERSION + 1),
        ((&raw const BEFORE_ITERATIONS).cast(), 1),
    ] {
        // SAFETY: each starts with a version of four readable bytes.
        let err = unsafe { Plugin::new(other) }.err();
        assert!(
            matches!(
                err,
                Some(PluginError::AbiVersion { found, expected })
                    if found == version && expected == POLARIS_PLUGIN_ABI_VERSION
            ),
            "{err:?}"
        );
    }
}

#[test]
fn an_unusable_vtable_is_refused_at_load() {
    static MISSING: OnceLock<PolarisAdapterVtable> = OnceLock::new();
    let missing = MISSING.get_or_init(|| PolarisAdapterVtable {
        destroy: None,
        ..*vtable()
    });
    // A vtable of this version one byte past an 8-byte boundary.
    let mut words = [0_u64; 1 + size_of::<PolarisAdapterVtable>() / 8];
    let misaligned = words.as_mut_ptr().cast::<u8>().wrapping_add(1);
    // SAFETY: `misaligned` is one byte into `words`, which has room for a vtable after it.
    unsafe {
        misaligned
            .cast::<u32>()
            .write_unaligned(POLARIS_PLUGIN_ABI_VERSION);
    }

    // SAFETY: NULL, a version on a misaligned pointer, and this binary's own entries but one.
    let errs = unsafe {
        [
            Plugin::new(ptr::null()).err(),
            Plugin::new(misaligned.cast_const().cast()).err(),
            Plugin::new(missing).err(),
        ]
    };
    assert!(
        matches!(
            errs,
            [
                Some(PluginError::Invalid {
                    entry: "polaris_adapter_entry",
                    what: "a NULL vtable"
                }),
                Some(PluginError::Invalid {
                    entry: "polaris_adapter_entry",
                    what: "a misaligned vtable"
                }),
                Some(PluginError::MissingEntry { entry: "destroy" }),
            ]
        ),
        "{errs:?}"
    );
}

/// Iteration tables a host must refuse, in static storage as a plugin's are.
struct Tables([[PolarisIteration; 2]; 5]);

// SAFETY: the labels are immutable static strings, and nothing writes the tables.
unsafe impl Sync for Tables {}

const fn iteration(id: u8, doc_version: *const c_char) -> PolarisIteration {
    dated(id, 0, doc_version)
}

const fn dated(id: u8, effective: u32, doc_version: *const c_char) -> PolarisIteration {
    PolarisIteration {
        id,
        effective,
        doc_version,
    }
}

static UNUSABLE: Tables = Tables([
    [iteration(0, c"1".as_ptr()), iteration(1, c"2".as_ptr())],
    [iteration(4, c"1".as_ptr()), iteration(4, c"2".as_ptr())],
    [iteration(1, c"1".as_ptr()), iteration(2, ptr::null())],
    [
        dated(1, 20_240_610, c"1".as_ptr()),
        dated(2, 20_240_102, c"2".as_ptr()),
    ],
    [
        dated(1, 20_240_102, c"1".as_ptr()),
        dated(2, 20_240_102, c"2".as_ptr()),
    ],
]);

/// The test plugin's venue with `table` in place of its iterations.
fn venue_with(out: *mut PolarisVenue, table: &'static [PolarisIteration]) -> i32 {
    // SAFETY: `out` is the host's local, valid for one write.
    let status = unsafe { (vtable().venue.unwrap())(out) };
    // SAFETY: the entry wrote `*out`.
    let venue = unsafe { &mut *out };
    venue.iterations = table.as_ptr();
    venue.iteration_count = table.len();
    status
}

extern "C" fn venue_without_iterations(out: *mut PolarisVenue) -> i32 {
    venue_with(out, &[])
}

extern "C" fn venue_with_iteration_0(out: *mut PolarisVenue) -> i32 {
    venue_with(out, &UNUSABLE.0[0])
}

extern "C" fn venue_with_a_repeated_id(out: *mut PolarisVenue) -> i32 {
    venue_with(out, &UNUSABLE.0[1])
}

extern "C" fn venue_with_a_null_label(out: *mut PolarisVenue) -> i32 {
    venue_with(out, &UNUSABLE.0[2])
}

extern "C" fn venue_with_an_earlier_date(out: *mut PolarisVenue) -> i32 {
    venue_with(out, &UNUSABLE.0[3])
}

extern "C" fn venue_with_a_repeated_date(out: *mut PolarisVenue) -> i32 {
    venue_with(out, &UNUSABLE.0[4])
}

// The host resolves a session's iteration from this table: 0 means unresolved
// in a capture header and a config, the last entry is the newest, a capture
// date is looked up from the end, and an empty table resolves nothing.
// @lat: [[plugin#Tests#Iteration table]]
#[test]
fn an_iteration_table_the_host_cannot_resolve_from_is_refused() {
    static VTABLES: OnceLock<[PolarisAdapterVtable; 6]> = OnceLock::new();
    let vtables = VTABLES.get_or_init(|| {
        [
            venue_without_iterations,
            venue_with_iteration_0,
            venue_with_a_repeated_id,
            venue_with_a_null_label,
            venue_with_an_earlier_date,
            venue_with_a_repeated_date,
        ]
        .map(|venue| PolarisAdapterVtable {
            venue: Some(venue),
            ..*vtable()
        })
    });

    // SAFETY: this binary's own entries, with a venue entry that edits the table it hands out.
    let refused = vtables
        .each_ref()
        .map(|vtable| match unsafe { Plugin::new(vtable) }.err() {
            Some(PluginError::Invalid {
                entry: "venue",
                what,
            }) => what,
            other => panic!("expected an invalid venue, got {other:?}"),
        });
    assert_eq!(
        refused,
        [
            "no iterations, or a NULL or misaligned iteration array",
            "an iteration id that is 0 or not above the one before it",
            "an iteration id that is 0 or not above the one before it",
            "an iteration doc_version that is NULL or not UTF-8",
            "an iteration effective date that is not after the one before it",
            "an iteration effective date that is not after the one before it",
        ]
    );
}

// A plugin and a host of one ABI version agree on these. Moving a field
// without a new `POLARIS_PLUGIN_ABI_VERSION` makes a host read a plugin built
// before the move at the wrong offsets.
#[cfg(target_pointer_width = "64")]
#[test]
fn polaris_venue_layout_pin() {
    use core::mem::offset_of;

    assert_eq!(POLARIS_PLUGIN_ABI_VERSION, 2);
    assert_eq!(size_of::<PolarisVenue>(), 96);
    assert_eq!(offset_of!(PolarisVenue, streams), 32);
    assert_eq!(offset_of!(PolarisVenue, stream_count), 40);
    assert_eq!(offset_of!(PolarisVenue, iterations), 48);
    assert_eq!(offset_of!(PolarisVenue, iteration_count), 56);
    assert_eq!(offset_of!(PolarisVenue, session), 64);

    assert_eq!(size_of::<PolarisIteration>(), 16);
    assert_eq!(offset_of!(PolarisIteration, id), 0);
    assert_eq!(offset_of!(PolarisIteration, effective), 4);
    assert_eq!(offset_of!(PolarisIteration, doc_version), 8);
}
