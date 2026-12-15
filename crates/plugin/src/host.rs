//! The host side. [`Plugin`] checks a plugin's vtable and reads the venue it
//! declares; [`PluginAdapter`] drives one adapter of it as a [`DynAdapter`].
//! Every plugin status other than `POLARIS_PLUGIN_OK` becomes a
//! [`PluginError`] at load and create, or an [`AdapterFault`] while the
//! adapter runs, which the session runner checks once per frame batch.

pub(crate) mod decode;

use core::{
    cell::Cell,
    ffi::{CStr, c_char},
    ptr::{self, NonNull},
    slice,
};

use md_pipeline::{
    AdapterFault, AdapterStats, COMPLETE_SPAN, ClosureModel, DynAdapter, MarketEvent, OrderTable,
    RollModel, SessionModel, StreamId,
};
use proto_common::Iteration;

use crate::abi::{
    POLARIS_CLOSURE_NONE, POLARIS_CLOSURE_WEEKEND, POLARIS_ORDER_TABLE_ADAPTER,
    POLARIS_ORDER_TABLE_PER_INSTRUMENT, POLARIS_ORDER_TABLE_PER_VENUE, POLARIS_PLUGIN_ABI_VERSION,
    POLARIS_PLUGIN_ERR_PANIC, POLARIS_PLUGIN_OK, POLARIS_ROLL_CONTINUOUS, POLARIS_ROLL_DAILY_FIXED,
    POLARIS_ROLL_DAILY_ZONED, PolarisAdapter, PolarisAdapterStats, PolarisAdapterVtable,
    PolarisIteration, PolarisRecord, PolarisSessionModel, PolarisVenue,
};

/// Why the host refused a plugin or one of its adapters.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum PluginError {
    /// The plugin was built against another plugin ABI version. No other
    /// field of its vtable was read.
    #[error("plugin ABI version {found}, host plugin ABI version {expected}")]
    AbiVersion {
        /// The plugin's `abi_version`.
        found: u32,
        /// The host's [`POLARIS_PLUGIN_ABI_VERSION`].
        expected: u32,
    },
    /// A vtable entry is NULL.
    #[error("plugin vtable entry {entry} is NULL")]
    MissingEntry {
        /// The entry's field name.
        entry: &'static str,
    },
    /// An entry returned a status other than `POLARIS_PLUGIN_OK`, such as
    /// `POLARIS_PLUGIN_ERR_CONFIG` from a `create` that refused its config.
    #[error("plugin entry {entry} failed with status {status}")]
    Failed {
        /// The entry's field name.
        entry: &'static str,
        /// The status it returned.
        status: i32,
    },
    /// An entry handed out data the host cannot use: `polaris_adapter_entry`
    /// a NULL or misaligned vtable, or another entry bad data along with
    /// `POLARIS_PLUGIN_OK`.
    #[error("plugin entry {entry} handed out {what}")]
    Invalid {
        /// The entry's field name.
        entry: &'static str,
        /// What was wrong with it.
        what: &'static str,
    },
}

/// The venue a plugin declares: every field of a host venue descriptor except
/// how to build an adapter, which [`Plugin::create`] does.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PluginVenue {
    /// The name a deployment config selects the venue by.
    pub name: &'static str,
    /// Lowercase venue tag for the storage tree.
    pub tag: &'static str,
    /// Feed version token for the storage tree.
    pub version: &'static str,
    /// Feed id the capture header carries.
    pub feed_id: u8,
    /// Whether a live run dials the venue over `SoupBinTCP`, one session per
    /// stream.
    pub soupbin_live: bool,
    /// Ingest streams, the first one the stream whose trades feed the
    /// session's bars. Never empty.
    pub streams: &'static [StreamId],
    /// The session model every adapter of the plugin reports.
    pub session: SessionModel,
    /// The revisions of the venue's protocol document, oldest first, with
    /// nonzero ascending ids and ascending effective dates where set. Never
    /// empty.
    pub iterations: Vec<Iteration>,
    /// Where the venue's resting orders are stored, and so which book the
    /// host builds.
    pub order_table: OrderTable,
}

/// A plugin whose vtable passed the version check, with the venue it declares.
#[derive(Clone)]
pub struct Plugin {
    entries: Entries,
    venue: PluginVenue,
}

/// The vtable's entries, every one but `complete` checked non-NULL by
/// [`Plugin::new`].
#[derive(Clone, Copy)]
struct Entries {
    venue: unsafe extern "C" fn(*mut PolarisVenue) -> i32,
    create: unsafe extern "C" fn(*const c_char, *mut *mut PolarisAdapter) -> i32,
    record_types: unsafe extern "C" fn(*mut PolarisAdapter, *mut *const u8, *mut usize) -> i32,
    session: unsafe extern "C" fn(*mut PolarisAdapter, *mut PolarisSessionModel) -> i32,
    feed: unsafe extern "C" fn(*mut PolarisAdapter, u16, *const u8, usize, u64, u64) -> i32,
    drain: unsafe extern "C" fn(*mut PolarisAdapter, *mut *const PolarisRecord, *mut usize) -> i32,
    stats: unsafe extern "C" fn(*mut PolarisAdapter, *mut PolarisAdapterStats) -> i32,
    set_session_anchor: unsafe extern "C" fn(*mut PolarisAdapter, u64) -> i32,
    destroy: unsafe extern "C" fn(*mut PolarisAdapter) -> i32,
    complete: Option<unsafe extern "C" fn(*mut PolarisAdapter, *const PolarisRecord, usize) -> i32>,
}

impl Entries {
    /// Fails on the first NULL entry in vtable order, naming it.
    fn new(vtable: &PolarisAdapterVtable) -> Result<Self, PluginError> {
        let missing = |entry| PluginError::MissingEntry { entry };
        Ok(Entries {
            venue: vtable.venue.ok_or_else(|| missing("venue"))?,
            create: vtable.create.ok_or_else(|| missing("create"))?,
            record_types: vtable.record_types.ok_or_else(|| missing("record_types"))?,
            session: vtable.session.ok_or_else(|| missing("session"))?,
            feed: vtable.feed.ok_or_else(|| missing("feed"))?,
            drain: vtable.drain.ok_or_else(|| missing("drain"))?,
            stats: vtable.stats.ok_or_else(|| missing("stats"))?,
            set_session_anchor: vtable
                .set_session_anchor
                .ok_or_else(|| missing("set_session_anchor"))?,
            destroy: vtable.destroy.ok_or_else(|| missing("destroy"))?,
            complete: vtable.complete,
        })
    }
}

impl Plugin {
    /// Loads the vtable a plugin's `polaris_adapter_entry` returned, reading
    /// `abi_version` before any other field and before forming a reference.
    ///
    /// # Safety
    /// `vtable` is NULL or starts with four readable bytes of ABI version, and
    /// at this version is the vtable `polaris_abi.h` documents. Its library
    /// stays loaded: its strings, arrays and functions are used as `'static`.
    ///
    /// # Errors
    /// [`PluginError::AbiVersion`] naming both versions, `MissingEntry`, `Invalid` or `Failed`.
    pub unsafe fn new(vtable: *const PolarisAdapterVtable) -> Result<Self, PluginError> {
        let invalid = |what| PluginError::Invalid {
            entry: "polaris_adapter_entry",
            what,
        };
        if vtable.is_null() {
            return Err(invalid("a NULL vtable"));
        }
        // SAFETY: non-null, and a vtable of any ABI version starts with its `u32` version, so these
        // four bytes are readable whatever layout follows; the read needs no alignment.
        let abi_version = unsafe { (&raw const (*vtable).abi_version).read_unaligned() };
        if abi_version != POLARIS_PLUGIN_ABI_VERSION {
            return Err(PluginError::AbiVersion {
                found: abi_version,
                expected: POLARIS_PLUGIN_ABI_VERSION,
            });
        }
        if !vtable.is_aligned() {
            return Err(invalid("a misaligned vtable"));
        }
        // SAFETY: non-null, aligned, and of this version's layout, as the caller vouches.
        let entries = Entries::new(unsafe { &*vtable })?;
        // SAFETY: the caller vouches for the plugin and for its library staying loaded.
        let venue = unsafe { read_venue(entries.venue) }?;
        Ok(Plugin { entries, venue })
    }

    /// The venue the plugin declared.
    pub fn venue(&self) -> &PluginVenue {
        &self.venue
    }

    /// Builds one adapter from `config_json`, the JSON object the vtable's
    /// `create` documents, and reads its record types and session model.
    ///
    /// # Errors
    ///
    /// [`PluginError::Failed`] when an entry returns a status, with
    /// `POLARIS_PLUGIN_ERR_CONFIG` from a refused config, and
    /// [`PluginError::Invalid`] for a NULL handle, a NULL record type array or
    /// a session model other than the venue's.
    pub fn create(&self, config_json: &CStr) -> Result<PluginAdapter, PluginError> {
        let mut handle = ptr::null_mut();
        // SAFETY: `config_json` is NUL-terminated and outlives the call, and `handle` is a local
        // the entry writes once.
        let status = unsafe { (self.entries.create)(config_json.as_ptr(), &raw mut handle) };
        succeeded("create", status)?;
        let handle = NonNull::new(handle).ok_or(PluginError::Invalid {
            entry: "create",
            what: "a NULL handle",
        })?;
        // dropping the adapter on an error below destroys the handle
        let mut adapter = PluginAdapter {
            entries: self.entries,
            handle,
            record_types: &[],
            session: self.venue.session,
            fault: Cell::new(None),
            complete_bytes: Vec::new(),
            completed: Vec::new(),
        };
        adapter.record_types = adapter.read_record_types()?;
        if adapter.read_session()? != self.venue.session {
            return Err(PluginError::Invalid {
                entry: "session",
                what: "a session model other than its venue's",
            });
        }
        Ok(adapter)
    }
}

/// One plugin adapter as a [`DynAdapter`]. Its record types and session model
/// are read once at [`Plugin::create`]. A call the plugin fails, and a drained
/// record the host cannot rebuild, set [`DynAdapter::fault`]; the adapter then
/// ignores every later feed, drain and anchor. Dropping it destroys the
/// plugin's handle. It stays on the thread that created it, as the plugin ABI
/// requires of a handle.
pub struct PluginAdapter {
    entries: Entries,
    handle: NonNull<PolarisAdapter>,
    record_types: &'static [u8],
    session: SessionModel,
    /// The first fault, in a `Cell` so a failed `stats(&self)` can set it.
    fault: Cell<Option<AdapterFault>>,
    /// The bytes of the records a `complete` call hands the plugin.
    complete_bytes: Vec<u8>,
    /// The records `complete` rebuilds from those bytes.
    completed: Vec<MarketEvent>,
}

impl PluginAdapter {
    fn read_record_types(&self) -> Result<&'static [u8], PluginError> {
        let mut types = ptr::null();
        let mut len = 0;
        // SAFETY: the handle is live and no other call holds it; `types` and `len` are locals.
        let status = unsafe {
            (self.entries.record_types)(self.handle.as_ptr(), &raw mut types, &raw mut len)
        };
        succeeded("record_types", status)?;
        if len == 0 {
            return Ok(&[]);
        }
        if types.is_null() {
            return Err(PluginError::Invalid {
                entry: "record_types",
                what: "a NULL array",
            });
        }
        // SAFETY: the plugin hands out `len` bytes in static storage, and the library stays
        // loaded (`Plugin::new`).
        Ok(unsafe { slice::from_raw_parts(types, len) })
    }

    fn read_session(&self) -> Result<SessionModel, PluginError> {
        let mut out = PolarisSessionModel::default();
        // SAFETY: the handle is live and no other call holds it; `out` is a local.
        let status = unsafe { (self.entries.session)(self.handle.as_ptr(), &raw mut out) };
        succeeded("session", status)?;
        // SAFETY: the zone, if any, is a static string of the loaded library.
        unsafe { rust_session(&out) }.ok_or(PluginError::Invalid {
            entry: "session",
            what: "an unknown session model",
        })
    }

    /// Keeps the first fault: a later one is a consequence of it.
    fn fail(&self, fault: AdapterFault) {
        if self.fault.get().is_none() {
            self.fault.set(Some(fault));
        }
    }

    /// Faults on any status but `POLARIS_PLUGIN_OK` and says whether it did.
    fn faulted_by(&self, status: i32) -> bool {
        match status {
            POLARIS_PLUGIN_OK => false,
            POLARIS_PLUGIN_ERR_PANIC => {
                self.fail(AdapterFault::Panicked);
                true
            }
            status => {
                self.fail(AdapterFault::Status(status));
                true
            }
        }
    }
}

impl DynAdapter for PluginAdapter {
    fn record_types(&self) -> &'static [u8] {
        self.record_types
    }

    fn session(&self) -> SessionModel {
        self.session
    }

    fn feed(&mut self, stream: StreamId, payload: &[u8], ts_recv: u64, venue_seq: u64) {
        if self.fault.get().is_some() {
            return;
        }
        // SAFETY: the handle is live and no other call holds it; `payload` is valid for its length
        // for the call.
        let status = unsafe {
            (self.entries.feed)(
                self.handle.as_ptr(),
                stream.0,
                payload.as_ptr(),
                payload.len(),
                ts_recv,
                venue_seq,
            )
        };
        self.faulted_by(status);
    }

    fn drain_into(&mut self, out: &mut Vec<MarketEvent>) {
        if self.fault.get().is_some() {
            return;
        }
        let mut records = ptr::null();
        let mut written = 0;
        // SAFETY: the handle is live and no other call holds it; `records` and `written` are
        // locals.
        let status = unsafe {
            (self.entries.drain)(self.handle.as_ptr(), &raw mut records, &raw mut written)
        };
        if self.faulted_by(status) {
            return;
        }
        // SAFETY: the plugin hands out `written` records that stay valid until the next call on
        // the handle, and this loop copies each one out before then.
        let Some(records) = (unsafe { record_array(records, written) }) else {
            self.fail(AdapterFault::MalformedRecord {
                rtype: None,
                len: 0,
            });
            return;
        };
        for record in records {
            // SAFETY: as for the array above, each record's bytes.
            if let Err(fault) = unsafe { rebuild(record, out) } {
                self.fail(fault);
                return;
            }
        }
    }

    /// Zero counters when the plugin fails the call, which also sets the fault.
    fn stats(&self) -> AdapterStats {
        let mut counters = PolarisAdapterStats::default();
        // SAFETY: the handle is live and no other call holds it; `counters` is a local.
        let status = unsafe { (self.entries.stats)(self.handle.as_ptr(), &raw mut counters) };
        let mut out = AdapterStats::default();
        if !self.faulted_by(status) {
            out.decoded = counters.decoded;
            out.unknown_kind = counters.unknown_kind;
            out.malformed = counters.malformed;
        }
        out
    }

    fn set_session_anchor(&mut self, anchor_ns: u64) {
        if self.fault.get().is_some() {
            return;
        }
        // SAFETY: the handle is live and no other call holds it.
        let status = unsafe { (self.entries.set_session_anchor)(self.handle.as_ptr(), anchor_ns) };
        self.faulted_by(status);
    }

    /// Copies the records from `events[i]` on, up to [`COMPLETE_SPAN`] and
    /// stopping before the first one other than an `Mbo`, `Fill` or `Trade`,
    /// hands the copies to the plugin, and puts each record it wrote back in
    /// place once it passes the checks a drained record does and keeps its
    /// rtype. The adapter faults on a failed call or a record that does not
    /// pass, and leaves `events` as they were.
    fn complete(&mut self, events: &mut [MarketEvent], i: usize) {
        let Some(entry) = self.entries.complete else {
            return;
        };
        if self.fault.get().is_some() {
            return;
        }
        let span = events[i..]
            .iter()
            .take(COMPLETE_SPAN)
            .take_while(|event| {
                matches!(
                    event,
                    MarketEvent::Mbo(_) | MarketEvent::Fill(_) | MarketEvent::Trade(_)
                )
            })
            .count();
        let events = &mut events[i..i + span];

        self.complete_bytes.clear();
        for event in &*events {
            self.complete_bytes.extend_from_slice(event.as_bytes());
        }
        let base = self.complete_bytes.as_mut_ptr();
        let mut records = [const {
            PolarisRecord {
                stream: 0,
                len: 0,
                bytes: ptr::null(),
            }
        }; COMPLETE_SPAN];
        let mut at = 0;
        for (record, event) in records.iter_mut().zip(&*events) {
            let len = event.as_bytes().len();
            #[expect(
                clippy::cast_possible_truncation,
                reason = "a record is at most a MarketEvent long, far below u32::MAX"
            )]
            let len32 = len as u32;
            // writes through `bytes` stay inside `complete_bytes`, which no other code touches
            // until the call returns
            *record = PolarisRecord {
                stream: 0,
                len: len32,
                bytes: base.wrapping_add(at).cast_const(),
            };
            at += len;
        }

        // SAFETY: the handle is live and no other call holds it; `records` holds `span` records
        // whose bytes are valid for reads and writes of their length for the call.
        let status = unsafe { entry(self.handle.as_ptr(), records.as_ptr(), span) };
        if self.faulted_by(status) {
            return;
        }

        self.completed.clear();
        let mut at = 0;
        for event in &*events {
            let len = event.as_bytes().len();
            let bytes = &self.complete_bytes[at..at + len];
            let kept_rtype = bytes.get(1) == event.as_bytes().get(1);
            if !kept_rtype || !decode::push_event(bytes, &mut self.completed) {
                self.fail(AdapterFault::MalformedRecord {
                    rtype: bytes.get(1).copied(),
                    len,
                });
                return;
            }
            at += len;
        }
        for (event, completed) in events.iter_mut().zip(self.completed.drain(..)) {
            *event = completed;
        }
    }

    fn fault(&self) -> Option<AdapterFault> {
        self.fault.get()
    }
}

impl Drop for PluginAdapter {
    fn drop(&mut self) {
        // SAFETY: the handle is live, and nothing uses it after this call.
        let status = unsafe { (self.entries.destroy)(self.handle.as_ptr()) };
        if status != POLARIS_PLUGIN_OK {
            tracing::warn!(status, "plugin adapter destroy failed");
        }
    }
}

fn succeeded(entry: &'static str, status: i32) -> Result<(), PluginError> {
    match status {
        POLARIS_PLUGIN_OK => Ok(()),
        status => Err(PluginError::Failed { entry, status }),
    }
}

/// # Safety
///
/// As [`Plugin::new`], `venue` being that vtable's entry.
unsafe fn read_venue(
    venue: unsafe extern "C" fn(*mut PolarisVenue) -> i32,
) -> Result<PluginVenue, PluginError> {
    let mut out = PolarisVenue::default();
    // SAFETY: `out` is a local the entry writes once.
    let status = unsafe { venue(&raw mut out) };
    succeeded("venue", status)?;
    let invalid = |what| PluginError::Invalid {
        entry: "venue",
        what,
    };
    // SAFETY: the strings are static data of the loaded library, as the caller vouches.
    let text = |ptr, what| unsafe { static_str(ptr) }.ok_or(invalid(what));
    let soupbin_live = match out.soupbin_live {
        0 => false,
        1 => true,
        _ => return Err(invalid("a soupbin_live other than 0 or 1")),
    };
    // SAFETY: the stream array is static data of the loaded library, as the caller vouches.
    let streams = unsafe { static_streams(out.streams, out.stream_count) }
        .ok_or(invalid("no streams, or a NULL or misaligned stream array"))?;
    // SAFETY: the table and its labels are static data of the loaded library, as the caller
    // vouches.
    let iterations =
        unsafe { read_iterations(out.iterations, out.iteration_count) }.map_err(invalid)?;
    // SAFETY: the zone, if any, is a static string of the loaded library.
    let session =
        unsafe { rust_session(&out.session) }.ok_or(invalid("an unknown session model"))?;
    let order_table = match out.order_table {
        POLARIS_ORDER_TABLE_ADAPTER => OrderTable::InAdapter,
        POLARIS_ORDER_TABLE_PER_INSTRUMENT => OrderTable::PerInstrument,
        POLARIS_ORDER_TABLE_PER_VENUE => OrderTable::PerVenue,
        _ => return Err(invalid("an order_table other than 0, 1 or 2")),
    };
    Ok(PluginVenue {
        name: text(out.name, "a name that is NULL or not UTF-8")?,
        tag: text(out.tag, "a tag that is NULL or not UTF-8")?,
        version: text(out.version, "a version that is NULL or not UTF-8")?,
        feed_id: out.feed_id,
        soupbin_live,
        streams,
        session,
        iterations,
        order_table,
    })
}

/// The UTF-8 string at `ptr`, `None` when it is NULL or not UTF-8.
///
/// # Safety
///
/// `ptr` is NULL or a NUL-terminated string valid for the rest of the process.
unsafe fn static_str(ptr: *const c_char) -> Option<&'static str> {
    if ptr.is_null() {
        return None;
    }
    // SAFETY: non-null, and the caller vouches for the NUL and the lifetime.
    unsafe { CStr::from_ptr(ptr) }.to_str().ok()
}

/// The `len` stream ids at `ptr`, `None` when there are none or `ptr` is NULL
/// or misaligned.
///
/// # Safety
///
/// `ptr` is NULL or valid for `len` reads for the rest of the process.
unsafe fn static_streams(ptr: *const u16, len: usize) -> Option<&'static [StreamId]> {
    if len == 0 || ptr.is_null() || !ptr.is_aligned() {
        return None;
    }
    // SAFETY: non-null and aligned, valid for `len` reads as the caller vouches, and `StreamId`
    // is transparent over `u16`.
    Some(unsafe { slice::from_raw_parts(ptr.cast::<StreamId>(), len) })
}

/// The `len` iterations at `ptr` as the host's own type, or what is wrong
/// with them: none, a NULL or misaligned array, an id that is 0 or not above
/// the one before it, an effective date that is not after the one before it,
/// or a label that is NULL or not UTF-8.
///
/// # Safety
///
/// `ptr` is NULL or valid for `len` reads, and each entry's `doc_version` is
/// NULL or a NUL-terminated string, all for the rest of the process.
unsafe fn read_iterations(
    ptr: *const PolarisIteration,
    len: usize,
) -> Result<Vec<Iteration>, &'static str> {
    if len == 0 || ptr.is_null() || !ptr.is_aligned() {
        return Err("no iterations, or a NULL or misaligned iteration array");
    }
    // SAFETY: non-null and aligned, valid for `len` reads as the caller vouches.
    let entries = unsafe { slice::from_raw_parts(ptr, len) };

    let mut table = Vec::with_capacity(len);
    let mut newest = 0;
    let mut latest_effective = 0;
    for entry in entries {
        if entry.id <= newest {
            return Err("an iteration id that is 0 or not above the one before it");
        }
        newest = entry.id;

        // a replay looks a capture date up from the end of the table
        if entry.effective != 0 {
            if entry.effective <= latest_effective {
                return Err("an iteration effective date that is not after the one before it");
            }
            latest_effective = entry.effective;
        }
        // SAFETY: the label is a static string of the loaded library, as the caller vouches.
        let doc_version = unsafe { static_str(entry.doc_version) }
            .ok_or("an iteration doc_version that is NULL or not UTF-8")?;
        table.push(Iteration {
            id: entry.id,
            doc_version,
            effective: entry.effective,
        });
    }
    Ok(table)
}

/// The session model `c` describes, `None` for an unknown roll or closure or a
/// zoned roll whose zone is NULL or not UTF-8.
///
/// # Safety
///
/// `c.tz` is NULL or a NUL-terminated string valid for the rest of the process.
pub(crate) unsafe fn rust_session(c: &PolarisSessionModel) -> Option<SessionModel> {
    let roll = match c.roll {
        POLARIS_ROLL_CONTINUOUS => RollModel::Continuous,
        POLARIS_ROLL_DAILY_FIXED => RollModel::DailyFixed {
            offset_ns: c.offset_ns,
        },
        POLARIS_ROLL_DAILY_ZONED => RollModel::DailyZoned {
            // SAFETY: as the caller vouches.
            tz: unsafe { static_str(c.tz) }?,
            local_ns: c.local_ns,
        },
        _ => return None,
    };
    let closure = match c.closure {
        POLARIS_CLOSURE_NONE => ClosureModel::None,
        POLARIS_CLOSURE_WEEKEND => ClosureModel::Weekend {
            close_dow: c.close_dow,
            open_dow: c.open_dow,
        },
        _ => return None,
    };
    Some(SessionModel { roll, closure })
}

/// The `len` records at `ptr`, `None` when `ptr` is NULL or misaligned and
/// `len` is not 0.
///
/// # Safety
///
/// `ptr` is NULL or valid for `len` reads while the slice is used.
unsafe fn record_array<'a>(ptr: *const PolarisRecord, len: usize) -> Option<&'a [PolarisRecord]> {
    if len == 0 {
        return Some(&[]);
    }
    if ptr.is_null() || !ptr.is_aligned() {
        return None;
    }
    // SAFETY: non-null and aligned, and valid for `len` reads as the caller vouches.
    Some(unsafe { slice::from_raw_parts(ptr, len) })
}

/// Appends the event `record` holds to `out`, or returns the fault that says
/// why it holds none.
///
/// # Safety
///
/// `record.bytes` is NULL or valid for `record.len` reads for the call.
unsafe fn rebuild(record: &PolarisRecord, out: &mut Vec<MarketEvent>) -> Result<(), AdapterFault> {
    let len = record.len as usize;
    let bytes = if record.bytes.is_null() {
        &[][..]
    } else {
        // SAFETY: non-null, and valid for `len` reads as the caller vouches.
        unsafe { slice::from_raw_parts(record.bytes, len) }
    };
    if decode::push_event(bytes, out) {
        Ok(())
    } else {
        Err(AdapterFault::MalformedRecord {
            rtype: bytes.get(1).copied(),
            len,
        })
    }
}
