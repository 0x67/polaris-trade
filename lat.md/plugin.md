# Plugin ABI

`polaris-plugin` under `crates/plugin/` is a versioned C ABI for venue adapters, so a closed adapter can be delivered as a shared library that an open host loads at run time.

A plugin crate turns its [[pipeline#Venue adapter seam]] adapter into a vtable with one macro. On the host side the crate checks the vtable and drives one adapter of it as a `DynAdapter`, which the session runner runs like any built-in venue. This crate has no loader: the datafeed's loader ([[session#Plugin loading]]) opens the shared library, finds the entry symbol and hands the pointer it returns to [[crates/plugin/src/host.rs#Plugin#new]].

## Placement

The ABI types, the plugin-side export and the host wrapper share one member crate that depends on `polaris-events`, `polaris-pipeline`, `polaris-venue-common`, `thiserror` and `tracing` only.

A third-party adapter crate pins `polaris-plugin` by git tag and links nothing of the datafeed runtime (tokio, taps, sinks), which it would if the types were defined in `polaris-datafeed-ffi`. Defining them in `polaris-pipeline` would add `unsafe` C entry points to the adapter trait crate that every adapter and consumer builds. The crate is `publish = false` with the workspace license and lints, like every member.

`polaris_record` belongs to both C ABIs, so it is defined here as [[crates/plugin/src/abi.rs#PolarisRecord]] and `polaris-datafeed-ffi` takes it from this crate ([[c-abi#Packaging and header]]).

## Versions

The plugin ABI has its own `POLARIS_PLUGIN_ABI_VERSION`, 3, apart from the embedding API's `POLARIS_ABI_VERSION`, so a change to one does not refuse every build of the other.

It moves when the vtable, a struct one of its entries takes, the meaning of a status, or the layout of a record in `md_events.h` changes. A change to `polaris_record` or `polaris_record_header` moves both versions. There is no negotiation: [[crates/plugin/src/host.rs#Plugin#new]] refuses a NULL pointer, reads `abi_version`, the vtable's first field, as four bytes before anything else, and refuses a mismatch with `PluginError::AbiVersion`, which names both versions. It forms a reference to the vtable only after the version matches, because a vtable of another version may be smaller than this one.

## Vtable

[[crates/plugin/src/abi.rs#PolarisAdapterVtable]] mirrors `DynAdapter` entry for entry, plus the venue declaration, `create` and `destroy`. A plugin exports it from `polaris_adapter_entry`.

The entries are `venue`, `create`, `record_types`, `session`, `feed`, `drain`, `stats`, `set_session_anchor`, `destroy` and `complete`. Version 3 added `complete`, the one entry that may be NULL ([[plugin#Vtable#Complete entry]]). Every entry returns an `int32_t`: `POLARIS_PLUGIN_OK` (0), `POLARIS_PLUGIN_ERR_NULL` (-1) for a NULL pointer argument, `POLARIS_PLUGIN_ERR_CONFIG` (-2) from `create` for a refused config, `POLARIS_PLUGIN_ERR_PANIC` (-3) for a caught panic, or `POLARIS_PLUGIN_ERR_SESSION` (-4) when a session model names a zone the plugin has no static string for. No Rust enum, `&str`, `Vec` or `Option` crosses by value: the session model is a struct of integers with `POLARIS_ROLL_*` and `POLARIS_CLOSURE_*` codes, strings are NUL-terminated, and arrays are a pointer with a count.

`polaris_adapter_stats` keeps the counters summed over every stream, as `AdapterStats` does: nothing outside tests reads them, and per-stream counters would cost an ABI version later.

### Complete entry

`complete` is `VenueAdapter::complete` across the ABI: the host hands it an `Mbo` its book filled in and the records after it from the same frame, and the plugin rewrites them in place.

The host calls it through [[crates/plugin/src/host.rs#PluginAdapter#complete]], which copies the record at the given index and the ones after it, while they are `Mbo`, `Fill` or `Trade` records and at most `POLARIS_COMPLETE_SPAN` (3) of them, into one byte buffer it owns, and hands the plugin a `polaris_record` per copy with `stream` 0. After a call that returns `POLARIS_PLUGIN_OK` it rebuilds every copy with the checks a drained record gets and refuses a record whose rtype changed. A failed status or a refused record sets the adapter's fault and leaves the events as they were. A NULL entry makes the call a no-op, so a plugin whose adapter marks nothing leaves it NULL; the export sets it for every plugin, since the trait's default is a no-op too.

The C names of the partial-record marks sit beside it: `POLARIS_MBO_DELETE_ALL`, `POLARIS_MBO_INHERIT` (in `_pad[0]`) and `POLARIS_MBO_NEEDS_COMPLETE` (in `_pad[1]`), each const-asserted against `md_events::partial`, and `POLARIS_COMPLETE_SPAN` against the pipeline's `COMPLETE_SPAN` ([[pipeline#Venue adapter seam]]).

### Venue and create config

The `venue` entry declares every field of a datafeed venue descriptor except how to build an adapter: name, tag, version, feed id, `soupbin_live`, streams, session model, iteration table and order table.

Version 3 added `order_table`, a `u8` after the session model that says where the venue's resting orders live: `POLARIS_ORDER_TABLE_ADAPTER` (0), `POLARIS_ORDER_TABLE_PER_INSTRUMENT` (1) or `POLARIS_ORDER_TABLE_PER_VENUE` (2). [[crates/plugin/src/host.rs#read_venue]] maps it to `OrderTable` in [[crates/plugin/src/host.rs#PluginVenue]] and refuses any other value with `PluginError::Invalid`. A version 3 host refuses a version 2 plugin by its version, as its `polaris_venue` is 8 bytes shorter.

Version 2 added the table: `iterations` points at `iteration_count` entries of [[crates/plugin/src/abi.rs#PolarisIteration]] (id, effective date, document label), oldest first. A version 2 host refuses a version 1 plugin, whose `polaris_venue` is 16 bytes shorter. [[crates/plugin/src/host.rs#read_iterations]] refuses an empty table, an id that is 0 or not above the one before it, an effective date that is not after the one set before it, and a label that is NULL or not UTF-8. The datafeed takes 0 as unresolved and the last entry as the newest, and looks a capture date up from the end of the table ([[session#Document iteration]]). The host copies the entries into the `Vec<Iteration>` of [[crates/plugin/src/host.rs#PluginVenue]], so that type and `Plugin` are `Clone` and not `Copy`. `is_live` does not cross the ABI, so a plugin venue's message types are not checked against the iteration.

The host takes them once, before any adapter exists, as the tap and replay need them early ([[session#Config-driven venue selection]]). The streams are the adapter's `VenueAdapter::streams` in their order, so the first is the stream whose trades feed the session's bars. `create` takes NUL-terminated UTF-8 JSON: an object whose `venue_id` and `session_midnight_ns` the host sets from its deployment config and whose `iteration` is the id the session resolved, plus any key the plugin documents. [[crates/plugin/src/host.rs#Plugin#create]] refuses an adapter whose session model differs from the venue's.

## Strings and records

Strings and arrays a plugin hands out sit in its static storage while its library is loaded. The host does not unload a plugin library, so it reads them as `'static`.

`drain` hands out a pointer to an array of `polaris_record` and a count. The array and the record bytes belong to the handle and stay valid until the next `feed`, `drain` or `destroy` on it, which the header states. The export keeps two vectors per handle and reuses them: the events, which each `feed` drains from the adapter at once, and one record per event. `feed` writes a record's length and the stream of its frame. `drain` sets the pointers into the events, because a feed can move them. No record costs an allocation once the vectors have grown. The host copies each record out before its next call.

## Export

[[crates/plugin/src/export.rs#vtable]] builds the vtable from an `Export` impl, and the `export_adapter!` macro writes that impl and the `#[unsafe(no_mangle)]` entry from an adapter type, a `Venue` and a config decoder.

`Venue` holds the venue's strings as `&'static CStr` and its order table as `OrderTable`, which the `venue` entry converts at compile time; a variant this ABI version has no value for stops the plugin's build. The macro copies a zoned session's zone name into a NUL-terminated array at compile time, since `SessionModel` holds it as a `&'static str`. It does the same for the iteration table: [[crates/plugin/src/export.rs#doc_versions]] packs the labels into one buffer, each with its NUL, and [[crates/plugin/src/export.rs#c_iterations]] builds the C entries that point into it, so a generated module's `ITERATIONS` goes into `Venue` as it is. An empty table or a label with a NUL byte stops the plugin's build. Each entry checks its pointers for NULL, runs its body under `catch_unwind`, and poisons the handle when the body panics: every later call on it returns `POLARIS_PLUGIN_ERR_PANIC`, and `destroy` still frees it, as `polaris-datafeed-ffi` does for a feed handle ([[c-abi#Panics and the ffi profile]]).

The `complete` entry rebuilds the host's records into a vector the handle keeps for the call, with the same checks the host runs on drained records, calls the adapter's `complete` at index 0, and copies each record's bytes back over the host's copy. It returns `POLARIS_PLUGIN_ERR_NULL` for a NULL pointer, a record it cannot rebuild, or an adapter that changed a record's length.

## Host wrapper

[[crates/plugin/src/host.rs#PluginAdapter]] is one plugin adapter as a `DynAdapter`. It reads the record types and session model once at create, calls the plugin per `feed` and per `drain`, and frees the handle on drop.

`Plugin::new` also refuses a misaligned vtable and one with a NULL entry other than `complete`, then copies the nine required entries into non-optional function pointers, so no later call checks for a missing one. `complete` stays an `Option`, checked once per call.

Every drained record goes through [[crates/plugin/src/host/decode.rs#push_event]] before it becomes a `MarketEvent`: the rtype must name a variant, the length must equal that record's size and its header's `length` words, and every enum field must hold one of its variants. A list of each enum's variants in an exhaustive match stops the build when md-events adds one. A record that fails, or a NULL or misaligned array, faults the adapter, so a bad record from a plugin is an error and never undefined behavior. The wrapper is `!Send`, as a handle stays on the thread that created it. [[crates/plugin/src/host.rs#Plugin]] is `Sync`, so safe host code can call `create` on several threads at once. The header says that `polaris_adapter_entry`, `venue` and `create` may be called from any thread and that calls which do not share a handle may overlap, so a plugin guards any other state they share.

### Faults into the session

A plugin status other than success, or a record the host cannot rebuild, sets the adapter's fault, which `DynAdapter::fault` reports as a typed `AdapterFault`.

`Panicked` comes from `POLARIS_PLUGIN_ERR_PANIC`, `MalformedRecord` from a record that fails the checks, and `Status` from any other status. The first fault stays. After it the wrapper ignores every feed, drain and anchor, and `stats` returns zero counters once the plugin fails it. `DynAdapter::fault` defaults to `None`, so every in-tree adapter is unchanged. The session runner checks it once per frame batch, after feeding the batch and before routing it, and ends the session with `SessionError::Adapter`: the events drained before the fault route and publish first ([[tests#Two-stream test adapter#Adapter fault ends the session]]). `DynAdapter::stats` returns `AdapterStats` by value, because the wrapper copies the counters out of the plugin on each call and has none of its own to lend.

## Panics and the ffi profile

Catching a panic needs `panic = "unwind"`. Built with `abort`, as the workspace `release` profile sets, a plugin panic ends the host process.

Cargo reads profiles only from the root of the workspace it builds. A plugin in this workspace builds with the root `ffi` profile, which inherits `release` and unwinds; a plugin in another repository defines such a profile in its own root manifest. The header states the need on `POLARIS_PLUGIN_ERR_PANIC`, and the crate README gives the profile and the build command.

## Header

The plugin ABI is part of the generated `polaris_abi.h` of `polaris-datafeed-ffi`, under the same drift gate as the embedding API ([[tests#C ABI from a C host#Header drift]]).

cbindgen reads this crate's `src/abi.rs` beside `polaris-datafeed-ffi`'s `src/lib.rs`, and the config lists the vtable, the entry type and the record header, which no embedding function reaches. `polaris_record_header` is the C view of md-events `RecordHeader`. [[crates/plugin/src/abi.rs#PolarisRecordHeader]] const-asserts its size and every field offset against `RecordHeader` in Rust, and the header closes with a typedef whose array size is negative unless `sizeof(polaris_record_header)` is 56. C99 has no `_Static_assert`, and the typedef compiles under GCC, Clang and MSVC in the strict modes of [[tests#C ABI from a C host#C harness]]. cbindgen writes its trailer after its own include guard, and C99 refuses a typedef defined twice, so the config writes the guard by hand around the check.

## Tests

The library tests run the export and the host wrapper over a test plugin of the test binary itself, and an integration test runs NASDAQ through both against the native adapter.

The test plugin's adapter emits one `Control` per frame on two streams, declares a zoned session with a weekend closure and a per-venue order table, panics on the payload `panic`, and emits a record whose header length is 0 on the payload `bad`. Its `complete` writes the side of the `Mbo` it gets into the aggressor of each `Trade` after it, and panics on one order id. Its entry symbol exists only in the test binary. CI runs the library tests under Miri in the `miri-datafeed-ffi` job: they call the entries from Rust, with no dlopen and no C.

### Record rebuild

Each of the ten `MarketEvent` record types, built as bytes with a pattern and valid enum values, rebuilds into an event whose own bytes equal the image.

[[crates/plugin/src/host/decode/tests.rs#each_record_type_rebuilds_byte_for_byte]] fails when an rtype maps to the wrong record or size. `a_record_of_another_length_or_rtype_is_refused` refuses a record one word short, one word long with its header agreeing, a header length one word short, a derived record type and slices too short for a header.

### Enum fields are checked

Every enum field of every record type, set to a value of no variant, makes the record refused.

[[crates/plugin/src/host/decode/tests.rs#an_enum_field_outside_its_variants_is_refused]] fails when a check is missing from the decoder, which would otherwise read an invalid enum into a typed record.

### Drain buffer

A drain hands out the records of every frame fed since the last drain, each with its frame's stream, and a second drain hands out none.

[[crates/plugin/src/tests.rs#a_drain_hands_out_the_frames_fed_since_the_last_one]] feeds streams 0, 1 and an undeclared 2, then drains, drains again, feeds once more and drains. `a_drain_after_the_buffer_grew_hands_out_every_record` feeds 40 frames on alternating streams before one drain, which moves the event buffer several times, so a record pointed into it during a feed would dangle. Miri reports that as undefined behavior. The venue and session conversion cases sit beside it: `the_venue_and_session_cross_as_declared` and `every_session_model_crosses_unchanged`, which also refuses an unknown roll or closure code and a zone other than the declared one.

### Panic poisons the handle

A panic inside `feed` returns `POLARIS_PLUGIN_ERR_PANIC`, every later call on the handle returns it too, and `destroy` still frees it.

[[crates/plugin/src/tests.rs#a_panic_poisons_the_handle]] calls the raw entries. Without `catch_unwind` the test aborts, and without the poison flag the next feed returns success.

### Faults reach the host adapter

Through the host wrapper, a panic and a malformed record each set the typed fault after the events drained before them, and nothing is emitted after it.

[[crates/plugin/src/tests.rs#a_panic_faults_the_host_adapter]] expects `AdapterFault::Panicked` and zero counters from the poisoned handle, and `a_malformed_record_faults_the_host_adapter` expects `MalformedRecord` with the `Control` rtype and length after one good event. `a_later_failure_keeps_the_first_fault` swaps in a `stats` entry that returns an unknown status, and after a malformed record expects zero counters and the `MalformedRecord` fault, not the later `Status`. `the_host_adapter_runs_the_plugin_adapter` checks the events, counters and anchor against the same adapter run natively, `null_pointers_return_the_null_status` passes NULL to every pointer argument, and `a_refused_config_returns_the_config_status` refuses invalid and non-UTF-8 configs.

### Version checked first

A vtable of another ABI version is refused with both versions named, before any other field is read.

[[crates/plugin/src/tests.rs#another_abi_version_is_refused_before_any_entry_is_read]] passes a full-size vtable with every entry NULL, so a host that checked entries first would report a missing entry, and a vtable of four bytes, the version alone, on which Miri reports a host that forms a reference to this version's layout. It also passes a bare version 1, the ABI before the iteration table, and a bare version 2, the ABI before `complete` and the order table. `an_unusable_vtable_is_refused_at_load` expects `Invalid` for a NULL and a misaligned vtable and `MissingEntry` for a NULL `destroy`.

### Iteration table

The host reads the table a plugin declares entry for entry, and refuses at load a table the datafeed cannot resolve from.

`the_venue_and_session_cross_as_declared` declares three iterations whose labels differ in length, so a C entry that points at the wrong offset of the label buffer reads another text. [[crates/plugin/src/tests.rs#an_iteration_table_the_host_cannot_resolve_from_is_refused]] swaps the venue entry for ones that hand out no entries, an id 0, a repeated id, a NULL label, a date earlier than the one before it and a repeated date. [[crates/plugin/src/tests.rs#polaris_venue_layout_pin]] pins the size of `polaris_venue` and `polaris_iteration` and the offsets of their fields on a 64-bit target, with the ABI version beside them.

### Complete crosses the ABI

A `complete` call through the raw entry and through the host wrapper rewrites the records after the marked one as the adapter does natively.

[[crates/plugin/src/tests.rs#complete_rewrites_the_records_after_the_marked_one]] compares the records the raw entry writes back with the adapter's own `complete` on the same events, and fails when the export does not copy its result back. `the_host_adapter_completes_through_the_plugin` passes five records and expects the first three completed and the rest unchanged, and a span cut by a `Control` after the marked record unchanged. `a_panicking_complete_poisons_the_handle` expects `POLARIS_PLUGIN_ERR_PANIC` and a poisoned handle, and `a_record_whose_type_changed_faults_the_host_adapter` swaps in an entry that writes a valid `Fill`, the same size, over the `Mbo` and expects `MalformedRecord` with the events untouched. `an_order_table_outside_the_abi_is_refused` swaps in a venue entry that declares 3. `polaris_venue_layout_pin` pins the order table's offset, the `complete` slot last in the vtable and both sizes.

### NASDAQ parity

The NASDAQ adapter exported through `export_adapter!` and run through `PluginAdapter` emits and completes the same events, counters, record types and session as the same adapter boxed as a native `DynAdapter`.

[[crates/plugin/tests/nasdaq_plugin.rs#nasdaq_through_the_plugin_matches_the_native_adapter]] feeds the venue crate's ITCH prefix fixture (14,348 frames of definitions, trading states and a system event), then the order-book reference fixture's 34 book messages, and sets a New York anchor on both adapters between them. Each adapter's records go through its own `OrderIndex` and its `complete`, the plugin's across the ABI, with the test's `drain_completed` helper. It compares every event in order and requires every frame decoded, order events present and a trade whose aggressor `complete` set.

## Bench

`benches/plugin_path.rs` times NASDAQ in ns per record three ways: the native boxed adapter, the export in the bench binary, and the export in a loaded library. The 33 rounds alternate which pass goes first.

Each pass feeds one frame and drains it into a reused vector, as the session runner does. All three go through one function that is never inlined, so no pass resolves its dynamic calls at compile time. The order-book reference fixture, repeated 1,000 times, and the ITCH prefix fixture run apart. The output is each pass's median and the median paired difference of both plugin passes from the native one. The loaded pass opens the `plugin_bench_nasdaq` example, which `cargo bench` does not build. The README has the command that builds it, with the `ffi` profile that a plugin ships with. Both plugin passes add an indirect call per feed and per drain, the plugin's copy of each event into its handle, and the host's checks and rebuild.

Seven runs on `m4pro-macos` on AC power (2026-12-01), built with the `ffi` profile:

- Order-book reference, 39,000 records per pass: native 30.67 to 31.26 ns, loaded 37.72 to 38.71 (paired difference +6.76 to +7.19), in process 39.31 to 39.96 (+8.50 to +9.04).
- ITCH prefix, 14,348 records per pass: native 137.48 to 138.79 ns, loaded 146.13 to 148.63 (+8.57 to +10.88), in process 147.93 to 149.97 (+10.41 to +11.22).

The loaded library was no slower than the in-process export in any order-book run, and slower in two of the seven ITCH prefix runs. The bench does not split the added cost between the calls, the plugin's copy and the host's checks and rebuild.
