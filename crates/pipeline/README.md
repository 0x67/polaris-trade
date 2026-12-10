# polaris-pipeline

The contracts between a venue feed and its consumers. The crate has the ingest trait a live client or a replay container implements, the venue-adapter trait that turns wire bytes into normalized events, the output trait with the sequencer that stamps egress time and sequence, the instrument and participant registries, effective-dated venue config, and the coverage matrix. It builds on `polaris-events` for the record types.

The package is `polaris-pipeline` and the library is imported as `md_pipeline`.

The API reference is the workspace rustdoc at https://0x67.github.io/polaris-trade/. Architecture notes are in `lat.md/pipeline.md` at the repository root.

## Usage

The entry points, in the order a venue adapter and its embedder meet them:

1. `IngestSource` yields `IngestFrame`s through `recv_batch(&mut Vec<Frame>, max)`. A frame has `payload`, `ts_recv`, `stream` (a `StreamId`) and `venue_seq`, which defaults to `0`. `Ok(0)` means nothing is ready, `IngestError::PoolExhausted` is backpressure, and `IngestError::Closed` ends the source.
2. `VenueAdapter` is the trait a venue implements. It has an associated `Config`, `new`, `streams`, `coverage` and `record_types`, then `session`, `feed`, `drain`, `stats` and `set_session_anchor`. `feed` takes one frame's stream, payload, `ts_recv` and `venue_seq`. `drain` returns the pending `MarketEvent`s. `set_session_anchor` has an empty default.
3. `DynAdapter` is the erased form of the same calls, blanket-implemented for every `VenueAdapter`, for a registry or plugin loader. `drain_into` appends to a caller-owned vector, and `fault` returns an `AdapterFault` when an adapter has stopped.
4. `AdapterStats` holds the per-frame counters `decoded`, `unknown_kind` and `malformed`.
5. `Coverage` and `CoverageMatrix` record, per wire kind, whether a kind is decoded, applied to the book and fed to a derived view. `Coverage::REFERENCE`, `Coverage::BOOK_AND_DERIVED` and `Coverage::TAPE_ONLY` are the presets, and `matches_dispatch` compares the decoded set with the adapter's dispatch arms.
6. `SessionModel` declares a trading day with a `RollModel` and a `ClosureModel`. `resolve_anchor` gives the epoch-nanosecond anchor for a `yyyymmdd` session date, and a runner passes it to the adapter with `set_session_anchor` at session open and at each date roll. Zone offsets come from a `TzResolver`: `NoTzdb` answers every lookup with `None`, and `BundledTzdb` needs the `tz` feature.
7. `InstrumentRegistry` assigns an `InstrumentId` per (venue, symbol, board) from a `DefinitionEvent` with `upsert`, and looks it up by native id and time with `resolve` or by symbol with `resolve_symbol`. `ParticipantRegistry` does the same for participants, keyed on the alpha broker code.
8. `VersionedConfig<T>::load` takes effective-dated versions and a `Vocabulary`, and refuses an empty list, overlap, an interior gap or a token the vocabulary does not allow. `at` returns the version effective on a trade date. Payload types implement `DeclaresVocabulary`; `TierTable`, `BoardMap`, `StatusFlagVocab` and `IndexComposition` are the ready-made ones.
9. `EgressSequencer<S, C>` wraps an `OutputSink` and an `EgressClock` (`SystemClock` or `VirtualClock`). `publish(stream, &mut header, body)` stamps `ts_egress` and the 1-based `egress_seq` for the stream, then hands the sink a `RecordRef`. The counter advances only when the sink returns `Ok(())`, so a retry after `SinkError::Full` reuses the same sequence.
10. `MarketEvent` is what an adapter emits. `as_record_ref` and `as_bytes` borrow it in the forms a sink and a plugin take.

## Features

| Feature | Default | Enables |
| --- | --- | --- |
| `tz` | off | `BundledTzdb`, a `TzResolver` backed by the IANA database bundled in `jiff-tzdb`, for `DailyZoned` sessions |
| `testing` | off | the `ingest::testing` module and the `adapter::testing` module, both described below |

Without `tz` no zone database is linked, and continuous and fixed-offset sessions still resolve.

## Conformance suites

An adapter crate enables `testing` in its dev-dependencies and calls the suites from its own tests.

1. `adapter::testing::assert_adapter_contract::<A>(&config, &frames)` runs the ten `AdapterCase`s of the `VenueAdapter` contract against an adapter. `run_adapter_contract` returns the per-case `AdapterConformanceReport` instead of panicking. The caller supplies `ContractFrames`: decodable `SampleFrame`s labelled with their wire kind, plus unknown-kind frames.
2. `adapter::testing::assert_fixture_parity::<A>(config, dir)` replays `dir/frames.txt` through a fresh adapter and compares the rendered output with `dir/expected.txt`, failing at the first differing line. Each `frames.txt` line is `<stream> <ts_recv> <venue_seq> <payload hex>`, with `-` for an empty payload and `#` for a comment. Running the test with `POLARIS_REWRITE_EXPECTED=1` rewrites `expected.txt`.
3. `ingest::testing::run_ingest_source` checks an `IngestSource` against four `IngestCase`s, built per case from a `ScenarioSpec`. `run_ingest_cases` runs a chosen subset, for a source with no frame pool. `MockSource` is the reference implementation.

## Testing

```bash
cargo nextest run -p polaris-pipeline --features testing,tz
```

## License

Dual-licensed under either [MIT](../../LICENSE-MIT) or
[Apache 2.0](../../LICENSE-APACHE), at your option.
