# polaris-venue-binance

Venue adapter for Binance Spot. It reads the public websocket JSON feed and the REST depth snapshot of one symbol and emits normalized `polaris-events` records through the `polaris-pipeline` `VenueAdapter` seam. The crate has no HTTP client. The caller fetches the snapshot and passes the body in as a frame.

The package is `polaris-venue-binance` and the library is imported as `venue_binance`.

## Usage

1. `BinanceAdapter` implements `VenueAdapter`. `feed` takes one frame, `drain` returns the records it produced, and `stats` returns the decoded, unknown and malformed counters.
2. `Config` holds the `VenueId` and the one `Symbol` the adapter serves.
3. `Symbol::new` accepts 1 to 20 uppercase ASCII letters and digits, such as `BTCUSDT`, and returns `InvalidSymbol` otherwise.
4. `MARKET_STREAM` (id 0) carries raw websocket payloads, not the combined-stream wrapper. `SNAPSHOT_STREAM` (id 1) carries the body of `GET /api/v3/depth`.
5. `needs_snapshot` is true while the adapter holds diffs back for lack of a snapshot. The caller fetches one and feeds it on `SNAPSHOT_STREAM`.

The coverage keys are `KIND_DEPTH_UPDATE`, `KIND_TRADE` and `KIND_SNAPSHOT`. The API reference is the workspace rustdoc at https://0x67.github.io/polaris-trade/ .

## Records

1. `depthUpdate` becomes `Level` records. A size of zero is `LevelAction::Delete` and any other size is `LevelAction::Change`. `ts_event` is the event time `E`.
2. `trade` becomes `Trade`. `t` is `trade_ref`, `T` is `ts_event`, and `m` true makes the aggressor `Side::Ask`.
3. A REST snapshot becomes the sequence in the next section. It has no time field. Each record takes `ts_recv` as `ts_event`.
4. The first record on the symbol is preceded by a `Definition` with `AssetClass::Spot` and `qty_scale` `-8`.
5. Any other event type, a command reply or a REST error body counts as `unknown_kind`.

`record_types` lists `Level`, `Trade`, `Control` and `Definition`. The session is `RollModel::Continuous` with `ClosureModel::None`. Prices are fixed point at `1e-9` and sizes at `1e-8`, and no value passes through `f64`. A frame that is not JSON, has the wrong structure, names another symbol, or holds a value outside its range or finer than its grid counts as `malformed` and leaves the adapter state as it was.

## Snapshot and resync

The adapter follows Binance's procedure for a local order book. It buffers diffs (at most 8192, oldest dropped first) until a snapshot joins them, then replays the diffs after the snapshot.

1. A snapshot too old for the first buffered diff doesn't produce any record, and `needs_snapshot` remains true.
2. A snapshot that joins emits `Control{SnapshotBegin}`, one `Level{Clear}`, the snapshot levels as `New` flagged `SNAPSHOT`, and `Control{SnapshotEnd}`. The `aux` of both controls is `lastUpdateId`. The buffered diffs then replay.
3. The adapter ignores a snapshot fed before any diff is buffered, and one below the live book's last id.
4. A live diff whose first id skips past the book's last id plus one emits `Control{GapDetected}` with `aux` the count of missing ids. The adapter then buffers again and waits for the next snapshot. Trades keep flowing.

A skip in `venue_seq` flags `GAP_SUSPECT` on the records of the next frame that emits one, per stream.

## Testing

```bash
cargo nextest run -p polaris-venue-binance
cargo bench -p polaris-venue-binance --bench decode
```

1. `tests/adapter_contract.rs` runs the shared adapter contract.
2. `tests/parity.rs` replays `tests/fixtures/session` (frames recorded from the public feed on 2026-11-25, with `frames.jsonl`, `frames.txt` and `expected.txt`) and compares the records with `expected.txt`.
3. `tests/resync.rs` covers gap resync against an uninterrupted book, stale and early snapshots, the buffer bound, mapping rules and malformed frames.

Architecture notes are in `lat.md/venues/binance.md` at the repository root.

## License

Dual-licensed under either [MIT](../../../LICENSE-MIT) or
[Apache 2.0](../../../LICENSE-APACHE), at your option.
