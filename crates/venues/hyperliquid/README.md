# polaris-venue-hyperliquid

Venue adapter for the Hyperliquid perpetuals exchange. It reads the public websocket JSON feed and emits normalized `polaris-events` records through the `polaris-pipeline` `VenueAdapter` seam.

The package is `polaris-venue-hyperliquid` and the library is imported as `venue_hyperliquid`.

## Usage

1. `HyperliquidAdapter` implements `VenueAdapter`. `feed` takes one websocket text frame, `drain` returns the records it produced, and `stats` returns the decoded, unknown and malformed counters.
2. `Config` holds the `VenueId`.
3. `STREAM` (id 0) carries every channel of one connection. A frame is `{"channel": ..., "data": ...}`.
4. The coverage keys are `KIND_TRADES`, `KIND_L2_BOOK` and `KIND_ACTIVE_ASSET_CTX`.

The API reference is the workspace rustdoc at https://0x67.github.io/polaris-trade/ .

## Channels and records

1. `trades` becomes `Trade`. `tid` is `trade_ref`, `side` `B` makes the aggressor `Side::Bid`, and `ts_event` is the block time in nanoseconds.
2. `l2Book` becomes `Level` records, described in the next section.
3. `activeAssetCtx` becomes four `Stats` records: `FundingRate` (rate in `aux`), `OpenInterest` (`qty`), `MarkPrice` and `IndexPrice` (the oracle price, in `price`). The message has no time, so `ts_event` is `ts_recv`.
4. `subscriptionResponse`, `pong`, `bbo` and any other channel count as `unknown_kind`.

`record_types` lists `Trade`, `Level`, `Stats` and `Definition`. The public feed has no liquidation or order-level data, and the adapter doesn't emit a record for either. The session is `RollModel::Continuous` with `ClosureModel::None`.

A coin name is the whole instrument key. The first record on a coin is preceded by a `Definition` with `AssetClass::Perpetual` and `qty_scale` `-8`. Names over 20 bytes and spot names (`@<index>` or `BASE/QUOTE`) drop the frame as `malformed` and don't create an instrument.

Prices are fixed point at `1e-9` and sizes at `1e-8`, and no value passes through `f64`. A value outside its range, finer than its grid, negative where it cannot be, or not a plain decimal drops the whole frame as `malformed`. The funding rate is stored in `Stats::aux` as a signed integer at `1e-12`.

## Book pushes

An `l2Book` push holds the whole visible depth and has no sequence number. The adapter has no snapshot or resync step. Each push emits one `Level{Clear}` with side none, then every level as `New` flagged `SNAPSHOT`, bids first, with `level` the zero-based depth. Zero-size levels are skipped and do not count toward `level`. The adapter does not keep a per-coin book. The next push replaces any damage from a lost frame.

A skip in `venue_seq` flags `GAP_SUSPECT` on the records of the next frame that emits a non-`Definition` record.

## Testing

```bash
cargo nextest run -p polaris-venue-hyperliquid
cargo bench -p polaris-venue-hyperliquid --bench decode
```

1. `tests/adapter_contract.rs` runs the shared adapter contract with one frame per channel.
2. `tests/parity.rs` replays `tests/fixtures/session` (BTC frames recorded from the public feed on 2026-11-24, with `frames.jsonl`, `frames.txt` and `expected.txt`) and compares the records with `expected.txt`.
3. `tests/behavior.rs` covers an out-of-range price, book pushes with zero sizes, and spot coin names.
4. Unit tests in `src/codec/tests.rs` cover the price and size conversions.

Architecture notes are in `lat.md/venues/hyperliquid.md` at the repository root.

## License

Dual-licensed under either [MIT](../../../LICENSE-MIT) or
[Apache 2.0](../../../LICENSE-APACHE), at your option.
