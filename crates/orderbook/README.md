# polaris-orderbook

Venue-agnostic order book engine. It rebuilds books from the normalized `polaris-events` records (`Mbo` order events and `Level` price-level events), and it computes derived views (MBP10 depth, BBO, a running VWAP and OHLCV bars) from the book it has built. All venue-specific behavior enters through one trait, so adding a venue does not edit the engine. The same code path serves the vendor side and downstream reconstruction, so both produce the same books and views.

The package is `polaris-orderbook` and the library is imported as `orderbook_engine`.

The API reference is the workspace rustdoc at https://0x67.github.io/polaris-trade/ . Architecture notes are in `lat.md/orderbook.md` at the repository root.

## Usage

Apply the event to the book first, then derive from it.

1. `BookEngine::new(policy)` builds an engine over a `VenuePolicy`. `BookEngine::with_hasher` takes a caller-chosen `BuildHasher`, and the level container is a type parameter (`SoaLevelBook` by default, `BTreeLevelBook` as the other).
2. `BookEngine::apply_mbo` applies one `Mbo` event. `apply_level` applies one `Level` event, and `clear` empties an instrument. Each returns a `BookOutcome`.
3. `BookOutcome` has the fields `result` (an `ApplyResult`: `Applied`, `UnknownOrder` or `Dropped`), `tape` (the event is eligible for tape, volume and OHLCV), `snapshot` (set while the instrument is in snapshot mode) and `suspect` (the policy flagged the event; the caller sets the `SUSPECT` header flag).
4. `set_state` gives the engine an instrument's `TradingState`, and `begin_snapshot` and `end_snapshot` mark the span in which records apply as snapshot-derived.
5. `best`, `order_count` and `queue_position` read the book. The `BookDepth` trait (implemented by `BookEngine`) returns the top `(price, qty, count)` rows per side through `top_levels`.
6. `reserve_orders` sizes the order slot pool up front, and `prefetch_mbo` warms the memory an upcoming `apply_mbo` touches.
7. `DeriveEngine` reads depth off an already-updated book. `apply_mbo`, `apply_mbo_batch` and `apply_level` return a `BookDerive` with an optional `Mbp10` and `Bbo`. `apply_trade` updates the running VWAP and returns a `TradeDerive` with `tape` and `vwap`. `apply_trade_break` reverses a print's VWAP contribution, given its price, quantity and instrument.
8. `OhlcvEngine::new` takes the bucket widths in nanoseconds. `apply_trade` returns the bars that closed, `advance` closes bars on an event-time watermark, `flush_all` closes the rest at stream end, `apply_trade_break` reverses a trade's volume, value and count, and `open_bar` reads a bar still open.
9. `StatusMachine::apply` records an instrument's new `TradingState` and returns a `Transition`, which answers `is_halt_entry`, `is_halt_exit`, `is_session_open` and `is_session_close`.

A depth level with no resting orders on a side has its price set to `i64::MAX`, with size and count `0`.

## Venue policy

`VenuePolicy` has four hooks. The engine has no venue conditionals of its own.

1. `book_gate(state, action)` returns a `Gate` before an order event is applied. `Accept` applies it, `Drop` refuses it (`ApplyResult::Dropped`), and `Flag` applies it and marks the outcome `suspect`.
2. `purposes(board)` returns the `PurposeSet` a board serves: `BOOK`, `OHLCV`, `CHART`, `TAPE` and `RANKINGS`. The caller passes the set to the derive engines, where `BOOK` decides whether depth and BBO are built, `TAPE` whether the running VWAP updates, and `OHLCV` whether bars are fed. `BoardPurposeMap` is a table from `BoardId` to `PurposeSet` with a default for unlisted boards.
3. `tape_gate(printable, action)` decides whether an execution goes on the tape. A fill against an order the book never held stays off it, whatever the policy says.
4. `on_trade_break(kind)` returns a `BreakScope`: `None`, `AggregatesOnly` or `BookAndAggregates`.

## Features

| Feature | Default | Enables |
| --- | --- | --- |
| `testing` | no | Read-only audit accessors on `BookEngine` (`order_state`, `level_state`, `instrument_order_count`) and the `AuditOrderState` and `AuditLevelState` types. |

## Testing

```bash
cargo nextest run -p polaris-orderbook
cargo bench -p polaris-orderbook --bench book_ops -- --test
```

The second command smoke-runs the `book_ops` benchmark. `derive_ops` is the other bench target.

## License

Dual-licensed under either [MIT](../../LICENSE-MIT) or
[Apache 2.0](../../LICENSE-APACHE), at your option.
