# Order book engine

The `polaris-orderbook` crate reconstructs books from normalized events and derives views. The same code path runs vendor-side and downstream, so reconstructions stay bit-identical. Venue behavior enters only through a policy trait.

## Book mechanics

Each (instrument, side) has one book entry holding its price-level container and an order map keyed by order id, which collapses every venue's id scoping. An order event hashes its instrument side once and finds both there. See [[crates/orderbook/src/engine.rs#BookEngine]].

Resting orders live in pooled reusable slots. The side's order map finds them, while intrusive `prev`/`next` links form each price level's time-priority chain. The chain's head and tail slots are folded into the level container beside the aggregate, so one price lookup yields both depth and queue endpoints and there is no separate per-level queue map. Modify unlinks and appends at the tail with a fresh sequence, making priority loss observable through `queue_position`. Links are 4-byte NonZero slot indices (plus-one encoding) and freed slots keep stale bytes rather than an occupancy tag, pinning a pooled order at 32 bytes, two per cache line on the unlink chase; a layout test guards the size.
The read-only `prefetch_mbo` probe on [[crates/orderbook/src/engine.rs#BookEngine]] warms an event's book entry, order-map bucket, pooled order, and one end of the side's ladder so sessions can issue it a few records ahead of the apply and pay those misses behind other work.

Non-printable executions mutate the book but stay off the tape. Reset clears an instrument atomically and flags records snapshot-derived until live handoff. A `Level` with `LevelAction::Clear` and `Side::None` goes through the same clear: both sides and every resting order of the instrument go, an order an add rested with `Side::None` included, so the `Action::Reset` record the derive engine builds from it has zero depth rows. With `Side::Bid` or `Side::Ask` it empties that side only, its levels and its resting orders, and the derived record still carries `Action::Reset` with the other side's depth. A resync (clear, then the fresh ladder) leaves the same book and derived depth as a build from that ladder alone. Price limits are published as stats, never enforced by the engine.

`reserve_orders` sizes the slot pool for a resting order count up front. The order maps grow as orders arrive, and since each holds one side of one instrument, a rehash moves that side's orders only, never the whole market's.

A clear removes the side's book entry and returns its orders' slots to the pool in one sequential pass over its order map, so it never erases keys one by one from a market-wide map. A venue that wipes every book at once, such as at the start of an auction, pays one pass over each book's orders.

The pre-book gate's three [[crates/orderbook/src/policy.rs#Gate]] outcomes are: `Drop` refuses the event, `Accept` applies it normally, `Flag` applies it through the same path as `Accept` but marks `BookOutcome.suspect`, for the caller to OR the `SUSPECT` provenance bit onto the header. Tape eligibility is gated on `ApplyResult::Applied`, so a fill against an order id the book never held (`UnknownOrder`) never reaches the tape even when the policy would otherwise allow it.

## Policy seam

All venue-specific behavior is a hook on [[crates/orderbook/src/policy.rs#VenuePolicy]]: the pre-book gate, board-to-purpose routing, the tape gate, and trade-break scope. The mechanical core carries zero venue conditionals, so adding a venue never edits engine internals.

## Level container

The price-level container is chosen by benchmark: a sorted struct-of-arrays and a BTree variant both live behind [[crates/orderbook/src/level.rs#LevelBook]] until measured. SoA is the current default; the two agree on every result and differ only in cost.

Each level carries its resting order count alongside aggregate quantity, so mbp-10 depth reads `(price, qty, count)` straight off the book with no second aggregation. `add` joins one order (count +1), `reduce(remove_order)` drops one when it fully leaves (a partial fill leaves the count), and `top_n` returns the top rows highest-bid / lowest-ask first. `BookEngine` exposes this depth through [[crates/orderbook/src/engine.rs#BookDepth]].

Each level also carries its FIFO chain endpoints (head/tail slots), read and written by price through `queue_ends` / `set_queue_ends`, so the engine finds a level's time-priority chain with the same lookup that finds its aggregate. The container owns only the two endpoints; the engine still owns the per-order `slots` links. Endpoints vanish with the level when `reduce`/`set` drops it at qty 0, so no stale endpoint outlives its aggregate.

The SoA container sorts its rows by a key, which is the price on a bid book and the bitwise-inverted price on an ask book. `BookEngine` builds each side's container through `LevelBook::for_side`. The touch is then the last row on both sides, and adding or dropping a level near it moves few rows; sorted by plain price, an ask book kept its touch at row 0 and shifted every level of the side on each insert or removal there. Chain ends are `u32` slot plus one, a third of the size of an `Option<usize>`, which shortens each move further. A container built with `default()` keys by price and still answers both sides correctly, with the longer moves.

Adapter coverage is tracked separately from book handling by the pipeline `CoverageMatrix`, so "decoded" is never conflated with "handled".

## Hasher and storage benchmark

The book engine accepts a caller-selected `BuildHasher` for its order and level maps; `FxBuildHasher` is the default selected by the local release benchmark, while `RandomState` remains available for comparison.

The derive engine keeps only the running vwap map, so its hasher no longer touches any book path.

On the 2026-07-13 M4 Pro run, `book_ops` measured std/SoA 136.7 ns, std/BTree 155.6 ns, Fx/SoA 43.3 ns, and Fx/BTree 40.4 ns per loop iteration. The existing SoA default remains locked by its broader container benchmark; this matrix does not reopen that decision. `derive_ops` was since restructured to time book apply plus depth read off the book, superseding the earlier derive-only hasher numbers.

The same `book_ops` workload measured the Fx pooled-slot plus priority-chain path at 43.3 ns versus 18.5 ns for the old plain-map shape. The chain is retained for observable matching priority and slot reuse; the measured cost is documented rather than hidden.

The atomic replacement benchmark applies a full cancel-plus-add source batch to the book, then derives once off it. `derive_ops` now times that combined book-apply-plus-depth-read path; its numbers are re-measured on the perf box rather than carried from the earlier derive-only shape.

## One-table books

[[crates/orderbook/src/onetable/per_venue.rs#VenueTableBook]] and [[crates/orderbook/src/onetable/per_instrument.rs#InstrumentTableBook]] keep a venue's only order table and write into each order event what its lifecycle messages leave out.

On a venue whose cancels, fills and replaces identify only the order, an adapter otherwise stores every resting order to fill in the side and price before `BookEngine` sees the event, and the book stores each order again. The one-table book takes the partial record the adapter emits (marks in [[events#Partial-record marks]]) and fills in the instrument, side, price, the quantity a `DELETE_ALL` cancel leaves out and a zero participant from the resting order. A record's own nonzero participant stays, `FillWithPrice` keeps its execution price, and `Modify` brings its own price and quantity. An `INHERIT` add takes instrument, side and participant from the order the previous event found. An unknown id answers `UnknownOrder` with `DELETE_ALL` turned into 0 and side `None`, and an `INHERIT` add after it rests on instrument 0 with side `None`, as the adapter-table builds emitted.

`VenueTableBook` is for a venue whose order ids are unique across its instruments: one map from order id to pool slot, and per instrument the ladders and a clear epoch. A `Reset` clears the instrument's ladders and bumps its epoch; each order's tag stores its instrument and the epoch it rested in, so an order from an earlier epoch reads as unknown and leaves the table the next time an event names it. An id the table already stores leaves the book before the new order rests. A lifecycle event hashes the order id once and the instrument once.

`InstrumentTableBook` is for a venue whose lifecycle messages identify the instrument. Each instrument has its ladders and an order map from id to pool slot, with no epoch. The book fills in side, price, quantity and participant, and an `INHERIT` add takes side and participant while the record's instrument stays. A `Reset` removes the instrument's entry and returns its orders' slots to the pool in one pass over its map, and an id the instrument already stores leaves the book before the new order rests.

The fill-in runs before the gate, which reads the filled-in instrument's state; a `Gate::Drop` event comes back filled in and leaves the book unchanged. Both books return `BookEngine`'s outcomes, and their `testing` feature has `BookEngine`'s audit methods (`order_state`, `level_state`, `queue_position`, `instrument_order_count`). `onetable/ladders.rs` has the ladders, the pool and the queue linking, which repeats the engine's with 32-bit slots; an order is 40 bytes.

`onetable::tests::venue_book_matches_engine` and `instrument_book_matches_engine` run 10,000 seeded streams of adds, cancels, fills, modifies, replaces, unknown ids, resets, trades and gate changes through `BookEngine` with complete records and through the one-table book with the partial ones its venue type sends, comparing outcomes, filled records, best prices, depth and audit state after every event. Each fill-in rule has its own test, written once for every one-table book. The `book_model` fuzz target drives both books with the same ops as the engine, and `book_ops` times them on the engine's add and cancel churn.

[[crates/orderbook/src/onetable/index.rs#OrderIndex]] is the order table without a book, for code that drains an adapter and has none. It fills in records as `VenueTableBook` does, from one map keyed by order id whose entries store the instrument, clear epoch, side, price, quantity and participant inline, and it has no gate. Clear epochs sit in a vector indexed by instrument id, since the registry assigns ids upward from 1. A lookup hashes the order id only. `reserve_orders` reserves what it is asked for: a doubled reserve made the index slower than the adapter table it replaces. `onetable::tests::order_index_fills_like_venue_book` runs the venue streams, gate changes left out, through both and requires the same filled records and order count.

## Status machine

[[crates/orderbook/src/status.rs#StatusMachine]] tracks each instrument's current trading state and classifies every applied [[crates/orderbook/src/status.rs#Transition]] (halt entry/exit, session open/close) over the superset `TradingState` enum.

The machine covers three surveyed venue encoding families generically, without a venue conditional: single numeric code, multi-state name-string, and state-plus-reason (market-wide or single-stock circuit breaker). Venue reason detail is never stored here; it rides the wire `Status` record's `venue_reason` field untouched.

## Derive engine

[[crates/orderbook/src/derive/mod.rs#DeriveEngine]] computes mbp-10 depth, bbo, and running vwap for the normalized `Mbo`/`Level`/`Trade` record stream. Depth and bbo are read from the caller's already-applied `BookEngine` through [[crates/orderbook/src/engine.rs#BookDepth]], not a second copy of the ladder.

Only the running vwap lives in the derive engine, since it has no home in the book. The caller applies the event to the book first, then derives.

A derived depth or bbo record copies the source record's venue, instrument, timestamps and venue sequence, and of its flags only `VENUE_CLEAR`, so the empty views built from a venue's own book clear carry it, and a consumer can keep showing its last book through the clear. See [[crates/orderbook/src/derive/mod.rs#derived_header]].

Board-to-purpose routing gates participation: only an instrument whose board carries the `BOOK` purpose feeds depth/bbo, and only `TAPE` feeds the running vwap. [[crates/orderbook/src/derive/ohlcv.rs#OhlcvEngine]] builds multi-resolution OHLCV bars from the same trade stream, gated by the `OHLCV` purpose. Each emitted bar carries its own `resolution` (bucket width in nanoseconds) so it self-describes its interval on the shared `rtype 0x16` stream, where 1m and 1h bars are otherwise indistinguishable. A bar closes on a monotonic event-time watermark (the max `ts_event` seen across the stream): once the watermark passes a bar's boundary it closes, so a bar with no following trade still closes (`advance`), and a close may fire on a foreign instrument's event; `flush_all` closes any still-open bars at stream end. Never wall clock, so replay stays deterministic. The closed record's `ts_event` is the interval open (`bucket_start`), its `ts_recv` the watermark at close. A `TradeBreak` reverses a bar's volume/value/frequency by `break_ref` against retained per-trade history, but never its open/high/low/close.

A depth level with no resting orders on that side pads its price to the normalized null sentinel (`i64::MAX`), never a real price of `0`; size and count stay `0`. `DeriveEngine` reverses its own running vwap accumulator on a trade break too (`apply_trade_break`, caller-supplied price/qty, mirrors `OhlcvEngine`'s pattern) since it keeps no per-trade memo of its own.

`OhlcvEngine` retires a trade's retained history entry once every resolution's bucket it fed has closed naturally (a reverse index from bucket to feeding trades, decremented per close), not only on a trade break. Without this a full session leaks one entry per trade forever; a trade feeding a still-open coarser resolution stays reversible until that bucket closes too.

### Atomic MBO batches

One wire event may normalize into multiple order mutations, so derivation observes the whole source batch before emitting a view.

`crates/orderbook/src/derive/mod.rs::DeriveEngine::apply_mbo_batch` takes the already-applied book and returns one MBP10/BBO pair built from the final row's metadata and the book's final depth. Single-row `apply_mbo` delegates, keeping callers source-compatible aside from the added book argument.

Cross-id replacement is represented as full cancel of the old id followed by add of the new id. Both MBO rows remain visible to L3 consumers, while derived L1/L2 consumers never observe the transient state between them.

### Parity audit surface

Full-depth parity needs read-only inspection beyond MBP10 without exposing mutable engine internals.

The `testing` feature enables `order_state`, `level_state`, and `instrument_order_count`; `BookEngine::queue_position` remains the FIFO check. The one-table books have the same methods behind the same feature, `queue_position` included. Production builds compile no audit observer branch, and the accessors do not mutate state.

### Publishing derived views only on change

The session publishes a full MBP10 and BBO after every MBO segment. Publishing them only when they change is not built; any version must keep every consumer's view correct at every point in the stream.

[[crates/datafeed/src/session.rs#route_mbo_segment]] derives once per source event, and [[crates/datafeed/src/session.rs#publish_book_derive]] publishes both records whether or not the view moved. On the 2020-01-30 NASDAQ day, 12.6% of published MBP10 records and 50.0% of BBO records repeated the instrument's previous one, 45.2 of 285.9 GB of record output. An MBP10 is 480 bytes, so a change at one level resends all ten.

**When to build**

1. With the first consumer that reads the full-rate record stream over a socket, where the bytes cost something.
2. In-process hosts (the C ABI poll, an embedded session, a plugin) pay a copy and no wire, so they gain little.
3. A TUI or a web backend redraws at tens of frames a second and keeps only the latest state on its own side, so it gains nothing.

**Correctness rule**

Let the view at egress position i be an instrument's last MBP10 and BBO at or before i. For every instrument and every position of the full stream, the view a consumer rebuilds from the change-only stream must equal the view it rebuilds from the full stream. Skipping a record that equals the last one published meets this only when:

1. The comparison covers the whole view, keyed by stream and instrument: every depth row with its sizes and counts, the depth count and the `VENUE_CLEAR` flag. A shortcut such as "the change was below level 10" breaks the rule.
2. The first record of each instrument and every `Action::Reset` record are always published.
3. The last-published state lives and resets with the egress sequence. A redial that keeps the `EgressSequencer` keeps it; a new sequence clears it.
4. A skipped record takes no `egress_seq`, so a gap in the sequence still means loss ([[pipeline#Egress]]).
5. A consumer that joins mid-stream gets a full snapshot first, and a quiet stream carries a heartbeat or a time watermark, so silence reads as no change and not as a stalled feed.

**Test before merge**

1. A change-only mode lands with a test that runs the full and change-only streams over the same capture, walks both, and asserts the rebuilt views match at every record of the full stream. The full stream is the reference.
2. Per-level `Level` deltas (80 bytes) in place of MBP10 snapshots would save more. A lost delta leaves the view wrong until a resync, while a lost change-only MBP10 is replaced by the next one, so deltas also need the resync path before they ship.
3. [[broadcast#Sequence store]] and [[broadcast#Client session]] already replay from any sequence, serve late joiners and send heartbeats for SoupBinTCP. A network sink for polaris records can follow the same design.
