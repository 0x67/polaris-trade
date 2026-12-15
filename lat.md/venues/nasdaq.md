# nasdaq

NASDAQ venue crate `crates/venues/nasdaq` (package `polaris-venue-nasdaq`, lib `proto_nasdaq`): generated `itch_v5` and `ouch_v5` modules plus the hand-written venue adapter behind the `adapter` feature.

`itch_v5` is TotalView-ITCH 5.0 (23 kinds, u48 timestamps). `ouch_v5` is OUCH 5.0 order entry (25 directional kinds, TLV appendages). Both are emitted by [[codegen]] from `schemas/nasdaq/` and drift-gated. The crate's capture feed id is [[crates/venues/nasdaq/src/lib.rs#FEED_NASDAQ]], see [[mdc#Container header]].

## NASDAQ venue adapter

The one venue adapter in this workspace; [[crates/venues/nasdaq/src/adapter.rs#NasdaqAdapter]] implements the `polaris-pipeline` venue-adapter seam on one stream with a buffer-and-drain shape.

Hand-written, feature-gated behind `adapter` so parser-only and OUCH consumers of `polaris-venue-nasdaq` gain zero extra dependencies. The feature pulls in [[events]], [[orderbook]] and [[pipeline]] as workspace path dependencies.

### Emission contract

`itch_v5::HotVisitor` methods return nothing, so the adapter buffers decoded output for the pipeline to drain, decoupled from any sink.

[[crates/venues/nasdaq/src/adapter.rs#NasdaqAdapter]] pushes into an internal `Vec<MarketEvent>` that [[crates/venues/nasdaq/src/adapter.rs#NasdaqAdapter#drain]] hands to the caller; the whole mapping is unit-testable without a running pipeline. It emits seven of the [[crates/pipeline/src/adapter/event.rs#MarketEvent]] variants: `Definition`, `Mbo`, `Trade`, `Status`, `Imbalance`, `TradeBreak`, `Control`. [[crates/venues/nasdaq/src/adapter.rs#NasdaqAdapter#feed]] classifies each wire frame against `message_type::BYTE_LEN` before dispatch, so a truncated or unknown frame is dropped and counted, never panics.

`feed(stream, payload, ts_recv, venue_seq)` stamps `venue_seq` verbatim onto every record's `RecordHeader.venue_seq` from that one wire frame, replacing the old self-incrementing internal counter. Every venue adapter also compares the incoming value against its own last-seen one and sets `RecordFlags::GAP_SUSPECT` on a skip, something an adapter-invented counter could never detect since it never gaps. The suspicion stays pending until a frame emits a record built by `next_header`, then clears: a skip carried by a frame the adapter drops (malformed, unknown kind), decodes without emitting, or answers with only a `Definition` still flags every header-built record of the next frame that emits one. The last-seen value advances on every frame, dropped ones included, so a clean drop never reads as a gap. Live sources thread the real venue sequence (for example the SoupBinTCP session sequence); replay containers synthesize a 1-based count per stream, see [[replay#Synthetic venue_seq]].

### Kind-to-record mapping

All 23 `itch_v5` kinds map to a normalized record; [[crates/venues/nasdaq/src/adapter.rs#NasdaqAdapter#coverage]] declares which are book-applied/derived versus pure reference.

`S` SystemEvent maps to `Control`; `R` StockDirectory mints/aliases an instrument and emits `Definition`; the status family (`H` StockTradingAction, `Y` RegSHO, `L` MarketParticipantPosition, `V`/`W` MWCB, `K` IPO quoting, `J` LULD collar, `h` OperationalHalt, `N` RPII, `O` DLCR price discovery) maps to `Status` through the superset `TradingState`, with venue-specific detail preserved raw in `venue_reason`; `A`/`F` Add, `E`/`C` Executed (also emits `Trade`, since an execution is both a book fill and a tape print; `Trade.aggressor` is the taker, the side opposite the resting order's), `X` Cancel, and `D` Delete map to one `Mbo`; `U` Replace maps to an old-order `Cancel` followed by a new-order `Add`; `P` Trade and `Q` CrossTrade map to `Trade` (aggressor `None`: `P`'s buy/sell indicator is frozen at `B` since 2014, `Q` carries no side); `B` BrokenTrade maps to `TradeBreak`; `I` NOII maps to `Imbalance`. `coverage(StreamId(0))` is tested against the live dispatch arms, directly and through the seam conformance suite, so "decoded" and "handled" never silently diverge.

### Seam config and session

[[crates/venues/nasdaq/src/adapter.rs#Config]] carries `venue` and `session_midnight_ns`; the adapter declares one stream, `StreamId(0)`, and a New York midnight roll.

`session()` returns `RollModel::DailyZoned { tz: "America/New_York", local_ns: 0 }` with `ClosureModel::None`: New York DST moves the UTC anchor per trade date, so the caller resolves it per date and the adapter only declares the model. `Config.session_midnight_ns` is the initial anchor; `set_session_anchor` replaces it for later frames, so a live runner moves it at each roll. [[crates/venues/nasdaq/tests/adapter_itch_v5.rs#session_anchor_follows_new_york_dst]] resolves anchors through the adapter's own model and puts 09:30 ET at 14:30Z on 2026-03-07 and 13:30Z on 2026-03-09, 47h apart across the spring-forward. A frame on any other stream returns before any state moves. `tests/adapter_contract.rs` runs `assert_adapter_contract` with one zero-filled sample per `BYTE_LEN` kind plus an unknown kind.

### Instrument identity and partial records

`stock_locate` is a daily alias on a minted `(venue, symbol, board=zeroed-default)` key via `InstrumentRegistry`; only `R` StockDirectory emits `Definition`.

Every kind that resends `stock` resolves-or-mints opportunistically without emitting a second `Definition`, and the adapter keeps the instrument minted last for each locate code in a vector of 65,536 entries. The order lifecycle kinds (`E`, `C`, `X`, `D`, `U`) carry only `stock_locate` and take their instrument from that vector; `B` resolves through the registry's alias table. Both fall back to the raw locate code as instrument id when no directory entry or add has minted one yet (isolated unit tests only; a full-day replay always sees `R` first). `timestamp` (u48 ns-since-midnight) adds to the session anchor (the config value or the last `set_session_anchor`) into `ts_event`.

NASDAQ's Executed, Cancel, Delete and Replace messages never resend side, price or attribution; `OrderReplaceView`'s own doc says side, symbol and attribution are not resent. The adapter keeps no order table. `NASDAQ` declares `OrderTable::PerInstrument`, so the session's `InstrumentTableBook` stores the resting orders and fills in what the adapter leaves out ([[session#Venue book choice]], [[orderbook#One-table books]]).

`E` emits a `Fill` with the wire quantity and price 0, `C` a `FillWithPrice` with the wire price, `X` a `Cancel` with the cancelled quantity, and `D` a `Cancel` with `DELETE_ALL`. `U` emits a `Cancel` of the old order with `DELETE_ALL`, then an `Add` of the new one with the wire price and shares and the `INHERIT` mark, both with the same header. Each of these `Mbo` records leaves side `None` and the participant zero for the book ([[events#Partial-record marks]]).

An execution's `Mbo` carries `NEEDS_COMPLETE`, and its `Trade` follows with aggressor `None` and the wire price for `C` or price 0 for `E`. [[crates/venues/nasdaq/src/adapter.rs#NasdaqAdapter#complete]] runs once the book has filled the `Mbo` in: it copies the resting price into an `E` trade and sets the aggressor opposite the resting side on both kinds. For an order the book does not store, the trade keeps price 0 and aggressor `None`.

The datafeed's `make_nasdaq` reserves nothing on the adapter; the config's `order_capacity` sizes the session book's slot pool. Code that drains the adapter without a book fills its records with `OrderIndex` and `complete`. `tests/support/completed.rs` does that for the adapter tests that read filled-in fields, and `delete_and_replace_leave_the_adapter_partial` checks the partial shape the adapter itself emits.

### Parity fixture

`tests/fixtures/nasdaq_itch_v5_prefix.bin` is a checked-in 524320-byte prefix of a public NASDAQ TotalView-ITCH 5.0 sample file for 2026-05-18.

14348 whole `[len:u16 BE][message]` frames (`S`=1, `R`=10473, `H`=1937, `Y`=1937). [[crates/venues/nasdaq/tests/adapter_itch_v5.rs]] replays it through `polaris-replay`'s `BinaryFileReplay` as a normal (non-`#[ignore]`) test and asserts zero unknown-kind and zero malformed counts. A separate `#[ignore]`-gated full-day test (env `NASDAQ_ITCH_SAMPLE`) is documented for the operator to run against a real `.gz` capture.
