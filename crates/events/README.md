# polaris-events

The normalized record contract for market data. Every venue adapter writes these records and every consumer reads them: fixed-layout `#[repr(C)]` structs that open with a shared 56-byte header, without dependencies or venue names in the core.

The package is `polaris-events` and the library is imported as `md_events`.

The record types are generated from `schemas/records/l0_l3.yaml` at the repository root into `src/generated/`, and the C header `include/md_events.h` comes from the same schema. Do not edit either by hand. The hand-written modules hold only the logic layered on the generated data. API reference is the workspace rustdoc at https://0x67.github.io/polaris-trade/ . Architecture notes are in `lat.md/events.md` at the repository root.

## Usage

1. `Record` is the trait every record type implements. `Record::RTYPE` is the record's rtype byte and `Record::header` borrows its `RecordHeader`.
2. `decode_prefix::<T>` reads a `T` from the front of a byte slice and returns it with the record's full length in bytes. A record longer than `T` has its extra tail skipped, so an older reader still decodes a newer record. It returns `None` when the slice is too short. A `Definition` written before its tail was added still decodes, with the tail set to `DefinitionTail::ABSENT`. The input must be a record our own writer produced, since the function does not validate untrusted bytes.
3. `Price` is an `i64` at a scale of 1e-9, and `Price::NULL` (`i64::MAX`) is the only null value. `Price::from_venue` and `Price::try_from_venue` convert a venue integer scaled by the venue's decimals, and `SentinelScheme` names the null encoding the venue uses.
4. `RecordFlags` is the `u16` provenance bitfield in the header. `contains` tests a flag and `with` joins two.
5. `rtype`, `Category` and `REGISTERED` hold the rtype bytes, their category bands, and the list of every rtype this crate defines.

## Record types

| Record | rtype | Size in bytes | Purpose |
| --- | --- | --- | --- |
| `Control` | `0x00` | 72 | Feed lifecycle event; `kind` is a `ControlKind` and `aux` holds kind-specific detail |
| `Mbo` | `0x10` | 96 | Order-level event |
| `Level` | `0x11` | 80 | MBP-native level event |
| `Mbp10` | `0x12` | 480 | Derived depth snapshot: the triggering update plus a 10-level book |
| `Bbo` | `0x13` | 96 | Derived best bid and offer, the top of `Mbp10` |
| `Trade` | `0x14` | 88 | Derived trade print; `trade_ref` is the identity a later `TradeBreak` reverses |
| `TradeBreak` | `0x15` | 72 | Trade cancellation that references a prior trade |
| `Ohlcv` | `0x16` | 120 | Derived bar for one resolution and bucket |
| `Imbalance` | `0x17` | 120 | Auction imbalance; an unavailable price is the null sentinel |
| `Fill` | `0x18` | 96 | Fill-level participant attribution for both sides |
| `Stats` | `0x30` | 88 | Venue statistic, typed by `StatType` |
| `Status` | `0x31` | 80 | Trading-state transition |
| `Definition` | `0x40` | 176 | Point-in-time instrument definition, with a `DefinitionTail` of derivative and FX terms |
| `OrderRequest` | `0x50` | 128 | New, replace or cancel request from a strategy, an operator or a gateway session |
| `OrderEvent` | `0x51` | 136 | One change in an order's life: what happened, the state after it, and why |
| `OrderFill` | `0x52` | 152 | One execution of an order, with commission and liquidity side |
| `RiskDecision` | `0x53` | 104 | A request that a risk check refused or reduced, with the limit and the observed value |
| `Position` | `0x54` | 120 | One change of a position: net quantity, average cost and realized profit and loss |

The rtype bands are fixed: control `0x00-0x0F`, book and tape `0x10-0x2F`, stats `0x30-0x3F`, reference `0x40-0x4F`, execution `0x50-0x5F` (`0x55-0x5F` still unassigned), then reserved bands for quote and RFQ (`0x60-0x6F`) and AMM (`0x70-0x7F`). New record families take a new rtype in a band, so adding one does not change an existing layout.

The trading records store an internal order id in their `u64` order fields, and `OrderId` reads one: the strategy id in the top 16 bits and that strategy's order sequence, from 1, in the low 48. A field holds 0 for no order, and a replace keeps the id.

## Header fields

`RecordHeader` is the first 56 bytes of every record. The [PBN1 format page](../formats/pbn/docs/format.md) has the byte offsets; this section covers what readers use the fields for.

1. `length` is the full record size in 32-bit words, header included. A reader steps from one record to the next by `length * 4` bytes, which is also how it skips a tail it does not know.
2. `rtype` selects the record type from the table above.
3. `venue` is a `u16` venue id and `instrument_id` is the stable instrument id.
4. `ts_event`, `ts_recv` and `ts_egress` are `u64` timestamps. `ts_egress` is 0 until the egress sequencer stamps it.
5. `venue_seq` is the venue's sequence number. `egress_seq` is the per-stream egress sequence and is 0 until the egress sequencer stamps it.
6. `flags` is a `RecordFlags` value: `SNAPSHOT`, `GAP_SUSPECT`, `BAD_TS`, `MBP_SYNTHESIZED`, `VENUE_ESCAPE`, `NON_PRINTABLE`, `SUSPECT`, `VENUE_CLEAR` and `RECONCILED`. `VENUE_CLEAR` marks a book reset that the venue ordered with its own book-clear message, as opposed to a reset for feed recovery. `RECONCILED` marks a trading record the host built from a venue state query at start or after a reconnect. The same bits are `MD_FLAG_*` defines in the C header.
7. The trailing `_pad` is 6 zero bytes. An explicit pad takes the place of implicit `#[repr(C)]` padding in every record, so `size_of` is the exact byte count and serialized records are reproducible.

## C header

`include/md_events.h` declares every record and enum for C and C++ readers. Each struct has a `MD_STATIC_ASSERT` on its `sizeof`, which a C11 or C++17 compiler checks against the sizes in the table above.

## Testing

```bash
cargo nextest run -p polaris-events
```

The tests in `src/record/tests.rs` pin the size and padding of every market-data record, the rtype bands, the skip-unknown-tail rule and a round trip of each record kind. `src/record/exec_tests.rs` pins the layout and enum values of the trading records, and `src/order/tests.rs` the bit layout of `OrderId`.

## License

Dual-licensed under either [MIT](../../LICENSE-MIT) or
[Apache 2.0](../../LICENSE-APACHE), at your option.
