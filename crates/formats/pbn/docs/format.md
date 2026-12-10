# PBN1 stream format

A PBN stream is a 32-byte header followed by a body of records. The header is never compressed, and it is enough to check the version and route the stream. The body is either the records as they are or one zstd stream of them.

## Header

All header integers are little-endian. The writer places each field at a fixed offset by hand, so the layout does not depend on a compiler.

| Offset | Size | Field | Meaning |
| --- | --- | --- | --- |
| 0 | 4 | magic | the ASCII bytes `PBN1` |
| 4 | 1 | `proto_version` | version of this envelope, 1 |
| 5 | 1 | `body_kind` | 0 for normalized records |
| 6 | 1 | `schema_major` | major version of the record schema |
| 7 | 1 | `schema_minor` | minor version of the record schema |
| 8 | 2 | `venue` | venue id, or a sentinel for a stream of several venues, `u16` |
| 10 | 2 | `flags` | bit 0: the body is zstd-compressed. Bit 1: the body opens with `Definition` records, `u16` |
| 12 | 4 | `dataset` | dataset selector, `u32` |
| 16 | 8 | `start_ts` | inclusive start, nanoseconds since the epoch, `u64`. 0 for an open or live stream |
| 24 | 8 | `end_ts` | exclusive end, nanoseconds since the epoch, `u64`. 0 for an open or live stream |

A reader does these checks in order and stops at the first that fails:

1. Fewer than 32 bytes: `PbnError::Truncated`.
2. Magic other than `PBN1`: `PbnError::BadMagic`.
3. A `proto_version` other than 1: `PbnError::UnknownProtoVersion`.
4. A `schema_major` other than the reader's own: `PbnError::VersionMismatch`. This runs before the body is decompressed.

## Body

When bit 0 of `flags` is set, bytes 32 onward are one zstd stream (the writer uses level 3). A reader stops decompressing with `PbnError::BodyTooLarge` once the output passes 100 times the compressed length, or 4 MiB when that is larger. It does not trust a size declared in the zstd frame.

When the bit is clear, bytes 32 onward are the records.

## Record framing

Records sit back to back. Each begins with the same 56-byte header, and its first byte gives the record's whole length in 32-bit words:

| Offset | Size | Field |
| --- | --- | --- |
| 0 | 1 | `length`, in 32-bit words, header included |
| 1 | 1 | `rtype`, the record type |
| 2 | 2 | `venue` |
| 4 | 4 | `instrument_id` |
| 8 | 8 | `ts_event` |
| 16 | 8 | `ts_recv` |
| 24 | 8 | `ts_egress` |
| 32 | 8 | `venue_seq` |
| 40 | 8 | `egress_seq` |
| 48 | 2 | `flags` |
| 50 | 6 | pad, 0 |

1. `length` is one byte, so a record is at most 255 words, 1,020 bytes. A writer refuses a longer record (`PbnError::FrameTooLong`).
2. A reader advances by `length * 4` bytes. A value under 14 words, which is less than the header, is `PbnError::BadLength`. A record or a header that runs past the end of the body is `PbnError::Truncated`. The walk stops at the first error.
3. A record is the memory image of its `#[repr(C)]` struct, copied as the writer held it. The crate doesn't convert byte order on records, and their integers are in the writer's native order.

## Record types

| `rtype` | Record |
| --- | --- |
| `0x00` | `Control` |
| `0x10` | `Mbo` |
| `0x11` | `Level` |
| `0x12` | `Mbp10` |
| `0x13` | `Bbo` |
| `0x14` | `Trade` |
| `0x15` | `TradeBreak` |
| `0x16` | `Ohlcv` |
| `0x17` | `Imbalance` |
| `0x18` | `Fill` |
| `0x30` | `Stats` |
| `0x31` | `Status` |
| `0x40` | `Definition` |

`schemas/records/l0_l3.yaml` at the repository root defines every record's fields. The Rust structs in `crates/events/src/generated/` and the C header `crates/events/include/md_events.h` are generated from it.

1. A reader skips an `rtype` it does not know by its length.
2. A reader that decodes a record it knows reads the fields it knows and ignores bytes after them.
3. An enum field with a value outside its range is `PbnError::BadDiscriminant`. The check reads the raw byte before the record is decoded.
4. A `Definition` may be 104 bytes, the layout from before its tail fields were added. A reader accepts it with the tail absent.

## Symbols

`Definition` records give the symbol, board and asset class of an `instrument_id`. When bit 1 of `flags` is set the body opens with them. A stream may send a `Definition` again later, and the newer one replaces the older. A reader keeps a running map built from the stream and doesn't need a symbol file beside it.

## Versions

1. `proto_version` covers the header itself. It is 1.
2. `schema_major` changes with any record layout change an older reader would misread. It is 1 today. A reader refuses any other major than its own.
3. `schema_minor` is for additions: a new trailing field or a new `rtype`. Rules 1 and 2 under Record types let an older reader pass over both. No reader in this workspace branches on the minor, and every writer sets 0.
4. Before 1.0 the format doesn't promise backward compatibility across majors.
