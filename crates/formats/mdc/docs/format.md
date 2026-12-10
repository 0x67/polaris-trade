# MDC1 capture format

An MDC1 file is a 16-byte header followed by one zstd stream, with every integer little-endian. The header is not compressed, so a reader can route a file by venue, date or feed without decompressing it. The zstd stream decompresses to a run of rows, one per captured venue frame.

## Header

| Offset | Size | Field | Meaning |
| --- | --- | --- | --- |
| 0 | 4 | magic | the ASCII bytes `MDC1` |
| 4 | 2 | `venue` | venue id, `u16` |
| 6 | 4 | `date` | trading date as the decimal number `YYYYMMDD`, `u32` (`20260712`) |
| 10 | 2 | `schema` | body schema version, `u16`, starting at 1 |
| 12 | 1 | reserved | 0 |
| 13 | 1 | `feed` | which venue feed wrote the body, `u8` |
| 14 | 1 | `iteration` | which revision of the venue's protocol document the body was written under, `u8` |
| 15 | 1 | pad | 0 |

1. A reader refuses a file whose magic differs (`CaptureError::BadMagic`).
2. Byte 12 once selected between a raw body and a normalized body. The normalized body was removed, and files written with it are still on disk with records for rows. A reader refuses any non-zero value (`CaptureError::UnsupportedKind`) and never decodes those rows as raw frames. A later body kind can take the byte.
3. `feed` names the decoder that can read the payloads. 0 means the file was written before the byte existed, and the caller falls back to its own venue check. Public venues use ids 1 to 127 and private venues 128 to 255. Each venue crate defines its own id (`proto_nasdaq::FEED_NASDAQ` is 3), which the container does not interpret, and a reader accepts an id it does not know. An id is never renumbered, since files on disk have it.
4. `iteration` is the id of a revision in the venue's own table (`proto_nasdaq::itch_v5::ITERATIONS` for NASDAQ), which the container does not interpret. 0 means the file was written before the byte existed, or by a writer that did not know the revision, and the reader of the payloads picks one another way: the `datafeed` binary takes the revision in effect on `date`, then the venue's newest. An id is never renumbered, since files on disk have it.
5. The reader in this crate returns `schema` to the caller and does not check it.

## Body

The body is one zstd stream that starts at byte 16. `RawWriter` compresses at the zstd default level. Decompressed, it is rows back to back. The rows have no count field, and the last row is the one the stream ends on:

| Offset | Size | Field | Meaning |
| --- | --- | --- | --- |
| 0 | 2 | `stream` | id of the stream the frame arrived on, `u16` |
| 2 | 8 | `ts_recv` | receive time at the capture boundary, nanoseconds UTC, `u64` |
| 10 | 4 | `len` | payload length in bytes, `u32` |
| 14 | `len` | payload | the venue bytes as received |

1. A reader fails a `len` above 67,108,864 (64 MiB) with `CaptureError::RowTooLong` before it allocates the payload, and the writer refuses such a payload.
2. The body ends where the zstd stream ends on a row boundary. A stream that ends inside a row is an error (`truncated capture row`).
3. A payload is one frame as the session handed it to the venue adapter. Its content depends on the feed.
