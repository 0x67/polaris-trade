# polaris-format-pbn

PBN (Polaris Binary eNcoding) is the stream and file format for normalized market-data records: a 32-byte header, then records that each state their own length. A live feed, a downloaded file and a replay use the same bytes, so a consumer has one decode path.

The package is `polaris-format-pbn` and the library is imported as `pbn`. It re-exports `md_events`, the record types of `polaris-events`, and a consumer imports those through `pbn`.

[docs/format.md](docs/format.md) has the byte layout and the version rules.

The crate covers the encoding. The queries, session frames and authentication of a live or historical service are a separate protocol. No producer in this workspace writes PBN outside tests and the example; the `datafeed` binary does not.

## Usage

`examples/replay.rs` writes a stream, reads it back, resolves symbols and prints a tally. With a path it replays that file:

```bash
cargo run -p polaris-format-pbn --example replay
cargo run -p polaris-format-pbn --example replay -- path/to/file.pbn
```

1. Reading: `read_stream(bytes, reader_major)` checks the header and the schema major, decompresses the body when the header says it is zstd, and returns both. `read_records(&body)` yields one `AnyRecord` per record, with enum fields validated. A record type this build does not know comes back as `AnyRecord::Unknown`.
2. Symbols: pass every `Definition` to `Symbology::ingest`, then `resolve(instrument_id)` returns the latest one. A stream can send a definition again during the day.
3. Writing: `write_record(&mut body, &record)` appends one record and refuses one over `MAX_FRAME_LEN` (1,020 bytes). `write_stream(&header, &body)` prepends the header and compresses the body when `FLAG_ZSTD_BODY` is set.
4. Untrusted bytes: use `read_records`, or `frames` with `Frame::decode_checked`. `Frame::decode` skips the enum checks.

## Testing

```bash
cargo nextest run -p polaris-format-pbn
```

The detached `fuzz/` crate has fuzz targets for the frame walk, the record round trip and the container reader.

## License

Dual-licensed under either [MIT](../../../LICENSE-MIT) or
[Apache 2.0](../../../LICENSE-APACHE), at your option.
