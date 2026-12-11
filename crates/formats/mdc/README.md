# polaris-format-mdc

Readers and writers for MDC1, the capture container for raw venue frames. A capture has the bytes a session received before the venue adapter read them, each with its stream id and receive time. Replaying a capture through the adapter reproduces the normalized stream, so a raw file never needs tapping from the wire again.

The package is `polaris-format-mdc` and the library is imported as `md_capture`.

[docs/format.md](docs/format.md) has the byte layout. The `datafeed` binary writes these files from its raw tap; the [`polaris-datafeed` README](../../datafeed/README.md) has the directory layout and file names.

## Usage

```rust
use md_capture::{CaptureMeta, RawReader, RawWriter};

fn main() -> Result<(), md_capture::CaptureError> {
    let meta = CaptureMeta { venue: 1, date: 20260521, schema: 1, feed: 3, iteration: 1 };
    let mut writer = RawWriter::new(Vec::new(), meta)?;
    writer.write_row(0, 1_779_350_400_000_000_000, b"one venue frame")?;
    let file = writer.finish()?;

    let (mut reader, meta) = RawReader::new(file.as_slice())?;
    assert_eq!(meta.date, 20260521);
    while let Some(row) = reader.read_row()? {
        println!("stream {} at {} ns: {} bytes", row.stream, row.ts_recv, row.payload.len());
    }
    Ok(())
}
```

1. `RawWriter::new` writes the header and starts the zstd body. `finish` flushes the zstd stream and returns the inner writer, so call it before the file is closed.
2. `RawReader::new` checks the header and returns it as a `CaptureMeta`. `read_row` returns `Ok(None)` at the end of the body.
3. `read_header` reads the 16 header bytes alone, for a caller that routes a file by venue, date, feed or document iteration without decompressing it.
4. `write_row` refuses a payload over `MAX_ROW_PAYLOAD` (64 MiB) with `CaptureError::RowTooLong`, and `read_row` fails a longer length field the same way before it allocates.

## Testing

```bash
cargo nextest run -p polaris-format-mdc
```

## License

Dual-licensed under either [MIT](../../../LICENSE-MIT) or
[Apache 2.0](../../../LICENSE-APACHE), at your option.
