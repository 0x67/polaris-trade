# polaris-mdex

Offline diagnostic and replay explorer for pbn market-data files. It builds on the `polaris-format-pbn` crate and reads a whole file into memory, so a diagnosis can jump to any record, which the forward-only decoder cannot do. The package has a library with the read and index engine and a thin `mdex` binary over it.

The package is `polaris-mdex` and the library is imported as `mdex`.

Subcommands and flags are not implemented yet. The `cli`, `filter`, `query` and `render` modules contain only a doc comment, and the binary takes no arguments.

## Build and run

Commands run from the workspace root.

```bash
cargo build --release -p polaris-mdex
cargo run --release -p polaris-mdex
```

The built binary is `target/release/mdex`. It installs one `tracing` subscriber that writes to stderr, filtered by `RUST_LOG` with a default of `warn`, then prints `mdex` to stdout and exits.

## Usage

The library entry points, in the order a caller uses them:

1. `Reader::open(path)` reads a pbn file, checks the schema major against `READER_MAJOR` (1) and holds the header and the decompressed body. It fails on bad magic, an unknown proto or a schema-major mismatch before it touches the body. Above 1 GiB it logs a warning and still opens the file.
2. `Reader::records()` walks the body and yields each record decoded. An unknown rtype comes back as `AnyRecord::Unknown` and is no error.
3. `Index::build(&reader)` makes one pass over the body and builds an `Entry` per record, a per-instrument list, a `venue_seq` multimap, a symbol map, the running symbology and the `Definition` timelines. A corrupt frame is recorded as a `Fault` and the walk stops with the partial index kept. `Index::faults()` is empty for a clean file.
4. `Index::range(instr, from, to)` returns the entries of one instrument with `from <= ts_event <= to`.
5. `Index::seek_le(instr, ts, rtype)` returns the last entry at or before `ts`, optionally of one rtype.
6. `Index::board_as_of(instr, ts)` returns the board code from the latest `Definition` at or before `ts`.
7. `Index::save(src, header, index_dir)` and `Index::load(reader, src, index_dir)` write and read the sidecar cache. `load` returns `MdexError::StaleCache` when the sidecar is missing keys, fails to decode or no longer matches the source.

Entries of one instrument are ordered by `(ts_event, entry index)`, so equal timestamps resolve to the record that came later in the stream.

## Sidecar cache

`cache_path(src, index_dir)` gives the sidecar location. By default it is `<src>.mdex.idx` beside the source. With an `index_dir` it is `<file name>.<16 hex digits>.mdex.idx` under that directory, where the hex digits are a hash of the source path, so same-named files from different directories do not collide and a read-only data directory still caches.

A sidecar is reused only when its format version, reader major, source size, source mtime and the 32-byte stream header image all match the current source. The cache stores `Definition` offsets and rebuilds the values from the body on load.

## Errors

`MdexError` is the error type for open, index and query. It has these variants:

1. `Io` for a file system failure.
2. `Pbn` for a format fault from `polaris-format-pbn`, including a schema-major mismatch.
3. `StaleCache` for a sidecar that cannot be reused.
4. `SymbolNotFound`, `SequenceNotFound`, `InstrumentNotFound` and `NoStateBefore` for lookups that find nothing.

The library never prints. Diagnostics go through `tracing` to stderr, and stdout is kept for product output.

The API reference is the workspace rustdoc at https://0x67.github.io/polaris-trade/ . Architecture notes are in `lat.md/tools/mdex.md` at the repository root.

## Testing

```bash
cargo nextest run -p polaris-mdex
```

## License

Dual-licensed under either [MIT](../../../LICENSE-MIT) or
[Apache 2.0](../../../LICENSE-APACHE), at your option.
