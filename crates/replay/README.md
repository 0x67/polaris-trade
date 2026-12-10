# polaris-replay

Replay containers and the replay driver. Each container reader implements the pipeline's `IngestSource`, which is the contract a live socket meets too. The driver paces those frames by their receive times. The crate builds on `polaris-format-mdc`, `polaris-events` and `polaris-pipeline`.

The package is `polaris-replay` and the library is imported as `md_replay`.

The API reference is the workspace rustdoc at https://0x67.github.io/polaris-trade/ . Architecture notes are in `lat.md/replay.md` at the repository root.

## Usage

1. `detect_container` resolves a file path to a `ContainerKind` (`Capture`, `Pcap`, `Gzip` or `BinaryFramed`). It checks the magic bytes first, then the extension (`.bin` and `.itch` are binary framed, `.gz` is gzip), and returns `DetectError::Unknown` for anything else.
2. `CaptureReplay::from_reader` reads an MDC1 capture: the 16-byte header, then the zstd body of rows. The header fields are public as `venue`, `date` and `schema`. A read that fails ends the replay, and `error()` returns the cause.
3. `PcapReplay::from_reader` reads a classic pcap file and yields each packet's captured bytes unchanged, all on stream 0. Stripping the link, IP and UDP headers is left to the adapter.
4. `BinaryFileReplay` reads a dump of messages that each have a 2-byte big-endian length prefix. The file has no timestamps, so `new`, `from_path` and `from_gz` take a base `ts_recv` and a per-message step in nanoseconds. `from_path_eager` and `from_gz_eager` load the whole file first. `io_error()` returns a read error kept from the stream.
5. `ReplayDriver::new(source, pacer, pacing)` wraps any `IngestSource` and `recv_paced` releases frames after the delay the `Pacing` policy computes. `PacedSource` wraps a driver, implements `IngestSource` itself and advances a `SharedClock` to the `ts_recv` of each released batch.

The readers set a 1-based `venue_seq` per stream, because a wire sequence number is not in any of the containers.

## Pacing

`PacingMode` has three modes.

1. `RealTime` waits the `ts_recv` delta between frames.
2. `Scaled(f64)` divides the delta by the scale, so `2.0` plays at twice the speed and `0.5` at half. A scale of zero or less means zero delay.
3. `Unthrottled` releases frames back to back.

`Pacing::Fixed(mode)` applies one mode to the whole replay. `Pacing::Schedule` takes a `PacingSchedule` of `PaceWindow` ranges over a default mode; `PacingSchedule::new` rejects windows that are unsorted, overlapping or inverted with a `PacingScheduleError`. Every frame is still released. The wait goes through the `Pacer` trait: `ThreadSleepPacer` sleeps the thread, and a test can supply its own.

## Features

Exactly one gzip backend for the `.gz` path must be enabled.

| Feature | Default | Enables |
| --- | --- | --- |
| `miniz` | yes | The pure-Rust `miniz_oxide` backend. |
| `zlib-rs` | no | The `zlib-rs` backend, pure Rust. |
| `zlib-ng` | no | The `zlib-ng` backend. It needs cmake and a C compiler. |

To compare backends with the `gzip_inflate` bench, run `cargo bench -p polaris-replay --no-default-features --features zlib-rs`.

## Testing

```bash
cargo nextest run -p polaris-replay
```

## License

Dual-licensed under either [MIT](../../LICENSE-MIT) or
[Apache 2.0](../../LICENSE-APACHE), at your option.
