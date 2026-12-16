# polaris-datafeed

Package `polaris-datafeed` builds the `datafeed` binary and the `datafeed`
library behind it. It runs the market-data normalization layer: ingest venue feeds,
adapt to normalized events, reconstruct books, derive views, and publish over
pluggable transports. One binary across managed and self-hosted deployments,
separated by config and output wiring.

Wires the workspace's pipeline, order-book, replay and capture crates, the
NASDAQ venue adapter (behind its `adapter` feature), the SoupBinTCP client and
the socket transport. NASDAQ live is rejected until a real MoldUDP subscription
is implemented. A broker's feed of a venue arrives over WebSocket or gRPC
behind the `source-*` features.

Architecture notes are in `lat.md/datafeed/` at the repository root.

## Build and run

Commands run from the workspace root.

```bash
cargo build --release -p polaris-datafeed
cargo run --release -p polaris-datafeed -- crates/datafeed/config.yaml
```

The built binary is `target/release/datafeed`:

```
datafeed <config.yaml|config.json> [--ohlcv-resolutions=1s,5m,1h]
datafeed --version
```

## Features

| Feature | Default | Enables |
| --- | --- | --- |
| `bin` | on | the `datafeed` binary, its signal handlers and its `tracing` subscriber |
| `observability` | off | the per-stage timers, the throughput counter and the client and transport metrics, through the `metrics` crate only |
| `exporter` | off | `bin`, `observability` and the Prometheus or OTLP exporter the binary installs from the config's `observability` block; an OTLP exporter with `logs: true` sends the log lines too |
| `source-websocket` | off | the `websocket` source kind: a broker feed over WebSocket, as polaris feed contract messages or as the broker's own messages |
| `source-grpc` | off | the `grpc` source kind: the `Feed/Subscribe` call of a broker's gRPC service |
| `source-grpc-listen` | off | `source-grpc` and the `grpc-listen` source kind, which serves `Feed/Publish` for a broker that calls in |

The release installers build the binary with `exporter`. A source build needs
`--features exporter` to export metrics; without it, a config with an
`observability` block fails at startup. A config whose source kind needs a
`source-*` feature the build lacks fails the same way. What a broker implements
for the gRPC kinds and the sequenced WebSocket framing is in the
[feed contract page](../sources/sequenced/docs/feed-contract.md).

## Configuration

`config.example.yaml` documents the venue, live/replay, container, loading,
pacing, sink, capture, SoupBinTCP and broker source options in one commented
template. Copy it
to `crates/datafeed/config.yaml`, select one alternative per field, fill in
paths, then run the command above. Relative paths in the config resolve against
the directory the binary starts in.

The parser is chosen by file extension: `.yaml`/`.yml` is YAML (the default, so
comments live beside each option), `.json` is strict JSON, and any other
extension falls back to YAML (a JSON superset). `config.yaml`, `config.yml` and
`config.json` are gitignored inside `crates/datafeed/`, so a local config with
live endpoints placed there stays out of git; the `config.example.*` template
stays checked in. A config kept anywhere else in the repository is not ignored.

A config gives the names of its secrets, never their values.
`source.password_env` is the name of the SoupBinTCP password, and `header_env`,
`metadata_env`, `text_env` and `token_env` name the broker feed credentials. At
start the binary looks each name up in the process environment, then in the file
of that name in `$CREDENTIALS_DIRECTORY` (set by systemd's `LoadCredential=`),
then on macOS in the Keychain item with service `polaris` and the name as
account, which `security add-generic-password -s polaris -a FEED_PASSWORD -w`
adds after asking for the value. A `password` written inside `source.soupbin`
fails the start without printing it. Stderr gets one line per secret with its
name and the source that answered, never the value. `RUST_LOG` replaces the
default filter.

### Venue plugins

A plugin is a shared library with one venue adapter, built with the
`polaris-plugin` crate. It adds a venue to a `datafeed` binary that was built
without it, so a closed adapter can be delivered as a library. The
`crates/plugin` README shows how to build one. Set the library's path and the
venue it declares:

```yaml
plugin: /opt/datafeed/libmyvenue.so
venue: myvenue
```

A relative path resolves against the directory the binary starts in, and a
config takes at most one plugin. The library's code runs inside the process, and
nothing unloads it before the process exits, so use only one you trust.

A plugin that cannot run stops the binary at startup. The error shows the
library's path, unless the only problem is that the venue's name is taken:

- The file does not exist, is not a shared library for this platform, or needs
  a library that is missing.
- It does not export `polaris_adapter_entry`, or that function returns no
  usable vtable.
- It was built for another plugin ABI version. The error gives both versions;
  rebuild the plugin with the `polaris-plugin` of the same release as the
  binary.
- It declares a venue other than the config's `venue`, or one whose name is
  already taken.
- Its tag or version is empty or has a character other than a lowercase letter,
  a digit or a hyphen, its feed id is 0, or its first stream is not 0.
- Its session does not resolve, for example because its time zone is not in the
  zone database built into the binary.

When a running plugin panics or hands out a bad record, the session ends with
an error and the capture is still finished. Only a plugin built with
`panic = "unwind"` can catch a panic; one built with `abort` ends the process.

The binaries in the Linux musl archives are linked statically, and musl does
not support loading a library from a static program. Those binaries are not
expected to load plugins, so use a gnu archive with one.

A host that embeds the library can load a plugin through the same `plugin` key,
or call `plugin::load` and pass the result to `FeedSession::builder`. The C ABI
takes the key in its JSON config.

### Capturing raw data

Normalized records go to the in-process `sink`: `null` discards them and
`collecting` keeps them in memory. Nothing writes them to disk. The raw capture
is the replay source of truth, so replaying it through the adapter reproduces
the normalized stream. To capture a live session, set `taps.raw_dir` (a bucket
root directory, not a file) beside a live `source` block from
`config.example.yaml`:

```yaml
taps:
  raw_dir: ./out/raw
  partition: 1d              # one file per trading session
```

The tap lays out `<venue>/<version>/<YYYY-MM-DD>/` under the root and derives
`<venue>_<version>_<window>.mdc1.zst` leaf names, so a NASDAQ session writes
`./out/raw/nasdaq/v5/2026-05-21/nasdaq_v5_2026-05-21.mdc1.zst` (an MDC1 zstd
container) and a `manifest.json` beside it. The date is the venue session of
the first frame received, so leave `taps.capture_date` unset on live: a set
value fails at startup, since it would go stale once a restart lands on a later
day. On replay the source file already is
the raw feed, so leave `raw_dir` unset. `taps.normalized_dir` was removed with
normalized capture; a config that still sets it fails at startup. NASDAQ live is
rejected until a real MoldUDP subscription exists, so no built-in venue runs
live today.

`out/` is gitignored at the workspace root and inside `crates/datafeed/`, so the
`./out/raw` root above stays out of git from either start directory. A capture
root anywhere else in the repository is not ignored.

## Embedding the library

The `bin` feature is on by default. It holds the SIGINT and SIGTERM handlers
and the `tracing` subscriber install; the metrics recorder and exporter sit
behind `exporter`, which turns `bin` on. Only the binary uses either. A host
that embeds the library builds with `default-features = false`, installs its
own signals, subscriber and recorder, and passes its own stop flag to
`FeedSessionBuilder::stop` or `app::run_config`.

```bash
cargo nextest run -p polaris-datafeed --no-default-features
```

`DatafeedConfig::from_json` and `app::load_config` resolve the config's venue
in a `VenueRegistry` the host passes. `VenueRegistry::default()` holds the
built-in venues, and `register` adds the host's own.

A host written in C, or in a language that calls C, links the C ABI in
`crates/datafeed-ffi` instead: `polaris_feed_open`, `polaris_feed_poll` and
`polaris_feed_close` over the same feed session, with the generated header
`include/polaris_abi.h`. Its README has the build and the calling rules.

### A source of your own

A host with a transport that polaris has no source for, such as a message
queue, shared memory or an in-house bus, implements
`datafeed::stream::StreamSource` for it and runs it with
`FeedSessionBuilder::build_with_source`.
[`docs/host-source.md`](docs/host-source.md) has the builder call and the
rules the session applies to the source.

### Metrics with your own recorder

Build with `default-features = false, features = ["observability"]`. That
compiles in the stage timers and the client and transport metrics, which emit
through the `metrics` crate and link no exporter. Install your recorder, give
it the unit and description of every metric, then turn the metrics on:

```rust,ignore
metrics::set_global_recorder(my_recorder)?;
datafeed::describe_metrics();
transport_core::telemetry::set_metrics_enabled(true);
```

A recorder takes a metric's unit when it first sees the metric, so
`describe_metrics` goes before the session starts.

Until that call, every timer and counter returns after one atomic load.

| Metric | Kind | Unit | Labels |
| --- | --- | --- | --- |
| `pipeline.feed.latency`, `pipeline.book.apply.latency`, `pipeline.book.derive.latency`, `pipeline.egress.latency` | histogram | seconds | none |
| `pipeline.records` | counter | records | none |
| `pipeline.kind.out_of_iteration` | counter | frames | `stream`, `kind` (the message type byte) |
| `source.reconnect.failures` | counter | attempts | `source` (the source kind, such as `grpc`) |
| `client.sessions` | counter | events | `protocol`, `event` (`login`, `logout`, `eos`) |
| `client.heartbeats` | counter | heartbeats sent | `protocol` |
| `client.gaps` | counter | gaps | `protocol` |
| `transport.recv.packets`, `transport.recv.bytes` | counter | packets, bytes | `backend` |
| `transport.recv.drops` | counter | frames | `backend`, `reason` |

The `exporter` feature is the only path that links the `observability` crate;
it exists for the `datafeed` binary.

## Testing

```bash
cargo nextest run -p polaris-datafeed
cargo nextest run -p polaris-datafeed --features exporter
```

The plugin tests load the shared libraries that the package's `[[example]]`
targets build. Both commands build them, and a run of one target does not.
Build them first for one: `cargo build -p polaris-datafeed --examples`.

The tests that need local data are `#[ignore]`d and take their inputs from the
environment. A test runs with `crates/datafeed/` as its working directory, so
give absolute paths.

[`docs/testing.md`](docs/testing.md) has those commands: seam parity, determinism over a full day, order-book parity against a reference, and the throughput probes.

## Benchmarks

[`BENCHMARKS.md`](BENCHMARKS.md) has the commands to run the benches, compare a run with the committed baseline, refresh the baseline and redraw the charts. The workspace [`BENCHMARKS.md`](../../BENCHMARKS.md) has the results.

## License

MIT OR Apache-2.0, at your option.
