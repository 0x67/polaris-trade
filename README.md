# polaris-trade

Rust workspace for market-data feeds: transports (kernel sockets, io_uring, AF_XDP, DPDK), the MoldUDP64 and SoupBinTCP clients built on them, venue adapters, an order book, and the `datafeed` binary that runs them as one normalization pipeline.

## Install

Each [release](https://github.com/0x67/polaris-trade/releases) has `datafeed` archives for seven targets (Linux gnu and musl and macOS on x86_64 and aarch64, Windows on x86_64), their checksums, and shell and PowerShell installers.

To build from source, with the stable toolchain pinned in `rust-toolchain.toml`:

```bash
cargo build --release -p polaris-datafeed
cargo run --release -p polaris-datafeed -- crates/datafeed/config.yaml
```

[`crates/datafeed/README.md`](crates/datafeed/README.md) covers the config file, the features and embedding the library.

## Crates

The twenty-nine members share one version, and a release tags the repository `vX.Y.Z`. A consumer in another repository pins the crates it uses by that git tag.

| Crate | Package | What it is |
| --- | --- | --- |
| [`crates/datafeed`](crates/datafeed/README.md) | `polaris-datafeed` | Market-data feed binary and library: wires adapters, engine, and sinks |
| [`crates/datafeed-ffi`](crates/datafeed-ffi/README.md) | `polaris-datafeed-ffi` | C ABI over the datafeed feed session, with a generated header |
| [`crates/plugin`](crates/plugin/README.md) | `polaris-plugin` | Versioned C ABI for venue adapter plugins: the export a plugin builds and the host wrapper that runs it |
| [`crates/broadcast`](crates/broadcast/README.md) | `polaris-broadcast` | SoupBinTCP rebroadcast server: stores one upstream session and replays it to many clients |
| [`crates/transports/core`](crates/transports/core/README.md) | `polaris-transport-core` | Transport traits, frame batches, buffer pools, errors and the kernel-bypass shell shared by every backend |
| [`crates/transports/socket`](crates/transports/socket/README.md) | `polaris-transport-socket` | Kernel socket transports: sync UDP, tokio UDP and TCP, runtime-free mio UDP and TCP over one receive loop |
| [`crates/transports/io-uring`](crates/transports/io-uring/README.md) | `polaris-transport-io-uring` | io_uring UDP receive for Linux: legacy provided buffers, buffer ring or multishot, picked at run time |
| [`crates/transports/afxdp`](crates/transports/afxdp/README.md) | `polaris-transport-afxdp` | AF_XDP receive for Linux over a raw XSK driver with its own XDP redirect program, no libxdp |
| [`crates/transports/dpdk`](crates/transports/dpdk/README.md) | `polaris-transport-dpdk` | DPDK poll-mode receive over a caller-initialised EAL, one mbuf per frame |
| [`crates/clients/moldudp`](crates/clients/moldudp/README.md) | `polaris-client-moldudp` | MoldUDP64 client: wire codec, sequence reassembler, gap request handler, A/B arbiter, receiver |
| [`crates/clients/soupbintcp`](crates/clients/soupbintcp/README.md) | `polaris-client-soupbintcp` | SoupBinTCP v3.0 client with wire codec, session state, heartbeats, and compressed variant |
| [`crates/sources/websocket`](crates/sources/websocket/README.md) | `polaris-source-websocket` | WebSocket ingest source over tungstenite: one connection per stream, non-blocking polls, reconnect inside the batch call |
| [`crates/sources/sequenced`](crates/sources/sequenced/README.md) | `polaris-source-sequenced` | The polaris feed contract (`polaris.feed.v1`): sequenced messages a broker sends over gRPC or WebSocket |
| [`crates/sources/grpc`](crates/sources/grpc/README.md) | `polaris-source-grpc` | gRPC ingest source: the feed contract's `Subscribe` call, read on a thread of its own and polled without blocking |
| [`crates/events`](crates/events/README.md) | `polaris-events` | Normalized market-data event contract: records, flags, price, actions, trading state |
| [`crates/pipeline`](crates/pipeline/README.md) | `polaris-pipeline` | Ingest/output traits, egress sequencing, instrument identity, versioned config, coverage |
| [`crates/orderbook`](crates/orderbook/README.md) | `polaris-orderbook` | Venue-agnostic orderbook engine, venue policy hooks, and derived-view computation |
| [`crates/replay`](crates/replay/README.md) | `polaris-replay` | Replay containers (MDC1 capture, pcap, venue dumps) and the replay driver |
| [`crates/formats/mdc`](crates/formats/mdc/README.md) | `polaris-format-mdc` | MDC1 capture container: length-framed zstd writers and readers for raw venue frames |
| [`crates/formats/pbn`](crates/formats/pbn/README.md) | `polaris-format-pbn` | Polaris Binary eNcoding: self-describing wire/file format for normalized market-data records |
| [`crates/venues/nasdaq`](crates/venues/nasdaq/README.md) | `polaris-venue-nasdaq` | NASDAQ venue crate: generated wire-parse code for NASDAQ feed protocols |
| `crates/venues/sgx` | `polaris-venue-sgx` | SGX venue crate: generated wire-parse code for SGX feed protocols |
| [`crates/venues/binance`](crates/venues/binance/README.md) | `polaris-venue-binance` | Binance Spot venue crate: websocket JSON adapter with depth snapshot resync |
| [`crates/venues/hyperliquid`](crates/venues/hyperliquid/README.md) | `polaris-venue-hyperliquid` | Hyperliquid perpetuals venue crate: websocket JSON adapter for trades, l2Book and activeAssetCtx |
| [`crates/venues/common`](crates/venues/common/README.md) | `polaris-venue-common` | Shared hand-written error types and alpha-field helpers for generated venue crates |
| [`crates/codegen`](crates/codegen/README.md) | `polaris-codegen` | Wire-schema DSL loader and code generator for venue feed protocols |
| `crates/exporter` | `polaris-exporter` | Metrics exporter config and install shared by the polaris binaries |
| [`crates/credentials`](crates/credentials/README.md) | `polaris-credentials` | Secrets by name and renewable credentials for polaris hosts |
| [`crates/tools/mdex`](crates/tools/mdex/README.md) | `polaris-mdex` | Offline diagnostic and replay explorer for pbn market-data files. The library reads and indexes a file; the `mdex` binary has no subcommands yet |

The codegen input schemas are under `schemas/`.

## Venues and protocols

| Venue | Protocol | Crate | What the crate has | In the `datafeed` binary |
| --- | --- | --- | --- | --- |
| NASDAQ | TotalView-ITCH 5.0 | `polaris-venue-nasdaq` | generated parser for all 23 message kinds, and an adapter to normalized records behind the `adapter` feature | built in. Replay runs, and so does a broker's feed over WebSocket or gRPC; live is rejected until the MoldUDP subscription exists |
| NASDAQ | OUCH 5.0 | `polaris-venue-nasdaq` | generated parser for the 25 order-entry message kinds | not used |
| SGX | Titan ITCH 2.5, with the GLIMPSE end-of-snapshot message | `polaris-venue-sgx` | generated parser for 14 message kinds, no adapter | not used |
| Binance Spot | websocket JSON depth and trades, REST depth snapshot | `polaris-venue-binance` | adapter to normalized records, with snapshot resync | not built in |
| Hyperliquid perpetuals | websocket JSON `trades`, `l2Book` and `activeAssetCtx` | `polaris-venue-hyperliquid` | adapter to normalized records | not built in |

The session protocols are separate crates: `polaris-client-moldudp` for MoldUDP64 and `polaris-client-soupbintcp` for SoupBinTCP 3.0. A venue outside this table joins a `datafeed` binary as a [plugin](crates/plugin/README.md).

## Performance

On an Apple M4 Pro the `datafeed` session replays the first 100,000,000 messages of the 2020-01-30 NASDAQ ITCH 5.0 capture at 2.81M messages per second, or 356 ns per message end to end. Decoding alone takes 5.6 ns per message on average.

![NASDAQ pipeline stage latency, p50 and p99 per stage](crates/datafeed/docs/bench/nasdaq_stage_latency.svg)

[BENCHMARKS.md](BENCHMARKS.md) has the per-stage percentiles and a comparison with four other open-source ITCH 5.0 projects.

## Documentation

| Document | What it holds |
| --- | --- |
| Crate READMEs, linked in the table above | what a crate is, how to use it, its features, config and platform notes |
| [API reference](https://0x67.github.io/polaris-trade/) | workspace rustdoc, published on each release |
| [BENCHMARKS.md](BENCHMARKS.md) | measured results and how they were taken |
| [MDC1](crates/formats/mdc/docs/format.md) and [PBN1](crates/formats/pbn/docs/format.md) format pages | byte layout of the raw capture container and of the normalized record stream |
| [Feed contract](crates/sources/sequenced/docs/feed-contract.md) | what a broker implements to send market data to polaris over gRPC or WebSocket |
| [CONTRIBUTING.md](CONTRIBUTING.md) | toolchain, git hooks, checks, commit and release conventions |
| [CHANGELOG.md](CHANGELOG.md) | changes per release |
| [SECURITY.md](SECURITY.md) | how to report a vulnerability, and which versions get fixes |
| `lat.md/` | architecture and design notes, one page per crate |

## License

Dual-licensed under either [MIT](LICENSE-MIT) or [Apache 2.0](LICENSE-APACHE), at your option.
