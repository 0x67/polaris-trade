# polaris-trade

Rust workspace for market-data transports (kernel sockets, io_uring, AF_XDP, DPDK) and the MoldUDP64 and SoupBinTCP clients built on them.

Layout: `crates/transports/*`, `crates/clients/*`, `crates/venues/*`, `crates/formats/*`, `crates/tools/*`, `crates/sources/*`, the singletons `crates/{events,orderbook,pipeline,replay,codegen,datafeed,datafeed-ffi,plugin}`, and the codegen input schemas under `schemas/`.

## Benchmarks

`crates/datafeed/benches/nasdaq_pipeline.rs` replays the first 100,000,000 messages of the 2020-01-30 NASDAQ ITCH 5.0 capture through the session the `datafeed` binary runs. The figures below come from the committed baseline, `crates/datafeed/benches/baseline/nasdaq_metrics.json`, recorded on an Apple M4 Pro (`m4pro-macos`).

Throughput is 2.41M messages per second, or 416 ns per message end to end. Decoding alone takes 5.6 ns per message on average.

![NASDAQ pipeline stage latency, p50 and p99 per stage](crates/datafeed/docs/bench/nasdaq_stage_latency.svg)

![NASDAQ pipeline latency percentiles, p50 to p999 per stage](crates/datafeed/docs/bench/nasdaq_percentiles.svg)

| Stage | What it times | Per | p50 | p99 | p999 | Mean |
| --- | --- | --- | --- | --- | --- | --- |
| feed | decode and normalize (`adapter.feed`) | message | 84 ns | 333 ns | 459 ns | 121 ns |
| book apply | `BookEngine::apply_mbo` | MBO segment | 83 ns | 667 ns | 1,667 ns | 108 ns |
| book derive | MBP10 and BBO read off the applied book | MBO segment | 42 ns | 250 ns | 334 ns | 44 ns |
| egress | header stamp and `EgressSequencer::publish` | published record | 1 ns | 42 ns | 42 ns | 20 ns |

Each stage counts its own samples, so the means do not add up to the cost per message. The monotonic clock on this host ticks about every 42 ns, and a sample is a whole number of ticks. A sample that starts and ends inside one tick is stored as 1 ns, which is why egress shows a p50 of 1 ns. Decode is timed per batch for the same reason.

`crates/datafeed/README.md` has the commands to run the bench, compare a run with the baseline, refresh the baseline and redraw the charts.

## Development

```bash
lefthook install   # git hooks, once per clone
rustup toolchain install nightly --component rustfmt
```

Formatting needs nightly rustfmt: `rustfmt.toml` sets unstable import options. Build, lint and test use the stable toolchain pinned in `rust-toolchain.toml`.

## License

Dual-licensed under either [MIT](LICENSE-MIT) or [Apache 2.0](LICENSE-APACHE), at your option.
