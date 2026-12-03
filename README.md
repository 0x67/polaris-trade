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

### Compared with other ITCH 5.0 projects

The same M4 Pro ran polaris against three open-source NASDAQ ITCH 5.0 projects over the same first 100,000,000 messages: [aanrv/Order-Book](https://github.com/aanrv/Order-Book) at `804f43c`, [Kirill-Katz/itch-ingestion-engine](https://github.com/Kirill-Katz/itch-ingestion-engine) at `06b38ac`, and the [`itchy`](https://crates.io/crates/itchy) crate 0.3.4. Each run decompressed the messages into memory before starting the clock and read the clock once before and once after the pass, and each figure below is the median of five runs.

| Row | What it covers | ns per message | M messages/s |
| --- | --- | --- | --- |
| polaris decode | length check and `itch_v5::parse_match`, every field read | 6.40 | 156.2 |
| Kirill-Katz decode | `ItchParser::parse`, every message decoded into a struct | 5.80 | 172.5 |
| itchy decode | `MessageStream`, one owned `Message` per frame | 14.36 | 69.7 |
| polaris normalize | `NasdaqAdapter` decode and normalize, no book | 65.83 | 15.2 |
| polaris book | normalize, then `BookEngine::apply_mbo` for each MBO | 239.37 | 4.2 |
| aanrv book | its own decode and price-time book, whole market | 177.53 | 5.6 |
| polaris NVDA book | decode every message, apply NVDA's to the book | 7.13 | 140.2 |
| Kirill-Katz NVDA book | its `BenchmarkOrderBook` handler, NVDA only | 6.24 | 160.2 |

After the prefix both whole-market books report 1,743,843 resting orders and both NVDA books report 9,932, so each pair applied the same orders. The polaris book row also normalizes every message into polaris records, 107,442,544 MBO events in all, while aanrv decodes only the seven order message types its book uses. Normalization alone takes 65.83 ns per message, which leaves about 174 ns for the book, against aanrv's 177.53 ns for decode and book together.

The C++ projects were built with Apple clang at `-O3 -mcpu=native`, the flags of Kirill-Katz's Release build, and aanrv kept its `google::dense_hash_map` and `boost::object_pool`. The Rust rows used polaris's release profile plus `-C target-cpu=native`. Because the harness and flags differ from the session bench, these rows do not compare with the baseline above. The harness builds the other projects' sources and is kept outside this repository.

## Development

```bash
lefthook install   # git hooks, once per clone
rustup toolchain install nightly --component rustfmt
```

Formatting needs nightly rustfmt: `rustfmt.toml` sets unstable import options. Build, lint and test use the stable toolchain pinned in `rust-toolchain.toml`.

## License

Dual-licensed under either [MIT](LICENSE-MIT) or [Apache 2.0](LICENSE-APACHE), at your option.
