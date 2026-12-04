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

The same M4 Pro ran polaris v0.5.1 against three open-source NASDAQ ITCH 5.0 projects: [aanrv/Order-Book](https://github.com/aanrv/Order-Book) at `804f43c`, [Kirill-Katz/itch-ingestion-engine](https://github.com/Kirill-Katz/itch-ingestion-engine) at `06b38ac`, and the [`itchy`](https://crates.io/crates/itchy) crate 0.3.4. Three sets of runs covered the first 100,000,000 messages of the 2020-01-30 capture, that whole day (423,285,709 messages), and the whole 2026-05-18 day (1,181,615,884 messages). Each harness read the capture in chunks of 100,000,000 messages and decompressed each chunk into memory with the clock stopped, so only the passes over the messages were timed, and each engine kept its state from one chunk to the next. Each figure is the median of five runs, taken round-robin, in ns per message.

| Row | What it covers | 2020-01-30, first 100M | 2020-01-30, full day | 2026-05-18, full day |
| --- | --- | --- | --- | --- |
| polaris decode | length check and `itch_v5::parse_match`, every field read | 5.93 | 5.42 | 5.39 |
| Kirill-Katz decode | `ItchParser::parse`, every message decoded into a struct | 5.54 | 5.03 | 5.17 |
| itchy decode | `MessageStream`, one owned `Message` per frame | 13.87 | 13.30 | rejects the day |
| polaris normalize | `NasdaqAdapter` decode and normalize, no book | 39.98 | 40.82 | 48.66 |
| polaris book | normalize, then `BookEngine::apply_mbo` for each MBO | 169.45 | 176.43 | 256.16 |
| aanrv book | its own decode and price-time book, whole market | 155.29 | 169.61 | 269.05 |
| polaris NVDA book | decode every message, apply NVDA's to the book | 6.53 | 6.19 | 7.66 |
| Kirill-Katz NVDA book | its `BenchmarkOrderBook` handler, NVDA only | 5.62 | 5.25 | 6.01 |

itchy 0.3.4 stops at the 2026-05-18 directory entry for the test symbol `MTEST`, whose market category `M` is not one of the nine values its parser accepts.

After every chunk the two whole-market books held the same number of resting orders (on 2026-05-18, 3,537,175 after the first 100,000,000 messages and 4,298,297 after 1,100,000,000), and so did the two NVDA books (96,974 and 120,689). All four books were empty at each day's close, so each pair applied the same orders. The polaris book row also normalizes every message into polaris records, 1,487,090,184 MBO events on 2026-05-18, while aanrv decodes only the seven order message types its book uses. On 2026-05-18 normalization alone takes 48.66 ns per message, which leaves about 208 ns for the book, against aanrv's 269.05 ns for decode and book together. On the 2020-01-30 day the same split leaves about 136 ns against aanrv's 169.61.

The C++ projects were built with Apple clang at `-O3 -mcpu=native`, the flags of Kirill-Katz's Release build, and aanrv kept its `google::dense_hash_map` and `boost::object_pool`. The Rust rows used polaris's release profile plus `-C target-cpu=native`. Because the harness and flags differ from the session bench, these rows do not compare with the baseline above. The harness builds the other projects' sources and is kept outside this repository.

## Development

```bash
lefthook install   # git hooks, once per clone
rustup toolchain install nightly --component rustfmt
```

Formatting needs nightly rustfmt: `rustfmt.toml` sets unstable import options. Build, lint and test use the stable toolchain pinned in `rust-toolchain.toml`.

## License

Dual-licensed under either [MIT](LICENSE-MIT) or [Apache 2.0](LICENSE-APACHE), at your option.
