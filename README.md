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

The same M4 Pro ran polaris v0.6.0 against three open-source NASDAQ ITCH 5.0 projects: [aanrv/Order-Book](https://github.com/aanrv/Order-Book) at `804f43c`, [Kirill-Katz/itch-ingestion-engine](https://github.com/Kirill-Katz/itch-ingestion-engine) at `06b38ac`, and the [`itchy`](https://crates.io/crates/itchy) crate 0.3.4. The runs covered the first 100,000,000 messages of the 2020-01-30 capture, that whole day (423,285,709 messages), and the whole 2026-05-18 day (1,181,615,884 messages). Each harness read the capture in chunks of 100,000,000 messages and decompressed each chunk into memory with the clock stopped, so only the passes over the messages were timed, and each engine kept its state from one chunk to the next. Each figure is the median of five runs, taken round-robin, in ns per message.

| Row | What it covers | 2020-01-30, first 100M | 2020-01-30, full day | 2026-05-18, full day |
| --- | --- | --- | --- | --- |
| polaris decode | length check and `itch_v5::parse_match`, every field read | 5.35 | 5.33 | 5.35 |
| Kirill-Katz decode | `ItchParser::parse`, every message decoded into a struct | 4.98 | 4.96 | 4.99 |
| itchy decode | `MessageStream`, one owned `Message` per frame | 12.79 | 12.64 | rejects the day |
| polaris normalize | `NasdaqAdapter` decode and normalize, no book | 38.66 | 40.51 | 48.31 |
| polaris book | normalize, then `BookEngine::apply_mbo` for each MBO | 165.31 | 174.38 | 254.61 |
| aanrv book | its own decode and price-time book, whole market | 151.47 | 169.77 | 271.11 |
| polaris NVDA book | decode every message, apply NVDA's to the book | 6.05 | 6.05 | 7.53 |
| Kirill-Katz NVDA book | its `BenchmarkOrderBook` handler, NVDA only | 5.18 | 5.16 | 5.74 |

itchy 0.3.4 stops at the 2026-05-18 directory entry for the test symbol `MTEST`, whose market category `M` is not one of the nine values its parser accepts.

After every chunk the two whole-market books held the same number of resting orders (on 2026-05-18, 3,537,175 after the first 100,000,000 messages and 4,298,297 after 1,100,000,000), and so did the two NVDA books (96,974 and 120,689). All four books were empty at each day's close, so each pair applied the same orders. The polaris book row also normalizes every message into polaris records, 1,487,090,184 MBO events on 2026-05-18, while aanrv decodes only the seven order message types its book uses. On 2026-05-18 normalization alone takes 48.31 ns per message, which leaves about 206 ns for the book, against aanrv's 271.11 ns for decode and book together. aanrv's five runs that day split in two: two took about 255 ns per message and three about 271. On the 2020-01-30 day the same split leaves about 134 ns against aanrv's 169.77.

Each harness also read the clock once per window of 1,024 messages and recorded the process's resident memory. A window's figure is its wall time divided by 1,024. The window percentiles show how the cost spreads along a run and where it stalls; they are not per-message latencies. They are within 1/64 of the true value, and the maximum is exact. Memory added is the resident high-water mark at the end of the run less the one when the first pass started, so it leaves out the loaded chunk of about 2.9 GiB. CPU time matched wall time within 0.2% in every row, as each harness runs on one thread. The figures below are the medians of the 2020-01-30 full-day runs, in ns per message except the last column.

| Row | Window p50 | Window p99 | Window p99.9 | Window max | Memory added, MiB |
| --- | --- | --- | --- | --- | --- |
| polaris decode | 5.44 | 6.87 | 9.87 | 30.35 | 4 |
| Kirill-Katz decode | 5.00 | 6.00 | 9.37 | 34.55 | 5 |
| itchy decode | 12.75 | 16.00 | 20.25 | 70.27 | 4 |
| polaris normalize | 40.50 | 54.00 | 67.00 | 22,003.17 | 660 |
| polaris book | 176.00 | 256.00 | 312.00 | 22,136.72 | 980 |
| aanrv book | 160.00 | 288.00 | 2,176.00 | 24,559.73 | 452 |
| polaris NVDA book | 6.00 | 13.50 | 16.25 | 142.42 | 8 |
| Kirill-Katz NVDA book | 5.19 | 6.81 | 10.00 | 428.43 | 6 |

On 2026-05-18 the polaris book's p99.9 window was 436 ns per message and aanrv's 19,200. In every aanrv run that day the slowest windows started between messages 1,173,999,360 and 1,174,576,896, 7.0 to 7.6 million messages before the last one. The C++ rows' resident memory that day grew by about 3 GiB even in Kirill-Katz decode, which doesn't keep state between messages, so the memory figures would not compare the engines and are left out.

The C++ projects were built with Apple clang at `-O3 -mcpu=native`, the flags of Kirill-Katz's Release build, and aanrv kept its `google::dense_hash_map` and `boost::object_pool`. The Rust rows used polaris's release profile plus `-C target-cpu=native`. Because the harness and flags differ from the session bench, these rows do not compare with the baseline above. The harness builds the other projects' sources and is kept outside this repository.

## Development

```bash
lefthook install   # git hooks, once per clone
rustup toolchain install nightly --component rustfmt
```

Formatting needs nightly rustfmt: `rustfmt.toml` sets unstable import options. Build, lint and test use the stable toolchain pinned in `rust-toolchain.toml`.

## License

Dual-licensed under either [MIT](LICENSE-MIT) or [Apache 2.0](LICENSE-APACHE), at your option.
