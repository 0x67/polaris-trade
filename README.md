# polaris-trade

Rust workspace for market-data transports (kernel sockets, io_uring, AF_XDP, DPDK) and the MoldUDP64 and SoupBinTCP clients built on them.

Layout: `crates/transports/*`, `crates/clients/*`, `crates/venues/*`, `crates/formats/*`, `crates/tools/*`, `crates/sources/*`, the singletons `crates/{events,orderbook,pipeline,replay,codegen,datafeed,datafeed-ffi,plugin,broadcast}`, and the codegen input schemas under `schemas/`.

## Benchmarks

`crates/datafeed/benches/nasdaq_pipeline.rs` replays the first 100,000,000 messages of the 2020-01-30 NASDAQ ITCH 5.0 capture through the session the `datafeed` binary runs. The figures below come from the committed baseline, `crates/datafeed/benches/baseline/nasdaq_metrics.json`, recorded on an Apple M4 Pro (`m4pro-macos`).

Throughput is 2.81M messages per second, or 356 ns per message end to end. Decoding alone takes 5.6 ns per message on average.

![NASDAQ pipeline stage latency, p50 and p99 per stage](crates/datafeed/docs/bench/nasdaq_stage_latency.svg)

![NASDAQ pipeline latency percentiles, p50 to p999 per stage](crates/datafeed/docs/bench/nasdaq_percentiles.svg)

| Stage | What it times | Per | p50 | p99 | p999 | Mean |
| --- | --- | --- | --- | --- | --- | --- |
| feed | decode and normalize (`adapter.feed`) | message | 42 ns | 291 ns | 375 ns | 80 ns |
| book apply | `BookEngine::apply_mbo` | MBO segment | 42 ns | 334 ns | 875 ns | 71 ns |
| book derive | MBP10 and BBO read off the applied book | MBO segment | 41 ns | 250 ns | 333 ns | 37 ns |
| egress | header stamp and `EgressSequencer::publish` | published record | 1 ns | 42 ns | 42 ns | 17 ns |

Each stage counts its own samples, so the means do not add up to the cost per message. The monotonic clock on this host ticks about every 42 ns, and a sample is a whole number of ticks. A sample that starts and ends inside one tick is stored as 1 ns, which is why egress shows a p50 of 1 ns. Decode is timed per batch for the same reason.

`crates/datafeed/README.md` has the commands to run the bench, compare a run with the baseline, refresh the baseline and redraw the charts.

### Compared with other ITCH 5.0 projects

The same M4 Pro ran polaris v0.8.1 against three open-source NASDAQ ITCH 5.0 projects: [aanrv/Order-Book](https://github.com/aanrv/Order-Book) at `804f43c`, [Kirill-Katz/itch-ingestion-engine](https://github.com/Kirill-Katz/itch-ingestion-engine) at `06b38ac`, and the [`itchy`](https://crates.io/crates/itchy) crate 0.3.4. The runs covered the first 100,000,000 messages of the 2020-01-30 capture, that whole day (423,285,709 messages), and the whole 2026-05-18 day (1,181,615,884 messages). Each harness read the capture in chunks of 100,000,000 messages and decompressed each chunk into memory with the clock stopped, so only the passes over the messages were timed, and each engine kept its state from one chunk to the next. Each figure is the median of five runs, taken round-robin, in ns per message.

| Row | What it covers | 2020-01-30, first 100M | 2020-01-30, full day | 2026-05-18, full day |
| --- | --- | --- | --- | --- |
| polaris decode | length check and `itch_v5::parse_match`, every field read | 5.53 | 5.44 | 5.47 |
| Kirill-Katz decode | `ItchParser::parse`, every message decoded into a struct | 5.04 | 5.00 | 5.11 |
| itchy decode | `MessageStream`, one owned `Message` per frame | 13.51 | 13.35 | rejects the day |
| polaris normalize | `NasdaqAdapter` decode and normalize, no book | 40.18 | 42.01 | 51.70 |
| polaris book | normalize, then `BookEngine::apply_mbo` for each MBO | 162.59 | 176.44 | 237.97 |
| aanrv book | its own decode and price-time book, whole market | 163.46 | 183.82 | 287.38 |
| polaris NVDA book | decode every message, apply NVDA's to the book | 6.30 | 6.26 | 7.62 |
| Kirill-Katz NVDA book | its `BenchmarkOrderBook` handler, NVDA only | 5.25 | 5.25 | 5.91 |

itchy 0.3.4 stops at the 2026-05-18 directory entry for the test symbol `MTEST`, whose market category `M` is not one of the nine values its parser accepts.

After every chunk the two whole-market books had the same number of resting orders (on 2026-05-18, 3,537,175 after the first 100,000,000 messages and 4,298,297 after 1,100,000,000), and so did the two NVDA books (96,974 and 120,689). All four books were empty at each day's close, so each pair applied the same orders. The polaris book row also normalizes every message into polaris records, 1,487,090,184 MBO events on 2026-05-18, while aanrv decodes only the seven order message types its book uses. On 2026-05-18 normalization alone takes 51.70 ns per message, which leaves about 186 ns for the book, against aanrv's 287.38 ns for decode and book together. aanrv's five runs that day split in two: two took about 273 ns per message and three between 287 and 291. On the 2020-01-30 day the same split leaves about 134 ns against aanrv's 183.82.

Each harness also read the clock once per window of 1,024 messages and recorded the process's resident memory. A window's figure is its wall time divided by 1,024. The window percentiles show how the cost spreads along a run and where it stalls; they are not per-message latencies. They are within 1/64 of the true value, and the maximum is exact. Memory added is the resident high-water mark at the end of the run less the one when the first pass started, so it leaves out the loaded chunk of about 2.9 GiB. CPU time matched wall time within 0.2% in every row, as each harness runs on one thread. The figures below are the medians of the 2020-01-30 full-day runs, in ns per message except the last column.

| Row | Window p50 | Window p99 | Window p99.9 | Window max | Memory added, MiB |
| --- | --- | --- | --- | --- | --- |
| polaris decode | 5.50 | 7.06 | 12.12 | 133.38 | 4 |
| Kirill-Katz decode | 5.00 | 6.37 | 11.25 | 132.37 | 5 |
| itchy decode | 13.37 | 17.50 | 23.25 | 907.96 | 4 |
| polaris normalize | 42.00 | 56.00 | 78.00 | 37,931.76 | 649 |
| polaris book | 176.00 | 260.00 | 340.00 | 41,746.87 | 699 |
| aanrv book | 174.00 | 308.00 | 2,272.00 | 24,494.83 | 419 |
| polaris NVDA book | 6.12 | 13.87 | 16.75 | 327.76 | 7 |
| Kirill-Katz NVDA book | 5.19 | 7.12 | 12.00 | 132.77 | 6 |

The host was busier during these runs than in an earlier session on the same machine. Decode doesn't keep state, yet its window max rose from about 30 to about 133 ns per message, and the runs saw two to five times as many involuntary context switches. The polaris normalize and book window maxima rose and fell with those switches from one run to the next: normalize's ranged from 27,949 to 69,334 ns per message. aanrv's book took a median of 53,486 minor faults against 28,769 for the same binary in the quieter session, which points to the system compressing its pages, so its 2020-01-30 figures may read high.

On 2026-05-18 the polaris book's p99.9 window was 424 ns per message and aanrv's 18,176. In every aanrv run that day the slowest windows started between messages 1,173,940,992 and 1,174,576,896, 7.0 to 7.7 million messages before the last one. The C++ rows' resident memory that day grew by about 3 GiB even in Kirill-Katz decode, which doesn't keep state between messages, so the memory figures would not compare the engines and are left out.

The C++ projects were built with Apple clang at `-O3 -mcpu=native`, the flags of Kirill-Katz's Release build, and aanrv kept its `google::dense_hash_map` and `boost::object_pool`. The Rust rows used polaris's release profile plus `-C target-cpu=native`. Because the harness and flags differ from the session bench, these rows do not compare with the baseline above. The harness builds the other projects' sources and is kept outside this repository.

## Development

```bash
lefthook install   # git hooks, once per clone
rustup toolchain install nightly --component rustfmt
```

Formatting needs nightly rustfmt: `rustfmt.toml` sets unstable import options. Build, lint and test use the stable toolchain pinned in `rust-toolchain.toml`.

## License

Dual-licensed under either [MIT](LICENSE-MIT) or [Apache 2.0](LICENSE-APACHE), at your option.
