# Benchmarks

Measured results for the NASDAQ ITCH 5.0 pipeline: the session bench in this repository, then a comparison with four other open-source ITCH 5.0 projects. [`crates/datafeed/BENCHMARKS.md`](crates/datafeed/BENCHMARKS.md) has the commands to run the session bench, compare a run with the baseline, refresh the baseline and redraw the charts.

## Session pipeline

`crates/datafeed/benches/nasdaq_pipeline.rs` replays the first 100,000,000 messages of the 2020-01-30 NASDAQ ITCH 5.0 capture through the session the `datafeed` binary runs. The figures below come from the committed baseline, `crates/datafeed/benches/baseline/nasdaq_metrics.json`, recorded on an Apple M4 Pro (`m4pro-macos`, macOS, 12 logical CPUs) on 2026-12-07 with polaris v0.8.0. The repository's toolchain pin at that commit was rustc 1.96.1.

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

## Compared with other ITCH 5.0 projects

The same M4 Pro ran polaris v0.11.0 against four open-source NASDAQ ITCH 5.0 projects on 2026-12-15: [aanrv/Order-Book](https://github.com/aanrv/Order-Book) at `804f43c`, [Kirill-Katz/itch-ingestion-engine](https://github.com/Kirill-Katz/itch-ingestion-engine) at `06b38ac`, the [`itchy`](https://crates.io/crates/itchy) crate 0.3.4, and [Ashutosh0x/rust-finance](https://github.com/Ashutosh0x/rust-finance) at `df13eb8`. Every engine ran over the first 100,000,000 messages of the 2020-01-30 capture. polaris and rust-finance also ran over that whole day (423,285,709 messages). Each harness read the capture in chunks of 100,000,000 messages and decompressed each chunk into memory with the clock stopped, so only the passes over the messages were timed, and each engine kept its state from one chunk to the next. Each figure is the median of five runs, taken round-robin, in ns per message.

### Cost per message

| Row | What it covers | First 100M | Full day |
| --- | --- | --- | --- |
| polaris decode | length check and `itch_v5::parse_match`, every field read | 5.44 | 5.38 |
| Kirill-Katz decode | `ItchParser::parse`, every message decoded into a struct | 5.01 | not run |
| itchy decode | `MessageStream`, one owned `Message` per frame | 13.26 | not run |
| rust-finance decode | `nasdaq::itch::decode`, enums validated, tickers checked as UTF-8 | 12.07 | 12.02 |
| polaris normalize | `NasdaqAdapter` decode and normalize, no book | 15.05 | 14.95 |
| rust-finance normalize | decode, then `to_book_event`, no order table | 14.01 | 13.95 |
| polaris book | normalize, then `InstrumentTableBook::apply_mbo` for each MBO, with the adapter's `complete` | 128.46 | 136.28 |
| rust-finance book | `ItchFeedHandler::on_message`: decode, symbol directory, `BookSet::apply` | 137.74 | 146.70 |
| aanrv book | its own decode and price-time book, whole market | 157.02 | not run |
| polaris NVDA book | decode every message, apply NVDA's to the book | 6.18 | 6.16 |
| Kirill-Katz NVDA book | its `BenchmarkOrderBook` handler, NVDA only | 5.24 | not run |
| rust-finance NVDA book | decode every message, apply NVDA's to its handler | 12.84 | 12.82 |
| polaris e2e | `session::run`: book, MBP10 and BBO derive, OHLCV, egress into a counting sink | 232.43 | not run |
| rust-finance e2e | `Replayer::on_datagram` over MoldUDP64 datagrams, trades, quotes and 10-level depth | 276.78 | not run |
| rust-finance e2e, live loop | its live MoldUDP64 loop: per-message copy and a tokio channel to a consumer task | 414.38 | not run |

No two engines' book or e2e runs overlapped. Over the first 100M the whole-market books ran from 125.05 to 129.35 (polaris), 137.03 to 139.55 (rust-finance) and 153.90 to 157.29 (aanrv), and e2e from 231.06 to 234.49 against 271.82 to 280.96. Over the full day the books ran from 135.63 to 137.41 against 145.31 to 148.32.

At 100M all three whole-market books held 1,743,843 resting orders and all three NVDA books 9,932. Over the full day the polaris and rust-finance books matched after every chunk (1,743,843, 1,778,207, 1,787,957 and 1,871,048 orders, then none at the close), and so did their NVDA books, so each pair applied the same orders. rust-finance counted no decode or book errors.

The rows do not do identical work. Since v0.11.0 the NASDAQ adapter keeps no order table, so polaris normalize does about what rust-finance's stateless mapping does, and the book row carries the order lookups: 128.46 less 15.05 leaves about 113 ns per message for the book and `complete`. polaris's book keeps each level's orders in time priority; rust-finance's `BookSet` keeps a `HashMap` of orders with quantity totals per price in `BTreeMap` ladders and no queue order. aanrv decodes only the seven order message types its book uses. In the e2e rows polaris handed 308,363,319 records and 67,356,657,672 header and body bytes to its sink, MBP10 depth among them, while rust-finance returned 94,676,671 envelopes and serializes none.

### Spread along a run and memory

Each harness also read the clock once per window of 1,024 messages and recorded the process's resident memory. A window's figure is its wall time divided by 1,024. The window percentiles show how the cost spreads along a run and where it stalls; they are not per-message latencies. They are within 1/64 of the true value, and the maximum is exact. Memory added is the resident high-water mark at the end of the run less the one when the first pass started, so it leaves out the loaded chunk of about 2.9 GiB. The figures below are the medians of the first-100M runs, in ns per message except the last column.

| Row | Window p50 | Window p99 | Window p99.9 | Window max | Memory added, MiB |
| --- | --- | --- | --- | --- | --- |
| polaris decode | 5.50 | 6.87 | 10.75 | 43.29 | 0 |
| Kirill-Katz decode | 5.06 | 6.37 | 10.50 | 83.05 | 0 |
| itchy decode | 13.12 | 17.75 | 22.25 | 112.55 | 0 |
| rust-finance decode | 12.12 | 16.00 | 21.50 | 104.45 | 0 |
| polaris normalize | 15.00 | 19.25 | 30.00 | 192.38 | 2 |
| rust-finance normalize | 14.00 | 18.00 | 23.25 | 142.13 | 0 |
| polaris book | 134.00 | 182.00 | 254.00 | 689.78 | 242 |
| rust-finance book | 144.00 | 190.00 | 264.00 | 2,390.87 | 283 |
| aanrv book | 164.00 | 268.00 | 384.00 | 6,343.43 | 415 |
| polaris NVDA book | 6.12 | 14.00 | 16.75 | 64.78 | 1 |
| Kirill-Katz NVDA book | 5.25 | 7.12 | 11.37 | 468.42 | 0 |
| rust-finance NVDA book | 12.75 | 17.25 | 22.50 | 184.25 | 1 |
| polaris e2e | 234.00 | 320.00 | 584.00 | 148,229.21 | - |
| rust-finance e2e | 284.00 | 356.00 | 452.00 | 25,723.59 | - |
| rust-finance e2e, live loop | 420.00 | 552.00 | 680.00 | 31,479.04 | - |

The e2e rows leave memory out. polaris's e2e source loads each chunk inside the session, so its growth includes the chunk, and rust-finance's peak varied from 3.6 to 6.1 GiB between runs. CPU time matched wall time within 0.7% in every row but rust-finance's live loop, whose producer and consumer each keep a thread busy (817.71 ns of CPU time per message against 414.38 of wall time).

### Run conditions

The host was quiet: the one-minute load average had a median of 1.57 over the 44 minutes and peaked once at 6.79, during a full-day round whose polaris book run fell inside the other runs' range. Each engine's book runs spread by under 4%. Figures from sessions on a busier host moved by up to 16% with no change to an engine's code, so compare rows within one session only. The 2026-05-18 day and the other projects' full-day rows were not rerun on v0.11.0.

### Build flags

The C++ projects were built with Apple clang at `-O3 -mcpu=native`, the flags of Kirill-Katz's Release build, and aanrv kept its `google::dense_hash_map` and `boost::object_pool`. The Rust rows used polaris's release profile plus `-C target-cpu=native`. rust-finance builds inside the harness under that profile, not under its own release profile, which uses thin LTO, 16 codegen units and overflow checks. Because the harness and flags differ from the session bench, these rows do not compare with the baseline above. The harness builds the other projects' sources and is kept outside this repository.
