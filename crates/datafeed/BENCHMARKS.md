# Benchmarks for datafeed

How to run the benches of `polaris-datafeed`, compare a run with the committed baseline and refresh it. The workspace [`BENCHMARKS.md`](../../BENCHMARKS.md) has the results. Commands run from the workspace root, and the file paths below are relative to `crates/datafeed/`.

## NASDAQ pipeline bench

`benches/nasdaq_pipeline.rs` replays the first 100,000,000 messages of a
full-day NASDAQ ITCH 5.0 capture three times: decode alone, the session with
its stage timers off (throughput), and the session with them on (feed, book
apply, book derive and egress latency). It needs the `observability` feature
and a capture that is not in the repository, so CI does not run it.

```bash
NASDAQ_ITCH_SAMPLE=/path/to/nasdaq_v5_2020-01-30.bin.zst BENCH_HOST=<label> \
  cargo bench -p polaris-datafeed --features observability --bench nasdaq_pipeline
```

A run takes two to three minutes on the baseline host and writes
`crates/datafeed/benches/results/nasdaq_metrics.json`, which git ignores.
`BENCH_MAX_MESSAGES` changes the message cap, `BENCH_CPU` adds a CPU name to the
report, and `BENCH_OUT` moves the report. A relative `NASDAQ_ITCH_SAMPLE`
resolves against `crates/datafeed/`, and the report records the path as given.

### Stack position and run speed

The speed of a run depends on where the process stack starts. On the baseline
host (Apple M4 Pro, 16 KiB pages) a 16-byte access to a stack slot is slow when
a page boundary falls in its middle. `book_derive` keeps its two depth arrays on
the stack, with 24-byte rows written by 16-byte stores. The book derive stage is
therefore slow at ten stack positions 48 bytes apart in every 16,384 bytes:
about 65 ns per segment against 29 at five of them, and 32 to 37 ns at the other
five. Other frames on the per-message path have accesses of the same kind at
positions of their own, some of them outside every timed stage. The stack
pointer at `main` moves 16 bytes for each 16 bytes of environment and arguments,
and two runs with a byte-identical environment can still start 16 bytes apart.
The report therefore records two addresses of its run and the mean of each
window of samples:

- `layout.stack_low14` is the low 14 bits of the address of a local in `main`.
  `layout.adapter_low14` is the low 14 bits of the address of the boxed adapter
  in the instrumented pass, a heap address. On the baseline host address
  randomization moves the stack by whole 16 KiB pages, so it leaves the low 14
  bits alone.
- Each stage has `window_samples` (1,000,000) and `window_means_ns`, the mean
  of each full window of that many samples in arrival order. A partial last
  window is left out. When a stage changes speed partway through a run, these
  means show a step.

To compare two builds, start both with the same small environment (for example
`env -i` with the bench variables alone), check that their reports show the same
`layout.stack_low14`, and keep that value where every frame from `main` down
lies inside one page: about 5,300 to 14,400 on the baseline host. In a run
capped at 10,000,000 messages a `stages.book_derive.p50_ns` of 41 goes with a
level derive stage and 42 or more with a raised one: p50 and p90 read 83 or 84
at the five slow positions and p50 reads 42 at the other five. The stage figures
cannot rule out a position on their own, because part of the affected code runs
outside the timed stages, so compare throughput over several runs as well.

### Regression test

`tests/bench_regression.rs` compares a run with the committed baseline. It is
part of the normal suite:

```bash
cargo nextest run -p polaris-datafeed --test bench_regression
```

Without a fresh run it checks that `benches/baseline/nasdaq_metrics.json` has
the capture sha256, message cap and host that `benches/baseline/manifest.json`
names, and that its `capture.path` is relative. With `benches/results/nasdaq_metrics.json` present, a run from another
capture or with another cap fails, and a run whose `BENCH_HOST` differs from the
manifest's `baseline_host` passes with a line saying the timing comparison was
skipped. A run from the baseline host fails when a stage p50 or p99, the decode
mean or the throughput is outside the manifest's `tolerance`.

### Charts

`examples/plot_nasdaq_pipeline.rs` draws the baseline as
`docs/bench/nasdaq_stage_latency.svg` and `docs/bench/nasdaq_percentiles.svg`,
the two charts in the workspace `BENCHMARKS.md`; the workspace README shows the first. `BENCH_METRICS` points it at another
report, such as a fresh run, and `BENCH_PLOT_DIR` writes the charts to another
directory:

```bash
cargo run -p polaris-datafeed --example plot_nasdaq_pipeline
```

### Refreshing the baseline

1. Close other heavy work on the baseline host, and run no other cargo job
   during the bench.
2. Run the bench command with the manifest's capture and
   `BENCH_HOST=<baseline_host>`. Give `NASDAQ_ITCH_SAMPLE` as a relative path
   for this run: the report stores it in `capture.path`, the baseline is
   committed, and an absolute path would publish a local directory name. The
   test fails on a baseline whose `capture.path` is absolute.
3. Copy `benches/results/nasdaq_metrics.json` over
   `benches/baseline/nasdaq_metrics.json`.
4. For a new capture or cap, set `capture.sha256` and `capture.max_messages` in
   the manifest to the values in the report. For a new host, set
   `baseline_host` and choose the tolerances again from at least three runs.
5. Run the test command above.
6. Redraw the charts with the plot command above, and update the figures in
   the workspace `BENCHMARKS.md` and the three in the workspace README's
   `## Performance` section.

## Feed session handoff bench

`benches/feed_session.rs` times the two feed session handoffs. It replays the
vendored order-book reference fixture, repeated 1,000 times, through
`session::run`, which publishes in place, through a `SinkSession`, the binary's
path, and through `FeedSession::poll` with a host loop that publishes each
polled record. It prints the median ns per record of each pass and the median
paired difference of each session against `session::run`. It needs no capture
and no feature:

```bash
cargo bench -p polaris-datafeed --bench feed_session
```

`BENCH_ROUNDS` sets the number of rounds per pass (33 when unset). It has no
baseline or regression test.
