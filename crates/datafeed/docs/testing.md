# Testing datafeed with local data

The tests on this page are `#[ignore]`d and take their inputs from the environment. A test runs with `crates/datafeed/` as its working directory, so give absolute paths. Commands run from the workspace root. The crate [README](../README.md) has the commands for the normal suite.

## Seam parity

Seam parity on the ITCH prefix fixture of the NASDAQ venue crate:

```bash
NASDAQ_ITCH_PREFIX="$PWD/crates/venues/nasdaq/tests/fixtures/nasdaq_itch_v5_prefix.bin" \
  cargo nextest run --release -p polaris-datafeed --test seam_parity --run-ignored all
```

## Full-day inputs

The next commands read a full-day NASDAQ TotalView-ITCH 5.0 sample
(`NASDAQ_ITCH_SAMPLE`, a length-prefixed dump as `.bin.zst` or `.gz`) and, for
the parity gate, a reference order-book directory (`ORDERBOOK_REFERENCE_DIR`).
Neither is in the repository.

## Determinism

Determinism over the full day (two replays, per-rtype digests compared):

```bash
NASDAQ_ITCH_SAMPLE=/path/to/nasdaq_v5_2020-01-30.bin.zst \
  cargo nextest run --release -p polaris-datafeed --test determinism \
  --run-ignored ignored-only --no-capture
```

## Order-book parity

Full-day order-book parity against the reference. It prints a progress line
every 10M frames. The first run hashes the reference files once and writes a
`.verified-<sha256>` marker next to them:

```bash
NASDAQ_ITCH_SAMPLE=/path/to/nasdaq_v5_2020-01-30.bin.zst \
ORDERBOOK_REFERENCE_DIR=/path/to/reference-orderbook/2020-01-30 \
  cargo nextest run --release -p polaris-datafeed --test orderbook_reference_parity \
  --run-ignored ignored-only --no-capture \
  -E 'test(full_day_nasdaq_replay_matches_reference_l1_l2_l3)'
```

For a bounded smoke run of the same test, set `PARITY_MAX_MESSAGES=10000000` on
that command. It stops after that many frames.

## Throughput probes

The throughput probes run a decode-only drain, then the session behind a no-op
tap. `PARITY_MAX_MESSAGES` bounds them, `PARITY_BATCH` overrides the 512-frame batch,
and `PARITY_OHLCV_RESOLUTIONS=1s,1m` narrows the session probe's OHLCV set:

```bash
NASDAQ_ITCH_SAMPLE=/path/to/nasdaq_v5_2020-01-30.bin.zst PARITY_MAX_MESSAGES=10000000 \
  cargo nextest run --release -p polaris-datafeed --test orderbook_reference_parity \
  --run-ignored ignored-only --no-capture \
  -E 'test(full_day_nasdaq_decode_only_drain) | test(full_day_nasdaq_session_noop_tap)'
```
