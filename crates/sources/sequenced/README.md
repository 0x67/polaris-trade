# polaris-source-sequenced

The polaris feed contract, `polaris.feed.v1`, and the ingest source that reads it over any transport. A broker implements the contract to send market data to polaris over gRPC or WebSocket; [`docs/feed-contract.md`](docs/feed-contract.md) is the page for the broker. The crate builds on `polaris-pipeline` and `prost`.

The package is `polaris-source-sequenced` and the library is imported as `source_sequenced`.

The API reference is the workspace rustdoc at https://0x67.github.io/polaris-trade/ . Architecture notes are in `lat.md/sources/sequenced.md` at the repository root.

## Usage

1. The `v1` module has the generated messages: `FeedMessage`, `SubscribeRequest`, `Cursor` and `Kind`. The schema is `proto/polaris/feed/v1/feed.proto`.
2. A transport implements `SequencedLink`: `subscribe` drops the current subscription and opens one at a list of cursors, and `poll` appends the messages that are ready without blocking. `polaris-source-websocket` (feature `sequenced`) and `polaris-source-grpc` have links for WebSocket and gRPC.
3. `SequencedSource::new(link, streams, config)` wraps a link and implements `md_pipeline::IngestSource`. Each payload becomes one `SequencedFrame`, numbered by the message's sequence. The source subscribes on its first `recv_batch`, subscribes once per gap, and subscribes again with backoff when the link fails or delivers nothing for `idle_timeout`.
4. Between batches the caller takes `take_reset`, which is true once when an image or a new session needs the venue state rebuilt, and `drain_losses`, the runs of messages the source accepted as lost. The `datafeed` session does both when it runs a broker feed.

`Tracker` applies the sequence rules with no I/O, for a caller that polls a link and subscribes on its own.

## Features

| Feature | Default | Enables |
| --- | --- | --- |
| `rpc` | no | The tonic client (`v1::feed_client`) and server (`v1::feed_server`) of the `Feed` service; the crate depends on tonic only with this feature. |
| `testing` | no | `testing::ScriptedLink`, a link that plays one script per subscription, and `testing::run_link_cases`, the scenarios every link passes under a `SequencedSource`. |

## Configuration

`SequencedConfig::default()` has no attempt limit, a backoff from 100 ms doubling to 5 s, and a 15 s idle bound.

| Field | Meaning |
| --- | --- |
| `reconnect_attempts` | `None` retries until the source is dropped. `Some(n)` ends the source with `IngestError::Closed` after `n` failed attempts in a row. |
| `backoff_initial` | Wait after the first failure; each later one doubles it. |
| `backoff_max` | Longest wait between attempts. |
| `idle_timeout` | Silence longer than this, with no message of any kind, counts as a lost subscription. |

## Generated code

The Rust types are generated and checked in under `src/generated/`. Building the crate doesn't run `protoc` or a build script. The `generated` test compiles the schema with `protox`, runs `tonic-prost-build` and fails when the checked-in file differs. After a schema change, rewrite the file with:

```bash
BLESS=1 cargo nextest run -p polaris-source-sequenced --test generated
```

## Testing

```bash
cargo nextest run -p polaris-source-sequenced
```

## License

Dual-licensed under either [MIT](../../../LICENSE-MIT) or
[Apache 2.0](../../../LICENSE-APACHE), at your option.
