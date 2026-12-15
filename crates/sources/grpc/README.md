# polaris-source-grpc

gRPC links for the polaris feed contract. `GrpcLink` reads the `Feed/Subscribe` call a broker serves, and `GrpcAcceptLink` reads the `Feed/Publish` call a broker opens. Each is the link of a `SequencedSource` from `polaris-source-sequenced`, which turns messages into frames, answers gaps and reconnects. The crate builds on tonic and rustls.

The package is `polaris-source-grpc` and the library is imported as `source_grpc`.

The API reference is the workspace rustdoc at https://0x67.github.io/polaris-trade/ . Architecture notes are in `lat.md/sources/grpc.md` at the repository root. The [feed contract page](../sequenced/docs/feed-contract.md) lists the rules a broker implements.

## Usage

1. `GrpcLink::connect(GrpcConfig::new("https://feed.broker.example:443"))` starts the link, and its first subscribe opens the connection and the call.
2. With the `listen` feature, `GrpcAcceptLink::bind(GrpcListenConfig::new(addr))` listens for a broker that calls in. The first message the broker reads on each call contains the cursors.
3. Pass the link to `SequencedSource::new` with the venue's streams.

Each link runs its call on a thread of its own, named `polaris-grpc-feed`, with a current-thread tokio runtime, because tonic has no non-blocking read. The thread passes messages to the session through a bounded queue that `poll` reads without blocking, and the session thread never enters a runtime. When the queue is full the thread stops reading the call, and HTTP/2 flow control stalls the broker. Dropping a link ends the call and joins the thread.

## Features

| Feature | Default | Enables |
| --- | --- | --- |
| `listen` | no | `GrpcAcceptLink`, `GrpcListenConfig` and `ListenTls`, with tonic's server half. |
| `testing` | no | `listen`, plus `testing::ScriptedServer`, a loopback `Feed` server that meets each `Subscribe` call with the next link script, and `testing::dial_in`, a broker that plays scripts into a listening link. |

## Configuration

`GrpcConfig::new(endpoint)` starts with empty metadata, the platform root store, a 5 s connect bound and a queue of 1024 messages.

| Field | Meaning |
| --- | --- |
| `endpoint` | URL of the broker's `Feed` service. An `https://` URL connects over TLS. |
| `metadata` | Name and value pairs sent with every `Subscribe` call, such as `authorization`. `connect` checks each once and marks the values sensitive; `Debug` prints the names only. |
| `tls_root` | PEM of the one root certificate the endpoint must chain to, in place of the platform root store. |
| `connect_timeout` | Bound on each subscribe: the TCP and TLS handshakes when there is no connection, and the broker's answer to the call. |
| `queue` | Messages held between the call and the session's poll. |

`GrpcListenConfig::new(bind)` listens in plaintext with no token and a queue of 1024 messages.

| Field | Meaning |
| --- | --- |
| `bind` | Address to listen on. An address off loopback needs `token`. |
| `token` | The value every call must send as its `authorization` metadata. A call without it gets `UNAUTHENTICATED`. |
| `tls` | A `ListenTls` with a PEM certificate chain and key; `None` serves plaintext. `Debug` leaves the key and the token out. |
| `queue` | Messages held between the call and the session's poll. |

TLS runs on rustls with the aws-lc-rs crypto provider, the one the rest of the workspace uses.

## Testing

```bash
cargo nextest run -p polaris-source-grpc
```

Every test runs against a server on `127.0.0.1:0`. `cargo bench -p polaris-source-grpc --bench read_path` measures an empty poll and a burst of messages over a loopback call.

## License

Dual-licensed under either [MIT](../../../LICENSE-MIT) or
[Apache 2.0](../../../LICENSE-APACHE), at your option.
