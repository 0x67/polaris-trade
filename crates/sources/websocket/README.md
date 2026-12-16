# polaris-source-websocket

WebSocket ingest source over `tungstenite`. `WebSocketSource` reads a broker's or a venue's own messages, one connection per stream, and hands each to the venue adapter as it arrived. With the `sequenced` feature, `WebSocketLink` reads the polaris feed contract as the link of a `SequencedSource` from `polaris-source-sequenced`. Both poll non-blocking sockets on the caller's thread, with no async runtime.

The package is `polaris-source-websocket` and the library is imported as `source_websocket`.

The API reference is the workspace rustdoc at https://0x67.github.io/polaris-trade/ . Architecture notes are in `lat.md/sources/websocket.md` at the repository root.

## Usage

1. `WebSocketSource::connect(WebSocketConfig::new(channels))` opens one connection per `ChannelConfig` and implements `md_pipeline::IngestSource`. Each text or binary message becomes one `WebSocketFrame` that keeps the message `Bytes` as read, with no copy, and `ts_recv` stamped right after the read.
2. Each channel numbers its messages from 1 as the frame's `venue_seq`. A successful reconnect skips one number. The adapter then sees a sequence gap where messages were probably lost. `drain_reconnects` returns each skipped number as a `Reconnect`, and `failed_reconnects` counts the failed attempts.
3. With `sequenced`, `WebSocketLink::new(WebSocketLinkConfig::new(url))` is a `SequencedLink`. Each subscribe opens a connection and sends the binary `SubscribeRequest` as its first message, and each binary message after it decodes as one `FeedMessage`.

A lost connection reconnects inside `recv_batch`: the call polls the live channels first, then retries each lost channel whose backoff has passed. Each connect, including the TLS and upgrade handshakes and the subscribe messages, is bounded by `connect_timeout`. permessage-deflate is not supported.

## Features

| Feature | Default | Enables |
| --- | --- | --- |
| `sequenced` | no | `WebSocketLink` and `WebSocketLinkConfig`. Without it the crate does not depend on prost or the feed contract. |
| `testing` | no | `testing::Server`, a scripted local server, plain or over TLS, and with `sequenced` `testing::feed_server`, which plays link scripts. |

## Configuration

`WebSocketConfig::new(channels)` trusts the platform root store, caps messages at 64 MiB and frames at 16 MiB, bounds each connect at 5 s, retries with no attempt limit, and backs off from 100 ms doubling to 5 s.

| Field | Meaning |
| --- | --- |
| `channels` | One `ChannelConfig` per stream: its `stream` and its `connect`. `Connect::Fixed(ConnectPlan)` holds the `url`, the `headers` of the upgrade request, and the `subscribe` messages, text or binary, sent in order after every connect. `Connect::Planned` holds a planner that builds a `ConnectPlan` before each connect. `keepalive`, when set, is a message sent every `interval`; a channel that delivers nothing for `timeout` after an unanswered one reconnects. `connect` refuses channels that share a stream with `WebSocketError::DuplicateStream`, and a keepalive with a zero interval or timeout with `WebSocketError::InvalidKeepalive`. |
| `tls` | A `rustls::ClientConfig` for `wss://` channels, in place of the platform root store. |
| `max_message_size`, `max_frame_size` | A message or frame over the cap drops the connection. |
| `connect_timeout` | Bound on one connect: the socket connect, the TLS and upgrade handshakes and the subscribe messages. |
| `reconnect_attempts` | `None` retries until the source is dropped. `Some(n)` ends the source with `IngestError::Closed` after `n` failed attempts in a row on one channel. A reconnect that closes before delivering a message counts as failed. |
| `backoff_initial`, `backoff_max` | Wait after the first failure, doubling up to the maximum. |

`WebSocketLinkConfig::new(url)` has the same TLS, size and connect fields and its own `headers`; reconnect and backoff belong to the `SequencedSource`. `Debug`, logs and errors print a URL as its scheme, host, port and path, without the userinfo, query and fragment. `Debug` also prints header names without their values and a plan's subscribe messages as lengths, since any of these can hold credentials.

A feed whose login token expires, or whose URL counts reconnects, takes a planned channel. The source calls the planner on the polling thread right before each connect with a `ConnectAttempt`: the stream and an index that starts at 0 and rises with every attempt, failed ones included. The planner builds the plan from memory, without I/O. An error fails `connect` on the first attempt and counts as a failed attempt on a reconnect.

```rust
use std::sync::Arc;

use md_pipeline::StreamId;
use source_websocket::{ChannelConfig, ClientMessage, Connect, ConnectPlan, ConnectPlanner};

// `session_token` reads the token the host keeps fresh, from memory
let planner: ConnectPlanner = Arc::new(move |attempt| {
    Ok(ConnectPlan {
        url: format!("wss://feed.example/stream?reconnect={}", attempt.index),
        headers: Vec::new(),
        subscribe: vec![ClientMessage::Text(format!(r#"{{"token":"{}"}}"#, session_token()?))],
    })
});
let channel = ChannelConfig {
    stream: StreamId(0),
    connect: Connect::Planned(planner),
    keepalive: None,
};
```

A host can wrap the source in one of its own to add frames that don't come from the socket, such as a response fetched over HTTP. `WebSocketFrame::new(payload, ts_recv, stream, venue_seq)` builds such a frame, and the wrapper pushes it into the batch the inner source fills. Each call reads the live channels before it retries the lost ones, so a wrapper that calls `drain_reconnects` after every inner `recv_batch` sees a reconnect before any frame of the new connection.

## Testing

```bash
cargo nextest run -p polaris-source-websocket
```

Every test runs against a scripted server on `127.0.0.1:0`, plain and over TLS. `cargo bench -p polaris-source-websocket --bench read_path` measures an empty poll and a burst of messages over a loopback socket.

## License

Dual-licensed under either [MIT](../../../LICENSE-MIT) or
[Apache 2.0](../../../LICENSE-APACHE), at your option.
