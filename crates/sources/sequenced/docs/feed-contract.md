# The polaris feed contract

`polaris.feed.v1` is what a broker implements to send market data to polaris over gRPC or WebSocket. The schema is [`proto/polaris/feed/v1/feed.proto`](../proto/polaris/feed/v1/feed.proto). This page says what a broker sends, in which order, and what polaris does with it.

The contract defines sequence numbers, sessions and message kinds. Polaris does not read the payloads at this layer: each payload is one venue message, and the venue adapter configured in polaris decodes it. For NASDAQ that is one TotalView-ITCH 5.0 message without its length prefix.

## Transports

A broker serves one of three transports, and all three send the same messages.

1. **gRPC, polaris calls the broker.** The broker serves `Feed/Subscribe`. Polaris opens one call per subscription, sends its cursors as the `SubscribeRequest`, and reads the stream of `FeedMessage`s. Credentials go in the call metadata, such as `authorization`; an `https://` endpoint connects over TLS. To move to a new position polaris cancels the call and opens a new one. Polaris waits for the response headers before it counts a subscribe as open, so a server that sends its headers only with the first message must send one within the subscriber's connect timeout (5 s by default).
2. **gRPC, the broker calls polaris.** Polaris serves `Feed/Publish`, for a broker that cannot accept an inbound connection. The broker opens the call and reads the first response message, a `SubscribeRequest` with the cursors, then streams `FeedMessage`s from that position. A listener bound off loopback requires the token polaris was given as the call's `authorization` metadata; TLS is optional. The status that ends a call tells the broker what to do:
   1. `ABORTED`: polaris needs a new position. Call again and read the new cursors first.
   2. `UNAVAILABLE`: polaris is not ready for a call yet. Retry.
   3. `ALREADY_EXISTS`: a call is already open. Polaris reads one call at a time.
   4. `UNAUTHENTICATED`: the token is missing or wrong.
3. **WebSocket, polaris connects to the broker.** Credentials go in the upgrade request's headers. The first message on every connection is polaris's binary `SubscribeRequest`; after it, every message from the broker is one binary frame that contains one encoded `FeedMessage`. Polaris drops a text message or a binary one that does not decode. To move to a new position polaris closes the connection and opens a new one.

Each message must fit the receiver's limit: 4 MiB on gRPC, tonic's default, and 64 MiB on WebSocket. An image larger than that goes out in several `SNAPSHOT` messages.

## Messages

`FeedMessage` is the only message a broker sends.

| Field | Meaning |
| --- | --- |
| `stream` | The venue stream the message belongs to, numbered as the polaris venue declares them; NASDAQ has one stream, `0`. Messages on an undeclared stream are skipped. |
| `session` | Any string that changes whenever the numbering restarts: a new trading day, a broker restart. |
| `seq` | `DATA`: the sequence of the first payload. `SNAPSHOT`: the last sequence the image includes. `HEARTBEAT`: the last sequence sent on the stream. |
| `kind` | `DATA`, `SNAPSHOT`, `HEARTBEAT` or `END_OF_SESSION`. `KIND_UNSPECIFIED` and unknown values are skipped. |
| `payloads` | Zero or more venue messages. A `DATA` message with none is skipped. |
| `snapshot_last` | Set on the last message of an image. |

`SubscribeRequest` holds one `Cursor` per declared stream: the `session` and the `next_seq` polaris wants next. A cursor with `next_seq` 0 and an empty `session` asks for the stream's current position.

## Sequence rules

1. Sequences count per stream and per session. They start at 1 and rise by one per payload, so a `DATA` message of `n` payloads at `seq = s` covers `s` to `s + n - 1`, and the next one starts at `s + n`. A `DATA` message at sequence 0 is skipped.
2. A new `session` value starts a new session at the message's sequence, and polaris rebuilds the venue state before the adapter decodes the message's payloads. So does any message after `END_OF_SESSION` on that stream, except a heartbeat.
3. Send a `HEARTBEAT` on every stream that has been quiet for a few seconds. Polaris compares its `seq` with its own position. A heartbeat past that position shows a gap at the end of a quiet stream. Polaris treats a subscription with no message of any kind for 15 s, its default idle bound, as lost and subscribes again.
4. Polaris drops a payload it has already delivered: a message wholly behind its position is skipped, and one that overlaps it is trimmed to the new payloads.

## Delivery forms

One message type covers each form, and a broker can mix them on one stream without telling polaris first.

| Form | What the broker sends | What polaris does |
| --- | --- | --- |
| Sequential | `DATA`, one payload, `seq = s` | one frame at `venue_seq` `s` |
| Batched | `DATA`, `n` payloads, `seq = s` | `n` frames at `venue_seq` `s` to `s + n - 1`, with one receive time |
| Snapshot | one or more `SNAPSHOT` messages at `seq = s`, the last with `snapshot_last` | rebuilds the venue state, then feeds each payload at `venue_seq` 0; the next `DATA` must start at `s + 1` |
| Mixed | any interleaving of the above | handles each message by its kind |

The payloads of an image restate the state at sequence `s` as venue messages, for an order book its resting orders. The image's size does not depend on `s`. A `DATA` message between the first chunk of an image and its last is a protocol fault: polaris skips it and logs it once.

## Answering a subscribe

A cursor at `next_seq` `s` gets one of three answers, and the broker picks whichever it can give.

1. `DATA` from `s`, if the broker still holds it. The gap heals and nothing is lost.
2. An image at the current sequence, if the broker cannot replay from `s`. Polaris rebuilds from it and records the updates the image folds in as lost: the book is whole again, but no consumer receives those updates as events.
3. `DATA` from a later sequence, if the broker can do neither. Polaris records the skipped run as lost, and the venue adapter flags the next records `GAP_SUSPECT`.

When the cursor asks for the current position (`next_seq` 0), the broker answers with an image or with `DATA` from where the stream is now. A stream's first image loses nothing, so a book feed should start with one. For a session the broker has ended, it can answer from the current session: the new session value makes polaris rebuild.

## Gaps

Polaris asks once per gap and then accepts the answer, so a broker with no replay window costs one fresh subscription per gap and never a loop.

1. A `DATA` message above the next expected sequence, or a heartbeat at or past it, is a gap. Polaris drops the rest of the subscription and subscribes once at its cursors.
2. The broker's answer decides the outcome, as the previous section lists.
3. Each loss polaris accepts reaches its consumers as a `Control` record of kind `GapDetected`, with `venue_seq` set to the first missing sequence and `aux` to the count of missing messages, before the records that follow the gap.

## Back-pressure and reconnect

A slow polaris slows the broker down; it never drops data to keep up.

1. On gRPC polaris holds up to 1024 messages between the call and the session. When that queue is full it stops reading the call, and HTTP/2 flow control stalls the broker's sends until the session catches up.
2. On WebSocket the messages polaris has not read stay in the socket, and TCP flow control does the same.
3. When a connection fails, or a subscription delivers no message within the idle bound, polaris subscribes again at its cursors with a backoff from 100 ms doubling to 5 s by default. It retries until it is stopped, unless its configuration sets an attempt limit.
