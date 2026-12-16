# websocket

`polaris-source-websocket` is an ingest source over persistent WebSocket connections: one connection per stream, non-blocking polls on the caller's thread, reconnect inside the batch call.

It lives in its own crate so a consumer with no use for WebSocket or TLS crates leaves it out. Parsing venue JSON stays in the adapter; the source delivers message bytes.

## Source shape

[[crates/sources/websocket/src/source.rs#WebSocketSource]] polls one `tungstenite` socket per channel in turn, with no runtime and no `.await`, like the live SoupBinTCP source.

Each channel in [[crates/sources/websocket/src/config.rs#ChannelConfig]] has a `StreamId` and a [[crates/sources/websocket/src/config.rs#Connect]] that says where its connects come from. `Connect::Fixed` holds one [[crates/sources/websocket/src/config.rs#ConnectPlan]] used on every connect: the URL, the request headers, and the subscribe messages sent after the upgrade, each a text or a binary [[crates/sources/websocket/src/config.rs#ClientMessage]]. `Connect::Planned` holds a [[crates/sources/websocket/src/config.rs#ConnectPlanner]], which the host supplies to build a new plan before every connect, for a feed whose login token expires or whose URL counts reconnects. `Debug` prints header names and subscribe message lengths only, since header values and a login message can hold credentials, and prints a planner as `Planned`.

A text or binary message becomes one [[crates/sources/websocket/src/source.rs#WebSocketFrame]] that holds the message `Bytes` as the library read them, so there is no copy, and `ts_recv` is stamped right after the read returns. The library answers pings and close frames itself, and control frames never become frames. A host source that adds frames of its own, such as a response fetched over HTTP, builds them with [[crates/sources/websocket/src/source.rs#WebSocketFrame#new]] and pushes them into the batch the source fills.

The source reads no sequence from a message, so it numbers them: each channel counts its messages from 1 and stamps the count as the frame's `venue_seq`. A successful reconnect skips one value, so the adapter sees a sequence gap and flags `GAP_SUSPECT` on the first records after an outage, when messages sent while the channel was down are lost. [[crates/sources/websocket/src/source.rs#WebSocketSource#drain_reconnects]] hands each skipped value to the caller as a [[crates/sources/websocket/src/source.rs#Reconnect]] with the channel's stream, and `failed_reconnects` counts every failed attempt since the source connected. A call reads every live channel before it retries the lost ones, so the caller drains a reconnect before any frame of the new connection arrives. Two channels on one stream would interleave their counts and show false gaps, so `connect` refuses that configuration with `WebSocketError::DuplicateStream`.

The source has no frame pool and never returns `PoolExhausted`. When `max` is reached, unread messages stay in the socket or in the library's buffer. The start channel rotates per call so a busy first channel does not starve the others.

## Connect and TLS

A connect is blocking but bounded as a whole: socket connect, TLS and upgrade handshakes and subscribe together take at most `connect_timeout`, then the socket turns non-blocking.

Resolved addresses share the time equally, so one blackholed address cannot use all of it, and the handshakes run on a non-blocking socket polled against the same deadline, so a peer that sends slowly cannot stretch the bound.

Before each connect the source resolves the channel's plan: it takes a fixed plan as it is, or calls the planner with a [[crates/sources/websocket/src/config.rs#ConnectAttempt]]. That holds the channel's stream and an index that is 0 for the first connect and rises by one on every later attempt of that channel, failed ones included. The planner runs on the polling thread right before the dial. Its rustdoc requires it to build the plan from memory, without I/O, and to return an error when it cannot. An error on the first connect makes the constructor return `WebSocketError::Plan` with the stream.

[[crates/sources/websocket/src/connect.rs#open]] builds the stream. The plan's headers go on the upgrade request, marked sensitive, and its subscribe messages follow the upgrade in order. `wss://` channels use the optional `rustls::ClientConfig` in the configuration, so a test can trust a self-signed certificate. Without one, the source loads the platform root store the first time a `wss://` URL comes up, in the constructor or at a reconnect whose plan moved the channel to `wss://`, and every later connect reuses it, so no reconnect after that reads the keychain or builds a TLS config. Name resolution is not bounded. The message and frame size caps default to the library's 64 MiB and 16 MiB and are configurable; a message over the cap drops the connection.

A feed URL can hold a token in its query or a password in its userinfo, so only the dial sees the full URL. Logs, `WebSocketError::Connect` and the `Debug` of a plan or of a `WebSocketLinkConfig` print [[crates/sources/websocket/src/redact.rs#RedactedUrl]]: scheme, host, port and path, or `<unparsable url>` when no scheme or host parses. Log lines about a lost channel, a failed reconnect or a channel that gave up name the stream, since a planner error comes before any URL.

## Reconnect

A lost connection reconnects inside `recv_batch` without sleeping: the call polls every live channel first, then retries each lost channel whose backoff has passed. Frames read in that call are returned after the retry ends.

Peer close, a TCP drop with no close frame and a library error all count as lost. The wait starts when the loss is seen, so even the first retry waits `backoff_initial`; each failed attempt doubles it up to `backoff_max` and logs a `warn` with the attempt count and the next delay. A reconnect that closes before delivering any message counts as a failed attempt, so a venue that accepts the upgrade and then closes is retried at the backoff rate; a delivered message clears the count. Planner errors and failed root store loads on a reconnect count the same way: the source skips the dial, the counts rise, the backoff doubles, and the `warn` names the stream and the error. The source then retries a token that is not ready yet at the backoff rate. A retry runs the same blocking connect, so it holds the loop for at most `connect_timeout`, and only while that channel is down.

`reconnect_attempts` is optional, and unset by default: the source then retries until it is dropped. With a limit, after that many failures in a row the source is closed: the call that finds no frames returns `IngestError::Closed`, and every later call does too. With `Some(0)` the call that detects the loss returns `Closed` unless it also read frames, which it returns first. The first connect in the constructor does not retry.

permessage-deflate is not supported, since `tungstenite` lacks it.

## Keepalive

A channel with a [[crates/sources/websocket/src/config.rs#Keepalive]] sends that text or binary message on a timer from inside `recv_batch`, and drops the channel when nothing arrives for too long after one.

The first keepalive goes out one `interval` after the connect finished, and each later one an `interval` after the last. Any text or binary message from the server answers it, a reply or market data alike, since the source passes replies through without matching them. The source returns a reply to the adapter as a frame with the channel's next `venue_seq`.

The deadline counts from the first unanswered keepalive, so a `timeout` longer than the `interval` still fires. The source judges it only after a read that emptied the socket, because a poll whose budget ran out left messages unread. For a channel past its deadline the source does what a read error triggers: it logs a `warn` with the stream and the time waited, backs off and reconnects.

The socket is non-blocking. When a write or flush returns `WouldBlock`, the library keeps the frame in its write buffer, and the source flushes it on the next polls before it sends another keepalive, because that buffer has no size limit. Any other write error loses the channel. [[crates/sources/websocket/src/keepalive.rs#KeepaliveState]] holds these rules as pure state over the times the source passes in. Its unit tests run without a socket. A source without keepalives doesn't read the clock for them, and a call that polls one reads it once.

`connect` refuses a keepalive with a zero `interval` or `timeout` with `WebSocketError::InvalidKeepalive`.

## Feed contract link

With the `sequenced` feature, [[crates/sources/websocket/src/sequenced.rs#WebSocketLink]] is a `SequencedLink` that carries the polaris feed contract, for a `SequencedSource` from [[sources/sequenced]].

Each `subscribe` closes the current connection with a best-effort close frame and opens a new one through the same connect path as a channel. The upgrade sends the headers of [[crates/sources/websocket/src/sequenced.rs#WebSocketLinkConfig]], and the first message is the binary `SubscribeRequest` with the cursors, so nothing from the old subscription arrives after it returns. `poll` reads the non-blocking socket and decodes each binary message as one `FeedMessage`. It drops a text message or a binary one that does not decode, with one `warn` per connection, and reads on. A close or a read error ends the link. When the error comes after messages in the same poll, the poll hands those out first and reports the error on the next call. Reconnect, backoff, idle bound and gaps belong to the source, so the link has no retry of its own.

Without the feature the crate does not depend on prost or `polaris-source-sequenced`. Dev-dependencies turn the feature on in every workspace build, so the CI `feature-checks` job and the lefthook `check-member-defaults` command check the crate alone to build it without.

## Tests

Every case runs against a scripted server on `127.0.0.1:0`, plain and over TLS with a self-signed certificate; no external network is touched.

The `testing` feature holds the shared server, [[crates/sources/websocket/src/testing.rs#Server]], which accepts a set number of connections and runs one script per connection, or turns an upgrade down with `503`. It keeps each upgrade request's path, query and headers for the script, and selects the first subprotocol a client offers. With `sequenced` it adds [[crates/sources/websocket/src/testing/feed.rs#feed_server]], which plays one link `Script` per connection and records each subscribe request. The crate's dev-dependency on itself turns both features on, so the tests need no feature flags. The suite runs `EmptyYieldsZero`, `RespectsMax` and `DrainsInOrder` through `md_pipeline::ingest::testing::run_ingest_cases`, building each source from a `ScenarioSpec`; the builder returns only after the server wrote every frame, because `DrainsInOrder` stops at the first `Ok(0)`. Own cases: peer close with the client answering the close frame, TCP drop with no close frame, a half-received frame read as `Ok(0)` and then completed, a reconnect that sends the headers again and replays a text and a binary subscribe message, a `Sec-WebSocket-Protocol` header that the upgrade offers and the server selects, a planner that sees indexes 0, 1 and 2 across a connect, a refused attempt and a reconnect while each accepted connection gets the path, header and subscribe message of its own plan, two planned channels that count their attempts apart, a planner error on a reconnect counted as a failed attempt and followed by the doubled backoff, planner errors that spend the attempt limit and close the source, a planner error on the first connect that fails `connect`, a reconnect drained in an earlier call than the new connection's first frame, a keepalive sent each interval whose replies arrive as frames numbered on while a channel without one sends only its subscribe message, a zero keepalive interval or timeout refused before any connect, an unanswered keepalive that replaces the connection with a `warn` naming the time waited, data without replies that keeps a channel up, a 4 MiB keepalive held behind a server that stops reading and later delivered whole with no poll over 100 ms, logs and a connect error that show a planned channel's host and path without its token, header value or subscribe text, as recorded by a capturing `tracing` subscriber in `tests/support` that keeps every field of every event, the frame counter skipping one value across a reconnect and reporting it, a message over the size cap, two channels keeping their own `StreamId`, two channels on one stream refused before any connect, `Debug` output that shows a fixed plan's host and path and a planner as `Planned` but no query token, header value, subscribe text or value a planner captured, a backoff that waits out its delay without blocking any call, a source with no attempt limit that keeps retrying a closed port and counts each failed attempt, and a venue that closes every connection right after the upgrade, which must be retried at the backoff rate and then end the source.

`tests/sequenced.rs` runs `source_sequenced::testing::run_link_cases` over a `WebSocketLink` against `feed_server`, plain and over TLS, checks that a text message and a binary one that is not a `FeedMessage` are dropped while the link reads on, and checks that the link's logs and config `Debug` show its URL path without the query token.

### Read path bench

`benches/read_path.rs` is a custom-harness bench for the read path: the cost of an empty poll and messages per second over a loopback socket.

On an Apple M4 Pro (2026-12-13, three runs, with the frame counter in place): an empty poll costs 847 to 866 ns, and a burst of 500,000 64-byte messages reads at 56.4 to 58.2 ns per message, 17.2 to 17.7 million messages per second.

The `seq_` rows measure a `SequencedSource` over a `WebSocketLink`: each message is one `FeedMessage` with one 64-byte payload, decoded by prost, which allocates the session string and the payload list per message. On 2026-12-13, on the same host on battery, the plain source read 59 ns per message and the sequenced one 148 ns (6.8 million per second); an empty poll cost about 900 ns on both, which is the socket read. The 89 ns between them is the prost decode, its two allocations and the tracker.

The `ka_` rows repeat `empty_poll` and `read_burst` on a channel whose keepalive interval outlasts the run, so a clock read and the timer check are the only cost they add.

On 2026-12-16, on the M4 Pro on AC power, three runs alternated between `28fe9ac`, the commit before connect plans and keepalives, and the keepalive code. An empty poll took 834.6 to 855.6 ns before and 828.5 to 837.4 ns after, and a 64-byte message 54.1 to 56.0 ns before and 53.9 to 56.1 ns after. The `seq_` rows read 145.1 to 149.0 ns per message before and 145.4 to 147.8 ns after. One sequenced empty poll after the change took 856.5 ns against a 844.7 ns maximum before, inside the 839.8 to 889.2 ns that eight runs of the earlier commit spread over. With a keepalive, an empty poll took 836.7 to 885.1 ns, 20 to 50 ns over the plain row, and a message 53.8 to 56.4 ns, no different from the plain row, since one clock read covers a call that drains up to 64 messages.

On the M4 Pro host on AC power it measured about 850 ns per empty poll and about 57 ns per 64-byte message (17 million messages per second) in the release profile, matching the shortlist trial of the library. Run `cargo bench -p polaris-source-websocket --bench read_path`; `-- --test` smoke-runs it.
