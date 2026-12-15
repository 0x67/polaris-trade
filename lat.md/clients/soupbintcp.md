# client-soupbintcp

SoupBinTCP v3.0 client: wire codec, login and heartbeat session, async and synchronous APIs over one state machine, and the compressed variant as a setting of each session.

Depends on [[core]] alone; the stream types of [[socket]] (`MioTcp`, tokio `TcpStream`) are the transports it is tested over.

## Session state machine

`session.rs` holds the one protocol state machine both APIs drive: login state, sequence, outbound buffer and heartbeat deadlines.

Receive lands bytes straight into the decode buffer's spare capacity through `StreamRecv::recv_into`; the buffer advance relies on that `unsafe` trait's length contract, cited at its one `advance_mut`. Outbound bytes queue in one buffer whose front is the resume point of a partial write, shared by both drivers so wire order holds; a payload over 65534 bytes is `FrameTooLarge` and queues nothing, since the `u16` length prefix counts the type byte. `next_deadline` on [[crates/clients/soupbintcp/src/client.rs#SoupBinClient]] sits in an impl with no transport bound: login deadline while authenticating, else the sooner of heartbeat send and server-silence deadlines, leaving the send deadline out while writes are queued (writable readiness wakes the caller then).

## Compression

[[crates/clients/soupbintcp/src/config.rs#Compression]] in the config says which stream the server sends: `Plain`, the default, or `Zlib`, the compressed variant with one zlib stream per connection. The client's packets are plain either way.

Each session reads its own setting at run time, so one process can hold a zlib session and a plain one. A rebroadcast server needs that when its exchange sends the zlib stream and its consumers read plain packets ([[broadcast#Upstream driver]]). The `compressed` feature only compiles `flate2` in. Without it, `Session::new` returns `SoupBinError::CompressionUnavailable` for `Zlib`, and `start` and `connect` pass the error on before a byte is sent. [[crates/clients/soupbintcp/src/config.rs#Compression#is_available]] lets a host refuse such a config before it connects.

The session holds an `Option` of the inflater. In a build without the feature the inflater type in `inflate.rs` has no value. The receive path, `staged` and both drivers then have one code path with no `cfg` in it, and only `Session::new` picks its `Zlib` arm by feature.

On a zlib session, socket bytes land in a staging buffer and [[crates/clients/soupbintcp/src/compressed.rs#CompressedReader#feed]] inflates at most `decode_buf_capacity` bytes per step, which the caller dispatches before the next step. The socket is read again only once staged input and pending inflate output (`capped`) are used up, and the async driver skips its readiness wait while input is staged, since the socket may hold nothing more. A replay backlog decodes in full; a zlib bomb stays within the per-step bound.

## Wire codec

One codec serves both ends of the protocol: the client session, a server and the test mock all build and read packets through `codec`.

[[crates/clients/soupbintcp/src/codec.rs#encode_packet]] writes `Length[2 BE] + Type[1] + payload` and refuses a payload over `MAX_PAYLOAD` (65534 bytes) without appending. The login packets have their own functions: [[crates/clients/soupbintcp/src/codec.rs#encode_login_request]] and [[crates/clients/soupbintcp/src/codec.rs#parse_login_request]] (user 6, password 10, session 10, sequence 20), [[crates/clients/soupbintcp/src/codec.rs#encode_login_accepted]] and [[crates/clients/soupbintcp/src/codec.rs#parse_login_accepted]] (session 10, sequence 20), and [[crates/clients/soupbintcp/src/codec.rs#encode_login_rejected]] with a [[crates/clients/soupbintcp/src/codec.rs#RejectReason]]. Text fields are left-justified and cut at their width, the sequence is right-justified, and parsing trims them.

The session's `queue` and `queue_login` call these encoders, and `tests/common` builds its scripted server packets from them, so the unit tests in `codec.rs` pin the byte layout against hand-written packets. `Debug` on [[crates/clients/soupbintcp/src/codec.rs#LoginRequest]] and on [[crates/clients/soupbintcp/src/config.rs#SoupBinClientConfig]] prints `[REDACTED]` for the password.

## Synchronous API

`start` (queues login) and `poll` ([[crates/clients/soupbintcp/src/session.rs]]) run a whole session with no runtime over `StreamRecv + StreamTrySend`.

Both take the caller's `now` and read no clock themselves, so the login timeout counts from the instant passed to `start` on the same clock as every `poll`, and a host on a replay or test clock gets the same timeouts as a live one.

Each `poll(now)` resumes partial writes, queues a client heartbeat when due (before receiving, so a busy feed never starves it), then receives and dispatches until a message or a drained socket; `None` therefore means the socket reported nothing, safe for edge-triggered parking on a `ReadySet` ([[socket#Readiness]]). It yields data and every lifecycle event in [[crates/clients/soupbintcp/src/event.rs#SoupBinEvent]], including login accepted or rejected and heartbeat timeout. Closed sessions flush what is queued, then return `EndOfSession`; a login timeout drops the unsent login, so the next `poll` returns `EndOfSession` too. Peer close without end of session is `Transport(PeerClosed)`.

## Async API

`connect`, `recv`, `recv_managed`, `send_unsequenced`, `logout` and `tick_heartbeat` keep their signatures over `StreamRecv + StreamSend + AsyncReady`.

They call the same state machine: login rejection and timeout are `connect` errors, and `tick_heartbeat` reports a heartbeat timeout as an event, as `poll` does. `recv_managed` (feature `tokio`) also drives heartbeats from a tokio timer. [[crates/clients/soupbintcp/src/frame.rs#Frame]] carries inherent `sequence()` and bytes through `AsRef<[u8]>`.

## Decisions

What changed from the previous client, which trusted a safe trait's length inside `unsafe` code and offered no complete synchronous session.

- The stream receive trait was safe while the client called `unsafe advance_mut(n)` on its result, so a wrong `n` from safe code exposed uninitialised memory. `StreamRecv` is now an `unsafe trait` carrying that contract.
- An empty destination buffer read as end of stream on a live peer; the transport now returns `Ok(0)`, and the client's reserve before each read is no longer load-bearing.
- The old synchronous `poll_recv` covered receive only, after an async connect. `start` and `poll` now run login, heartbeats, partial writes and logout with no runtime.
- Heartbeat timeout became an event that closes the session (later calls return `EndOfSession`) instead of an error variant.
- Compressed receive capped one read's inflated output at `decode_buf_capacity` and failed with `FrameTooLarge` past it, killing any session whose read inflated larger (normal under replay backlog). It now inflates in bounded steps.
- `compressed` was a compile-time switch: with it on, every session in the binary inflated the server stream. One process could not hold a zlib session and a plain one, and the feature could not join a workspace build whose other members speak plain packets. The stream is now a config value.
- `ClientState::Disconnected` could never be observed, since `start` and `connect` queue the login before returning; a session now starts `Authenticating`.
- Kept: the transport is injected, never built by the client, and the async method signatures.

## Tests

One protocol table in `tests/common` runs through `start`/`poll` over `MioTcp` parked on a `ReadySet` (`table_over_mio_sync_poll`) and through the async API over tokio `TcpStream` (`table_over_tokio_async`).

Each of the two tests runs the table once per stream the build reads: plain, and zlib with the `compressed` feature, both in one process.

With `observability`, `session_counters_follow_the_protocol_table` runs three table cases through the sync driver under a `metrics-util` debugging recorder. It calls `describe_metrics` first. With the gate in `transport_core::telemetry` on, it expects `client.sessions` for `login`, `logout` and `eos` and one `client.heartbeats`, each labelled `protocol="soupbintcp"` and with the unit `Count`; with the gate off, it expects an empty snapshot.

Cases: login accepted (after an early server heartbeat), rejected and timed out, sequenced data with debug dropped, a burst of about 64 KiB in one server write (on the zlib stream, one read inflating far past the decode buffer, then logout so a stalled client fails on the server's read timeout), heartbeats both ways, heartbeat timeout, partial writes resumed byte-exact under a small send buffer, logout, end of session, peer close; each step asserts the message yielded. The mock server is a std thread that builds its packets with the `codec` encoders, zlib-framing its writes when the test asks for the zlib stream. `managed.rs` covers `recv_managed`; `compressed.rs` shows an inflate bomb yields at most the cap per feed and repeat feeds allocate nothing. In-crate session tests prove steady-state ingest of a plain stream allocates nothing, a zlib config is refused at `start` in a build without the feature (`zlib_without_feature_is_unavailable`), `next_deadline` drops the send deadline while writes are queued, and a login timeout under send backpressure is followed by `EndOfSession`. In-crate `codec` tests compare each login packet with hand-written bytes (fields justified and cut at their width), check that every packet type parses back, that a 65534-byte payload is written and a 65535-byte one appends nothing, that a login request of the wrong length or with a non-numeric sequence is refused, and that `Debug` on the login request and on the config leaves the password out. Fuzz targets for framing and inflate are under [[clients#Fuzzing]].

### Feature builds

The workspace feature list that CI and `lefthook.yml` share turns `compressed` on. The feature set of the CI workspace job then runs the protocol table over the plain and the zlib stream in one build.

The build without the feature is the only one that refuses a zlib config. The CI `rust` job tests it with default features. The CI `feature-checks` job and the lefthook `check-member-defaults` pre-push command lint and test it with `tokio`, which is step 3 of the post-task checklist in `AGENTS.md`; no other local command builds it. Members whose peer or mock server writes plain packets share the workspace build with the feature on, since their configs ask for the plain stream ([[tests#Live session against a mock server]]).
