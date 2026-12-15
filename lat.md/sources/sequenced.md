# sequenced

`polaris-source-sequenced` holds the polaris feed contract, `polaris.feed.v1`: the protobuf messages and the `Feed` service a broker implements to send market data over gRPC or WebSocket.

## Feed contract

One message type carries every delivery form, so a broker can send single messages, batches, snapshots or any mix of them without negotiating anything first.

`proto/polaris/feed/v1/feed.proto` defines `FeedMessage` with a stream id, a session id, a sequence number, a `Kind` (`DATA`, `SNAPSHOT`, `HEARTBEAT`, `END_OF_SESSION`) and zero or more opaque payloads. `SubscribeRequest` carries one `Cursor` per stream: the session and the next sequence the subscriber wants. The `Feed` service has two calls: `Subscribe`, where polaris opens the call and the broker streams, and `Publish`, where the broker opens it and polaris answers with its cursors.

`docs/feed-contract.md` in the crate is the page for a broker: the three transports, the fields, the sequence and session rules, how to answer a subscribe, and what polaris does on a gap.

## Generated code

The Rust types are generated once and checked in under `src/generated/`, so building the crate needs no `protoc` and no build script, and the CI workflows stay unchanged.

The `v1` module in `src/lib.rs` includes the generated file from a module that allows `missing_docs`, `unused_qualifications` and `clippy::pedantic`, because a fix made by hand would be lost on the next regeneration. `rustfmt` skips files pulled in by `include!`, so formatting never changes them.

Without features the crate depends on `prost` alone. The `rpc` feature adds `tonic` and `tonic-prost` and compiles the generated client and server modules, which carry `#[cfg(feature = "rpc")]`. The generator runs with `build_transport(false)`, so the client has no `connect` helper and the crate does not need tonic's transport feature.

## Sequence tracker

[[crates/sources/sequenced/src/tracker.rs#Tracker]] holds the sequence state of one subscription and turns each `FeedMessage` into a [[crates/sources/sequenced/src/tracker.rs#Verdict]]. It does no I/O and reads no clock.

Every transport shares it, so one table of unit tests covers all of them. Each declared stream is joining, in order, answering a fresh subscription, inside an image, or ended:

1. Data: the first message of a stream starts it at the message's sequence, with no reset. In order, a message at the expected sequence is delivered, one whose payloads were all delivered is skipped, and one that overlaps is trimmed (`Deliver { skip, first_seq }`); `duplicates` counts what was dropped. A sequence above the expected one returns `Resubscribe`: the source drops the rest of the subscription and opens a fresh one at `cursors()`.
2. A fresh subscription (`subscribed()`) makes each stream's next message the server's answer. An answer at the cursor heals the gap; an answer above it is delivered with its true sequence and the missing run becomes a [[crates/sources/sequenced/src/tracker.rs#Loss]], so a broker with no replay window costs one fresh subscription per gap and never loops.
3. Images: the first `SNAPSHOT` chunk asks for a reset and every chunk returns `Image { last }`, whose payloads go out at `venue_seq` 0 after the reset. The next `DATA` is expected one past the image's sequence. An image over a stream that had a position loses the updates it folds in, the first image of a stream loses none, `DATA` inside an image is a protocol fault, and a fresh subscription opened mid-image records a loss of unknown size at the image's sequence.
4. Heartbeats carry the last sequence sent. One at or past the expected sequence asks for a fresh subscription; as the answer to one, it accepts the tail as lost.
5. Sessions: a new session id, or any message after `END_OF_SESSION`, starts a new session at the message's sequence and asks for a reset. The reset is asked once per new session id across streams, so a two-stream venue rebuilds once per trading day. Heartbeats never start a session.

`DATA` with no payload, at sequence 0 or with a sequence that overflows, an unknown kind, and messages on undeclared streams (stream ids above `u16::MAX` included) are skipped and counted in [[crates/sources/sequenced/src/tracker.rs#TrackerCounters]]. `take_reset` and `drain_losses` hand the session what it must act on.

## Sequenced source

[[crates/sources/sequenced/src/source.rs#SequencedSource]] is the ingest source over any [[crates/sources/sequenced/src/source.rs#SequencedLink]], a transport with two calls: `subscribe` at a set of cursors, and a non-blocking `poll`.

It subscribes on its first `recv_batch`. Each payload becomes a [[crates/sources/sequenced/src/frame.rs#SequencedFrame]] stamped with its message's receive time, so a batch shares one `ts_recv`. Frames that do not fit `max` wait for the next call.

1. Gaps: on `Resubscribe` the source drops the rest of what it polled, logs the stream and the expected sequence at `warn`, and subscribes once at the tracker's cursors.
2. Reset gate: the message that asks for a reset (an image's first chunk or a new session) ends the batch, its frames wait, and `recv_batch` returns `Ok(0)` until the session calls `take_reset`. So no frame from after the image reaches the adapter it replaces.
3. Reconnect: a `LinkError` from `poll` or `subscribe`, or silence past `idle_timeout`, takes the link down. The idle bound and the backoff start when `subscribe` returns, since a link may block in it until the broker answers. Attempts follow a backoff from `backoff_initial` doubling to `backoff_max`, at most one per call, so the caller's stop flag is read between them. Each failed attempt logs at `warn` with the next delay and adds to `failed_reconnects()`. With `reconnect_attempts` set, that many failures in a row with no message delivered close the source: `recv_batch` reports `IngestError::Closed` once the held frames are out.
4. Losses: a message that records a loss ends the batch and its frames wait for the next call, so a caller that drains losses between batches sees each loss before the frames after it. `drain_losses` hands them to the session and logs each at `warn`. The first protocol fault is logged once.

The `testing` feature adds [[crates/sources/sequenced/src/testing.rs#ScriptedLink]], which meets each subscribe with the next `Script` (serve a list of messages, optionally failing after them, or refuse) and records the cursors of every accepted subscribe in a `SubscribeLog`. It also adds [[crates/sources/sequenced/src/testing/cases.rs#run_link_cases]], which runs a list of [[crates/sources/sequenced/src/testing/cases.rs#LinkCase]] scenarios under a `SequencedSource` over links that a builder makes from a list of scripts. `LinkCase::ALL` holds every scenario; a link whose subscribe cannot fail, such as one the broker dials into, leaves out the two about refused subscribes. Each scenario waits for frames with a deadline, so a link over a real network passes them too, and the WebSocket and gRPC links run the same ones against scripted servers.

## Tests

The drift test checks the generated code against the schema, and the tracker's unit tests take one decision-table row each.

The tracker's tests in `src/tracker/tests.rs` also cover image chunks, a heartbeat tail gap, the end of a session, and two streams with their own sequences.

`tests/source.rs` runs the source over a `ScriptedLink`. `a_loss_ends_the_batch` serves a gap answered past it and checks that the frames after the loss come only once the loss was drained. `a_slow_subscribe_does_not_count_as_silence` uses a link that answers each subscribe after twice the idle bound and has its message ready on the third poll, so a source that started the idle clock before the call would drop every subscription. It runs the ingest contract cases once, since the contract's in-order case stops at the first `Ok(0)` and so holds only for a link whose messages are ready on the first poll. Then it runs every `run_link_cases` scenario: per-payload numbering of a batch, one subscribe per gap with the rest of the old subscription dropped, the reset gate behind an image, resuming at the cursor after the subscription ends, refused subscribes counted and retried, the attempt limit, and the idle bound. The crate's dev-dependency on itself turns `testing` on for its tests.

### Generated code matches the schema

[[crates/sources/sequenced/tests/generated.rs#checked_in_code_matches_the_proto]] compiles the schema with `protox`, runs `tonic-prost-build` with the crate's settings and compares the output with `src/generated/polaris.feed.v1.rs`.

A schema change or a generator upgrade without a regenerated file fails it. `BLESS=1` writes the fresh file instead.
