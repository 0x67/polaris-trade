# grpc

`polaris-source-grpc` reads the `Feed/Subscribe` call a broker serves, or the `Feed/Publish` call a broker opens, as the link of a [[sequenced#Sequenced source]], so a broker's gRPC feed is polled like every other source.

## Link shape

[[crates/sources/grpc/src/link.rs#GrpcLink]] runs the call on a thread of its own, because tonic has no non-blocking read, and hands its messages to the session through a bounded queue.

`GrpcLink::connect` starts one thread named `polaris-grpc-feed` with a current-thread tokio runtime, so the session thread never enters a runtime. The connection is opened lazily by tonic on the first subscribe and again on a later one after it fails.

`subscribe` raises a generation number and hands the cursors to the thread, which aborts the current call and opens a new `Subscribe` call. It blocks until the broker answers, with the response headers or an error status, or until `connect_timeout` passes, so a refused call is a failed subscribe and counts in `failed_reconnects`. A broker whose server holds the headers back until its first message must send one within that bound.

`poll` never blocks: it takes queued messages with `try_recv` and skips those tagged with an older generation, which a replaced call left in the queue. A call that ends reaches `poll` as `LinkError::Ended`, and one that fails as `LinkError::Transport` with the `tonic::Status`; either comes after the messages queued before it, and the source then runs its reconnect schedule.

## TLS and metadata

An `https://` endpoint connects over rustls on aws-lc-rs, the crypto provider the rest of the workspace uses, so `ring` stays out of the crate's graph.

By default the link trusts the platform root store. `tls_root` in [[crates/sources/grpc/src/config.rs#GrpcConfig]] replaces it with one PEM root, for a broker on a private CA and for the tests.

`metadata` is sent with every `Subscribe` call, for credentials such as `authorization`. `GrpcLink::connect` checks every name and value once, fails with `GrpcError::Metadata` naming the bad entry, and marks the values sensitive. The config's `Debug` prints the names only.

## Back-pressure

The queue holds `queue` messages, 1024 by default ([[crates/sources/grpc/src/config.rs#GrpcConfig]]). When it is full the thread stops reading the call.

The unread call then stops releasing HTTP/2 flow-control window, and the broker's send stalls until the session drains the queue, so a slow session pushes back on the broker instead of losing data.

## Shutdown

Dropping the link drops its channels, which ends the thread's loop. The thread shuts its runtime down without waiting for a name lookup in flight, and the link joins it, so the call is closed when the drop returns.

The runtime is built, run and dropped on the feed thread, so dropping the link inside a host's tokio runtime does not hit tokio's panic for a runtime dropped in async code.

## Accept link

[[crates/sources/grpc/src/accept.rs#GrpcAcceptLink]], behind the `listen` feature, serves `Feed/Publish` for a broker that cannot accept an inbound connection, and reads it through the same bounded queue.

`GrpcAcceptLink::bind` listens on `bind` from [[crates/sources/grpc/src/config.rs#GrpcListenConfig]] and starts the `polaris-grpc-feed` thread, which runs tonic's server on a current-thread runtime. An address off loopback with no `token` fails with `GrpcError::OpenBind`. With a token set, a call whose `authorization` metadata differs is refused with `UNAUTHENTICATED`; the comparison has no early exit. `tls` serves TLS from a PEM certificate chain and key.

A call is accepted only while a subscribe waits for one, and one call is read at a time. A call before the first subscribe, or after the broker ended its last call and before the source subscribes again, gets `UNAVAILABLE`, which a broker retries; a second call while one is open gets `ALREADY_EXISTS`. The first response message of an accepted call is a `SubscribeRequest` with the waiting subscribe's cursors.

`subscribe` never fails. It records the cursors and raises the generation, and when a call is open it ends that call with `ABORTED` and stops reading it, so the broker calls again and gets the new cursors first. A second `SubscribeRequest` on the open call was rejected: messages the broker sent before reading it would arrive after the gap with higher sequences, and the tracker would record a loss the broker could have healed. Messages the ended call left in the queue carry the old generation and never reach a poll, as with `GrpcLink` ([[crates/sources/grpc/src/inbox.rs#Inbox]]). A new call is a new HTTP/2 stream on the open connection, so a gap costs no TCP or TLS handshake.

While no call is open the source polls `Ok(0)`; its idle bound and reconnect schedule only decide when to log, count and subscribe again. Dropping the link stops the server, closes the listening socket and joins the thread.

## Tests

`tests/grpc.rs` runs every case against [[crates/sources/grpc/src/testing.rs#ScriptedServer]] on `127.0.0.1:0`; no external network is touched.

The server meets each `Subscribe` call with the next link script, records the cursors and metadata of the calls it accepts, and counts messages sent and calls open. `ScriptedServer::start_tls` serves over TLS with the self-signed `localhost` certificate of `testing::localhost_tls` and hands out its root. The suite runs every `source_sequenced::testing::run_link_cases` case over the link, then four cases of its own: a queue of four that stalls a server sending 1,000 16 KiB messages until it drains, every message arriving in order; a second subscribe while the queue is full of the first call's messages, after which only the new call's message arrives; a server that accepts the connection and never answers, which fails the subscribe at a 200 ms bound; and a link dropped inside a host's runtime, after which the server sees its silent call close. Three more cover TLS: a call over TLS to a server whose root the link trusts, which carries the configured `authorization` metadata; a server whose certificate does not chain to the trusted root, which fails the subscribe with no call accepted; and metadata tonic cannot send, which fails at connect.

`tests/accept.rs` runs a `GrpcAcceptLink` on `127.0.0.1:0` against [[crates/sources/grpc/src/testing/broker.rs#dial_in]], a broker that plays one link script per `Publish` call and retries a call refused with `UNAVAILABLE`. It runs the link cases except the two about refused subscribes, which a broker that opens the call cannot produce, plain and over TLS with a token. Four cases of its own follow: the calls the link refuses (an open bind with no token, a call before any subscribe, a missing, wrong or truncated token, and a second call while one is open); a subscribe that ends the open call with `ABORTED`, after which the next call gets the new cursors; a call the broker ends, whose response ends and whose slot frees, so the next call gets `UNAVAILABLE`; and a link dropped with a call open, which frees its port.

### Read path bench

`benches/read_path.rs` is a custom-harness bench of a `SequencedSource` over the link: the cost of an empty poll and messages per second over a loopback call.

On 2026-12-13, on the M4 Pro host on battery, an empty poll cost 21 ns, since it reads only the queue, and the burst of 500,000 64-byte messages took 1.1 us per message (0.9 million per second). The burst figure includes the scripted server's encoding and HTTP/2 framing on the same machine, and the opening of the call. Run `cargo bench -p polaris-source-grpc --bench read_path`; `-- --test` smoke-runs it.
