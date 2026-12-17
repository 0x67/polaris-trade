# Broadcast

`polaris-broadcast` under `crates/broadcast/` is a SoupBinTCP rebroadcast server: it stores one upstream session as it arrives and serves it to many downstream clients, each from the sequence its login asks for.

Message payloads pass through unread. The server therefore works for any venue that speaks SoupBinTCP. The packet codec comes from [[soupbintcp#Wire codec]].

## Placement

The crate is a library with a small dependency set, so a host can embed the server without the feed stack.

Its dependencies are the SoupBinTCP client crate for the codec, `polaris-transport-core` for the stream traits, `thiserror` and `tracing`. It depends on none of `polaris-datafeed`, `polaris-pipeline`, `polaris-orderbook`, `polaris-events` or a venue crate. The CI `feature-checks` job builds and tests the crate alone and fails when `cargo tree -p polaris-broadcast -e normal` lists one of them; the `check-member-defaults` pre-push command builds and tests it alone too. Default features are empty. The `bin` feature adds [[broadcast#Config]], [[broadcast#Host]] and [[broadcast#Binary]] with their dependencies: the socket transport, the replay readers and the pipeline crate that has their source trait, the exporter crate for its config type, the YAML loader, the signal handlers and the log subscriber. The `compressed` feature adds `flate2` for [[broadcast#Client session#Compressed stream]] and turns on the client crate's `compressed` for a zlib login upstream ([[broadcast#Upstream driver]]). The crate sets `dist = false`: the release installers contain the `datafeed` binary only.

## Sequence store

[[crates/broadcast/src/store.rs#SequenceStore]] stores every message of one upstream session in memory, in sequence order from 1, as finished Sequenced Data packets.

The arena is one `Vec<u8>` of `Length | 'S' | payload` packets back to back, written by the client crate's `encode_packet`. A send to a client is then a slice of the arena, so the send path does not frame or copy each message, and a reader's position is a byte offset. Any source appends through [[crates/broadcast/src/store.rs#SequenceStore#append]]; the store does not read payloads or do I/O.

`append` takes the message's sequence. The next sequence is stored. A lower one was stored before and returns [[crates/broadcast/src/store.rs#Appended]] `Repeat` with the store unchanged. A higher one is a gap and returns `SequenceGap` with nothing stored, so stored sequences always match the upstream's and have no holes. Outside a live session `append` returns `NoSession`.

A sparse index records the arena offset of every 64th message (sequences 1, 65, 129 and so on). [[crates/broadcast/src/store.rs#SequenceStore#offset_of]] reads one entry and steps over at most 63 length prefixes; [[crates/broadcast/src/store.rs#SequenceStore#sequence_at]] is a binary search over the index plus the same walk, and for an offset inside a message it returns the sequence of the next message. Both run at login or when a metric is sampled, never per message. A full offset per message would take a quarter of the data's size; one per 64 takes 8 bytes per 64 messages.

[[crates/broadcast/src/store.rs#Capacity]] is reserved up front, by default 32 million messages and 1 GiB, about twice the 14.8 million messages and 484 MB of packets measured on one busy day. Inside it an append never allocates. Past it the vectors grow and the store logs one `warn` per session. `SequenceStore::with_capacity` panics when the reservation cannot be had; [[crates/broadcast/src/store.rs#SequenceStore#try_with_capacity]] returns the error, for a capacity read from a config.

[[crates/broadcast/src/store.rs#SequenceStore#start_session]] clears the store without releasing memory, puts the next sequence at 1 and increments the epoch. A reader compares the epoch it saw at login, so an offset from an earlier session is never used on a new one. [[crates/broadcast/src/store.rs#SequenceStore#end_session]] refuses appends until the next session starts; the stored messages can still be read.

## Local accounts

[[crates/broadcast/src/accounts.rs#Accounts]] is the list of logins the server accepts from downstream clients. It is separate from the login the server sends upstream, which no client ever sees.

[[crates/broadcast/src/accounts.rs#Accounts#new]] takes [[crates/broadcast/src/accounts.rs#Account]] entries and stores each user name and password trimmed, upper-cased and space padded to the Login Request widths of 6 and 10 bytes. Only spaces count as padding. It refuses an empty field, a field over its width, a field with a byte outside printable ASCII or a space inside, a user name that repeats an earlier one with case ignored, and a list of more than 65536 entries, each as `InvalidAccount` naming the user and the reason and never the password. [[crates/broadcast/src/accounts.rs#Accounts#check]] pads the login's fields the same way, so case and padding do not matter, and compares all 10 password bytes whatever the first difference is. It returns an [[crates/broadcast/src/accounts.rs#AccountId]], which the metrics use as the account label through `username`. `Debug` of `Account` prints `[REDACTED]` for the password and `Debug` of `Accounts` prints user names only. An `Account` can set its own client stream in `compression`; [[crates/broadcast/src/accounts.rs#Accounts#compression]] returns it, and `None` leaves the stream to the session's limits ([[broadcast#Client session#Compressed stream]]).

## Client session

[[crates/broadcast/src/session.rs#ClientSession]] is the server side of one downstream connection: login, replay from the requested sequence, the live stream, heartbeats and the close.

It is generic over `StreamRecv + StreamTrySend` and owns its transport. Its `poll` takes the current time, the store and the account list, and never blocks or uses a runtime. The same code runs on a busy-poll thread, under mio or inside a tokio task. The host passes readiness in through `mark_readable` and `mark_writable`; a busy-poll host calls both before every poll. A read that returns nothing clears the readable mark and a short write clears the writable one.

A poll makes at most four reads and writes at most 256 KiB of data. When it stops at either limit the socket was still ready, and a host that waits for readiness edges gets no new report. `has_work` is true in that case, and such a host polls again until it is false. It is also true for a session that closed in the poll that reported its login, until the next poll reports the close.

The states and what moves a session between them:

| State | Entered when | Sends | Leaves when |
|---|---|---|---|
| awaiting login | accepted | nothing | a Login Request, the login timeout, any other packet |
| waiting | the login asks for a sequence the store does not have yet | heartbeats | that message is stored, or the upstream session ends |
| streaming | the login asks for a stored sequence or the next one | arena bytes, a heartbeat when caught up | logout, client timeout, a protocol fault, the end of the upstream session |
| closing | Login Rejected or End of Session is queued | the rest of that packet | it is written, or the client timeout passes since it was queued |
| closed | any close | nothing | never |

The account is checked first ([[broadcast#Local accounts]]) and a mismatch gets Login Rejected `A`. The requested session is checked second and must be blank or the store's session id. Anything else gets `S`, as does every login while no upstream session exists. An accepted login gets Login Accepted with the store's session id and the requested sequence, or the store's next sequence when it asked for 0.

Data is `try_send` on the store's arena from the session's byte offset, at most 256 KiB per poll, so a client replaying the whole day does not hold up the live ones. The session does not buffer data. A slow client has an older offset, and what the socket did not accept is sent from that offset on a later poll. The only outbound buffer is for one control packet (Login Accepted, Login Rejected, a heartbeat or End of Session). Control is written before data, and a heartbeat or End of Session is queued only while waiting or with every stored byte sent, so a control packet never lands inside a data packet.

A Server Heartbeat goes out after `heartbeat_interval` (1 s) without a write. End of Session follows the last stored message once the upstream session has ended, and a waiting session gets it at once. A session that logged in under an earlier store epoch closes with `SessionReset` before it writes anything of the new upstream session.

From a logged-in client, a Client Heartbeat, a Debug packet and Unsequenced Data are read and dropped, and nothing a client sends is forwarded. A Logout Request closes at once. Any other type, a zero-length packet and a packet over `max_client_packet` (1024 bytes with its length prefix) close with `Protocol`; so does anything but a Login Request before login. Any bytes from the client restart the `client_timeout` (15 s); a connection that has not logged in closes after `login_timeout` (30 s). The client timeout starts again at login. A closing session still reads what the client sends and drops it, without restarting the timeout: closing a socket with unread input resets the connection, and the reset can discard the queued reject or End of Session.

`poll` returns at most one [[crates/broadcast/src/session.rs#SessionEvent]]: `LoggedIn` with the account and sequence, or `Closed` with a [[crates/broadcast/src/session.rs#CloseCause]], reported once. A close drops the transport, which closes the connection. `next_deadline` is the running timeout: login before the login, client afterwards. For a logged-in session whose socket is writable it is the next heartbeat when that is sooner. A full socket takes no heartbeat, so the heartbeat is left out then and writable readiness wakes the host. A deadline in the past would make a parked host spin.

The read into the buffer's spare capacity is the crate's one `unsafe` block. The `miri` workflow runs `tests/session.rs` under Miri.

### Compressed stream

With [[crates/broadcast/src/session.rs#Compression]] `Zlib`, a session writes everything it sends through one zlib stream, which is the compressed SoupBinTCP variant. The client's packets are read plain.

The session picks its stream when it answers the login, so its first byte is already in that stream: the account's `compression` when the account sets one, and the one in its limits otherwise. The compressor is allocated then too. A login that matches no account is answered in the limits' stream, and a wrong password matches no account. Answering it in the account's stream would show a stranger which user names exist. Login Rejected `S` follows the password check and is in the account's stream.

The variant exists only with the `compressed` feature, so a build without it cannot ask for a stream it has no compressor for, and the session constructors stay infallible. [[crates/broadcast/src/session/deflate.rs#Deflater]] holds the session's `flate2::Compress` and a 64 KiB buffer of deflated bytes. A client's stream is its own, so these bytes cannot be shared the way the arena is: a compressed session adds about 380 KiB, and the server deflates the session once per client. The level is the fastest one for that reason.

The buffer is refilled only when the socket has taken all of it. A refill takes the control packet, or up to 32 KiB of arena bytes from the session's offset, and ends with a sync flush, so the client can inflate everything the server has handed to the socket. Input that does not compress grows by a tenth at most, so half the buffer's size always fits with its flush and one call leaves nothing inside the compressor. The offset advances by the arena bytes deflated, which can be up to one refill ahead of what the socket took.

The rules of the plain path hold. Control goes before data, a poll deflates at most 256 KiB of the arena, a heartbeat or End of Session is queued only when the buffer is empty, and a closing session closes once the buffer is written. A client that stops reading holds one refill and the session allocates nothing while it waits.

## Server

[[crates/broadcast/src/server.rs#Server]] keeps every downstream connection and serves all of them from one store. A host drives this type and does not handle sessions itself.

The host accepts connections and has the readiness source. It passes each accepted transport to `accept`, which returns a [[crates/broadcast/src/server.rs#SlotId]], and reports readiness for that slot with `mark_ready`. The slot id is an index, so a host can use it as its readiness token. `next_slot` returns the slot the next `accept` will use, or `None` at the limit, for a host that must register a socket under its token before it hands the socket over. A busy-poll host marks every slot ready on every turn. A slot is reused after its connection closes, and a report for an empty slot is ignored.

`accept` returns `None` once `max_connections` (256 by default) are open, logged in or not. The transport is dropped unread, which closes it, so a connection flood cannot use up file descriptors or memory. The limit is checked before the login. At the limit a client cannot replace its own dead connection until that one times out, so the limit must be above the number of accounts.

`poll` polls every open session once. A session that fails closes alone and its slot is freed. The return value is true while a session stopped at a per-poll limit with its socket still ready ([[broadcast#Client session]], `has_work`), and the host then polls again before it parks. It is also true after a session logged in and closed in one poll, and the next poll frees that slot. A blocked client does not make it true, and it delays nobody: its session keeps its offset and the loop moves on.

An account has one connection. When a login succeeds for an account that already has one, the older connection is dropped and the newer one stays, so a client that lost its socket can log in again without waiting for the old connection to time out. A failed login does not touch the existing connection. The older session is dropped by the server without a close event of its own; `CloseCause::Replaced` names this case for the server's logging.

`next_deadline` is the earliest deadline of any session, found by a scan of the slots.

## Upstream driver

[[crates/broadcast/src/upstream.rs#SoupBinUpstream]] holds the server's one upstream login and fills the store from it, across reconnects and session boundaries.

It wraps the client crate's `SoupBinClient` and drives it through the sync `poll`. Connecting is the host's job, because the library is generic over the transport and cannot know how to connect one. When a connection is needed, `poll` returns [[crates/broadcast/src/upstream.rs#UpstreamStep]] `Dial`. The host connects a transport on a thread of its choice and then calls `attach` or `dial_failed`.

The login config says which stream the exchange sends ([[soupbintcp#Compression]]). The setting is apart from the listener's, so the server can read a zlib stream and send plain packets, or read plain packets and send zlib streams. `new` returns `BroadcastError::Wire` with `CompressionUnavailable` for a zlib login when the client crate was built without `compressed`. A driver built anyway would fail to start the client after every dial and would reconnect without end.

Each login is built from the store. With a live session in the store, the login requests that session id and the store's next sequence. With no session, or an ended one, it requests a blank session and sequence 1. A reconnect after a drop and a start of the server while the exchange session is already running are then the same code path, and the store is the only state a resume needs. The user name and password come from [[crates/broadcast/src/upstream.rs#UpstreamConfig]] and nothing from the downstream account list reaches this module.

`poll` handles at most 256 messages per call, so a burst upstream cannot starve delivery, and returns `Progress` while something was handled. Each upstream answer has one effect:

- Sequenced Data is appended with the client's sequence.
- Login Accepted under a session id the store does not have starts a new store session, which must begin at sequence 1. Under the live stored session, an accepted sequence at or below the store's next one continues, and the store drops the repeats. A higher one in either case is `UpstreamGap`. An accepted sequence of 0 is treated as a lost connection.
- Login Accepted under the id of a session the store has already ended means the exchange still serves the finished day. The driver drops the connection, leaves the store unchanged and waits `session_retry` (30 s).
- End of Session ends the store session and waits `session_retry`. The next login is blank at sequence 1.
- Login Rejected `S`, or any reason other than `A`, waits `session_retry`, and the next login asks for a blank session and sequence 1. The driver leaves the store session open, because one reject does not prove that the day is over and the store cannot reopen a session it has ended. If the blank login is accepted under the stored id, the repeats are dropped and the stream continues. Under another id a new store session starts. Later reconnects ask for the stored session again.
- Login Rejected `A` is `UpstreamNotAuthorized`.
- A lost connection, a heartbeat timeout, a login timeout, a protocol error and a failed dial wait 100 ms, doubling to 3.2 s. Data or a heartbeat from the upstream starts the schedule again. An accepted login alone does not, which keeps the driver from dialling every 100 ms when an upstream accepts and then drops every session.

Only an upstream End of Session ends the store session. After `UpstreamNotAuthorized`, `UpstreamGap` or a refused append the driver stops and never returns `Dial` again. `attach` and `dial_failed` do nothing unless `Dial` was returned before them, so a host cannot restart a stopped driver by mistake. A new login would repeat the fault, and repeated failed logins at an exchange can lock the account.

## Metrics and logging

With the `observability` feature the library records seven metrics through the `metrics` crate while `transport_core::telemetry::metrics_enabled` is true. It also logs connection and session events through `tracing`, and no event per message.

[[crates/broadcast/src/obs.rs]] has the recording functions. Without the feature each function is empty, so the session, the server and the upstream driver call them with no `cfg`, and the crate has no `metrics` dependency. The feature also turns on the upstream client's `client.sessions` and `client.heartbeats` counters. `describe_metrics` in the same file, exported at the crate root, gives an installed recorder the unit and description of the seven metrics, the transport's and the upstream client's. The binary calls it right after the exporter comes up, since a recorder takes a unit when it first sees the metric.

| Metric | Kind | Labels |
|---|---|---|
| `broadcast.clients` | gauge: open client connections, logged in or not | none |
| `broadcast.logins` | counter | `outcome`: `accepted`, `not_authorized`, `session_not_available` |
| `broadcast.disconnects` | counter | `cause`: the [[crates/broadcast/src/session.rs#CloseCause#label]] of the close |
| `broadcast.store.sequence` | gauge: newest stored sequence | none |
| `broadcast.store.bytes` | gauge: bytes stored | none |
| `broadcast.upstream.reconnects` | counter: upstream dials after the first | none |
| `broadcast.client.lag` | gauge: stored messages not yet sent to the account; on a zlib stream, not yet deflated | `account` |

The counters change with their event, and the client gauge with every accept and close. `Server::poll` sets every gauge once per heartbeat interval, at the first poll after the interval has passed, because setting a gauge per message would cost more than sending the message. The client gauge is set there too, for a gate that is turned on with connections open.

When a connection closes, the server sets its account's lag to 0: a gauge keeps its last value and would show a client that left as still behind. The library counts a rejected login once as a login and once as a disconnect. The two labels are the same unless the transport fails before the reject is written, and the disconnect then has the transport's cause. A replaced connection also sets the account's lag to 0, and the next sample sets it from the new connection.

Log events:

1. The server logs `client logged in` (slot, account, sequence) at `info`. It logs `client disconnected` (slot, account when one logged in, cause) at `warn` for the causes `io`, `protocol`, `client_timeout` and `session_reset`, which are a lost consumer, and at `info` for the others. A binary's default filter is `warn`.
2. The session logs `client login rejected` (the user name the client sent, reason) at `warn` for a login that is not authorized and at `info` for a session that is not available. That reject is the answer to every client that retries while the upstream has no session yet. The password is never logged.
3. The upstream driver logs `upstream session started` at `info`, and `upstream connection lost`, `upstream dial failed`, `upstream login could not be sent` and a login accepted at sequence 0 at `warn`. Each later dial is `upstream reconnect` at `debug`, because after End of Session it repeats every 30 s until the next day.
4. The client crate already logs the upstream login, reject, heartbeat timeout and End of Session, so the driver does not log them again. An error that stops the driver is returned to the host and is not logged here.

## Config

[[crates/broadcast/src/config.rs#BroadcastConfig]] is the YAML config of the standalone server, behind the `bin` feature. Values are checked while the file loads. What only the run can tell (the listen address, the replay file, the memory for `capacity`) is checked when the host binds.

[[crates/broadcast/config.example.yaml]] shows every key. `upstream` is `kind: live` with an `endpoint`, a `login` and an optional `compression`, or `kind: replay` with a `path`. A `login` has a `username` and `password_env`, the name of the secret that stores the exchange password. `listen` and `accounts` are required. `capacity`, `max_connections`, `heartbeat_interval`, `client_timeout`, `login_timeout`, `session_retry`, `compression` and `observability` are optional, and so is an account's own `compression`. Durations are written as `30s` or `500ms`.

[[crates/broadcast/src/config.rs#BroadcastConfig#load]] reads that secret through `polaris_credentials::lookup` ([[credentials#Lookup]]), and [[crates/broadcast/src/config.rs#BroadcastConfig#from_yaml]] takes the lookup as an argument. Tests pass the one in `tests/support/secrets.rs`, which knows one fixed value. A secret no source has is `ConfigError::Secret` under the key `upstream.login.password_env`, and its message has the secret's name.

`BroadcastConfig::from_yaml` refuses these, and the [[crates/broadcast/src/config.rs#ConfigError]] message has the key:

1. A missing required key, an unknown key, or a value of the wrong type. The `observability` block is read by `polaris-exporter`, which ignores keys it does not know. Serde refuses an inline `upstream.login.password` as an unknown key, with a message that lists `password_env` and leaves out the value.
2. An `upstream` whose keys do not fit its `kind`.
3. An empty account list, or an account that [[broadcast#Local accounts]] refuses.
4. An upstream user name over 6 bytes, or a password over 10 bytes from the secret `password_env` names (key `upstream.login.password_env`). The client would cut the field to its width and log in as someone else.
5. A timer of zero.
6. A `max_connections` that is not above the number of accounts. The limit is checked before a login, so at the limit a client could not replace its own dead connection.
7. `zlib` for `compression`, for an account's `compression` (key `accounts.compression` in the message) or for `upstream.compression` in a build without the `compressed` feature. Both values parse in every build, so the message can name the feature. Every one of these keys is read into the client crate's `Compression`, and the upstream one is checked with its `is_available`.

Passwords are not printed. The type of the file as written does not derive `Debug`. In the loaded config the accounts are an [[crates/broadcast/src/accounts.rs#Accounts]], which prints user names only, and the upstream login is the client's config, which prints `[REDACTED]`. A `ConfigError` message does not contain a password either. YAML types an unquoted scalar, so `password: 8675309` is a number to the parser; the loader reads a user name or password as its text. For that reason the `upstream` block is one struct with optional keys, checked by hand, and not a serde enum tagged by `kind`: serde reads a tagged enum through a buffer that keeps the typed value, and its type error would print the number.

A host that embeds the library leaves `bin` off and builds the same values in code.

## Host

[[crates/broadcast/src/host.rs#Host]] is the standalone server's loop, behind the `bin` feature: one thread accepts clients, stores what the upstream sends and serves every session.

`Host::bind` listens on the config's address and `Host::run` serves until its stop flag is set. Each turn waits on a `transport_socket::mio::ReadySet` for the earliest deadline of the server and the upstream, at most 50 ms, so a stop request and a finished connect are seen that soon. The turn then passes the readiness reports on, polls the upstream and polls [[broadcast#Server]]. When either reports work that a readiness report will not announce, the next turn does not wait.

Readiness tokens are 0 for the listener, 1 for the upstream socket and the slot number plus 2 for a client. The host asks `Server::next_slot` for the slot before it registers an accepted socket, because the token must be known before the server owns the socket. A closed connection is not deregistered: closing the socket removes it from the poll. Client sockets have `TCP_NODELAY` set, since a session writes whole spans of the store.

The listener reports once per burst of connections, so the host accepts until the listener has none left. A connection over `max_connections` is accepted and closed, and one `warn` per turn counts them. When an accept fails (out of file descriptors, or a peer that reset while queued), no report comes for the connections still queued, so the host tries again each turn until the listener is empty. It logs the first failure of a run of them and waits its normal turn in between, because an accept repeated at once would fail the same way.

The upstream is one of two sources:

1. [[crates/broadcast/src/host/live.rs#Live]] drives [[broadcast#Upstream driver]] over a `MioTcp`. `MioTcp::connect` blocks for up to its connect timeout, so each connect runs on its own thread and the loop collects the result from a channel. A failed connect is logged with its cause and reported to the driver, which asks for the next one after its backoff.
2. [[crates/broadcast/src/host/replay.rs#ReplayFile]] stores a file's messages in file order, numbered from 1, under the session id `REPLAY`, 4,096 messages per turn. `md_replay::detect_container` picks the reader: the length-prefixed binary framing, plain or gzip, or a capture container. A pcap file is refused, because a pcap frame is a whole network packet and the store takes one message per append. At the end of the file the session ends, so a client receives the file's messages and then End of Session, as at the end of a trading day. The run ends with [[crates/broadcast/src/host.rs#HostError]] `Replay`, which has the path, on a reader fault before the end of the file, on a message the store cannot hold, and on a message whose stream differs from the first one's: a capture container can hold several streams, each with its own sequence numbers, and the store has one set.

`Host::run` also ends with a `HostError` when the exchange refuses the login as not authorized, skips messages, or sends one the store cannot hold. `Host::bind` returns `HostError::Capacity` when the memory of the config's `capacity` cannot be reserved. Restarting the server rebuilds the store from sequence 1.

A `Host` is built on the thread that runs it, because the replay reader cannot move between threads.

## Binary

`polaris-broadcast <config.yaml>` is the standalone server, built with the `bin` feature from [[crates/broadcast/src/main.rs]] and [[crates/broadcast/src/cli.rs]].

`cli::main` loads the [[broadcast#Config]], installs logging, registers SIGINT and SIGTERM to set the stop flag, binds the [[broadcast#Host]] and runs it. The exit code is 0 after a signal, 1 with one line on stderr for a refused config or a failed run, and 2 with the usage for a wrong command line, which is anything but one argument that does not start with `-`. `--version` prints the package version and `--help` the usage. The binary's modules print; the library does not.

[[crates/broadcast/src/cli/telemetry.rs#install]] installs the process's one `tracing` subscriber. Without an `observability` block it writes to stderr with the `RUST_LOG` filter, `warn,polaris_credentials=info` by default. With one, the `exporter` feature installs `polaris-exporter` under the service name `polaris-broadcast`, and a binary built without that feature refuses the config. The server records no histogram, and the Prometheus exporter refuses an empty bucket list, so the install passes one bound that nothing uses.

`cli::run` loads the config and installs telemetry inside `tracing::subscriber::with_default` with [[crates/broadcast/src/cli/telemetry.rs#start_logger]], a stderr subscriber whose default filter is `polaris_credentials=info`. The password lookup runs before the config says where logs go, and this logger writes its line: the secret's name and the source that answered, never the value. A set `RUST_LOG` replaces that filter as it does the fallback's.

[[crates/broadcast/README.md]] has the config reference and the notes on credentials, the network and memory. The workspace feature list builds the crate with `compressed` and with `exporter`, which is `bin` and `observability` together. The CI `feature-checks` job and the `check-member-defaults` pre-push command therefore also test it with `bin` alone, the binary without an exporter, and with `observability` alone, the build of a host that embeds the library and records metrics.

## Throughput bench

`benches/fanout.rs` measures the three per-message paths in messages per second, so a later change can be compared with the numbers before it.

It has a custom harness and no bench framework, which keeps the crate's dependency list unchanged. `cargo bench -p polaris-broadcast --bench fanout` runs one million 30-byte messages five times per case and prints the median and the best rate. `-- --test` runs 2,000 messages as a smoke check, which the CI `feature-checks` job runs, and clippy with `--all-targets` compiles the bench on every change.

The cases are a store append, live delivery through [[broadcast#Server]] to 1, 8 and 64 logged-in clients with a poll after every batch of 256 appends, and the replay of the stored session to one late client. Each client is a sink that is never full and copies every write once into its own buffer, as a socket buffer would. The bench makes no system call, so the rates are the library's ceiling in memory and a socket will be slower. Each delivery case asserts the byte count of every client, and the append case the size of the store. Every store is filled once and restarted before it is timed, so the page faults of a fresh arena are not counted as appends.

## Errors

[[crates/broadcast/src/error.rs#BroadcastError]] is the typed failure of the library entry points and is `#[non_exhaustive]`.

`SequenceGap` holds the expected and the received sequence of a message that arrived ahead of the next one. `NoSession` means no session is live. `InvalidAccount` is a refused entry of the local account list. `UpstreamGap` and `UpstreamNotAuthorized` come from the upstream driver and stop it. `Wire` wraps the client crate's `SoupBinError` for a message that does not fit a packet.

## Tests

Unit tests cover the store and the account list. `tests/session.rs` covers the client session, `tests/server.rs` the server and `tests/upstream.rs` the upstream driver. None opens a socket or starts a runtime.

All of these run with default features. `tests/obs.rs` covers the metrics and needs the `observability` feature.

The session tests run on `tests/support/pipe.rs`, an in-memory transport. Its test end feeds client bytes, sets how many bytes each write accepts and reads what was written, and each test passes the clock to `poll`.

- `reads_back_from_any_sequence`: 200 messages of varying length; a read from sequences 1, 64, 65, 128, 129 and 200 returns that message to the newest; the next sequence reads empty and the one after has no offset.
- `arena_is_sequenced_data_packets`: the arena bytes are `Length, 'S', payload` per message.
- `offset_and_sequence_agree`: `sequence_at(offset_of(n))` is `n` across three index entries, and an offset inside a message maps to the next one.
- `offsets_past_the_end_read_as_the_end`: an offset at or past the end, on an empty and on a filled store, reads empty and maps to the next sequence.
- `repeat_is_dropped`, `gap_is_refused`, `oversized_payload_is_refused`: the store is unchanged after each, and after the refused payload the index still finds message 65.
- `append_needs_a_live_session`, `new_session_restarts_at_one`: the session boundary, the epoch and reading a session after it ended.
- `growth_keeps_every_message`: a store reserved for 4 messages takes 100 and logs one `warn`; a second session that grows again logs one more.
- `no_warning_inside_capacity`: 1,000 messages inside the reservation log none.
- `tests/store_alloc.rs` `append_inside_capacity_does_not_allocate`: 10,000 appends inside the reserved capacity do not allocate, counted by a replacement global allocator in its own test target.
- `src/accounts.rs`: `check_ignores_case_and_padding`; `wrong_password_or_user_is_refused`, which includes a prefix of the right password, another account's password, one wrong byte at either end and a trailing line break; `new_validates_entries`, one row per refusal; `account_debug_redacts_password`.
- `tests/session.rs`, login: `login_outcomes` (accepted with a blank and with the current session id, `A` for a wrong password and an unknown user, `S` for another session and for no upstream session, `A` before `S`), `accepted_login_reports_session_and_sequence`, `requested_sequence_rows` (1, 50, 0 and the next sequence), `sequence_beyond_store_waits_then_streams`.
- `tests/session.rs`, delivery: `stream_is_ordered_and_complete` (output equals the arena), `partial_writes_deliver_the_same_bytes` (7 bytes per write), `control_packet_never_splits_a_data_packet`, `replay_is_capped_per_poll` (256 KiB, and `has_work` until the replay is done), `client_input_is_bounded_per_poll` (four reads), `blocked_client_keeps_offset_and_buffers_nothing` (no allocation over 100 polls with 10,000 new messages), `blocked_idle_client_has_one_heartbeat_queued`.
- `tests/session.rs`, timers and close: `heartbeat_after_send_silence`, `login_timeout_closes`, `client_silence_closes`, `client_packet_rows` (one row per packet type, the packet limit and a zero length), `non_login_packet_before_login_closes`, `peer_close_ends_the_session`, `end_of_session_follows_last_message`, `waiting_client_gets_end_of_session`, `new_session_closes_old_clients`, `transport_error_closes_with_io`, `login_restarts_the_timeout`, `partial_packet_counts_as_client_activity`, `rejected_client_that_never_reads_is_closed`, `unread_end_of_session_closes_after_the_client_timeout`, `next_deadline_rows` (login timeout, heartbeat, a full socket with data and with a heartbeat queued, closed).
- `tests/session.rs`, module `zlib`, with the `compressed` feature: `zlib_output_inflates_to_plain_output` runs one script (login, a replay of 12,000 messages, a heartbeat, a client heartbeat that keeps the session past the client timeout, 400 live messages that do not compress, End of Session) on a plain and on a zlib session, with every write accepted whole and with 7 bytes per write; after each step the zlib bytes inflate to exactly the plain bytes of that step, which also shows the flush. `zlib_reject_is_written_before_the_close` (one byte per write; the session closes only after the client has the whole Login Rejected), `zlib_replay_is_capped_per_poll` (256 KiB of arena per poll, and `has_work` until the replay is done) and `zlib_blocked_client_holds_one_buffer` (no allocation over 100 polls, and the offset is one 32 KiB refill ahead), `account_stream_takes_the_place_of_the_listener` (a zlib account on a plain listener and a plain account on a zlib listener get their Login Accepted in the account's stream, so does a zlib account's reject `S`, and a wrong password gets reject `A` in the listener's).
- `tests/upstream.rs`, on the same pipe with a scripted exchange: `first_login_requests_sequence_one`, `messages_are_appended_with_their_sequence`, `reconnect_requests_store_position`, `accepted_sequence_rows` (the requested sequence, an earlier one whose repeats are dropped, a later one and a new session past 1 as `UpstreamGap`, sequence 0), `reject_rows` (`A` is fatal, `S` on a blank login, `S` on a login for the stored session followed by a blank login that resumes it), `rejected_session_gives_way_to_the_next_one`, `ended_session_is_not_refilled`, `backoff_doubles_to_the_cap` (also what restarts the schedule), `silent_upstream_reconnects_with_backoff` (login timeout and heartbeat timeout), `login_that_cannot_be_written_backs_off`, `stopped_driver_ignores_the_host`, `session_boundary_reaches_the_store`, `poll_bounds_work_per_call`, `upstream_config_debug_redacts_password`, `zlib_login_follows_the_client_build` (a zlib login is refused when the client crate cannot read it, and accepted when it can).
- `tests/server.rs`, on pipes from the same module: `second_login_replaces_first_connection`, `failed_second_login_keeps_first_connection`, `accounts_do_not_replace_each_other`, `closed_connection_does_not_block_its_account`, `replaced_connection_frees_its_slot`, `close_in_the_login_poll_frees_the_slot` (a login and a logout in one read), `blocked_client_does_not_delay_others` (three batches, each delivered in the poll after its append), `session_fault_does_not_fail_poll`, `accept_at_the_limit` (connections before login count, the refused transport is dropped, a freed slot is reused), `poll_reports_pending_work`, `next_deadline_is_earliest`.
- `tests/config.rs`, with the `bin` feature: `example_file_loads_with_the_documented_defaults` (the example file loads, and its optional values equal what a config without them gets), `every_optional_key_reaches_its_setting`, `unquoted_scalar_passwords_load_as_written` (a number, a hex number and `true` as user name or password load as their text), `invalid_configs_are_refused` and `invalid_upstreams_are_refused` (one row per refusal above, each message has the key and does not show a password), `inline_upstream_password_is_refused_naming_password_env` (a string, a number and a list), `upstream_password_over_10_bytes_is_refused` (10 bytes load, 11 are refused without the value), `missing_upstream_secret_names_the_key`, `debug_output_has_no_password`, and for `compression: zlib`, on the listener and on an account, either `zlib_compression_reaches_the_sessions` with the `compressed` feature or `zlib_compression_is_refused_without_the_feature` without it. `every_optional_key_reaches_its_setting` also loads an account's `compression: plain`. `zlib_upstream_follows_the_client_build` checks `upstream.compression: zlib` against the client crate's build, which decides it, not this crate's feature: refused when the client cannot read zlib, otherwise passed to the login with the listener left on plain.
- `tests/end_to_end.rs`, with the `bin` feature, on loopback sockets with the pieces in `tests/support/net.rs` (a scripted exchange, a `Host` on its own thread, and the real `SoupBinClient` as the downstream client): `client_receives_every_message_in_order` (5,000 messages, and one blank upstream login from sequence 1), `upstream_drop_is_a_pause` (the exchange closes after message 2,000 and accepts again 300 ms later; the client gets heartbeats meanwhile, then 2,001 to 5,000, and the second upstream login asks for the stored session at 2,001), `compressed_exchange_to_plain_client`, `plain_exchange_to_compressed_client` and `compressed_exchange_to_compressed_client` with the `compressed` feature (the scripted exchange deflates each of two connections with a zlib stream of its own and a plain client gets 5,000 messages; then a plain exchange and a client that inflates; then zlib on both sides, each stream its own), `exchange_that_opens_late_is_dialled_again`, `restart_rebuilds_from_sequence_one` (a login for message 400 is accepted while the store is empty, and 400 is the first message it gets), `small_receive_buffer_client_receives_everything` (16 MB to a client with a 4 KiB receive buffer), `replay_file_reaches_a_client_and_ends` (the 14,348 messages of the NASDAQ prefix fixture, byte for byte, then End of Session), `capture_file_reaches_a_client_and_ends` (three rows of one stream), `burst_of_connections_is_accepted` (32 connections queued before the host's first turn each get an answer), `connections_over_the_limit_are_closed` (five queued at a limit of two: the last three are closed and the first logs in), `store_that_cannot_be_reserved_is_refused`, `unusable_replay_files_are_refused` (pcap, an unknown container, a missing file) and `unreadable_replay_files_end_the_run` (a corrupt gzip stream, a capture with two streams, a capture cut short, and a record a byte too long for a packet; each error has the path). `RunningHost::bind_held` holds the host before its first turn, and `RunningHost::join` fails after 20 s.
- `tests/binary.rs`, with the `bin` feature, runs the built binary: `wrong_command_lines_and_refused_configs_exit_non_zero` (code 2 with the usage for no argument, two arguments and an unknown flag; code 1 with a message that has the cause and no password), `version_flag_prints_the_package_version`, `observability_block_is_refused_without_the_exporter` and `binary_logs_where_the_upstream_password_came_from` (with `UPSTREAM_PASSWORD` set on the command and `RUST_LOG` removed, stderr has the secret's name and `environment` and never the value; with `RUST_LOG=error` it has no such line). The `served` module is Unix only. It listens on port 0 and reads the port from the `listening` log line. `replay_serves_a_client_until_a_signal` (a client reads the end of the fixture, then SIGINT or SIGTERM ends the run with code 0), `no_connection_waits_behind_a_failed_accept` (60 connections to a server started under `ulimit -n 40`; after the 30 oldest are closed, none of the others is left waiting; on Linux, where a failed accept leaves the connection queued, all 30 are answered, and on macOS, where it resets the connection, each is answered or reset) and, with the `exporter` feature, `observability_block_exports_the_metrics` (a scrape of the Prometheus endpoint has the accepted login).
- `tests/obs.rs`, with a recorder local to each test and the server rig from `tests/support/rig.rs`: `gate_off_records_nothing` and `gate_on_records_each_metric` run one script (a connection that never logs in, a client left 40 messages behind, an account that logs in twice and leaves, an unknown user, a login for another session, and an upstream dialled twice) and compare every recorded series; `every_metric_is_described` (the same script after `describe_metrics`, every series with its unit: bytes for `broadcast.store.bytes`, a count for the rest); `every_gauge_is_set_once_per_interval` (after the gauges were reset, one poll an interval later sets the client, store and lag gauges); `lag_is_counted_in_messages` (0 at login, unchanged 999 ms later, 40 after one interval, 0 once the client has left).
