# polaris-broadcast

SoupBinTCP rebroadcast server. It logs in to one upstream SoupBinTCP session, stores every message as it arrives, and serves the stored session to many downstream clients, each from the sequence its login asks for. The server does not read message payloads. It works for any venue that speaks SoupBinTCP.

## Library or server

| Use | Build | What you get |
| --- | --- | --- |
| library | default features | `SequenceStore`, `Server`, `SoupBinUpstream` and `ClientSession`, driven from your own loop over any `transport_core` stream |
| standalone server | `--features bin` | the `polaris-broadcast` binary, with a YAML config and a mio socket loop |
| standalone server with metrics | `--features exporter` | the same binary, which also accepts an `observability` block |
| compressed stream, to clients or from the exchange | `--features compressed`, with any of the above | `Compression::Zlib` in the library, and `compression: zlib`, an account's `compression: zlib` and `upstream.compression: zlib` in the config |

The library depends on the SoupBinTCP client crate, `polaris-transport-core`, `thiserror` and `tracing`, and on `flate2` with the `compressed` feature. It does not pull in the feed stack (records, pipeline, order book, venues).

## Running the server

```bash
cargo build --release -p polaris-broadcast --features bin
target/release/polaris-broadcast config.yaml
```

The server runs until SIGINT or SIGTERM and exits with code 0. It exits with code 1 and one line on stderr when the config is refused, the memory for `capacity` cannot be reserved, the listen address cannot be bound, the replay file cannot be read, or the exchange refuses the login as not authorized. Code 2 is a wrong command line.

Each client connection takes one file descriptor, and the server needs about ten more. Set the process limit (`ulimit -n`) above `max_connections` plus ten: the default limit of 256 on macOS is below the default `max_connections`. Out of descriptors the server logs `accept failed` and tries again every turn of its loop; Linux leaves the waiting connections queued meanwhile and macOS resets them.

Logs go to stderr. `RUST_LOG` sets the filter and the default is `warn,polaris_credentials=info`: warnings, and the line that says where the exchange password came from. `RUST_LOG=info` adds logins, disconnects and upstream session changes. With an `observability` block, logs are JSON lines on stdout at `info`, after the start has written the password line to stderr.

After a restart the server logs in upstream from sequence 1 and stores the session again. Until the exchange has accepted that login, a client login is rejected with reason `S` (session not available), and the client tries again. After it, a client that asks for a sequence that is not stored yet is accepted and waits for it.

## Configuration

[`config.example.yaml`](config.example.yaml) has every key. An unknown key is an error, and so is a value the server cannot run with. The `observability` block is the exception: the exporter ignores keys it does not know. A user name or password is read as its text, quoted or not.

| Key | Required | Default | Meaning |
| --- | --- | --- | --- |
| `upstream.kind` | yes | | `live` for an exchange, `replay` for a file |
| `upstream.endpoint` | `live` | | exchange address as `ip:port` |
| `upstream.login.username`, `upstream.login.password_env` | `live` | | exchange user name, at most 6 bytes, and the name of the secret that stores its password, at most 10 bytes |
| `upstream.compression` | no, `live` only | `plain` | `zlib` when the exchange sends the compressed SoupBinTCP variant. Needs the `compressed` feature |
| `upstream.path` | `replay` | | file of length-prefixed messages (`.bin`, `.itch`), the same in gzip (`.gz`), or a capture container. A pcap file is refused |
| `listen` | yes | | address clients connect to, as `ip:port` |
| `accounts` | yes | | list of `username` (at most 6 bytes) and `password` (at most 10), printable ASCII, case ignored, each with an optional `compression` for its own clients |
| `capacity.messages`, `capacity.bytes` | no | 32,000,000 and 1 GiB | memory reserved for one session, see Memory |
| `max_connections` | no | 256 | open connections, logged in or not. Must be above the number of accounts |
| `heartbeat_interval` | no | `1s` | Server Heartbeat after this long without a write to a client |
| `client_timeout` | no | `15s` | a logged-in client that sent nothing for this long is closed |
| `login_timeout` | no | `30s` | a connection that has not logged in after this long is closed |
| `session_retry` | no | `30s` | wait before the next upstream login after End of Session or a rejected session |
| `compression` | no | `plain` | the stream of a client whose account sets none: `zlib` for the compressed SoupBinTCP variant, see Compressed clients. Needs the `compressed` feature |
| `observability` | no | | metrics exporter, the same block as `datafeed`. Needs the `exporter` feature |

A replay file is stored once, numbered from 1, and its session ends with the file: a client receives the file's messages and then End of Session.

## Compressed clients

Some consumers are built for the compressed SoupBinTCP variant, in which the server's side of a connection is one zlib stream and the client's side is plain. A client built for plain SoupBinTCP cannot read that stream. The server flushes the stream at the end of each write, so a client is never left waiting for bytes the server holds.

`compression` sets the stream for the whole listener. An account with its own `compression` gets that stream instead, so plain and compressed consumers can share one server:

```yaml
accounts:
  - { username: DESK01, password: change-me }
  - { username: DESK02, password: change-me2, compression: zlib }
compression: plain
```

The server picks the stream when it answers the login, so everything it sends, Login Accepted included, is in the account's stream. A login that matches no account, a wrong password included, gets its Login Rejected in the listener's stream: answering in the account's stream would tell a stranger which user names exist. A client on an account whose stream differs from the listener's cannot read that reject and sees a stream error in its place.

`upstream.compression: zlib` is the same variant on the exchange connection, for an exchange that sends it. It is set apart from the client keys, so the server can read a zlib stream from the exchange and send plain packets to clients, or read plain packets and send zlib streams.

Each connection has its own zlib stream, so the server deflates the session once per client, at the fastest level. Plain delivery has no such cost. A compressed connection also takes about 380 KiB of memory for its compressor and its 64 KiB of deflated bytes.

## Accounts and credentials

1. The exchange password stays out of the config file. `upstream.login.password_env` gives the name of its secret, which the server looks up at start in the process environment, then in the file of that name in `$CREDENTIALS_DIRECTORY` (set by systemd's `LoadCredential=`), then on macOS in the Keychain item with service `polaris` and the name as account. `security add-generic-password -s polaris -a UPSTREAM_PASSWORD -w` adds that item after asking for the value. A `password` key in `upstream.login` fails the start without printing its value.
2. The account passwords are in the config file in plain text. Make it readable by the server's user only (`chmod 600`).
3. The exchange credentials are sent on the upstream login only. A downstream account is checked locally and is never sent upstream.
4. Passwords are not written to a log line, an error message or a metric.
5. An account has one connection. A second login on an account closes its first connection, so a client that lost its socket can log in again at once.

## Network

SoupBinTCP has no encryption: the login and the data cross the network in the clear, upstream and downstream. Listen on a private network or a loopback address, and reach the exchange over the line it provides.

## Memory

The whole session is in memory until the next one starts. Each message takes its payload plus 3 bytes, and the index takes 8 bytes per 64 messages.

`capacity` is reserved when the server starts. Pages are used only as messages arrive. A value larger than the session costs address space and no resident memory. When a session outgrows the reservation the store grows by copying, which pauses delivery once for the length of the copy and is logged at `warn`. Size `capacity.bytes` to the busiest day you expect, in messages times the mean payload plus 3.

A client adds about 1 KiB of buffers plus its kernel socket buffers. The server does not copy the data per client. A slow client has an older position in the store. A client on a zlib stream adds about 380 KiB more.

## Metrics

With the `exporter` feature and an `observability` block the server exports:

| Metric | Kind | Labels |
| --- | --- | --- |
| `broadcast.clients` | gauge, open client connections | none |
| `broadcast.logins` | counter | `outcome` |
| `broadcast.disconnects` | counter | `cause` |
| `broadcast.store.sequence` | gauge, newest stored sequence | none |
| `broadcast.store.bytes` | gauge, bytes stored | none |
| `broadcast.upstream.reconnects` | counter, upstream dials after the first | none |
| `broadcast.client.lag` | gauge, stored messages not yet sent to the account. On a zlib stream it counts from the messages deflated, up to 32 KiB of them ahead of what the socket took | `account` |

The gauges are set once per heartbeat interval. The binary describes every
metric with its unit (bytes for `broadcast.store.bytes`, a count for the rest)
right after the exporter comes up. A host with its own recorder calls
`polaris_broadcast::describe_metrics()` after installing it.

## Testing

```bash
cargo nextest run -p polaris-broadcast                      # library
cargo nextest run -p polaris-broadcast --features bin       # plus config, socket loop and binary
cargo nextest run -p polaris-broadcast --features exporter  # plus the exporter start
cargo bench -p polaris-broadcast --bench fanout             # throughput in memory
```

## License

MIT OR Apache-2.0, at your option.
