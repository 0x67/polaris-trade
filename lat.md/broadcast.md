# Broadcast

`polaris-broadcast` under `crates/broadcast/` is a SoupBinTCP rebroadcast server: it stores one upstream session as it arrives and serves it to many downstream clients, each from the sequence its login asks for.

Message payloads pass through unread. The server therefore works for any venue that speaks SoupBinTCP. The packet codec comes from [[soupbintcp#Wire codec]].

## Placement

The crate is a library with a small dependency set, so a host can embed the server without the feed stack.

Its dependencies are the SoupBinTCP client crate for the codec, and `thiserror`. It depends on none of `polaris-datafeed`, `polaris-pipeline`, `polaris-orderbook`, `polaris-events` or a venue crate. The CI `member-defaults` job builds the crate alone and fails when `cargo tree -p polaris-broadcast -e normal` lists one of them; the `check-member-defaults` pre-push command builds it alone too. Default features are empty. The crate sets `dist = false`: the release installers contain the `datafeed` binary only.

## Errors

[[crates/broadcast/src/error.rs#BroadcastError]] is the typed failure of the library entry points and is `#[non_exhaustive]`.

`SequenceGap` holds the expected and the received sequence of a message that arrived ahead of the next one. `NoSession` means no session is live. `Wire` wraps the client crate's `SoupBinError` for a message that does not fit a packet.
