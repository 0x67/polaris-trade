# Broadcast

`polaris-broadcast` under `crates/broadcast/` is a SoupBinTCP rebroadcast server: it stores one upstream session as it arrives and serves it to many downstream clients, each from the sequence its login asks for.

Message payloads pass through unread. The server therefore works for any venue that speaks SoupBinTCP. The packet codec comes from [[soupbintcp#Wire codec]].

## Placement

The crate is a library with a small dependency set, so a host can embed the server without the feed stack.

Its dependencies are the SoupBinTCP client crate for the codec, `thiserror` and `tracing`. It depends on none of `polaris-datafeed`, `polaris-pipeline`, `polaris-orderbook`, `polaris-events` or a venue crate. The CI `member-defaults` job builds and tests the crate alone and fails when `cargo tree -p polaris-broadcast -e normal` lists one of them; the `check-member-defaults` pre-push command builds and tests it alone too. Default features are empty. The crate sets `dist = false`: the release installers contain the `datafeed` binary only.

## Sequence store

[[crates/broadcast/src/store.rs#SequenceStore]] stores every message of one upstream session in memory, in sequence order from 1, as finished Sequenced Data packets.

The arena is one `Vec<u8>` of `Length | 'S' | payload` packets back to back, written by the client crate's `encode_packet`. A send to a client is then a slice of the arena, so the send path does not frame or copy each message, and a reader's position is a byte offset. Any source appends through [[crates/broadcast/src/store.rs#SequenceStore#append]]; the store does not read payloads or do I/O.

`append` takes the message's sequence. The next sequence is stored. A lower one was stored before and returns [[crates/broadcast/src/store.rs#Appended]] `Repeat` with the store unchanged. A higher one is a gap and returns `SequenceGap` with nothing stored, so stored sequences always match the upstream's and have no holes. Outside a live session `append` returns `NoSession`.

A sparse index records the arena offset of every 64th message (sequences 1, 65, 129 and so on). [[crates/broadcast/src/store.rs#SequenceStore#offset_of]] reads one entry and steps over at most 63 length prefixes; [[crates/broadcast/src/store.rs#SequenceStore#sequence_at]] is a binary search over the index plus the same walk, and for an offset inside a message it returns the sequence of the next message. Both run at login or when a metric is sampled, never per message. A full offset per message would take a quarter of the data's size; one per 64 takes 8 bytes per 64 messages.

[[crates/broadcast/src/store.rs#Capacity]] is reserved up front, by default 32 million messages and 1 GiB, about twice the 14.8 million messages and 484 MB of packets measured on one busy day. Inside it an append never allocates. Past it the vectors grow and the store logs one `warn` per session.

[[crates/broadcast/src/store.rs#SequenceStore#start_session]] clears the store without releasing memory, puts the next sequence at 1 and increments the epoch. A reader compares the epoch it saw at login, so an offset from an earlier session is never used on a new one. [[crates/broadcast/src/store.rs#SequenceStore#end_session]] refuses appends until the next session starts; the stored messages can still be read.

## Local accounts

[[crates/broadcast/src/accounts.rs#Accounts]] is the list of logins the server accepts from downstream clients. It is separate from the login the server sends upstream, which no client ever sees.

[[crates/broadcast/src/accounts.rs#Accounts#new]] takes [[crates/broadcast/src/accounts.rs#Account]] entries and stores each user name and password trimmed, upper-cased and space padded to the Login Request widths of 6 and 10 bytes. Only spaces count as padding. It refuses an empty field, a field over its width, a field with a byte outside printable ASCII or a space inside, a user name that repeats an earlier one with case ignored, and a list of more than 65536 entries, each as `InvalidAccount` naming the user and the reason and never the password. [[crates/broadcast/src/accounts.rs#Accounts#check]] pads the login's fields the same way, so case and padding do not matter, and compares all 10 password bytes whatever the first difference is. It returns an [[crates/broadcast/src/accounts.rs#AccountId]], which the metrics use as the account label through `username`. `Debug` of `Account` prints `[REDACTED]` for the password and `Debug` of `Accounts` prints user names only.

## Errors

[[crates/broadcast/src/error.rs#BroadcastError]] is the typed failure of the library entry points and is `#[non_exhaustive]`.

`SequenceGap` holds the expected and the received sequence of a message that arrived ahead of the next one. `NoSession` means no session is live. `InvalidAccount` is a refused entry of the local account list. `Wire` wraps the client crate's `SoupBinError` for a message that does not fit a packet.

## Tests

Unit tests cover the store and the account list, plus one allocation test. All run with default features and no I/O.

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
