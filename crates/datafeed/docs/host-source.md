# A source of your own

A host with a transport that polaris has no source for, such as a message
queue, shared memory or an in-house bus, implements `md_pipeline::IngestSource`
and `datafeed::stream::StreamSource` for it. It passes the source and a sink of
its own to `FeedSessionBuilder::build_with_source`, on a builder whose source is
`SourceConfig::Host`:

```rust,ignore
let session = FeedSession::builder(&NASDAQ, SourceConfig::Host)
    .venue_id(2)
    .stop(Arc::clone(&stop))
    .build_with_source(my_source, my_sink)?;
```

The session runs the source under the live rules, so it anchors each trade
date from the frames' receive time and refuses a set `session_midnight_ns` or
`iteration`. `recv_batch` appends up to `max` frames and returns how many;
`Ok(0)` means nothing is ready. A source that returns `Err(IngestError::Closed)`
while the stop flag is clear ends the session with `SourceError::FeedLost`, so
a source that finishes cleanly sets the stop flag instead.

Each `StreamSource` method has a default for a source that does not need it:

1. `take_reset` returns true once when the venue state must be rebuilt before
   the next frame, after an image or a new session at the far end. The session
   publishes the open OHLCV bars, then rebuilds the adapter and the engine
   state. Hold frames back until the session calls it.
2. `drain_losses` moves out the messages the source accepted as lost. The
   session publishes one `Control` record of kind `GapDetected` per loss, with
   `venue_seq` set to the first missing sequence and `aux` to the count, or 0
   when the count is unknown. End the batch at a loss, so the record lands
   before the frames after it.
3. `failed_reconnects` returns a running total, which the session adds to the
   `source.reconnect.failures` counter.

[`tests/stream_source.rs`](../tests/stream_source.rs) has a whole source that plays a script.
