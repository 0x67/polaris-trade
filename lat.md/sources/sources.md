# sources

Ingest sources under `crates/sources/`, each an [[crates/pipeline/src/ingest.rs#IngestSource]] over a transport that the protocol clients do not cover.

- [[websocket]]: WebSocket source over `tungstenite`, one connection per stream.
- [[sequenced]]: the polaris feed contract, `polaris.feed.v1`, that a broker implements.
- [[grpc]]: gRPC links that read the feed contract's `Subscribe` call, or the `Publish` call a broker opens, on a thread of their own.
