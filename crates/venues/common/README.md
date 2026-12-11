# polaris-venue-common

Hand-written plumbing shared by the generated binary venue crates: parse error types, a helper for fixed-width alpha fields, a walker for optional trailing fields and the type for one revision of a venue's protocol document. It depends only on `thiserror`.

The package is `polaris-venue-common` and the library is imported as `proto_common`.

## Usage

1. `trim_alpha` removes trailing ASCII spaces from a fixed-width alpha field and returns a borrowed sub-slice. Interior spaces stay.
2. `AppendageIter::new` walks a tail of elements shaped as a length byte, a tag byte and the value. The length counts the tag and the value. The iterator ends on a zero length or a truncated element, and the walk neither panics nor allocates.
3. `WrongLength` reports a slice whose size is not the expected wire size, with `expected` and `got`.
4. `TrailingBytes` reports bytes left after the last full message, with `offset` and `remaining`.
5. `ParseError` is the decode failure enum. It has `WrongLength` and `UnsupportedKind { msg_type }` variants and is `#[non_exhaustive]`.
6. `Iteration` is one revision of a venue's protocol document inside a protocol major: an `id` that is never 0 and ascends through a venue's table, the venue's own `doc_version` label, and `effective`, the first trade date it applies to as `YYYYMMDD`, or 0 when unknown. A generated venue module lists its revisions oldest first.

The API reference is the workspace rustdoc at https://0x67.github.io/polaris-trade/ . Architecture notes are in `lat.md/venues/common.md` at the repository root.

## Testing

```bash
cargo nextest run -p polaris-venue-common
```

## License

Dual-licensed under either [MIT](../../../LICENSE-MIT) or
[Apache 2.0](../../../LICENSE-APACHE), at your option.
