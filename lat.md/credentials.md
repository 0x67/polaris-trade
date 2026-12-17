# Credentials

`polaris-credentials` under `crates/credentials/` holds the secret type and the errors that polaris hosts and binaries share for secrets and renewable credentials.

A host links the crate without the feed stack: it has no features and depends on `thiserror` and `zeroize` alone, with no `polaris-*` crate and no async runtime.

## Secret

[[crates/credentials/src/secret.rs#Secret]] wraps a password, API key or token. `Debug` and `Display` print `[REDACTED]`, the marker the hand-written `Debug` impls of the config types print.

The type implements neither serde trait, so a config struct that derives one fails to compile when it holds a `Secret`; two `compile_fail` doc tests on the type check both. It has no `PartialEq`, so code can't compare secrets with `==`. `Clone` stays for code that must keep a token it hands out. Dropping a `Secret` or any clone overwrites the string's buffer through `zeroize`. A copy made from `expose` is outside that clearing, as are earlier buffers a `String` left behind when it grew.

## Errors

Every failure is one of the enums below, and their messages and fields leave out secret values, provider responses and tool output.

[[crates/credentials/src/error.rs#CredentialError]] names the secret or credential that failed: an unusable name, a name that isn't in any source, an unreadable file in `$CREDENTIALS_DIRECTORY`, a Keychain failure, a token document that doesn't decode, a token that isn't usable yet or any more, and renewal timing that can't work. [[crates/credentials/src/error.rs#KeychainFailure]] says how a `/usr/bin/security` call failed, from its exit status alone. [[crates/credentials/src/error.rs#RenewError]] is what a provider's renewal code returns. Its request case keeps the HTTP status and no source error, since an HTTP client's error can print a URL whose query holds a token.

## Tests

In-crate tests cover the formatting contract of `Secret`.

`debug_and_display_print_the_marker` checks that `{:?}`, `{:#?}` and `{}` print the marker and that a struct deriving `Debug` around a `Secret` shows its other fields but not the value. The two `compile_fail` doc tests on `Secret` run under `cargo test --doc`.
