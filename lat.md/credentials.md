# Credentials

`polaris-credentials` under `crates/credentials/` holds the secret type, the lookup of a secret by name and the errors that polaris hosts and binaries share for secrets and renewable credentials.

A host links the crate without the feed stack: it has no features and depends on `thiserror`, `tracing` and `zeroize` alone, with no `polaris-*` crate and no async runtime.

## Secret

[[crates/credentials/src/secret.rs#Secret]] wraps a password, API key or token. `Debug` and `Display` print `[REDACTED]`, the marker the hand-written `Debug` impls of the config types print.

The type implements neither serde trait, so a config struct that derives one fails to compile when it holds a `Secret`; two `compile_fail` doc tests on the type check both. It has no `PartialEq`, so code can't compare secrets with `==`. `Clone` stays for code that must keep a token it hands out. Dropping a `Secret` or any clone overwrites the string's buffer through `zeroize`. A copy made from `expose` is outside that clearing, as are earlier buffers a `String` left behind when it grew.

## Lookup

[[crates/credentials/src/lookup.rs#lookup]] reads a secret by name from the process environment, then from the file of that name in `$CREDENTIALS_DIRECTORY`, and returns it as a `Secret`.

`$CREDENTIALS_DIRECTORY` is where systemd puts a unit's `LoadCredential=` files. The lookup takes the value from the first source that has the name, and logs that [[crates/credentials/src/lookup.rs#Source]] in an `info` event with fields `name` and `source`, never the value. Lookups run at start: a process logs one such event per name.

The name is checked before any source is read, because it becomes a file name: at most 64 bytes of ASCII letters, digits, `_`, `.` and `-`, not empty and not starting with `.`, which rules out `/` and `..`. The lookup takes an environment value whole, an empty one included, and drops one trailing `\n` or `\r\n` from a file, the newline `echo` and editors add. A value that isn't UTF-8 fails with `NotUnicode` naming the source, and its bytes are cleared. A file that exists but can't be read fails with `CredentialsFile`; a missing file moves on.

[[crates/credentials/src/lookup.rs#Sources]] holds the sources the lookup reads, so tests pass a fake environment and a temporary directory: edition 2024 makes `std::env::set_var` unsafe, and no polaris test sets a variable.

## Errors

Every failure is one of the enums below, and their messages and fields leave out secret values, provider responses and tool output.

[[crates/credentials/src/error.rs#CredentialError]] names the secret or credential that failed: an unusable name, a name that isn't in any source, an unreadable file in `$CREDENTIALS_DIRECTORY`, a Keychain failure, a token document that doesn't decode, a token that isn't usable yet or any more, and renewal timing that can't work. [[crates/credentials/src/error.rs#KeychainFailure]] says how a `/usr/bin/security` call failed, from its exit status alone. [[crates/credentials/src/error.rs#RenewError]] is what a provider's renewal code returns. Its request case keeps the HTTP status and no source error, since an HTTP client's error can print a URL whose query holds a token.

## Tests

In-crate tests cover the formatting contract of `Secret` and the order, name rules and logging of the lookup.

`debug_and_display_print_the_marker` checks that `{:?}`, `{:#?}` and `{}` print the marker and that a struct deriving `Debug` around a `Secret` shows its other fields but not the value. The two `compile_fail` doc tests on `Secret` run under `cargo test --doc`.

The lookup tests in `src/lookup/tests.rs` use a fake environment and a temporary credentials directory. They check that the environment is read before a file, that a file is used when the environment lacks the name, the newline rule on both sides, `NotFound` and `CredentialsFile` naming the secret, that every refused name fails before a source that answers any name is read, that a 64-byte name is accepted, that a non-UTF-8 value fails without its value in the error, and that the one `info` event has the name and source but not the value.
