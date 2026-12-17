# Credentials

`polaris-credentials` under `crates/credentials/` holds the secret type, the lookup of a secret by name and the errors that polaris hosts and binaries share for secrets and renewable credentials.

A host links the crate without the feed stack: it has no features and depends on `thiserror`, `tracing` and `zeroize` alone, with no `polaris-*` crate and no async runtime.

## Secret

[[crates/credentials/src/secret.rs#Secret]] wraps a password, API key or token. `Debug` and `Display` print `[REDACTED]`, the marker the hand-written `Debug` impls of the config types print.

The type implements neither serde trait, so a config struct that derives one fails to compile when it holds a `Secret`; two `compile_fail` doc tests on the type check both. It has no `PartialEq`, so code can't compare secrets with `==`. `Clone` stays for code that must keep a token it hands out. Dropping a `Secret` or any clone overwrites the string's buffer through `zeroize`. A copy made from `expose` is outside that clearing, as are earlier buffers a `String` left behind when it grew.

## Lookup

[[crates/credentials/src/lookup.rs#lookup]] reads a secret by name from the process environment, then from the file of that name in `$CREDENTIALS_DIRECTORY`, then on macOS from the Keychain item with service `polaris` and that account, and returns it as a `Secret`.

`$CREDENTIALS_DIRECTORY` is where systemd puts a unit's `LoadCredential=` files. The lookup takes the value from the first source that has the name, and logs that [[crates/credentials/src/lookup.rs#Source]] in an `info` event with fields `name` and `source`, never the value. Lookups run at start: a process logs one such event per name.

The name is checked before any source is read, because it becomes a file name: at most 64 bytes of ASCII letters, digits, `_`, `.` and `-`, not empty and not starting with `.`, which rules out `/` and `..`. The lookup takes an environment value whole, an empty one included, and drops one trailing `\n` or `\r\n` from a file, the newline `echo` and editors add. For a value that isn't UTF-8 the lookup clears the bytes and fails with `NotUnicode`, which gives the source. A file that exists but can't be read fails with `CredentialsFile`; a missing file moves on. A Keychain that can't be read fails the lookup too, so an unreachable Keychain never reads as a missing secret.

[[crates/credentials/src/lookup.rs#Sources]] holds the sources the lookup reads, so tests pass a fake environment, a temporary directory and a fake Keychain: edition 2024 makes `std::env::set_var` unsafe, and no polaris test sets a variable. Its Keychain step is a function pointer, which is `keychain::find` on macOS and returns nothing elsewhere.

## Keychain

On macOS, [[crates/credentials/src/keychain.rs#find]] reads a generic password item by running `/usr/bin/security find-generic-password -g` by absolute path, so a `PATH` entry can't replace the tool.

The tool is used in place of the Security framework because a rebuilt binary loses read access to items an earlier build wrote in-process, and can't read items the tool made at all, while the tool reads both after any number of rebuilds. [[crates/credentials/src/keychain.rs#classify]] turns the exit status and stderr into found, missing or failed: exit 44 means missing only when stderr is the not-found line alone, any other exit 44 and exit 161 mean the Keychain is unreachable (a sandbox, a locked keychain), and other exits or a signal are `Exit`.

The value comes from the `password:` line that `-g` writes to stderr, read by [[crates/credentials/src/keychain.rs#password_from]]. The tool writes `password: "<text>"` for printable ASCII and `password: 0x<HEX>  "<escaped>"` for any other value, a backslash included, so the `0x` marks hex text without doubt. `-w` prints the value alone but turns a non-ASCII value into lowercase hex, which looks the same as a value that is hex text. A line in neither form fails with `UnknownFormat`. Stderr is cleared once read. `KeychainFailure` holds exit codes and an `io::ErrorKind` only, which keeps tool output out of every error, and the module itself is built on macOS alone.

## Errors

Every failure is one of the enums below, and their messages and fields leave out secret values, provider responses and tool output.

[[crates/credentials/src/error.rs#CredentialError]] names the secret or credential that failed: an unusable name, a name that isn't in any source, an unreadable file in `$CREDENTIALS_DIRECTORY`, a Keychain failure, a token document that doesn't decode, a token that isn't usable yet or any more, and renewal timing that can't work. [[crates/credentials/src/error.rs#KeychainFailure]] says how a `/usr/bin/security` call failed, from its exit status alone. [[crates/credentials/src/error.rs#RenewError]] is what a provider's renewal code returns. Its request case keeps the HTTP status and no source error, since an HTTP client's error can print a URL whose query holds a token.

## Tests

In-crate tests cover the formatting contract of `Secret`, the order, name rules and logging of the lookup, and the classification of `security` results.

`debug_and_display_print_the_marker` checks that `{:?}`, `{:#?}` and `{}` print the marker and that a struct deriving `Debug` around a `Secret` shows its other fields but not the value. The two `compile_fail` doc tests on `Secret` run under `cargo test --doc`.

The lookup tests in `src/lookup/tests.rs` use a fake environment and a temporary credentials directory. They check that the environment is read before a file, that a file is used when the environment lacks the name, the newline rule on both sides, `NotFound` and `CredentialsFile` naming the secret, that every refused name fails before a source that answers any name is read, that a 64-byte name is accepted, that a non-UTF-8 value fails without its value in the error, that the one `info` event has the name and source but not the value, that the Keychain is read after the environment and the directory, and that a Keychain failure fails the lookup.

`exit_status_and_stderr_are_classified` and `password_line_is_decoded` in `src/keychain/tests.rs` run on macOS without touching the Keychain. Three more tests there are `#[ignore]`, since they use the login Keychain of the user who runs them. They check that an item added with `security add-generic-password` is found by `lookup`, a missing item is `None`, and a non-ASCII value reads back as text. Each adds its item under an account unique to the run and deletes it when the test ends. Run them with `cargo nextest run -p polaris-credentials --run-ignored ignored-only`.
