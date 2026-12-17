# Credentials

`polaris-credentials` under `crates/credentials/` holds the secret type, the lookup of a secret by name, a credential's fields and where its tokens persist, and the errors that polaris hosts and binaries share for secrets and renewable credentials.

The crate's `README.md` has the operator setup: secret names, the Keychain commands, systemd credentials and the hosting rule.

A host links the crate without the feed stack: it has no features and depends on `base64`, `serde`, `serde_json`, `thiserror`, `tracing` and `zeroize` alone, with no `polaris-*` crate and no async runtime.

## Secret

[[crates/credentials/src/secret.rs#Secret]] wraps a password, API key or token. `Debug` and `Display` print `[REDACTED]`, the marker the hand-written `Debug` impls of the config types print.

The type implements neither serde trait, so a config struct that derives one fails to compile when it holds a `Secret`; two `compile_fail` doc tests on the type check both. It has no `PartialEq`, so code can't compare secrets with `==`. `Clone` stays for code that must keep a token it hands out. Dropping a `Secret` or any clone overwrites the string's buffer through `zeroize`. A copy made from `expose` is outside that clearing, as are earlier buffers a `String` left behind when it grew.

## Lookup

[[crates/credentials/src/lookup.rs#lookup]] reads a secret by name from the process environment, then from the file of that name in `$CREDENTIALS_DIRECTORY`, then on macOS from the Keychain item with service `polaris` and that account, and returns it as a `Secret`.

`$CREDENTIALS_DIRECTORY` is where systemd puts a unit's `LoadCredential=` files. The lookup takes the value from the first source that has the name, and logs that [[crates/credentials/src/lookup.rs#Source]] in an `info` event with fields `name` and `source`, never the value. Lookups run at start: a process logs one such event per name.

The name is checked before any source is read, because it becomes a file name: at most 64 bytes of ASCII letters, digits, `_`, `.` and `-`, not empty and not starting with `.`, which rules out `/` and `..`. The lookup takes an environment value whole, an empty one included, and drops one trailing `\n` or `\r\n` from a file, the newline `echo` and editors add. For a value that isn't UTF-8 the lookup clears the bytes and fails with `NotUnicode`, which gives the source. A file that exists but can't be read fails with `CredentialsFile`; a missing file moves on. A Keychain that can't be read fails the lookup too, so an unreachable Keychain never reads as a missing secret.

[[crates/credentials/src/lookup.rs#Sources]] holds the sources the lookup reads, so tests pass a fake environment, a temporary directory and a fake Keychain: edition 2024 makes `std::env::set_var` unsafe, and no polaris test sets a variable. Its Keychain step is a function pointer, which is `keychain::find` on macOS and returns nothing elsewhere.

## Fields and token stores

A credential's values are [[crates/credentials/src/credential.rs#Fields]], one [[crates/credentials/src/credential.rs#Field]] per label, each a `Secret` with an optional expiry. `label` has the common labels: `username`, `password`, `pin`, `access` and `refresh`.

A [[crates/credentials/src/store.rs#TokenStore]] keeps a credential's token fields between processes, keyed by the credential's name. A host picks one at build time. [[crates/credentials/src/store.rs#MemoryOnly]] doesn't keep or return any tokens, and a production restart therefore logs in again. On macOS, [[crates/credentials/src/store.rs#Keychain]] keeps one item per credential with service `polaris.tokens`, for local development, where a restart should reuse the tokens.

The Keychain item contains the token document of [[crates/credentials/src/credential/document.rs#encode]]: the fields as JSON (`{"access":{"value":"<token>","expires":1797379200}}`, expiry in Unix seconds rounded down, `null` for none), then base64url without padding. That line has no space or quote for `security -i` to split on, and it starts with `ey`, never with `-`. [[crates/credentials/src/credential/document.rs#decode]] turns every failure into `Malformed` with the credential's name, since a parser's message can quote the document and so a token. The document has no version key: it caches tokens on a developer's Mac, and one that fails to decode costs a login. The module builds on macOS and in tests only, the one store that writes documents being macOS only.

## Credential load

A host declares each renewable login as a [[crates/credentials/src/credential.rs#CredentialConfig]] and loads it once at start with `load` on [[crates/credentials/src/credential.rs#Credential]], passing its token store.

The config has the credential's name, the provider and account for the logs, and the static fields: each a [[crates/credentials/src/credential.rs#StaticField]] with the label it is read under and the secret name `lookup` reads it by, such as `password` from `BROKER_PASSWORD`. The load checks the credential's name with the lookup's name rule, since it becomes a Keychain account. It then looks up every static field, where the first lookup error fails the load, and reads the stored token fields under the credential's name.

Stored fields that don't decode cost a login: the load logs a `warn` event naming the credential and goes on without tokens. Other store errors, such as an unreachable Keychain, fail it. On success one `info` event, `credential loaded`, gives the credential, provider and account, with `tokens` set to `stored` or `none`. Load each credential name once per process, or it renews twice.

## Handle

Readers such as a WebSocket source's connect planner hold a [[crates/credentials/src/handle.rs#CredentialHandle]] and read the current fields from memory, without I/O and without waiting for a renewal.

`read` locks the state, clones two `Arc`s and unlocks, returning a [[crates/credentials/src/handle.rs#Current]]: the static fields and one generation of token fields. `Current::field` returns a token field ahead of a static field with the same label. Reads fail with an error that contains the credential's name: `LoginInProgress` before the first login, `Expired` from the instant the earliest token field expires, and `Refused` after a reader reported the current tokens refused.

A reader that sees the provider refuse a token passes its `Current` to `report_refused`. The report marks that generation refused and logs one `warn` event, `token refused`, with the credential's name; a report about a generation that a publish has replaced does nothing. Each publish of new token fields moves the generation on, clears a refusal and wakes `wait_ready`, which blocks a host until a read would succeed or its stop flag is set, checking the flag every second. A `Mutex` guards the state, and a poisoned lock is read through `PoisonError::into_inner`, since every write replaces the whole state.

## Renewal schedule

[[crates/credentials/src/schedule.rs#Schedule]] decides when a credential's next renewal is due and how long to wait after one fails. It doesn't read a clock or do I/O: every time is an argument.

`due` checks the retry time of a failed renewal first, and nothing is due before it. Otherwise a renewal is due at once without tokens or with tokens a reader reported refused. Valid tokens are due `margin` before their earliest expiry, 30 minutes by default, or at half their lifetime when that is later. A 15-minute token therefore renews 7.5 minutes before it expires, where a plain margin would renew it at every check. The lifetime runs from the time each generation was published, which the handle records. Tokens that never expire are due only when refused.

`failed` picks a [[crates/credentials/src/schedule.rs#Backoff]] by the error. A failed request, a refused refresh token or a missing field waits 15 seconds, doubling to 15 minutes. A refused login, a refused or unanswered 2FA prompt or a replaced session waits 15 minutes, doubling to 2 hours, so the phone isn't prompted again at once. Each wait doubles the previous one within the chosen backoff's bounds, so a request failure after a missed prompt still waits 15 minutes, and a success starts over. [[crates/credentials/src/schedule.rs#Timing]] holds these values and the renewal's other intervals; a host changes single fields of `Timing::default()`.

## Renewal call

A provider renews a credential by implementing [[crates/credentials/src/renew.rs#Renew]]: one method that runs its refresh or login requests and returns the token fields to store, each with its expiry.

The call gets an [[crates/credentials/src/renew.rs#Attempt]], its view of the credential. `field` returns the token field with a label ahead of the static field, expired and refused ones included, since a refresh needs the refresh token whatever happened to the access token. `now` and `sleep` go through the renewal's [[crates/credentials/src/renew.rs#Clock]], which is [[crates/credentials/src/renew.rs#SystemClock]] outside tests, so tests of a login that waits for a 2FA prompt don't sleep.

### Refresh or login

[[crates/credentials/src/renew.rs#refresh_or_login]] is the renewal call most providers write: their refresh request, with their login as the fallback.

It refreshes when the attempt has an unexpired `refresh` field, and otherwise logs in. A refresh that fails with anything but `RefreshRefused` returns that error without a login, so a refresh endpoint that is down doesn't send a 2FA prompt. After a refused refresh it re-reads the store and returns stored tokens that expire later than the attempt's, since another process may have renewed and replaced the refresh token.

Each login ends the other sessions of the same account and platform, and sessions that keep logging in would take turns sending 2FA prompts. So when a refresh is refused, or a token is refused with no usable refresh, less than `replaced_window` (10 minutes) after the last successful renewal, the call returns `SessionReplaced` without a login and the renewal waits the longer minimum. An adoption of stored tokens counts as a renewal here; a process that hasn't renewed yet logs in.

### Approval wait

A login whose provider sends a 2FA prompt waits for the answer with [[crates/credentials/src/renew.rs#wait_for_approval]], which leaves every request to the provider.

It calls the provider's probe, a request to a protected endpoint, every `probe_interval` (5 s by default) on the attempt's clock. A [[crates/credentials/src/renew.rs#Probe]] of `Approved` returns its value, which may be the tokens or whatever the provider's next request needs. `Refused` fails with `ApprovalRefused`, and a probe still `Pending` once `approval_limit` has passed fails with `ApprovalUnanswered`. Both start the longer wait after a prompt. A probe error is returned at once.

### Token expiry

The `expiry` module gives a provider the expiry of a token it got back, which the renewal schedule needs on every token field.

[[crates/credentials/src/expiry.rs#from_jwt]] reads a JWT's `exp` claim without checking the signature, since the expiry only schedules the renewal. It decodes the payload into a buffer that is overwritten when dropped and reads only `exp`, as a JSON number rounded down. Any other token, payload or `exp` type gives `None`: no error can print the token, and an `exp` past the range of `SystemTime` can't panic the renewal thread. [[crates/credentials/src/expiry.rs#from_expires_in]] adds an `expires_in` value to the time the request was sent, which makes the network delay move the expiry earlier, and gives `None` on overflow.

## Renewal

A host hands each loaded credential and its provider's renewal call to a [[crates/credentials/src/renewal.rs#Renewal]], whose `poll` renews the credential when its schedule says. The host calls `poll` on its own thread, apart from the readers.

`Renewal::new` refuses a `Timing` whose `margin` isn't longer than its `approval_limit`, since a login that waits its whole approval limit would end after the tokens expire. It builds the credential's handle and publishes the stored tokens at once. Without stored tokens, reads say a login is in progress until the first renewal.

`poll(now)` asks the schedule whether a renewal is due. If not, it returns the due time, at most `check_interval` later, so a thread that parks until then also wakes within a minute of a sleep.

When a renewal is due, or a save is still outstanding, `poll` first re-reads the store, since another process with the same credential may have renewed it. Stored tokens whose earliest expiry is later than the published ones are published with a `stored tokens adopted` event, and neither a call nor a save follows: the call would renew them a second time, and the save would overwrite them with older tokens. A failed re-read logs a warning and counts as an empty store.

Otherwise a due `poll` logs `renewal started` with the trigger and calls the provider with an `Attempt` holding the static fields, the current tokens, the token store, the time of the last successful renewal and the renewal's clock.

Returned fields are merged over the current tokens: a label the call omits keeps its value and expiry. The merged tokens are saved to the store first and published after. A refresh token the provider has just replaced is therefore stored before any reader can use it, and a process that stops in between doesn't lose it. When the save fails, `token save failed` is logged at `error`, the tokens are published anyway, and each later poll saves the published tokens again, after the re-read, until one save succeeds. Tokens too long for the Keychain log a warning instead and stay in memory only, since the same tokens would fail again. `credential renewed` gives the new earliest expiry in Unix seconds.

A failed call doesn't touch the published tokens. Its `renewal failed` event gives the error and the retry time, at `warn` for a failed request, refused refresh or missing field while readers still get fields, and `error` otherwise. The retry counts from the end of the call, as a login can take its whole approval limit. After a call, `poll` returns the next due time by the clock. A renewal still due right after one ran waits a whole check interval, so a provider that returns expired tokens isn't called in a loop.

The first poll at or after the published tokens' earliest expiry logs `credential expired` at `error`, the instant from which reads fail with `Expired`. The renewal keeps the generation it logged and logs each generation once, however many polls follow.

### Renewal thread

`Renewal::spawn` moves a renewal onto a thread named `renew-<credential>`, which calls `poll` with the system time and parks until the time `poll` returns.

A host with no renewable credential doesn't build a `Renewal` or start a thread. One thread per credential keeps a login that waits for a 2FA approval from holding up any other credential. The host keeps the returned [[crates/credentials/src/renewal.rs#RenewalThread]] and waits for the first publish with `CredentialHandle::wait_ready`. Dropping the `RenewalThread` sets the thread's stop flag and unparks it, without joining: an idle thread ends at once, and a call in progress runs to its end or ends with the process. `spawn` is only on a renewal with the system clock, since the loop passes the system time to `poll`.

## Keychain

On macOS, [[crates/credentials/src/keychain.rs#find]] reads a generic password item by running `/usr/bin/security find-generic-password -g` by absolute path, so a `PATH` entry can't replace the tool.

The tool is used in place of the Security framework because a rebuilt binary loses read access to items an earlier build wrote in-process, and can't read items the tool made at all, while the tool reads both after any number of rebuilds. [[crates/credentials/src/keychain.rs#classify]] turns the exit status and stderr into found, missing or failed: exit 44 means missing only when stderr is the not-found line alone, any other exit 44 and exit 161 mean the Keychain is unreachable (a sandbox, a locked keychain), and other exits or a signal are `Exit`.

The value comes from the `password:` line that `-g` writes to stderr, read by [[crates/credentials/src/keychain.rs#password_from]]. The tool writes `password: "<text>"` for printable ASCII and `password: 0x<HEX>  "<escaped>"` for any other value, a backslash included, so the `0x` marks hex text without doubt. `-w` prints the value alone but turns a non-ASCII value into lowercase hex, which looks the same as a value that is hex text. A line in neither form fails with `UnknownFormat`. Stderr is cleared once read. `KeychainFailure` holds exit codes and an `io::ErrorKind` only, which keeps tool output out of every error, and the module itself is built on macOS alone.

[[crates/credentials/src/keychain.rs#save]] writes an item as one `add-generic-password -U` line on the stdin of `security -i`, which keeps the value out of the process list, then reads the item back and fails with `ReadBack` when it differs. `security -i` reads lines of about 4,096 characters and stores a longer value cut short with exit 1, so [[crates/credentials/src/keychain.rs#add_command]] refuses a value over 3,840 bytes with `TooLong` before the tool runs. The line is built in a buffer sized up front, so a reallocation doesn't leave a stray copy of the value.

## Errors

Every failure is one of the enums below, and their messages and fields leave out secret values, provider responses and tool output.

[[crates/credentials/src/error.rs#CredentialError]] names the secret or credential that failed: an unusable name, a name that isn't in any source, an unreadable file in `$CREDENTIALS_DIRECTORY`, a Keychain failure, a token document that doesn't decode, a token that isn't usable yet or any more, and renewal timing that can't work. [[crates/credentials/src/error.rs#KeychainFailure]] says how a `/usr/bin/security` call failed, from its exit status alone. [[crates/credentials/src/error.rs#RenewError]] is what a provider's renewal code returns. Its request case keeps the HTTP status and no source error, since an HTTP client's error can print a URL whose query holds a token.

## Tests

In-crate tests cover `Secret`'s formatting, the lookup's order, name rules and logging, the token document, the load, the handle, the schedule, the renewal call's view, token expiries, the renewal and the `security` calls.

`debug_and_display_print_the_marker` checks that `{:?}`, `{:#?}` and `{}` print the marker and that a struct deriving `Debug` around a `Secret` shows its other fields but not the value. The two `compile_fail` doc tests on `Secret` run under `cargo test --doc`.

The lookup tests in `src/lookup/tests.rs` use a fake environment and a temporary credentials directory. They check that the environment is read before a file, that a file is used when the environment lacks the name, the newline rule on both sides, `NotFound` and `CredentialsFile` naming the secret, that every refused name fails before a source that answers any name is read, that a 64-byte name is accepted, that a non-UTF-8 value fails without its value in the error, that the one `info` event has the name and source but not the value, that the Keychain is read after the environment and the directory, and that a Keychain failure fails the lookup.

The document tests in `src/credential/document/tests.rs` pin the encoding of a two-field document, so a change that would make stored documents unreadable fails, and decode the pinned text back. An expiry of `1797379200.9` must decode to the whole second, and text that isn't base64url, an `expires` that isn't a number, a document cut short and a negative expiry must be `Malformed` without the token in `Display` or `Debug`.

The load tests in `src/credential/tests.rs` take their fake sources from `src/test_support.rs`, along with a token store in memory whose next load can be made to fail. Static fields are read by their lookup names and tokens by the credential's name; a missing static field fails with its lookup name. A name with `/` is `InvalidName`, `MemoryOnly` loads without tokens and its renewal's first read says `LoginInProgress`, malformed stored tokens load as none with one `warn` event, and a Keychain failure from the store fails the load. The `credential loaded` event appears once, with `tokens` `stored` or `none` and no secret value.

The handle tests in `src/handle/tests.rs` publish token fields to a handle with a username and password. Reads must say `LoginInProgress` until the first publish, prefer a token field to a static field of the same label, succeed a second before the earliest expiry and fail with `Expired` at it and after it, and never expire for fields without an expiry. After `report_refused` reads fail with `Refused`, but a report with a `Current` from before the last publish doesn't change the state, two reports of one generation log one event, and a publish clears the refusal. `wait_ready` returns `Stopped` for a stop flag set before or during the wait, `Ready` within a second of a publish from another thread, and, after a refusal, `Ready` only once the next generation is published. A lock poisoned by a panicking thread still reads. A read on the test thread returns the old token during a renewal call that blocks `poll` on another thread, and the new one after the call returns.

The schedule tests in `src/schedule/tests.rs` pass `SystemTime` values and never sleep. Tokens that expire in two hours are due from 30 minutes before, a 15-minute token at half its lifetime, two fields from the earlier expiry, and tokens without an expiry never; missing and refused tokens are due at once. Nothing is due before the retry time of a failed renewal. Request failures in a row wait 15 s, 30 s, then 1, 2, 4, 8, 15 and 15 minutes, and missed prompts 15 and 30 minutes, then 1, 2 and 2 hours. A request failure after a missed prompt waits 15 minutes, a success clears both the wait and the retry time, and each error kind is checked against its backoff.

The decision table test in `src/renew/tests.rs` runs `refresh_or_login` with a fake clock and the test store. An unexpired refresh returns its tokens without a login, and an attempt whose refresh field is expired or missing logs in without a refresh. After a refused refresh, newer stored tokens come back without a login, and the call logs in when the store isn't newer and the last renewal was 11 minutes ago, exactly 10 minutes ago, or never. It returns `SessionReplaced` without a login 9 minutes after the last renewal, as does a refused token without a usable refresh field. A refresh failing with status 503 returns that error.

The approval test in `src/renew/tests.rs` runs `wait_for_approval` on a fake clock with the default timing. An immediate approval leaves the clock where it was, and three pending answers before the approval move it 15 s. Refusals and probe errors end the wait at once, with `ApprovalRefused` or the probe's error. When the probe never answers, the result is `ApprovalUnanswered` with the 5-minute limit after 5 minutes to 5 minutes 5 seconds on the fake clock, in under a second of wall time.

The expiry tests in `src/expiry/tests.rs` read `exp` from a JWT with other claims and round `1797379200.9` down. They get `None` for an `exp` given as a string, a payload without `exp`, a token of two segments, a payload that isn't base64url or isn't JSON, and an `exp` of `1e30`. `from_expires_in` adds 900 seconds and gives `None` for `u64::MAX`.

The attempt test in `src/renew/tests.rs` reads a token field ahead of a static field of the same label, also after the token expired, the static field when there are no tokens, and nothing for a label in neither.

The renewal tests in `src/renewal/tests.rs` drive `poll` on the test thread with a fake clock, a scripted renewal call and the test store, which can run a hook inside `save`. A margin equal to the approval limit is refused, and one a second longer is accepted. A due call sees the username, password, PIN and both tokens. The access token it returns is read back and sets the next due time, and the refresh token it omits keeps its value and expiry. Inside the store's `save` a reader still gets the old token, and the new one once `poll` returns. Without stored tokens the first poll renews with the `NoToken` trigger, and after `report_refused` with `Refused`. `poll` returns at most a minute ahead, and the due time when that is sooner. A failed call that sleeps 5 minutes retries 15 seconds after its end and not before, and leaves the old token readable.

After one failed save the new token is still read, one `error` is logged, and the next poll stores it without a second call; the poll after saves nothing. Tokens too long for the Keychain log one `warn` and are never saved again. A renewal followed by a hundred reads and a failed renewal logs exactly four events, each with the credential name: two `renewal started` with the trigger, `credential renewed` with the expiry, and `renewal failed` at `warn` with the error and the retry time. A replaced session fails at `error` with the other-session message and retries after 15 minutes.

Stored tokens that expire later than the published ones are read without a call, logged as adopted and not saved again. Stored tokens with the same or an earlier expiry still lead to one call. A re-read failing with `Unreachable` logs one `warn` and the call still runs. When another process saves newer tokens after one of our saves failed, the next poll adopts them and the store keeps them. Expiry is logged once over the four polls after the first tokens expire, and once more when the renewed tokens expire in turn. With `user-SECRET`, `pass-SECRET` and `tok-SECRET` as values, none of the events of a lifecycle with a failed save, a renewal, failed calls and an expiry contains `SECRET`, and neither does the read error after the expiry.

The thread tests run a real thread with `MemoryOnly`. Its first renewal wakes `wait_ready` within 2 s and the read returns the new token, and the call runs on a thread named `renew-broker-data`. With a 50 ms check interval, a 600 ms token is renewed within 2 s with no unpark from outside. Dropping the `RenewalThread` of an idle renewal ends the thread within a second, which the test sees when its renewal call's `Arc` is released.

`exit_status_and_stderr_are_classified`, `password_line_is_decoded`, `value_at_the_limit_builds_one_line` and `value_over_the_limit_is_refused_before_running` in `src/keychain/tests.rs` run on macOS without touching the Keychain. Four more tests there are `#[ignore]`, since they use the login Keychain of the user who runs them. They check that an item added with `security add-generic-password` is found by `lookup`, a missing item is `None`, a non-ASCII value reads back as text, and a two-field document saved by the `Keychain` store loads back with the same labels, values and expiries. Each adds its item under an account unique to the run and deletes it when the test ends. Run them with `cargo nextest run -p polaris-credentials --run-ignored ignored-only`.
