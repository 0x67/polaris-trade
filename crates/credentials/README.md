# polaris-credentials

Secrets by name and renewable credentials for polaris hosts. Config files give the secret name of each password, API key or token, and the crate reads its value from the process environment, from systemd credentials or from the macOS Keychain. Each renewable login gets a thread of its own that refreshes its tokens before they expire, while readers take the current tokens from memory. The crate depends on `base64`, `serde`, `serde_json`, `thiserror`, `tracing` and `zeroize`, with no `polaris-*` crate and no async runtime.

The API reference is the workspace rustdoc at https://0x67.github.io/polaris-trade/ . Architecture notes are in `lat.md/credentials.md` at the repository root.

## Usage

A static secret is one call at start:

```rust
let password = polaris_credentials::lookup("FEED_PASSWORD")?;
// password.expose() gives the text; {:?} and {} print [REDACTED]
```

A renewable login needs the provider's renewal call. In this example `Provider` is the host's HTTP client with three requests of its own: `refresh` sends the refresh token, `start_login` sends the login that triggers a 2FA prompt, and `check_login` asks whether the prompt was approved. `refresh` returns the new token fields with their expiries, `start_login` the id of the pending login, and `check_login` a `Probe`, which is `Approved` with the token fields once the prompt is approved. The `expiry` module reads an expiry from a JWT's `exp` claim or from an `expires_in` value.

```rust
use std::{sync::atomic::AtomicBool, time::SystemTime};

use polaris_credentials::{
    Attempt, Credential, CredentialConfig, Fields, MemoryOnly, Renew, RenewError, Renewal,
    StaticField, Timing, WaitOutcome, label, refresh_or_login, wait_for_approval,
};

impl Renew for Provider {
    fn renew(&mut self, attempt: &mut Attempt<'_>) -> Result<Fields, RenewError> {
        let provider = &*self;
        refresh_or_login(
            attempt,
            |attempt| {
                let refresh = required(attempt, label::REFRESH)?;
                provider.refresh(&refresh)
            },
            |attempt| {
                let username = required(attempt, label::USERNAME)?;
                let password = required(attempt, label::PASSWORD)?;
                let login = provider.start_login(&username, &password)?;
                wait_for_approval(attempt, || provider.check_login(&login))
            },
        )
    }
}

fn required(attempt: &Attempt<'_>, label: &'static str) -> Result<String, RenewError> {
    let field = attempt.field(label).ok_or(RenewError::MissingField { label })?;
    Ok(field.value.expose().to_owned())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = CredentialConfig {
        name: "broker-data".to_owned(),
        provider: "broker".to_owned(),
        account: "desk-1".to_owned(),
        static_fields: vec![
            StaticField { label: label::USERNAME.to_owned(), lookup: "BROKER_USERNAME".to_owned() },
            StaticField { label: label::PASSWORD.to_owned(), lookup: "BROKER_PASSWORD".to_owned() },
        ],
    };
    let credential = Credential::load(config, MemoryOnly)?;
    let renewal = Renewal::new(credential, Provider, Timing::default())?;
    let handle = renewal.handle();
    let _renewal_thread = renewal.spawn()?;

    let stop = AtomicBool::new(false);
    if handle.wait_ready(&stop) == WaitOutcome::Ready {
        let current = handle.read(SystemTime::now())?;
        let access = current.field(label::ACCESS);
        // connect with the access token
    }
    Ok(())
}
```

1. `Credential::load` looks up each static field by its secret name and reads stored tokens under the credential's name. Load each credential name once per process: two loads of one name renew it twice, and each login ends the other's session.
2. `Renewal::spawn` starts a thread named `renew-broker-data`, and dropping the returned `RenewalThread` stops it. A host with no renewable credential builds no `Renewal`, and no thread starts.
3. The host blocks in `wait_ready` until the first login succeeds or `stop` is set. Readers call `read`, which never waits: it returns the current fields, or an error that says a login is in progress, the tokens expired or the provider refused them.
4. When the provider refuses a reader's request, the reader passes its `Current` to `handle.report_refused`, and the renewal runs at its next poll.
5. The helper `refresh_or_login` refreshes while the refresh token is valid and logs in otherwise. A refused refresh first re-reads the token store, since another process may have renewed. When the last renewal succeeded less than 10 minutes earlier, it returns `SessionReplaced` instead of logging in again, since another session on the same account is likely active.

## Secret names

1. The lookup reads the process environment, then the file of that name in `$CREDENTIALS_DIRECTORY`, then on macOS the Keychain item with service `polaris` and the name as account. The first source that has the name answers.
2. A name has at most 64 bytes of ASCII letters, digits, `_`, `.` and `-`, and doesn't start with `.`.
3. The lookup takes an environment value whole, an empty one included, and drops one trailing `\n` or `\r\n` from a file. Any value that isn't UTF-8 fails the lookup.
4. When no source has the name, the error gives it. A file that exists but can't be read fails the lookup, and so does a Keychain that can't be read, so neither looks like a missing secret.
5. Each lookup logs one `info` event, `secret found`, with the name and the source (`environment`, `credentials_directory` or `keychain`) and never the value. `datafeed` and `broadcast` print these events on stderr by default.

## Configuration

The binaries take secret names in their configs, never values:

| Binary | Key | Secret |
| ------ | --- | ------ |
| `datafeed` | `source.password_env` | the SoupBinTCP password |
| `datafeed` | `header_env`, `metadata_env`, `text_env` and `token_env` in `source` | the broker feed credentials |
| `broadcast` | `upstream.login.password_env` | the exchange password |
| `datafeed`, `broadcast` | `observability.exporter.header_env` | OTLP request header values, one secret per header |

The [`datafeed`](../datafeed/README.md#configuration) and [`broadcast`](../broadcast/README.md#accounts-and-credentials) READMEs describe their keys, and `lat.md/exporter.md` the `observability` block.

A renewal's timing is a `Timing`. A host changes single fields of `Timing::default()`:

| Field | Default | Meaning |
| ----- | ------- | ------- |
| `check_interval` | 1 min | longest time between two polls |
| `margin` | 30 min | renew this long before the earliest token expiry, or at half the token's lifetime when that is later |
| `approval_limit` | 5 min | longest wait for a 2FA answer; `margin` must be longer |
| `probe_interval` | 5 s | time between two approval checks |
| `retry` | 15 s, doubling to 15 min | wait after a failed request, a refused refresh token or a missing field |
| `after_prompt` | 15 min, doubling to 2 h | wait after a refused login, a refused or unanswered 2FA prompt or a replaced session |
| `replaced_window` | 10 min | a refusal this soon after the last renewal means another session is active |

## Local development

On macOS the Keychain holds secrets for local runs. `-w` as the last argument asks for the value, which keeps it out of the shell history and the process list, and the item keeps at most 128 bytes of it:

```sh
security add-generic-password -s polaris -a FEED_PASSWORD -w
security delete-generic-password -s polaris -a FEED_PASSWORD
```

With the `Keychain` store passed to `Credential::load` in place of `MemoryOnly`, the tokens of each credential go to an item with service `polaris.tokens` and the credential's name as account. A restart reuses them, and deleting that item makes the next start log in again:

```sh
security delete-generic-password -s polaris.tokens -a broker-data
```

The lookup reads items through `/usr/bin/security` rather than the Security framework, so a rebuilt binary still reads them.

## Production

1. Static secrets come from systemd credentials or the environment. Tokens stay in memory only (`MemoryOnly`). Each restart logs in again, and a provider that asks for 2FA sends a prompt.
2. With systemd, `LoadCredential=` gives the service a copy of a file in `$CREDENTIALS_DIRECTORY`, under the secret's name. The source file should be owned by root with mode `600`.

   ```ini
   [Service]
   LoadCredential=FEED_PASSWORD:/etc/polaris/credentials/FEED_PASSWORD
   ```

   A one-off run takes the same property: `sudo systemd-run --wait --pipe -p LoadCredential=FEED_PASSWORD:/root/feed-password /usr/local/bin/datafeed config.yaml`.
3. The environment works too (`Environment=`, `EnvironmentFile=` or a container's variables). Its copy of the value stays in the process's memory for the whole run, outside `Secret`, so prefer a credential file for passwords.
4. Outside macOS the lookup has no Keychain step. Windows hosts read their secrets from the environment.
5. Production storage may change in a later release. Until then, whoever hosts a process that reads these secrets keeps the host's SSH and admin access off the public internet, behind a private network such as Tailscale or Cloudflare One.

## Memory

`Secret` overwrites its bytes when it drops, and its `Debug` and `Display` print `[REDACTED]`. It has no serde impls, so a config struct that derives one can't hold it. The overwrite covers only the bytes the `Secret` owns, which leaves these copies in memory:

1. copies made from `expose`, such as a built HTTP header or a client's config;
2. earlier buffers a `String` left behind when it grew;
3. the process environment;
4. what a debugger with the user's rights, or a core dump, reads while the value is in memory. The crate doesn't turn off core dumps.

## Logging

Events give the credential in a `credential` field, or the secret in `name`, never a value.

| Event | Level |
| ----- | ----- |
| `secret found` | `info` |
| `credential loaded`, with `tokens` `stored` or `none` | `info` |
| `renewal started`, with the trigger | `info` |
| `credential renewed`, with the earliest expiry in Unix seconds | `info` |
| `stored tokens adopted` | `info` |
| `renewal failed`, with the error and the retry time | `warn` for a failed request, a refused refresh token or a missing field while readers still get fields, else `error` |
| `token refused` | `warn` |
| `token store re-read failed` | `warn` |
| `stored tokens are malformed; the credential logs in again` | `warn` |
| `tokens too long for the Keychain are kept in memory only` | `warn` |
| `token save failed` | `error` |
| `credential expired` | `error` |

## Testing

```sh
cargo nextest run -p polaris-credentials
```

Four macOS tests use the login Keychain of the user who runs them, adding items under accounts unique to the run and deleting them, and are `#[ignore]`: `cargo nextest run -p polaris-credentials --run-ignored ignored-only`.

## License

Dual-licensed under either [MIT](../../LICENSE-MIT) or
[Apache 2.0](../../LICENSE-APACHE), at your option.
