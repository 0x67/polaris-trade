use std::{ffi::OsString, time::SystemTime};

use tracing::Level;

use super::*;
use crate::{
    KeychainFailure, MemoryOnly, Renewal, Timing,
    test_support::{TestStore, logged, scripted, sources},
};

const BROKER_ENV: [(&str, &str); 2] = [("BROKER_USER", "user-1"), ("BROKER_PASSWORD", "pass-1")];

fn broker_data(static_fields: &[(&str, &str)]) -> CredentialConfig {
    CredentialConfig {
        name: "broker-data".to_owned(),
        provider: "broker".to_owned(),
        account: "acct-7".to_owned(),
        static_fields: static_fields
            .iter()
            .map(|(label, lookup)| StaticField {
                label: (*label).to_owned(),
                lookup: (*lookup).to_owned(),
            })
            .collect(),
    }
}

fn login_fields() -> CredentialConfig {
    broker_data(&[
        (label::USERNAME, "BROKER_USER"),
        (label::PASSWORD, "BROKER_PASSWORD"),
    ])
}

fn load<S: TokenStore>(
    config: CredentialConfig,
    store: S,
) -> Result<Credential<S>, CredentialError> {
    let env: Vec<(&str, OsString)> = BROKER_ENV
        .iter()
        .map(|(name, value)| (*name, OsString::from(value)))
        .collect();
    Credential::load_from(config, store, &sources(&env, None))
}

fn stored_access(value: &str) -> Fields {
    let mut tokens = Fields::default();
    tokens.insert(
        label::ACCESS,
        Field {
            value: Secret::new(value.to_owned()),
            expires: None,
        },
    );
    tokens
}

fn value(fields: Option<&Fields>, label: &str) -> Option<String> {
    fields?
        .get(label)
        .map(|field| field.value.expose().to_owned())
}

#[test]
fn load_reads_static_fields_by_lookup_name_and_tokens_by_credential_name() {
    let store = TestStore::holding("broker-data", stored_access("tok-1"));

    let credential = load(login_fields(), store).expect("load");

    assert_eq!(
        value(Some(&credential.statics), label::USERNAME).as_deref(),
        Some("user-1")
    );
    assert_eq!(
        value(Some(&credential.statics), label::PASSWORD).as_deref(),
        Some("pass-1")
    );
    assert_eq!(
        value(credential.tokens.as_ref(), label::ACCESS).as_deref(),
        Some("tok-1")
    );
}

#[test]
fn missing_static_field_fails_the_load_with_its_lookup_name() {
    let config = broker_data(&[(label::USERNAME, "BROKER_USER"), (label::PIN, "BROKER_PIN")]);

    let error = load(config, MemoryOnly).err().expect("missing pin");

    assert!(
        matches!(&error, CredentialError::NotFound { name } if name == "BROKER_PIN"),
        "{error:?}"
    );
}

#[test]
fn credential_name_is_checked() {
    let mut config = login_fields();
    config.name = "a/b".to_owned();

    let error = load(config, MemoryOnly).err().expect("bad name");

    assert!(
        matches!(&error, CredentialError::InvalidName { name } if name == "a/b"),
        "{error:?}"
    );
}

#[test]
fn memory_only_starts_without_tokens() {
    let credential = load(login_fields(), MemoryOnly).expect("load");
    assert!(credential.tokens.is_none());

    let renew = scripted(|_| unreachable!("never polled"));
    let renewal = Renewal::new(credential, renew, Timing::default()).expect("default timing");
    let error = renewal
        .handle()
        .read(SystemTime::now())
        .expect_err("no token yet");
    assert!(
        matches!(&error, CredentialError::LoginInProgress { credential } if credential == "broker-data"),
        "{error:?}"
    );
}

#[test]
fn malformed_stored_tokens_load_as_none() {
    let store = TestStore::failing_load(CredentialError::Malformed {
        credential: "broker-data".to_owned(),
    });

    let (credential, events) = logged(|| load(login_fields(), store));

    assert!(credential.expect("load").tokens.is_none());
    let warnings: Vec<_> = events
        .iter()
        .filter(|(level, _)| *level == Level::WARN)
        .collect();
    assert_eq!(warnings.len(), 1, "{events:?}");
    assert!(
        warnings[0].1.contains("credential=broker-data"),
        "{}",
        warnings[0].1
    );
}

#[test]
fn store_failure_fails_the_load() {
    let store = TestStore::failing_load(CredentialError::Keychain {
        service: "polaris.tokens",
        account: "broker-data".to_owned(),
        failure: KeychainFailure::Unreachable { exit: 161 },
    });

    let error = load(login_fields(), store).err().expect("store failure");

    assert!(
        matches!(
            &error,
            CredentialError::Keychain {
                failure: KeychainFailure::Unreachable { exit: 161 },
                ..
            }
        ),
        "{error:?}"
    );
}

#[test]
fn load_logs_once_with_the_token_state() {
    let cases = [
        (
            TestStore::holding("broker-data", stored_access("tok-1")),
            "tokens=\"stored\"",
        ),
        (TestStore::default(), "tokens=\"none\""),
    ];

    for (store, tokens) in cases {
        let (credential, events) = logged(|| load(login_fields(), store));

        credential.expect("load");
        let loaded: Vec<_> = events
            .iter()
            .filter(|(_, fields)| fields.contains("credential loaded"))
            .collect();
        assert_eq!(loaded.len(), 1, "{events:?}");
        let (level, fields) = loaded[0];
        assert_eq!(*level, Level::INFO);
        for expected in [
            "credential=broker-data",
            "provider=broker",
            "account=acct-7",
            tokens,
        ] {
            assert!(fields.contains(expected), "{expected} in {fields}");
        }
        for secret in ["user-1", "pass-1", "tok-1"] {
            assert!(!fields.contains(secret), "{secret} in {fields}");
        }
    }
}
