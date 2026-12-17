use std::time::{Duration, SystemTime, UNIX_EPOCH};

use super::*;
use crate::{Field, Fields, TokenStore};

#[test]
fn exit_status_and_stderr_are_classified() {
    let sandbox: &[u8] = b"security: SecKeychainSearchCreateFromAttributes: One or more parameters passed to a function were not valid.\nsecurity: SecKeychainSearchCopyNext: The specified item could not be found in the keychain.\n";
    let unprefixed: &[u8] =
        b"SecKeychainSearchCopyNext: The specified item could not be found in the keychain.\n";
    let cases: [(Option<i32>, &[u8], Outcome); 8] = [
        (Some(0), b"", Outcome::Found),
        (Some(44), NOT_FOUND, Outcome::Missing),
        (
            Some(44),
            sandbox,
            Outcome::Failed(KeychainFailure::Unreachable { exit: 44 }),
        ),
        (
            Some(44),
            b"",
            Outcome::Failed(KeychainFailure::Unreachable { exit: 44 }),
        ),
        (
            Some(44),
            unprefixed,
            Outcome::Failed(KeychainFailure::Unreachable { exit: 44 }),
        ),
        (
            Some(161),
            b"",
            Outcome::Failed(KeychainFailure::Unreachable { exit: 161 }),
        ),
        (
            Some(1),
            b"",
            Outcome::Failed(KeychainFailure::Exit { exit: Some(1) }),
        ),
        (
            None,
            b"",
            Outcome::Failed(KeychainFailure::Exit { exit: None }),
        ),
    ];

    for (exit, stderr, expected) in cases {
        assert_eq!(
            classify(exit, stderr),
            expected,
            "exit {exit:?}, stderr {:?}",
            String::from_utf8_lossy(stderr)
        );
    }
}

#[test]
fn password_line_is_decoded() {
    let cases: [(&[u8], Option<&[u8]>); 8] = [
        (b"password: \"deadbeef\"\n", Some(b"deadbeef")),
        (
            b"password: 0x70C3A4737377C3B67264  \"p\\303\\244ssw\\303\\266rd\"\n",
            Some("p\u{e4}ssw\u{f6}rd".as_bytes()),
        ),
        (
            b"password: 0x6122625C63  \"a\"b\\134c\"\n",
            Some(b"a\"b\\c"),
        ),
        (b"password: \n", Some(b"")),
        (
            b"password: \"v\"\nkeychain: \"/Users/x/login.keychain-db\"\n",
            Some(b"v"),
        ),
        (b"password: 0x7G\n", None),
        (b"password: 0x616\n", None),
        (b"keychain: \"/Users/x/login.keychain-db\"\n", None),
    ];

    for (stderr, expected) in cases {
        assert_eq!(
            password_from(stderr).as_deref(),
            expected,
            "{:?}",
            String::from_utf8_lossy(stderr)
        );
    }
}

#[test]
fn value_at_the_limit_builds_one_line() {
    let value = "v".repeat(3_840);

    let line = add_command(TOKEN_SERVICE, "broker-data", &value).expect("at the limit");

    assert_eq!(
        line.as_str(),
        format!("add-generic-password -U -s polaris.tokens -a broker-data -w {value}\n")
    );
}

#[test]
fn value_over_the_limit_is_refused_before_running() {
    let refused = add_command(TOKEN_SERVICE, "broker-data", &"v".repeat(3_841));

    assert_eq!(
        refused.map(|line| line.len()),
        Err(KeychainFailure::TooLong {
            len: 3_841,
            limit: 3_840
        })
    );
}

/// A generic password item under an account no other run uses, deleted when
/// the guard drops, so a failed assertion still leaves the Keychain as it was.
struct TestItem {
    service: &'static str,
    account: String,
}

impl TestItem {
    /// An account under `service` that the test creates itself.
    fn reserve(service: &'static str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock after 1970")
            .as_nanos();
        Self {
            service,
            account: format!("polaris-test-{}-{nanos}", std::process::id()),
        }
    }

    /// An item with service `polaris`, made the way a developer makes one.
    fn add(value: &str) -> Self {
        let item = Self::reserve(STATIC_SERVICE);
        let status = Command::new(SECURITY)
            .args(["add-generic-password", "-s", STATIC_SERVICE, "-a"])
            .args([item.account.as_str(), "-w", value])
            .status()
            .expect("run security");
        assert!(status.success(), "add-generic-password: {status}");
        item
    }
}

impl Drop for TestItem {
    fn drop(&mut self) {
        let _ = Command::new(SECURITY)
            .args(["delete-generic-password", "-s", self.service, "-a"])
            .arg(&self.account)
            .output();
    }
}

const EXPIRES_UNIX_SECONDS: u64 = 1_797_379_200;

#[test]
#[ignore = "reads and writes the login Keychain"]
fn document_round_trips_through_security() {
    let item = TestItem::reserve(TOKEN_SERVICE);
    // Unix seconds, as the document stores them
    let expires = UNIX_EPOCH + Duration::from_secs(EXPIRES_UNIX_SECONDS);
    let mut tokens = Fields::default();
    tokens.insert(
        "access",
        Field {
            value: Secret::new("tok-1".to_owned()),
            expires: Some(expires),
        },
    );
    tokens.insert(
        "refresh",
        Field {
            value: Secret::new("ref-1".to_owned()),
            expires: None,
        },
    );

    crate::Keychain.save(&item.account, &tokens).expect("save");
    let loaded = crate::Keychain
        .load(&item.account)
        .expect("load")
        .expect("stored");

    let read = |label| {
        loaded
            .get(label)
            .map(|field| (field.value.expose().to_owned(), field.expires))
    };
    assert_eq!(read("access"), Some(("tok-1".to_owned(), Some(expires))));
    assert_eq!(read("refresh"), Some(("ref-1".to_owned(), None)));
}

// Reads the login Keychain of the user running the tests; run with
// `cargo nextest run -p polaris-credentials --run-ignored ignored-only`.
#[test]
#[ignore = "reads and writes the login Keychain"]
fn developer_item_is_found_by_lookup() {
    let item = TestItem::add("dev-value-1");

    let secret = crate::lookup(&item.account).expect("lookup");

    assert_eq!(secret.expose(), "dev-value-1");
}

#[test]
#[ignore = "reads the login Keychain"]
fn missing_item_is_none() {
    let account = format!("polaris-test-missing-{}", std::process::id());

    let found = find(STATIC_SERVICE, &account).expect("find");

    assert!(found.is_none(), "{found:?}");
}

// `-w` prints this value as hex; the `-g` line gives it back as text.
#[test]
#[ignore = "reads and writes the login Keychain"]
fn non_ascii_value_read_back() {
    let item = TestItem::add("pässwörd");

    let secret = find(STATIC_SERVICE, &item.account)
        .expect("find")
        .expect("item exists");

    assert_eq!(secret.expose(), "pässwörd");
}
