use std::time::{SystemTime, UNIX_EPOCH};

use super::*;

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

/// A generic password item under an account no other run uses, deleted when
/// the guard drops, so a failed assertion still leaves the Keychain as it was.
struct TestItem {
    account: String,
}

impl TestItem {
    fn add(value: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock after 1970")
            .as_nanos();
        let item = Self {
            account: format!("polaris-test-{}-{nanos}", std::process::id()),
        };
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
            .args(["delete-generic-password", "-s", STATIC_SERVICE, "-a"])
            .arg(&self.account)
            .output();
    }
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

// Pins the text form: if `-w` printed non-ASCII values as hex, this fails with
// the hex in the message, and the lookup would need `-g` to tell them apart.
#[test]
#[ignore = "reads and writes the login Keychain"]
fn non_ascii_value_read_back() {
    let item = TestItem::add("pässwörd");

    let secret = find(STATIC_SERVICE, &item.account)
        .expect("find")
        .expect("item exists");

    assert_eq!(secret.expose(), "pässwörd");
}
