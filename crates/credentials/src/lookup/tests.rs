use std::{collections::HashMap, ffi::OsString, fs, path::Path};

use tracing::Level;

use super::*;
use crate::test_support::logged;

/// Sources with a fake environment of `env` and `dir` as the credentials
/// directory.
fn sources(
    env: &[(&str, OsString)],
    dir: Option<&Path>,
) -> Sources<impl Fn(&str) -> Option<OsString> + use<>> {
    let env: HashMap<String, OsString> = env
        .iter()
        .map(|(name, value)| ((*name).to_owned(), value.clone()))
        .collect();
    Sources {
        env: move |name: &str| env.get(name).cloned(),
        credentials_dir: dir.map(Path::to_path_buf),
        keychain: |_| Ok(None),
    }
}

fn found(result: Result<(Secret, Source), CredentialError>) -> (String, Source) {
    let (secret, source) = result.expect("found");
    (secret.expose().to_owned(), source)
}

#[test]
fn environment_wins_over_the_credentials_directory() {
    let dir = tempfile::tempdir().expect("temp dir");
    fs::write(dir.path().join("FEED_PW"), "file-1").expect("write");

    let sources = sources(&[("FEED_PW", "env-1".into())], Some(dir.path()));

    assert_eq!(
        found(sources.find("FEED_PW")),
        ("env-1".to_owned(), Source::Environment)
    );
}

#[test]
fn directory_file_is_used_when_the_environment_lacks_the_name() {
    let dir = tempfile::tempdir().expect("temp dir");
    fs::write(dir.path().join("FEED_PW"), "file-1").expect("write");

    let sources = sources(&[("OTHER", "env-1".into())], Some(dir.path()));

    assert_eq!(
        found(sources.find("FEED_PW")),
        ("file-1".to_owned(), Source::CredentialsDirectory)
    );
}

#[test]
fn directory_file_loses_one_trailing_newline() {
    let dir = tempfile::tempdir().expect("temp dir");
    let sources = sources(&[], Some(dir.path()));

    for (content, expected) in [("v\n", "v"), ("v\r\n", "v"), ("v\n\n", "v\n"), ("v", "v")] {
        fs::write(dir.path().join("FEED_PW"), content).expect("write");

        let (value, _) = found(sources.find("FEED_PW"));

        assert_eq!(value, expected, "file content {content:?}");
    }
}

#[test]
fn environment_value_is_taken_whole() {
    for value in ["v\n", ""] {
        let sources = sources(&[("FEED_PW", value.into())], None);

        assert_eq!(
            found(sources.find("FEED_PW")),
            (value.to_owned(), Source::Environment)
        );
    }
}

#[test]
fn missing_everywhere_names_the_secret() {
    let dir = tempfile::tempdir().expect("temp dir");

    for dir in [None, Some(dir.path())] {
        let error = sources(&[], dir).find("FEED_PW").expect_err("missing");

        assert!(
            matches!(&error, CredentialError::NotFound { name } if name == "FEED_PW"),
            "{error:?}"
        );
        assert!(error.to_string().contains("FEED_PW"), "{error}");
    }
}

#[test]
fn unreadable_directory_file_is_an_error() {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("FEED_PW");
    fs::create_dir(&path).expect("subdirectory");

    let error = sources(&[], Some(dir.path()))
        .find("FEED_PW")
        .expect_err("unreadable");

    assert!(
        matches!(&error, CredentialError::CredentialsFile { name, path: failed, .. }
            if name == "FEED_PW" && *failed == path),
        "{error:?}"
    );
}

#[test]
fn names_outside_the_allowed_set_are_refused() {
    let root = tempfile::tempdir().expect("temp dir");
    let dir = root.path().join("credentials");
    fs::create_dir(&dir).expect("credentials dir");
    fs::write(root.path().join("secret"), "outside").expect("write");
    // answers every name, so a refused name proves no source was read
    let sources = Sources {
        env: |_: &str| Some(OsString::from("from-env")),
        credentials_dir: Some(dir),
        keychain: |_| Ok(Some(Secret::new("from-keychain".to_owned()))),
    };
    let too_long = "a".repeat(MAX_NAME_LEN + 1);

    for name in ["../secret", ".hidden", "a b", too_long.as_str(), ""] {
        let error = sources.find(name).expect_err(name);

        assert!(
            matches!(&error, CredentialError::InvalidName { name: refused } if refused == name),
            "{name:?}: {error:?}"
        );
    }
}

#[test]
fn longest_allowed_name_is_found() {
    let name = format!("{}az09_.-", "A".repeat(MAX_NAME_LEN - 7));
    assert_eq!(name.len(), MAX_NAME_LEN);

    let sources = sources(&[(name.as_str(), "env-1".into())], None);

    assert_eq!(
        found(sources.find(&name)),
        ("env-1".to_owned(), Source::Environment)
    );
}

#[test]
fn non_utf8_value_error_has_no_value() {
    let bytes = [0xff, b'p', b'w', b'-', b'1'];
    let dir = tempfile::tempdir().expect("temp dir");
    fs::write(dir.path().join("FEED_PW"), bytes).expect("write");
    let file_case = (sources(&[], Some(dir.path())), Source::CredentialsDirectory);
    #[cfg(unix)]
    let cases = {
        use std::os::unix::ffi::OsStringExt;
        let env_case = (
            sources(&[("FEED_PW", OsString::from_vec(bytes.to_vec()))], None),
            Source::Environment,
        );
        vec![file_case, env_case]
    };
    #[cfg(not(unix))]
    let cases = vec![file_case];

    for (sources, source) in cases {
        let error = sources.find("FEED_PW").expect_err("not UTF-8");

        assert!(
            matches!(&error, CredentialError::NotUnicode { name, found_in }
                if name == "FEED_PW" && *found_in == source),
            "{error:?}"
        );
        for text in [error.to_string(), format!("{error:?}")] {
            assert!(!text.contains("pw-1"), "{text}");
        }
    }
}

#[test]
fn lookup_logs_the_source_without_the_value() {
    let sources = sources(&[("FEED_PW", "pw-1".into())], None);

    let (result, events) = logged(|| sources.find("FEED_PW"));

    result.expect("found");
    assert_eq!(events.len(), 1, "{events:?}");
    let (level, fields) = &events[0];
    assert_eq!(*level, Level::INFO);
    assert!(
        fields.contains("name=\"FEED_PW\"") && fields.contains("source=environment"),
        "{fields}"
    );
    assert!(!fields.contains("pw-1"), "{fields}");
}

#[test]
fn keychain_is_read_after_the_environment_and_the_directory() {
    let dir = tempfile::tempdir().expect("temp dir");
    let mut sources = sources(&[("ENV_PW", "env-1".into())], Some(dir.path()));
    sources.keychain = |name| Ok(Some(Secret::new(format!("keychain-{name}"))));
    fs::write(dir.path().join("FILE_PW"), "file-1").expect("write");

    assert_eq!(
        found(sources.find("ENV_PW")),
        ("env-1".to_owned(), Source::Environment)
    );
    assert_eq!(
        found(sources.find("FILE_PW")),
        ("file-1".to_owned(), Source::CredentialsDirectory)
    );
    assert_eq!(
        found(sources.find("KC_PW")),
        ("keychain-KC_PW".to_owned(), Source::Keychain)
    );
}

#[test]
fn keychain_failure_fails_the_lookup() {
    let mut sources = sources(&[], None);
    sources.keychain = |name| {
        Err(CredentialError::Keychain {
            service: "polaris",
            account: name.to_owned(),
            failure: crate::KeychainFailure::Unreachable { exit: 44 },
        })
    };

    let error = sources.find("KC_PW").expect_err("unreachable");

    assert!(
        matches!(&error, CredentialError::Keychain { account, failure: crate::KeychainFailure::Unreachable { exit: 44 }, .. }
            if account == "KC_PW"),
        "{error:?}"
    );
}
