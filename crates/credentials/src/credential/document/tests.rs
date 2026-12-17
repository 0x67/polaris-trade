use super::*;

/// The document of [`two_fields`], computed once outside this crate. A change
/// here makes every stored document unreadable.
const PINNED: &str = "eyJhY2Nlc3MiOnsidmFsdWUiOiJhLmIuYyIsImV4cGlyZXMiOjE3OTczNzkyMDB9LCJyZWZyZXNoIjp7InZhbHVlIjoicjEiLCJleHBpcmVzIjpudWxsfX0";

const ACCESS_EXPIRES: u64 = 1_797_379_200;

fn two_fields() -> Fields {
    let mut tokens = Fields::default();
    tokens.insert(
        "access",
        Field {
            value: Secret::new("a.b.c".to_owned()),
            expires: Some(UNIX_EPOCH + Duration::from_secs(ACCESS_EXPIRES)),
        },
    );
    tokens.insert(
        "refresh",
        Field {
            value: Secret::new("r1".to_owned()),
            expires: None,
        },
    );
    tokens
}

fn document(json: &str) -> String {
    URL_SAFE_NO_PAD.encode(json)
}

#[test]
fn encoding_is_pinned() {
    let text = encode(&two_fields());

    assert_eq!(text.as_str(), PINNED);
    // a `security -i` line splits on spaces and quotes
    assert!(
        text.bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_'),
        "{}",
        text.as_str()
    );
}

#[test]
fn pinned_document_decodes() {
    let tokens = decode("broker-data", PINNED).expect("pinned document");

    let access = tokens.get("access").expect("access");
    assert_eq!(access.value.expose(), "a.b.c");
    assert_eq!(
        access.expires,
        Some(UNIX_EPOCH + Duration::from_secs(ACCESS_EXPIRES))
    );
    let refresh = tokens.get("refresh").expect("refresh");
    assert_eq!(refresh.value.expose(), "r1");
    assert_eq!(refresh.expires, None);
}

#[test]
fn expiry_rounds_down_to_whole_seconds() {
    let text = document(r#"{"access":{"value":"a.b.c","expires":1797379200.9}}"#);

    let tokens = decode("broker-data", &text).expect("document");

    assert_eq!(
        tokens.get("access").expect("access").expires,
        Some(UNIX_EPOCH + Duration::from_secs(ACCESS_EXPIRES))
    );
}

#[test]
fn malformed_document_error_has_no_parser_text() {
    let cases = [
        "!!".to_owned(),
        document(r#"{"access":{"value":"tok-SECRET-9","expires":"x"}}"#),
        document(r#"{"access":{"value":"tok-SECRET-9""#),
        document(r#"{"access":{"value":"tok-SECRET-9","expires":-1}}"#),
    ];

    for text in cases {
        let error = decode("broker-data", &text).expect_err(&text);

        assert!(
            matches!(&error, CredentialError::Malformed { credential } if credential == "broker-data"),
            "{error:?}"
        );
        for shown in [error.to_string(), format!("{error:?}")] {
            assert!(!shown.contains("tok-SECRET-9"), "{shown}");
        }
    }
}
