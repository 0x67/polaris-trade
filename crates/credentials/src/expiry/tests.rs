use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};

use super::*;

/// The `exp` of the test tokens, in Unix seconds.
const EXP_UNIX_SECONDS: u64 = 1_797_379_200;

/// The header `{"alg":"HS256"}`.
const HEADER: &str = "eyJhbGciOiJIUzI1NiJ9";

/// A token with this JSON payload, a header and a signature.
fn jwt(payload: &str) -> Secret {
    Secret::new(format!(
        "{HEADER}.{}.c2lnbmF0dXJl",
        URL_SAFE_NO_PAD.encode(payload)
    ))
}

#[test]
fn from_jwt_reads_the_exp_claim() {
    let expected = Some(UNIX_EPOCH + Duration::from_secs(EXP_UNIX_SECONDS));

    assert_eq!(
        from_jwt(&jwt(r#"{"sub":"user-1","exp":1797379200}"#)),
        expected
    );
    assert_eq!(from_jwt(&jwt(r#"{"exp":1797379200.9}"#)), expected);
}

#[test]
fn malformed_jwt_returns_none() {
    let payload = URL_SAFE_NO_PAD.encode(r#"{"exp":1797379200}"#);
    let tokens = [
        jwt(r#"{"exp":"1797379200"}"#),
        jwt(r#"{"sub":"user-1"}"#),
        Secret::new(format!("{HEADER}.{payload}")),
        Secret::new(format!("{HEADER}.not base64!.c2lnbmF0dXJl")),
        jwt("not json"),
        jwt(r#"{"exp":1e30}"#),
    ];

    for token in tokens {
        assert_eq!(from_jwt(&token), None, "{}", token.expose());
    }
}

#[test]
fn from_expires_in_adds_to_the_request_time() {
    let requested_at = UNIX_EPOCH + Duration::from_secs(EXP_UNIX_SECONDS);

    assert_eq!(
        from_expires_in(requested_at, 900),
        Some(requested_at + Duration::from_mins(15))
    );
    assert_eq!(from_expires_in(requested_at, u64::MAX), None);
}
