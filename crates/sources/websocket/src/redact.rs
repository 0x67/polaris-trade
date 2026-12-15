//! URLs as logs, errors and `Debug` show them: without the userinfo, query and
//! fragment, where a feed can carry a password or a token.

use std::fmt;

use tungstenite::http::Uri;

/// Displays a URL as scheme, host, port and path. `<unparsable url>` when
/// `http::Uri` rejects it or finds no scheme or host, since the whole string
/// may then be a secret.
pub(crate) struct RedactedUrl<'a>(pub(crate) &'a str);

impl fmt::Display for RedactedUrl<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Ok(uri) = self.0.parse::<Uri>() else {
            return f.write_str("<unparsable url>");
        };
        let (Some(scheme), Some(host)) = (uri.scheme_str(), uri.host()) else {
            return f.write_str("<unparsable url>");
        };

        write!(f, "{scheme}://{host}")?;
        if let Some(port) = uri.port_u16() {
            write!(f, ":{port}")?;
        }
        f.write_str(uri.path())
    }
}

#[cfg(test)]
mod tests;
