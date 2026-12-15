//! Errors a link reports to its source.

use thiserror::Error;

/// Why a link lost its subscription or could not open one. The source answers
/// every kind the same way: back off, then subscribe again at its cursors.
#[derive(Debug, Error)]
pub enum LinkError {
    /// The server ended the subscription.
    #[error("the server ended the feed subscription")]
    Ended,
    /// The transport failed.
    #[error(transparent)]
    Transport(Box<dyn std::error::Error + Send + Sync>),
}
