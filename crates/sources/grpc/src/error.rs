//! Errors of the gRPC link.

use std::{io, net::SocketAddr, time::Duration};

/// Why a [`GrpcLink`](crate::GrpcLink) could not start, or why a subscribe
/// failed. A subscribe failure reaches the source inside
/// `LinkError::Transport`, like the `tonic::Status` of a failed call.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum GrpcError {
    /// The endpoint is not a URL tonic can connect to.
    #[error("invalid gRPC endpoint")]
    Endpoint(#[source] tonic::transport::Error),
    /// A metadata name is not a valid lowercase ASCII key, or its value is
    /// not visible ASCII. The value is left out, since it can hold a
    /// credential.
    #[error("invalid gRPC metadata {name}")]
    Metadata {
        /// Metadata name as configured.
        name: String,
    },
    /// The TLS settings could not be applied to the endpoint.
    #[error("invalid gRPC TLS settings")]
    Tls(#[source] tonic::transport::Error),
    /// A listening link on an address off loopback has no token, so any
    /// host could publish into the feed.
    #[error("listening on {0} off loopback needs a token")]
    OpenBind(SocketAddr),
    /// The listening socket could not be opened.
    #[error("cannot listen for the broker's call")]
    Bind(#[source] io::Error),
    /// The feed thread could not start.
    #[error("cannot start the gRPC feed thread")]
    Spawn(#[source] io::Error),
    /// The broker did not answer the `Subscribe` call within the bound.
    #[error("no answer to the Subscribe call within {0:?}")]
    Timeout(Duration),
    /// The feed thread is gone, so the link cannot subscribe or read.
    #[error("the gRPC feed thread stopped")]
    Stopped,
}
