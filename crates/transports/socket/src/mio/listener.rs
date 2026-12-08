//! TCP listener for [`ReadySet`](super::ReadySet), no runtime.

use std::{io, net::SocketAddr};

use ::mio::Interest;
use transport_core::TransportError;

use super::{ReadySource, sealed::Sealed};
use crate::io_error;

/// Listening TCP socket watched by [`ReadySet`](super::ReadySet): readable
/// when a connection is pending.
///
/// Edge-triggered like every source: after a report, call
/// [`accept`](Self::accept) until it returns `Ok(None)`.
#[derive(Debug)]
pub struct MioTcpListener {
    sock: ::mio::net::TcpListener,
}

impl MioTcpListener {
    /// Listen on `addr`, non-blocking, with `SO_REUSEADDR` on Unix. Port 0
    /// picks an ephemeral port.
    ///
    /// # Errors
    ///
    /// [`TransportError::Bind`] when socket setup, bind or listen fails.
    pub fn bind(addr: SocketAddr) -> Result<Self, TransportError> {
        ::mio::net::TcpListener::bind(addr)
            .map(|sock| Self { sock })
            .map_err(|error| TransportError::Bind { addr, error })
    }

    /// Address this listener is bound to.
    ///
    /// # Errors
    ///
    /// [`TransportError::Io`] when OS refuses.
    pub fn local_addr(&self) -> Result<SocketAddr, TransportError> {
        self.sock.local_addr().map_err(io_error("local_addr"))
    }

    /// Take one pending connection and its peer address; `Ok(None)` when none
    /// is pending. Pass the stream to
    /// [`MioTcp::from_accepted`](super::MioTcp::from_accepted) or
    /// `tokio::TcpStream::from_accepted`.
    ///
    /// # Errors
    ///
    /// [`TransportError::Io`] when accept fails, including a connection the
    /// peer reset while queued; the listener stays usable.
    pub fn accept(&mut self) -> Result<Option<(std::net::TcpStream, SocketAddr)>, TransportError> {
        // mio routes `accept` through `try_io`, so Windows re-arms after drain
        match self.sock.accept() {
            Ok((sock, peer)) => Ok(Some((sock.into(), peer))),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => Ok(None),
            Err(error) => Err(TransportError::Io {
                stage: "accept",
                error,
            }),
        }
    }
}

impl Sealed for MioTcpListener {
    type Source = ::mio::net::TcpListener;
    const INTEREST: Interest = Interest::READABLE;

    fn source(&mut self) -> &mut Self::Source {
        &mut self.sock
    }
}

impl ReadySource for MioTcpListener {}
