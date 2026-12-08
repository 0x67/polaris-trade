//! In-memory transport in place of a socket: the test feeds the bytes a peer
//! sends, sets how many bytes each write accepts, and reads what was written.

use std::{cell::RefCell, collections::VecDeque, io, mem, mem::MaybeUninit, rc::Rc};

use transport_core::{StreamRecv, StreamTrySend, Transport, TransportError};

#[derive(Default)]
struct Shared {
    inbound: VecDeque<u8>,
    written: Vec<u8>,
    // most bytes one `try_send` accepts; 0 is a full socket
    window: usize,
    peer_closed: bool,
    broken: bool,
    dropped: bool,
}

fn broken(stage: &'static str) -> TransportError {
    TransportError::Io {
        stage,
        error: io::Error::other("broken pipe"),
    }
}

/// The end the code under test owns.
pub struct Pipe(Rc<RefCell<Shared>>);

/// The test's end.
pub struct PipeHandle(Rc<RefCell<Shared>>);

/// A connected pair with an open write window.
pub fn pipe() -> (Pipe, PipeHandle) {
    let shared = Rc::new(RefCell::new(Shared {
        window: usize::MAX,
        ..Shared::default()
    }));
    (Pipe(Rc::clone(&shared)), PipeHandle(shared))
}

impl PipeHandle {
    /// Bytes the peer sends.
    pub fn send(&self, bytes: &[u8]) {
        self.0.borrow_mut().inbound.extend(bytes);
    }

    /// Bytes written since the last call.
    pub fn take_written(&self) -> Vec<u8> {
        mem::take(&mut self.0.borrow_mut().written)
    }

    /// Put bytes back in front of what was written since the last
    /// [`take_written`](Self::take_written).
    pub fn put_back(&self, bytes: &[u8]) {
        self.0
            .borrow_mut()
            .written
            .splice(0..0, bytes.iter().copied());
    }

    /// Accept at most `bytes` per write from now on; 0 blocks every write.
    pub fn set_window(&self, bytes: usize) {
        self.0.borrow_mut().window = bytes;
    }

    /// Sent bytes the code under test has not read yet.
    pub fn unread(&self) -> usize {
        self.0.borrow().inbound.len()
    }

    /// Every read and write fails with an I/O error from now on.
    pub fn break_transport(&self) {
        self.0.borrow_mut().broken = true;
    }

    /// The peer closes: reads fail once the sent bytes are consumed.
    pub fn close_peer(&self) {
        self.0.borrow_mut().peer_closed = true;
    }

    /// Whether the code under test dropped its end, which closes a socket.
    pub fn is_dropped(&self) -> bool {
        self.0.borrow().dropped
    }
}

impl Drop for Pipe {
    fn drop(&mut self) {
        self.0.borrow_mut().dropped = true;
    }
}

impl Transport for Pipe {
    fn name(&self) -> &'static str {
        "pipe"
    }
}

// SAFETY: `recv_into` writes `dst[..n]` before it returns `Ok(n)`.
unsafe impl StreamRecv for Pipe {
    fn recv_into(&mut self, dst: &mut [MaybeUninit<u8>]) -> Result<usize, TransportError> {
        let mut shared = self.0.borrow_mut();
        if shared.broken {
            return Err(broken("recv"));
        }
        if shared.inbound.is_empty() && shared.peer_closed {
            return Err(TransportError::PeerClosed);
        }

        let count = dst.len().min(shared.inbound.len());
        for (slot, byte) in dst.iter_mut().zip(shared.inbound.drain(..count)) {
            slot.write(byte);
        }
        Ok(count)
    }
}

impl StreamTrySend for Pipe {
    fn try_send(&mut self, buf: &[u8]) -> Result<usize, TransportError> {
        let mut shared = self.0.borrow_mut();
        if shared.broken {
            return Err(broken("send"));
        }
        let count = buf.len().min(shared.window);
        shared.written.extend_from_slice(&buf[..count]);
        Ok(count)
    }
}
