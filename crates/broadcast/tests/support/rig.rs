//! A server over in-memory pipes with the clock passed in.

use std::time::{Duration, Instant};

use polaris_broadcast::{
    Account, Accounts, Capacity, Readiness, SequenceStore, Server, ServerLimits, SessionLimits,
    SlotId,
};

use super::{
    pipe::{Pipe, PipeHandle, pipe},
    soup::{data_sequences, login_request, payload},
};

const SESSION: [u8; 10] = *b"SESSION001";
/// Login Accepted: length prefix, type, session (10), sequence (20).
pub const LOGIN_ACCEPTED_LEN: usize = 33;

/// A server, the store it serves and the client end of every connection, on
/// a clock that starts at 0 ms.
pub struct Rig {
    pub server: Server<Pipe>,
    pub store: SequenceStore,
    pub clients: Vec<PipeHandle>,
    pub start: Instant,
}

impl Rig {
    /// Accounts `DESK01` and `DESK02`, and a live upstream session holding
    /// messages `1..=messages`.
    pub fn new(max_connections: usize, messages: u64) -> Self {
        let account = |username: &str| Account {
            username: username.into(),
            password: "secret".into(),
            compression: None,
        };
        let accounts = Accounts::new(&[account("DESK01"), account("DESK02")]).expect("accounts");
        let limits = ServerLimits {
            max_connections,
            session: SessionLimits::default(),
        };

        let mut rig = Self {
            server: Server::new(accounts, limits),
            store: SequenceStore::with_capacity(Capacity {
                messages: 16_384,
                bytes: 16 << 20,
            }),
            clients: Vec::new(),
            start: Instant::now(),
        };
        rig.store.start_session(SESSION);
        rig.append(1..=messages);
        rig
    }

    pub fn at(&self, ms: u64) -> Instant {
        self.start + Duration::from_millis(ms)
    }

    pub fn append(&mut self, sequences: impl IntoIterator<Item = u64>) {
        for sequence in sequences {
            self.store
                .append(sequence, &payload(sequence))
                .expect("append");
        }
    }

    /// Accept a connection at `ms`; returns its slot and its index in
    /// `clients`.
    pub fn connect(&mut self, ms: u64) -> (Option<SlotId>, usize) {
        let (transport, client) = pipe();
        self.clients.push(client);
        let next = self.server.next_slot();
        let slot = self.server.accept(transport, self.at(ms));
        assert_eq!(slot, next, "`next_slot` is the slot `accept` uses");
        (slot, self.clients.len() - 1)
    }

    /// One poll at `ms` on a host that reports every slot ready, as a
    /// busy-poll loop does.
    pub fn poll(&mut self, ms: u64) -> bool {
        for slot in 0..self.clients.len() {
            let ready = Readiness {
                readable: true,
                writable: true,
            };
            self.server.mark_ready(SlotId(slot), ready);
        }
        self.server.poll(self.at(ms), &self.store)
    }

    /// Connect and log in at `ms` asking for `sequence`; returns the client
    /// index after checking that the login was accepted.
    pub fn login(&mut self, ms: u64, username: &str, sequence: u64) -> usize {
        let (slot, client) = self.connect(ms);
        assert!(slot.is_some(), "connection limit");
        self.clients[client].send(&login_request(username, "secret", "", sequence));
        self.poll(ms);

        let written = self.clients[client].take_written();
        assert_eq!(written.get(2), Some(&b'A'), "login accepted");
        // the same poll may have sent data after Login Accepted: put it back
        // for the test to read
        let (_, data) = written.split_at(LOGIN_ACCEPTED_LEN);
        self.clients[client].put_back(data);
        client
    }

    pub fn sequences(&self, client: usize) -> Vec<u64> {
        data_sequences(&self.clients[client].take_written())
    }
}
