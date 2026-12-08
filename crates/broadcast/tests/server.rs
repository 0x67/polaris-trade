//! Many sessions behind one server, over in-memory pipes with the clock
//! passed in.

mod support;

use std::time::{Duration, Instant};

use polaris_broadcast::{
    Account, Accounts, Capacity, Readiness, SequenceStore, Server, ServerLimits, SessionLimits,
    SlotId,
};
use support::{
    pipe::{Pipe, PipeHandle, pipe},
    soup::{data_sequences, login_request, payload},
};

const SESSION: [u8; 10] = *b"SESSION001";
// Login Accepted: length prefix, type, session (10), sequence (20)
const LOGIN_ACCEPTED_LEN: usize = 33;
const LOGIN_REJECTED: [u8; 4] = [0, 2, b'J', b'A'];

/// A server, the store it serves and the client end of every connection, on
/// a clock that starts at 0 ms.
struct Rig {
    server: Server<Pipe>,
    store: SequenceStore,
    clients: Vec<PipeHandle>,
    start: Instant,
}

impl Rig {
    /// Accounts `DESK01` and `DESK02`, and a live upstream session holding
    /// messages `1..=messages`.
    fn new(max_connections: usize, messages: u64) -> Self {
        let account = |username: &str| Account {
            username: username.into(),
            password: "secret".into(),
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

    fn at(&self, ms: u64) -> Instant {
        self.start + Duration::from_millis(ms)
    }

    fn append(&mut self, sequences: impl IntoIterator<Item = u64>) {
        for sequence in sequences {
            self.store
                .append(sequence, &payload(sequence))
                .expect("append");
        }
    }

    /// Accept a connection at `ms`; returns its slot and its index in
    /// `clients`.
    fn connect(&mut self, ms: u64) -> (Option<SlotId>, usize) {
        let (transport, client) = pipe();
        self.clients.push(client);
        let slot = self.server.accept(transport, self.at(ms));
        (slot, self.clients.len() - 1)
    }

    /// One poll at `ms` on a host that reports every slot ready, as a
    /// busy-poll loop does.
    fn poll(&mut self, ms: u64) -> bool {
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
    fn login(&mut self, ms: u64, username: &str, sequence: u64) -> usize {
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

    fn sequences(&self, client: usize) -> Vec<u64> {
        data_sequences(&self.clients[client].take_written())
    }
}

#[test]
fn second_login_replaces_first_connection() {
    let mut rig = Rig::new(8, 3);
    let first = rig.login(0, "DESK01", 0);
    let second = rig.login(1, "DESK01", 1);

    assert!(rig.clients[first].is_dropped(), "older connection closed");
    assert!(!rig.clients[second].is_dropped());
    assert_eq!(rig.sequences(second), [1, 2, 3]);

    rig.append(4..=5);
    rig.poll(2);
    assert_eq!(rig.sequences(second), [4, 5]);
    assert_eq!(rig.clients[first].take_written(), b"");
}

#[test]
fn failed_second_login_keeps_first_connection() {
    let mut rig = Rig::new(8, 3);
    let first = rig.login(0, "DESK01", 0);

    let (_, intruder) = rig.connect(1);
    rig.clients[intruder].send(&login_request("DESK01", "wrong", "", 1));
    rig.poll(1);
    rig.poll(1);
    assert_eq!(rig.clients[intruder].take_written(), LOGIN_REJECTED);
    assert!(rig.clients[intruder].is_dropped());

    rig.append(4..=5);
    rig.poll(2);
    assert!(!rig.clients[first].is_dropped());
    assert_eq!(rig.sequences(first), [4, 5]);
}

#[test]
fn accounts_do_not_replace_each_other() {
    let mut rig = Rig::new(8, 3);
    let first = rig.login(0, "DESK01", 0);
    let second = rig.login(1, "DESK02", 0);

    rig.append(4..=5);
    rig.poll(2);
    assert_eq!(rig.sequences(first), [4, 5]);
    assert_eq!(rig.sequences(second), [4, 5]);
}

#[test]
fn closed_connection_does_not_block_its_account() {
    let mut rig = Rig::new(8, 3);
    let first = rig.login(0, "DESK01", 0);
    rig.clients[first].close_peer();
    rig.poll(1);
    assert!(rig.clients[first].is_dropped());

    // the slot of the closed connection is taken by another account; a new
    // login for the first account must not close it
    let other = rig.login(2, "DESK02", 0);
    let again = rig.login(3, "DESK01", 0);
    rig.append(4..=4);
    rig.poll(4);
    assert!(!rig.clients[other].is_dropped());
    assert_eq!(rig.sequences(other), [4]);
    assert_eq!(rig.sequences(again), [4]);
}

#[test]
fn blocked_client_does_not_delay_others() {
    let mut rig = Rig::new(8, 3);
    let blocked = rig.login(0, "DESK01", 0);
    let live = rig.login(0, "DESK02", 0);
    rig.clients[blocked].set_window(0);

    for (ms, batch) in [(1, 4..=10), (2, 11..=11), (3, 12..=500)] {
        rig.append(batch.clone());
        rig.poll(ms);
        assert_eq!(rig.sequences(live), batch.collect::<Vec<_>>());
        assert_eq!(rig.clients[blocked].take_written(), b"");
    }

    rig.clients[blocked].set_window(usize::MAX);
    rig.poll(4);
    assert_eq!(rig.sequences(blocked), (4..=500).collect::<Vec<_>>());
}

#[test]
fn session_fault_does_not_fail_poll() {
    let mut rig = Rig::new(8, 3);
    let broken = rig.login(0, "DESK01", 0);
    let live = rig.login(0, "DESK02", 0);

    rig.clients[broken].break_transport();
    rig.append(4..=5);
    rig.poll(1);
    assert!(rig.clients[broken].is_dropped());
    assert_eq!(rig.sequences(live), [4, 5]);

    rig.append(6..=6);
    rig.poll(2);
    assert_eq!(rig.sequences(live), [6]);
}

#[test]
fn accept_at_the_limit() {
    let mut rig = Rig::new(3, 1);
    // connections that have not logged in count
    let (first, _) = rig.connect(0);
    let (second, closing) = rig.connect(0);
    let (third, _) = rig.connect(0);
    assert_eq!(
        [first, second, third],
        [Some(SlotId(0)), Some(SlotId(1)), Some(SlotId(2))]
    );

    let (refused, extra) = rig.connect(0);
    assert_eq!(refused, None);
    assert!(rig.clients[extra].is_dropped(), "closed unread");

    // a close frees its slot for the next connection
    rig.clients[closing].close_peer();
    rig.poll(1);
    let (freed, _) = rig.connect(2);
    assert_eq!(freed, Some(SlotId(1)));
    let (refused, _) = rig.connect(2);
    assert_eq!(refused, None);
}

#[test]
fn replaced_connection_frees_its_slot() {
    let mut rig = Rig::new(2, 1);
    rig.login(0, "DESK01", 0);
    rig.login(1, "DESK01", 0);

    // two connections were open at the limit of 2; the replaced one is gone
    let (slot, _) = rig.connect(2);
    assert_eq!(slot, Some(SlotId(0)));
}

#[test]
fn close_in_the_login_poll_frees_the_slot() {
    let mut rig = Rig::new(1, 1);
    let (slot, client) = rig.connect(0);
    let mut packets = login_request("DESK01", "secret", "", 1);
    // Logout Request, read together with the login
    packets.extend_from_slice(&[0, 1, b'O']);
    rig.clients[client].send(&packets);

    // the poll reports the login and asks to run again for the close
    assert!(rig.poll(0));
    assert!(rig.clients[client].is_dropped());
    assert!(!rig.poll(0));
    assert_eq!(rig.connect(0).0, slot, "the slot is free again");
}

#[test]
fn poll_reports_pending_work() {
    const CAP: usize = 256 * 1024;
    let mut rig = Rig::new(8, 0);
    // 1027 bytes per packet, about 1 MiB in all
    for sequence in 1..=1000 {
        rig.store.append(sequence, &[0x22; 1024]).expect("append");
    }
    let behind = rig.connect(0).1;
    rig.clients[behind].send(&login_request("DESK01", "secret", "", 1));
    // a later slot with nothing to do must not hide the work of an earlier one
    let idle = rig.connect(0).1;
    rig.clients[idle].send(&login_request("DESK02", "secret", "", 0));

    // behind with an open window: the poll stops at its send cap
    assert!(rig.poll(0));
    assert_eq!(
        rig.clients[behind].take_written().len(),
        LOGIN_ACCEPTED_LEN + CAP
    );

    // blocked: nothing more can be done until the socket reports room
    rig.clients[behind].set_window(0);
    assert!(!rig.poll(1));

    // caught up
    rig.clients[behind].set_window(usize::MAX);
    let mut polls = 0;
    while rig.poll(2) {
        polls += 1;
    }
    // 765 KiB were left: two polls stop at the cap and the third finishes
    assert_eq!(polls, 2);
    assert_eq!(rig.clients[behind].take_written().len(), 1000 * 1027 - CAP);
    assert!(!rig.poll(3));
}

#[test]
fn next_deadline_is_earliest() {
    let mut rig = Rig::new(8, 1);
    assert_eq!(rig.server.next_deadline(), None);

    // login timeouts of two connections accepted 5 s apart
    rig.connect(5000);
    assert_eq!(rig.server.next_deadline(), Some(rig.at(35_000)));
    rig.connect(0);
    assert_eq!(rig.server.next_deadline(), Some(rig.at(30_000)));

    // a logged-in session has a heartbeat due sooner
    rig.login(7000, "DESK01", 0);
    assert_eq!(rig.server.next_deadline(), Some(rig.at(8000)));
}
