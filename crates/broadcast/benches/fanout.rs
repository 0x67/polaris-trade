//! Throughput of the three per-message paths: store append, live delivery to
//! several clients, and the replay of a stored session to one late client.
//!
//! Custom harness, no criterion, so the crate gains no dependency. Full run:
//! `cargo bench -p polaris-broadcast --bench fanout`. Smoke run with small
//! counts: `cargo bench -p polaris-broadcast --bench fanout -- --test`.

use std::{
    cell::Cell,
    hint::black_box,
    mem::MaybeUninit,
    rc::Rc,
    time::{Duration, Instant},
};

use client_soupbintcp::codec::{self, LoginRequest};
use polaris_broadcast::{
    Account, Accounts, Capacity, Readiness, SequenceStore, Server, ServerLimits, SessionLimits,
};
use transport_core::{StreamRecv, StreamTrySend, Transport, TransportError};

const SESSION: [u8; 10] = *b"BENCH00001";
// a short equity message: 30 bytes of payload, 33 on the wire
const MESSAGE: [u8; 30] = [0x5a; 30];
const PACKET_LEN: u64 = 33;
// Login Accepted has the same length as one data packet here
const LOGIN_ACCEPTED_LEN: u64 = 33;
// what one upstream poll appends before the server delivers
const BATCH: u64 = 256;
const ROUNDS: usize = 5;

/// A client socket that is never full: it hands over one Login Request, then
/// takes every write, copies it once as a socket buffer would, and counts it.
struct Sink {
    login: Vec<u8>,
    buffer: Vec<u8>,
    taken: Rc<Cell<u64>>,
}

impl Transport for Sink {
    fn name(&self) -> &'static str {
        "sink"
    }
}

// SAFETY: `recv_into` writes `dst[..n]` before it returns `Ok(n)`.
unsafe impl StreamRecv for Sink {
    fn recv_into(&mut self, dst: &mut [MaybeUninit<u8>]) -> Result<usize, TransportError> {
        let count = dst.len().min(self.login.len());
        for (slot, byte) in dst.iter_mut().zip(self.login.drain(..count)) {
            slot.write(byte);
        }
        Ok(count)
    }
}

impl StreamTrySend for Sink {
    fn try_send(&mut self, buf: &[u8]) -> Result<usize, TransportError> {
        self.buffer.clear();
        self.buffer.extend_from_slice(buf);
        black_box(&self.buffer);
        self.taken.set(self.taken.get() + buf.len() as u64);
        Ok(buf.len())
    }
}

fn store(messages: u64) -> SequenceStore {
    let mut store = SequenceStore::with_capacity(Capacity {
        messages,
        bytes: messages * PACKET_LEN,
    });
    store.start_session(SESSION);

    // write every page of the arena once and start again: a fresh arena would
    // add its page faults to the appends that are timed
    append(&mut store, 1..=messages);
    store.start_session(SESSION);
    store
}

fn append(store: &mut SequenceStore, sequences: impl IntoIterator<Item = u64>) {
    for sequence in sequences {
        store.append(sequence, &MESSAGE).expect("append");
    }
}

/// A server with `clients` logged-in sessions that asked for `sequence`, and
/// for each client the count of the bytes its socket took.
fn server(clients: usize, sequence: u64) -> (Server<Sink>, Vec<Rc<Cell<u64>>>) {
    let accounts: Vec<Account> = (0..clients)
        .map(|client| Account {
            username: format!("C{client:05}"),
            password: "secret".into(),
            compression: None,
        })
        .collect();
    let limits = ServerLimits {
        max_connections: clients,
        session: SessionLimits::default(),
    };
    let mut server = Server::new(Accounts::new(&accounts).expect("accounts"), limits);

    let mut taken = Vec::new();
    let now = Instant::now();
    for account in &accounts {
        let mut login = Vec::new();
        codec::encode_login_request(
            &mut login,
            &LoginRequest {
                username: &account.username,
                password: &account.password,
                requested_session: "",
                requested_sequence: sequence,
            },
        );
        let counter = Rc::new(Cell::new(0));
        taken.push(Rc::clone(&counter));
        let sink = Sink {
            login,
            buffer: Vec::new(),
            taken: counter,
        };
        let slot = server.accept(sink, now).expect("below the limit");
        let ready = Readiness {
            readable: true,
            writable: true,
        };
        server.mark_ready(slot, ready);
    }
    (server, taken)
}

/// Median and best rate of `ROUNDS` runs, in messages per second.
fn report(name: &str, messages: u64, mut run: impl FnMut() -> Duration) {
    let count = f64::from(u32::try_from(messages).expect("message count"));
    let mut rates: Vec<f64> = (0..ROUNDS).map(|_| count / run().as_secs_f64()).collect();
    rates.sort_by(f64::total_cmp);
    let (median, best) = (rates[ROUNDS / 2], rates[ROUNDS - 1]);
    println!(
        "{name:<24} {:>8.2} M msg/s median, {:>8.2} M best",
        median / 1e6,
        best / 1e6
    );
}

// each client took Login Accepted and every message
fn assert_complete(taken: &[Rc<Cell<u64>>], messages: u64) {
    for (client, taken) in taken.iter().enumerate() {
        assert_eq!(
            taken.get(),
            LOGIN_ACCEPTED_LEN + messages * PACKET_LEN,
            "client {client}"
        );
    }
}

fn bench_append(messages: u64) {
    report("append", messages, || {
        let mut store = store(messages);
        let start = Instant::now();
        append(&mut store, 1..=messages);
        let elapsed = start.elapsed();

        assert_eq!(store.end_offset(), messages * PACKET_LEN);
        black_box(&store);
        elapsed
    });
}

// the server's share of the live loop: a batch is appended, then one poll
// hands it to every client
fn bench_live(messages: u64, clients: usize) {
    report(&format!("live, clients: {clients}"), messages, || {
        let mut store = store(messages);
        let (mut server, taken) = server(clients, 0);
        server.poll(Instant::now(), &store);

        let start = Instant::now();
        let mut next = 1;
        while next <= messages {
            let end = (next + BATCH - 1).min(messages);
            append(&mut store, next..=end);
            next = end + 1;
            server.poll(Instant::now(), &store);
        }
        let elapsed = start.elapsed();

        assert_complete(&taken, messages);
        elapsed
    });
}

fn bench_replay(messages: u64) {
    report("replay to 1 late client", messages, || {
        let mut store = store(messages);
        append(&mut store, 1..=messages);
        let (mut server, taken) = server(1, 1);

        let start = Instant::now();
        while server.poll(Instant::now(), &store) {}
        let elapsed = start.elapsed();

        assert_complete(&taken, messages);
        elapsed
    });
}

fn main() {
    let smoke = std::env::args().any(|arg| arg == "--test");
    let messages = if smoke { 2_000 } else { 1_000_000 };

    println!(
        "{messages} messages of {} bytes, batches of {BATCH}",
        MESSAGE.len()
    );
    bench_append(messages);
    for clients in [1, 8, 64] {
        bench_live(messages, clients);
    }
    bench_replay(messages);
    if smoke {
        println!("fanout smoke ok");
    }
}
