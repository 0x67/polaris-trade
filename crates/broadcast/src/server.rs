//! Many client sessions served from one store.
//!
//! The host owns the listener and the readiness source. It passes each
//! accepted transport to [`Server::accept`], reports readiness per slot with
//! [`Server::mark_ready`] and calls [`Server::poll`], which never blocks.

use std::{collections::HashMap, time::Instant};

use transport_core::{StreamRecv, StreamTrySend};

use crate::{
    AccountId, Accounts, ClientSession, CloseCause, SequenceStore, SessionEvent, SessionLimits, obs,
};

/// Limits of a [`Server`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ServerLimits {
    /// Most open connections, logged in or not. Set it above the number of
    /// accounts: the limit is checked before the login, so at the limit a
    /// client cannot replace its own dead connection until that one times
    /// out.
    pub max_connections: usize,
    /// Timers and limits of every session.
    pub session: SessionLimits,
}

impl Default for ServerLimits {
    /// 256 connections and the session defaults.
    fn default() -> Self {
        Self {
            max_connections: 256,
            session: SessionLimits::default(),
        }
    }
}

/// Place of one connection in a [`Server`]: stable until the connection
/// closes, reused afterwards. A host can use it as its readiness token.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct SlotId(pub usize);

/// What the host's readiness source reported for one connection.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Readiness {
    /// Bytes to read.
    pub readable: bool,
    /// Room to write.
    pub writable: bool,
}

struct Slot<T> {
    session: ClientSession<T>,
    // set at login
    account: Option<AccountId>,
}

/// The downstream side of the server: every client connection, each logged
/// in against one account list and served from one [`SequenceStore`].
pub struct Server<T> {
    accounts: Accounts,
    limits: ServerLimits,
    slots: Vec<Option<Slot<T>>>,
    // empty places in `slots`, filled before the table grows
    free: Vec<usize>,
    // the one connection of each logged-in account
    by_account: HashMap<AccountId, usize>,
    // when the store and lag gauges were last set
    sampled_at: Option<Instant>,
}

impl<T: StreamRecv + StreamTrySend> Server<T> {
    /// Server with no connection yet.
    #[must_use]
    pub fn new(accounts: Accounts, limits: ServerLimits) -> Self {
        Self {
            accounts,
            limits,
            slots: Vec::new(),
            free: Vec::new(),
            by_account: HashMap::new(),
            sampled_at: None,
        }
    }

    /// The slot the next [`accept`](Self::accept) uses, or `None` at the
    /// connection limit. A host registers a connection for readiness under
    /// this slot before it hands the connection over.
    #[must_use]
    pub fn next_slot(&self) -> Option<SlotId> {
        if self.open() >= self.limits.max_connections {
            return None;
        }
        Some(SlotId(
            self.free.last().copied().unwrap_or(self.slots.len()),
        ))
    }

    /// Take a connection accepted at `now`. `None` at the connection limit:
    /// the transport is dropped unread, which closes it.
    pub fn accept(&mut self, transport: T, now: Instant) -> Option<SlotId> {
        let SlotId(index) = self.next_slot()?;
        let slot = Some(Slot {
            session: ClientSession::new(transport, now, &self.limits.session),
            account: None,
        });

        if self.free.pop().is_some() {
            self.slots[index] = slot;
        } else {
            self.slots.push(slot);
        }
        obs::clients(self.open());
        Some(SlotId(index))
    }

    /// Pass on a readiness report. A report for a slot that has closed since
    /// is ignored.
    pub fn mark_ready(&mut self, slot: SlotId, readiness: Readiness) {
        let Some(Some(slot)) = self.slots.get_mut(slot.0) else {
            return;
        };
        if readiness.readable {
            slot.session.mark_readable();
        }
        if readiness.writable {
            slot.session.mark_writable();
        }
    }

    /// Poll every open session once. A session that fails closes alone.
    ///
    /// Returns true while some session stopped at a per-poll limit with its
    /// socket still ready. No readiness report follows in that case, so the
    /// host polls again before it parks.
    pub fn poll(&mut self, now: Instant, store: &SequenceStore) -> bool {
        let mut pending = false;
        for index in 0..self.slots.len() {
            let Some(slot) = &mut self.slots[index] else {
                continue;
            };
            let event = slot.session.poll(now, store, &self.accounts);
            pending |= slot.session.has_work(store);

            match event {
                Some(SessionEvent::LoggedIn { account, sequence }) => {
                    slot.account = Some(account);
                    self.keep_newest(account, index);
                    self.logged_in(index, account, sequence);
                }
                Some(SessionEvent::Closed(cause)) => self.release(index, cause),
                None => {}
            }
        }

        if obs::enabled() {
            self.sample(now, store);
        }
        pending
    }

    /// When [`poll`](Self::poll) must run next if nothing else wakes the
    /// host: the earliest deadline of any session. `None` with no connection.
    #[must_use]
    pub fn next_deadline(&self) -> Option<Instant> {
        self.slots
            .iter()
            .flatten()
            .filter_map(|slot| slot.session.next_deadline())
            .min()
    }

    // one connection per account, and the newer login wins: a client that
    // lost its socket can log in again without waiting for the old
    // connection to time out
    fn keep_newest(&mut self, account: AccountId, index: usize) {
        if let Some(older) = self.by_account.insert(account, index) {
            // dropping the session drops its transport, which closes it
            self.slots[older] = None;
            self.free.push(older);
            self.disconnected(older, Some(account), CloseCause::Replaced);
        }
    }

    fn release(&mut self, index: usize, cause: CloseCause) {
        let Some(slot) = self.slots[index].take() else {
            return;
        };
        self.free.push(index);
        // still this slot's entry: a newer login would have dropped the slot
        if let Some(account) = slot.account {
            self.by_account.remove(&account);
        }
        self.disconnected(index, slot.account, cause);
    }

    fn open(&self) -> usize {
        self.slots.len() - self.free.len()
    }

    fn logged_in(&self, index: usize, account: AccountId, sequence: u64) {
        let account = self.accounts.username(account);
        tracing::info!(slot = index, account, sequence, "client logged in");
        obs::login("accepted");
    }

    // `account` is `None` for a connection that never logged in
    fn disconnected(&self, index: usize, account: Option<AccountId>, cause: CloseCause) {
        let account = account.map(|account| self.accounts.username(account));
        // a consumer that was lost shows at the default `warn` filter; a
        // close the client chose, or one it never logged in for, does not
        if matches!(
            cause,
            CloseCause::Io
                | CloseCause::Protocol
                | CloseCause::ClientTimeout
                | CloseCause::SessionReset
        ) {
            tracing::warn!(
                slot = index,
                account,
                cause = cause.label(),
                "client disconnected"
            );
        } else {
            tracing::info!(
                slot = index,
                account,
                cause = cause.label(),
                "client disconnected"
            );
        }

        obs::disconnect(cause.label());
        obs::clients(self.open());
        // a gauge keeps its last value, which would show a client that left
        // as still behind
        if let Some(account) = account {
            obs::lag(account, 0);
        }
    }

    // set every gauge, once per heartbeat interval: a gauge per message would
    // cost more than sending the message
    fn sample(&mut self, now: Instant, store: &SequenceStore) {
        let interval = self.limits.session.heartbeat_interval;
        if self
            .sampled_at
            .is_some_and(|at| now.saturating_duration_since(at) < interval)
        {
            return;
        }
        self.sampled_at = Some(now);

        // also set on accept and close; here for a gate that was turned on
        // with connections open
        obs::clients(self.open());
        obs::store(store.next_sequence() - 1, store.end_offset());
        for slot in self.slots.iter().flatten() {
            if let (Some(account), Some(offset)) = (slot.account, slot.session.offset()) {
                let lag = store.next_sequence() - store.sequence_at(offset);
                obs::lag(self.accounts.username(account), lag);
            }
        }
    }
}
