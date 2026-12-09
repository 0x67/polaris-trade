//! The server's metrics, listed in the crate documentation.
//!
//! With the `observability` feature each function records through the
//! `metrics` crate while the process-wide gate is on. Without the feature
//! every function is empty, so the callers need no `cfg`. `describe_metrics`
//! exists only with the feature, since only a host with a recorder calls it.

#[cfg(feature = "observability")]
mod record {
    use metrics::{Unit, describe_counter, describe_gauge};
    use transport_core::telemetry::metrics_enabled;

    const CLIENTS: &str = "broadcast.clients";
    const LOGINS: &str = "broadcast.logins";
    const DISCONNECTS: &str = "broadcast.disconnects";
    const STORE_SEQUENCE: &str = "broadcast.store.sequence";
    const STORE_BYTES: &str = "broadcast.store.bytes";
    const CLIENT_LAG: &str = "broadcast.client.lag";
    const UPSTREAM_RECONNECTS: &str = "broadcast.upstream.reconnects";

    /// Give the installed recorder a unit and a description for every metric
    /// the server records: its own, the transport's and the upstream
    /// `SoupBinTCP` client's. A recorder takes them when it first sees the
    /// metric, so call this right after the install, before the server starts.
    pub fn describe_metrics() {
        describe_gauge!(
            CLIENTS,
            Unit::Count,
            "Open client connections, logged in or not"
        );
        describe_counter!(LOGINS, Unit::Count, "Client logins answered");
        describe_counter!(DISCONNECTS, Unit::Count, "Client connections closed");
        describe_gauge!(STORE_SEQUENCE, Unit::Count, "Newest stored sequence number");
        describe_gauge!(STORE_BYTES, Unit::Bytes, "Bytes stored");
        describe_gauge!(
            CLIENT_LAG,
            Unit::Count,
            "Stored messages not yet sent to the account"
        );
        describe_counter!(
            UPSTREAM_RECONNECTS,
            Unit::Count,
            "Upstream dials after the first"
        );
        transport_core::telemetry::describe_metrics();
        client_soupbintcp::describe_metrics();
    }

    /// Whether a sample would be recorded now.
    pub(crate) fn enabled() -> bool {
        metrics_enabled()
    }

    /// Open client connections, logged in or not.
    pub(crate) fn clients(open: usize) {
        if metrics_enabled() {
            metrics::gauge!(CLIENTS).set(gauge_value(open as u64));
        }
    }

    /// One downstream login that was answered.
    pub(crate) fn login(outcome: &'static str) {
        if metrics_enabled() {
            metrics::counter!(LOGINS, "outcome" => outcome).increment(1);
        }
    }

    /// One closed client connection.
    pub(crate) fn disconnect(cause: &'static str) {
        if metrics_enabled() {
            metrics::counter!(DISCONNECTS, "cause" => cause).increment(1);
        }
    }

    /// Newest stored sequence and the bytes stored.
    pub(crate) fn store(sequence: u64, bytes: u64) {
        if metrics_enabled() {
            metrics::gauge!(STORE_SEQUENCE).set(gauge_value(sequence));
            metrics::gauge!(STORE_BYTES).set(gauge_value(bytes));
        }
    }

    /// Stored messages the account's connection has not been sent.
    pub(crate) fn lag(account: &str, messages: u64) {
        if metrics_enabled() {
            metrics::gauge!(CLIENT_LAG, "account" => account.to_owned()).set(gauge_value(messages));
        }
    }

    /// One upstream dial after the first.
    pub(crate) fn upstream_reconnect() {
        if metrics_enabled() {
            metrics::counter!(UPSTREAM_RECONNECTS).increment(1);
        }
    }

    #[expect(
        clippy::cast_precision_loss,
        reason = "exact up to 2^53, far above a day of messages or of arena bytes"
    )]
    fn gauge_value(value: u64) -> f64 {
        value as f64
    }
}

#[cfg(not(feature = "observability"))]
mod record {
    pub(crate) fn enabled() -> bool {
        false
    }

    pub(crate) fn clients(_open: usize) {}

    pub(crate) fn login(_outcome: &'static str) {}

    pub(crate) fn disconnect(_cause: &'static str) {}

    pub(crate) fn store(_sequence: u64, _bytes: u64) {}

    pub(crate) fn lag(_account: &str, _messages: u64) {}

    pub(crate) fn upstream_reconnect() {}
}

#[cfg(feature = "observability")]
pub use record::describe_metrics;
pub(crate) use record::*;
