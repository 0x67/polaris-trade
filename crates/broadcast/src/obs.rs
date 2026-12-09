//! The server's metrics, listed in the crate documentation.
//!
//! With the `observability` feature each function records through the
//! `metrics` crate while the process-wide gate is on. Without the feature
//! every function is empty, so the callers need no `cfg`.

#[cfg(feature = "observability")]
mod record {
    use transport_core::telemetry::metrics_enabled;

    /// Whether a sample would be recorded now.
    pub(crate) fn enabled() -> bool {
        metrics_enabled()
    }

    /// Open client connections, logged in or not.
    pub(crate) fn clients(open: usize) {
        if metrics_enabled() {
            metrics::gauge!("broadcast.clients").set(gauge_value(open as u64));
        }
    }

    /// One downstream login that was answered.
    pub(crate) fn login(outcome: &'static str) {
        if metrics_enabled() {
            metrics::counter!("broadcast.logins", "outcome" => outcome).increment(1);
        }
    }

    /// One closed client connection.
    pub(crate) fn disconnect(cause: &'static str) {
        if metrics_enabled() {
            metrics::counter!("broadcast.disconnects", "cause" => cause).increment(1);
        }
    }

    /// Newest stored sequence and the bytes stored.
    pub(crate) fn store(sequence: u64, bytes: u64) {
        if metrics_enabled() {
            metrics::gauge!("broadcast.store.sequence").set(gauge_value(sequence));
            metrics::gauge!("broadcast.store.bytes").set(gauge_value(bytes));
        }
    }

    /// Stored messages the account's connection has not been sent.
    pub(crate) fn lag(account: &str, messages: u64) {
        if metrics_enabled() {
            metrics::gauge!("broadcast.client.lag", "account" => account.to_owned())
                .set(gauge_value(messages));
        }
    }

    /// One upstream dial after the first.
    pub(crate) fn upstream_reconnect() {
        if metrics_enabled() {
            metrics::counter!("broadcast.upstream.reconnects").increment(1);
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

pub(crate) use record::*;
