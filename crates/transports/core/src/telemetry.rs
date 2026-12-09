//! Receive-side metrics seam shared by every backend, and the metrics gate
//! every polaris crate reads.
//!
//! Metric names and runtime gate live here once, so backends never drift. Each
//! call is no-op while [`metrics_enabled`] is false. The gate starts off: a
//! binary or host that installs a `metrics` recorder calls
//! [`set_metrics_enabled`] with `true` after the install.
//!
//! The receive path emits three counters, all labelled `backend`:
//! [`metric::RECV_PACKETS`], [`metric::RECV_BYTES`], and [`metric::RECV_DROPS`],
//! which also carries `reason` (see [`DropReason::label`]), and
//! [`describe_metrics`] gives a recorder their units. The same gate covers
//! the clients' `client.sessions`, `client.heartbeats` and `client.gaps` and the
//! datafeed pipeline metrics.

use std::sync::atomic::{AtomicBool, Ordering};

// Relaxed: the flag orders no other memory. The `metrics` crate publishes its
// recorder on its own; a thread that sees the flag first only drops a sample.
static METRICS_ON: AtomicBool = AtomicBool::new(false);

/// Turn every polaris metric on or off for the whole process.
pub fn set_metrics_enabled(on: bool) {
    METRICS_ON.store(on, Ordering::Relaxed);
}

/// Whether polaris metrics are on: one relaxed load, read on the receive path.
#[inline]
#[must_use]
pub fn metrics_enabled() -> bool {
    METRICS_ON.load(Ordering::Relaxed)
}

/// Metric names emitted on receive path. Prometheus maps `.` to `_` at scrape.
pub mod metric {
    /// Frames received, label `backend`. Monotonic counter.
    pub const RECV_PACKETS: &str = "transport.recv.packets";
    /// Bytes received, label `backend`. Monotonic counter.
    pub const RECV_BYTES: &str = "transport.recv.bytes";
    /// Frames lost before reaching caller, labels `backend` and `reason`. Monotonic counter.
    pub const RECV_DROPS: &str = "transport.recv.drops";
}

/// Give the installed recorder a unit and a description for each receive
/// metric. A recorder takes them when it first sees the metric, so call this
/// right after the install, before any traffic.
pub fn describe_metrics() {
    use metrics::{Unit, describe_counter};

    describe_counter!(metric::RECV_PACKETS, Unit::Count, "Frames received");
    describe_counter!(metric::RECV_BYTES, Unit::Bytes, "Bytes received");
    describe_counter!(
        metric::RECV_DROPS,
        Unit::Count,
        "Frames lost before they reached the caller"
    );
}

/// Why receive path lost frames: `reason` label of [`metric::RECV_DROPS`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DropReason {
    /// Data arrived while no buffer was free.
    NoBuffer,
    /// NIC dropped frame before it reached receive ring.
    NicMissed,
    /// Frame longer than buffer it landed in.
    Truncated,
    /// L2 frame did not match decap filter.
    DecapFiltered,
}

impl DropReason {
    /// Value of `reason` label.
    pub const fn label(self) -> &'static str {
        match self {
            Self::NoBuffer => "no_buffer",
            Self::NicMissed => "nic_missed",
            Self::Truncated => "truncated",
            Self::DecapFiltered => "decap_filtered",
        }
    }
}

/// Record one receive burst of `packets` frames totalling `bytes`.
///
/// Empty burst returns before gate read, so idle spin pays one compare.
#[inline]
pub fn record_recv_burst(backend: &'static str, packets: u64, bytes: u64) {
    if packets == 0 || !metrics_enabled() {
        return;
    }
    metrics::counter!(metric::RECV_PACKETS, "backend" => backend).increment(packets);
    metrics::counter!(metric::RECV_BYTES, "backend" => backend).increment(bytes);
}

/// Record `delta` new drops of `reason`: increase of backend's monotonic drop
/// counter since its last read. Zero returns before gate read.
#[inline]
pub fn record_drops(backend: &'static str, reason: DropReason, delta: u64) {
    if delta == 0 || !metrics_enabled() {
        return;
    }
    metrics::counter!(metric::RECV_DROPS, "backend" => backend, "reason" => reason.label())
        .increment(delta);
}

// The gate is process-wide and these tests set it both ways, so they rely on
// nextest running each test in its own process.
#[cfg(test)]
mod tests {
    use metrics::Unit;
    use metrics_util::debugging::DebuggingRecorder;

    use super::*;

    #[test]
    fn gate_off_records_nothing() {
        set_metrics_enabled(false);
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();

        metrics::with_local_recorder(&recorder, || {
            record_recv_burst("mock", 3, 192);
            record_drops("mock", DropReason::NoBuffer, 2);
        });
        let series = snapshotter.snapshot().into_vec();
        assert!(series.is_empty(), "gate off must register no series");
    }

    #[test]
    fn zero_counts_record_nothing_nonzero_counts_record() {
        set_metrics_enabled(true);
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();

        metrics::with_local_recorder(&recorder, || {
            record_recv_burst("mock", 0, 0);
            record_drops("mock", DropReason::NoBuffer, 0);
            let empty = snapshotter.snapshot().into_vec();
            assert!(empty.is_empty(), "zero counts must register no series");

            // control: same gate and recorder record non-zero counts
            record_recv_burst("mock", 3, 192);
            record_drops("mock", DropReason::DecapFiltered, 2);
        });
        let mut series = Vec::new();
        for (key, _, _, value) in snapshotter.snapshot().into_vec() {
            let labels: Vec<_> = key.key().labels().map(|l| (l.key(), l.value())).collect();
            series.push(format!("{} {labels:?} {value:?}", key.key().name()));
        }
        series.sort_unstable();
        assert_eq!(
            series,
            [
                r#"transport.recv.bytes [("backend", "mock")] Counter(192)"#,
                r#"transport.recv.drops [("backend", "mock"), ("reason", "decap_filtered")] Counter(2)"#,
                r#"transport.recv.packets [("backend", "mock")] Counter(3)"#,
            ]
        );
    }

    #[test]
    fn every_receive_metric_is_described() {
        set_metrics_enabled(true);
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();

        metrics::with_local_recorder(&recorder, || {
            describe_metrics();
            record_recv_burst("mock", 3, 192);
            record_drops("mock", DropReason::NoBuffer, 2);
        });
        let mut units: Vec<_> = snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .map(|(key, unit, text, _)| (key.key().name().to_owned(), unit, text.is_some()))
            .collect();
        units.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(
            units,
            [
                ("transport.recv.bytes".to_owned(), Some(Unit::Bytes), true),
                ("transport.recv.drops".to_owned(), Some(Unit::Count), true),
                ("transport.recv.packets".to_owned(), Some(Unit::Count), true),
            ]
        );
    }
}
