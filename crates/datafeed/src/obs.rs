//! Feature-gated observability seam: per-stage pipeline latency timers and a
//! throughput counter. The recorder install and the runtime gate flip live in
//! the binary, so the library only emits through the metrics facade.
//!
//! The names a recorder sees: histograms `pipeline.feed.latency`,
//! `pipeline.book.apply.latency`, `pipeline.book.derive.latency` and
//! `pipeline.egress.latency`, each sample in seconds, and the counter
//! `pipeline.records`, records routed. None of those carries a label. The
//! counter `pipeline.kind.out_of_iteration`, frames whose message type the
//! session's iteration does not have, is labelled `stream` and `kind`. The
//! counter `source.reconnect.failures`, failed reconnect attempts of a broker
//! feed, is labelled `source` with the config's source kind. A host with its own
//! recorder builds with `observability` alone, installs the recorder, then calls
//! `transport_core::telemetry::set_metrics_enabled(true)`; the binary's
//! `exporter` feature is the only path that links the `observability` crate.
//!
//! Every public symbol has a no-op twin under `not(feature = "observability")`
//! so the hot path and wiring compile identically either way. A default build
//! links no observability crate; the timers vanish. With the feature on the
//! runtime gate still defaults off (one atomic load per timer, no clock read)
//! until the host calls `transport_core::telemetry::set_metrics_enabled`.
//!
//! The runtime seam times four stages: `feed` (parse + normalize, fused in the
//! adapter with no decode-only entry), `book.apply` (core `BookEngine` apply),
//! `book.derive` (`DeriveEngine` reading one MBP10 and BBO off the applied
//! book), and `egress` (stamp + publish). Apply and derive are timed apart so
//! each cost shows on its own. The finer parse-vs-normalize split needs a
//! decode-only replay pass, which `benches/nasdaq_pipeline.rs` runs.

/// Feed-stage latency: `adapter.feed`, i.e. wire parse plus normalization.
pub const STAGE_FEED: &str = "pipeline.feed.latency";
/// Book apply-stage latency: core `BookEngine::apply_mbo` over one MBO segment.
pub const STAGE_BOOK_APPLY: &str = "pipeline.book.apply.latency";
/// Book derive-stage latency: `DeriveEngine::apply_mbo_batch` over one MBO
/// segment, one MBP10 and BBO read off the applied book. Timed apart from apply
/// so the read shows as its own cost, not fused into the core apply.
pub const STAGE_BOOK_DERIVE: &str = "pipeline.book.derive.latency";
/// Egress-stage latency: header stamp and `EgressSequencer::publish`.
pub const STAGE_EGRESS: &str = "pipeline.egress.latency";
/// Throughput counter: routed records per frame. Only the feature-on recorder
/// path names it; a default build routes through the no-op `record_records`.
#[cfg(feature = "observability")]
pub const THROUGHPUT: &str = "pipeline.records";
/// Counter of frames whose message type is outside the session's iteration,
/// labelled `stream` (the stream id) and `kind` (the type byte, escaped as
/// ASCII). Nonzero means the session runs under the wrong iteration.
#[cfg(feature = "observability")]
pub const KIND_OUT_OF_ITERATION: &str = "pipeline.kind.out_of_iteration";
/// Counter of failed reconnect attempts of a broker feed, labelled `source`
/// (the config's source kind, such as `grpc`).
#[cfg(feature = "observability")]
pub const RECONNECT_FAILURES: &str = "source.reconnect.failures";

#[cfg(feature = "observability")]
mod imp {
    use std::time::Instant;

    use md_pipeline::StreamId;
    use transport_core::telemetry::metrics_enabled;

    /// RAII stage timer: start time and metric name, `None` while the gate is
    /// off. Records on drop.
    pub struct StageTimer(Option<(Instant, &'static str)>);

    impl Drop for StageTimer {
        fn drop(&mut self) {
            if let Some((start, metric)) = self.0 {
                // read the clock before the histogram lookup, so the sample
                // holds the stage alone
                let elapsed = start.elapsed();
                metrics::histogram!(metric).record(elapsed.as_secs_f64());
            }
        }
    }

    /// RAII latency timer for one pipeline stage. Reads the clock only when the
    /// gate is on; records elapsed seconds into `metric`'s histogram on drop.
    #[inline]
    pub fn stage_timer(metric: &'static str) -> StageTimer {
        StageTimer(metrics_enabled().then(|| (Instant::now(), metric)))
    }

    /// Add `n` to the throughput counter while the gate is on.
    #[inline]
    pub fn record_records(n: u64) {
        if metrics_enabled() {
            metrics::counter!(super::THROUGHPUT).increment(n);
        }
    }

    /// Count one frame of type `kind` on `stream` that the session's iteration
    /// does not have, while the gate is on. Off the per-frame path: a session
    /// under the right iteration never calls it.
    #[cold]
    pub fn record_kind_out_of_iteration(stream: StreamId, kind: u8) {
        if metrics_enabled() {
            metrics::counter!(
                super::KIND_OUT_OF_ITERATION,
                "stream" => stream.0.to_string(),
                "kind" => kind.escape_ascii().to_string(),
            )
            .increment(1);
        }
    }

    /// Add `n` failed reconnect attempts of a `source` feed while the gate is
    /// on. Called once per poll that saw new failures, never per frame.
    #[cold]
    pub fn record_reconnect_failures(source: &'static str, n: u64) {
        if metrics_enabled() {
            metrics::counter!(super::RECONNECT_FAILURES, "source" => source).increment(n);
        }
    }

    /// Give the installed recorder a unit and a description for every metric a
    /// feed session records: the pipeline's, the transport's and the
    /// `SoupBinTCP` client's. A recorder takes them when it first sees the
    /// metric, so call this right after the install, before the session starts.
    pub fn describe_metrics() {
        use metrics::{Unit, describe_counter, describe_histogram};

        use super::{
            KIND_OUT_OF_ITERATION, RECONNECT_FAILURES, STAGE_BOOK_APPLY, STAGE_BOOK_DERIVE,
            STAGE_EGRESS, STAGE_FEED, THROUGHPUT,
        };

        describe_histogram!(
            STAGE_FEED,
            Unit::Seconds,
            "Feed stage time per frame: wire parse and normalization"
        );
        describe_histogram!(
            STAGE_BOOK_APPLY,
            Unit::Seconds,
            "Book apply time per order segment"
        );
        describe_histogram!(
            STAGE_BOOK_DERIVE,
            Unit::Seconds,
            "Book derive time per order segment: one depth and top-of-book read"
        );
        describe_histogram!(
            STAGE_EGRESS,
            Unit::Seconds,
            "Egress stage time: header stamp and publish"
        );
        describe_counter!(THROUGHPUT, Unit::Count, "Records routed");
        describe_counter!(
            KIND_OUT_OF_ITERATION,
            Unit::Count,
            "Frames whose message type the session's document iteration does not have"
        );
        describe_counter!(
            RECONNECT_FAILURES,
            Unit::Count,
            "Failed reconnect attempts of a broker feed"
        );
        transport_core::telemetry::describe_metrics();
        client_soupbintcp::describe_metrics();
    }
}

#[cfg(not(feature = "observability"))]
mod imp {
    /// Zero-sized no-op stage timer; records nothing on drop.
    pub struct StageTimer;

    /// No-op timer: records nothing on drop.
    #[inline]
    pub fn stage_timer(_metric: &'static str) -> StageTimer {
        StageTimer
    }

    /// No-op throughput sink.
    #[inline]
    pub fn record_records(_n: u64) {}

    /// No-op counter of frames outside the session's iteration.
    #[inline]
    pub fn record_kind_out_of_iteration(_stream: md_pipeline::StreamId, _kind: u8) {}

    /// No-op counter of failed reconnect attempts.
    #[inline]
    pub fn record_reconnect_failures(_source: &'static str, _n: u64) {}
}

#[cfg(feature = "observability")]
pub use imp::describe_metrics;
pub use imp::{
    record_kind_out_of_iteration, record_reconnect_failures, record_records, stage_timer,
};

// The gate is process-wide and these tests set it both ways, so they rely on
// nextest running each test in its own process.
#[cfg(all(test, feature = "observability"))]
mod tests {
    use std::{thread, time::Duration};

    use metrics::Unit;
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};
    use transport_core::telemetry::set_metrics_enabled;

    use super::*;

    #[test]
    fn gate_off_records_nothing() {
        set_metrics_enabled(false);
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();

        metrics::with_local_recorder(&recorder, || {
            drop(stage_timer(STAGE_FEED));
            record_records(5);
        });
        let series = snapshotter.snapshot().into_vec();
        assert!(series.is_empty(), "gate off must register no series");
    }

    #[test]
    fn gate_on_stage_timer_records_one_sample_in_seconds() {
        set_metrics_enabled(true);
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();

        metrics::with_local_recorder(&recorder, || {
            let _feed = stage_timer(STAGE_FEED);
            thread::sleep(Duration::from_millis(2));
        });
        let series = snapshotter.snapshot().into_vec();
        let [(key, _, _, DebugValue::Histogram(samples))] = series.as_slice() else {
            panic!("expected one histogram series, got {series:?}");
        };
        assert_eq!(key.key().name(), STAGE_FEED);
        let [sample] = samples.as_slice() else {
            panic!("expected one sample, got {samples:?}");
        };
        let seconds = sample.into_inner();
        assert!(
            (0.002..1.0).contains(&seconds),
            "a 2 ms stage records {seconds} s"
        );
    }

    #[test]
    fn every_pipeline_metric_is_described() {
        set_metrics_enabled(true);
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();

        metrics::with_local_recorder(&recorder, || {
            describe_metrics();
            for stage in [
                STAGE_FEED,
                STAGE_BOOK_APPLY,
                STAGE_BOOK_DERIVE,
                STAGE_EGRESS,
            ] {
                drop(stage_timer(stage));
            }
            record_records(5);
            record_kind_out_of_iteration(md_pipeline::StreamId(0), b'C');
        });
        let mut units: Vec<_> = snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .map(|(key, unit, text, _)| (key.key().name().to_owned(), unit, text.is_some()))
            .collect();
        units.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let seconds = |name: &str| (name.to_owned(), Some(Unit::Seconds), true);
        assert_eq!(
            units,
            [
                seconds(STAGE_BOOK_APPLY),
                seconds(STAGE_BOOK_DERIVE),
                seconds(STAGE_EGRESS),
                seconds(STAGE_FEED),
                (KIND_OUT_OF_ITERATION.to_owned(), Some(Unit::Count), true),
                (THROUGHPUT.to_owned(), Some(Unit::Count), true),
            ]
        );
    }
}
