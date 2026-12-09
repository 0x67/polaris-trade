//! The server's metrics as a recorder sees them, with the gate on and off.

mod support;

use std::{
    sync::{Mutex, PoisonError},
    time::{Duration, Instant},
};

use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use polaris_broadcast::{Capacity, SequenceStore, SoupBinUpstream, UpstreamConfig, UpstreamStep};
use support::{pipe::Pipe, rig::Rig, soup::login_request};
use transport_core::telemetry::set_metrics_enabled;

// the gate is one flag for the process: the tests that set it take turns
static GATE: Mutex<()> = Mutex::new(());

/// Run `script` with the gate at `gate` and a recorder of its own. The
/// script's argument returns every series as `name{labels} value`, sorted.
/// Reading takes the values: a series that is not recorded again reads 0.
fn record<R>(gate: bool, script: impl FnOnce(&dyn Fn() -> Vec<String>) -> R) -> R {
    let _turn = GATE.lock().unwrap_or_else(PoisonError::into_inner);
    set_metrics_enabled(gate);
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();

    let series = || {
        let mut series: Vec<String> = snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .map(|(key, _, _, value)| {
                let labels: Vec<String> = key
                    .key()
                    .labels()
                    .map(|label| format!("{}={}", label.key(), label.value()))
                    .collect();
                let value = match value {
                    DebugValue::Counter(count) => count.to_string(),
                    DebugValue::Gauge(value) => value.into_inner().to_string(),
                    DebugValue::Histogram(values) => format!("{values:?}"),
                };
                format!("{}{{{}}} {value}", key.key().name(), labels.join(","))
            })
            .collect();
        series.sort_unstable();
        series
    };
    metrics::with_local_recorder(&recorder, || script(&series))
}

/// A connection that never logs in, a client left 40 messages behind, an
/// account that logs in twice and then leaves, two rejected logins and an
/// upstream that is dialled twice.
fn busy_server() {
    let mut rig = Rig::new(8, 10);
    rig.connect(0);
    rig.login(0, "DESK02", 1);
    // logged in at the newest message, then its socket fills
    let slow = rig.login(0, "DESK01", 0);
    rig.clients[slow].set_window(0);
    rig.append(11..=50);
    // replaces the first DESK02 connection
    let leaver = rig.login(0, "DESK02", 1);

    // an unknown user, then a known one that asks for another session
    for (username, session) in [("DESK99", ""), ("DESK01", "OTHER")] {
        let (_, client) = rig.connect(0);
        rig.clients[client].send(&login_request(username, "secret", session, 1));
        rig.poll(0);
    }

    // one heartbeat interval after the first poll, so the gauges are set again
    rig.poll(1000);
    rig.clients[leaver].close_peer();
    rig.poll(1000);

    let start = Instant::now();
    let mut store = SequenceStore::with_capacity(Capacity {
        messages: 16,
        bytes: 1024,
    });
    let mut upstream =
        SoupBinUpstream::<Pipe>::new(UpstreamConfig::default(), start).expect("plain upstream");
    assert_eq!(
        upstream.poll(start, &mut store).expect("poll"),
        UpstreamStep::Dial
    );
    upstream.dial_failed(start);
    let retry = start + Duration::from_millis(100);
    assert_eq!(
        upstream.poll(retry, &mut store).expect("poll"),
        UpstreamStep::Dial
    );
}

#[test]
fn gate_off_records_nothing() {
    let series = record(false, |series| {
        busy_server();
        series()
    });

    assert_eq!(series, [""; 0]);
}

#[test]
fn gate_on_records_each_metric() {
    let series = record(true, |series| {
        busy_server();
        series()
    });

    assert_eq!(
        series,
        [
            "broadcast.client.lag{account=DESK01} 40",
            "broadcast.client.lag{account=DESK02} 0",
            // six connections were accepted; the one that never logged in
            // and the slow one are left
            "broadcast.clients{} 2",
            "broadcast.disconnects{cause=not_authorized} 1",
            "broadcast.disconnects{cause=peer_closed} 1",
            "broadcast.disconnects{cause=replaced} 1",
            "broadcast.disconnects{cause=session_not_available} 1",
            "broadcast.logins{outcome=accepted} 3",
            "broadcast.logins{outcome=not_authorized} 1",
            "broadcast.logins{outcome=session_not_available} 1",
            // 50 packets of 11 to 15 bytes
            "broadcast.store.bytes{} 650",
            "broadcast.store.sequence{} 50",
            // the first dial is not a reconnect
            "broadcast.upstream.reconnects{} 1",
        ]
    );
}

#[test]
fn every_metric_is_described() {
    let _turn = GATE.lock().unwrap_or_else(PoisonError::into_inner);
    set_metrics_enabled(true);
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();

    metrics::with_local_recorder(&recorder, || {
        polaris_broadcast::describe_metrics();
        busy_server();
    });
    let mut units: Vec<String> = snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .map(|(key, unit, text, _)| format!("{} {unit:?} {}", key.key().name(), text.is_some()))
        .collect();
    units.sort_unstable();
    units.dedup();

    assert_eq!(
        units,
        [
            "broadcast.client.lag Some(Count) true",
            "broadcast.clients Some(Count) true",
            "broadcast.disconnects Some(Count) true",
            "broadcast.logins Some(Count) true",
            "broadcast.store.bytes Some(Bytes) true",
            "broadcast.store.sequence Some(Count) true",
            "broadcast.upstream.reconnects Some(Count) true",
        ]
    );
}

#[test]
fn every_gauge_is_set_once_per_interval() {
    let series = record(true, |series| {
        let mut rig = Rig::new(8, 10);
        rig.login(0, "DESK01", 0);
        // reading resets every series, which is what a gate that is turned
        // on with a client connected starts from
        series();
        rig.poll(1000);
        series()
    });

    assert_eq!(
        series,
        [
            "broadcast.client.lag{account=DESK01} 0",
            "broadcast.clients{} 1",
            "broadcast.logins{outcome=accepted} 0",
            // 10 packets of 11 to 15 bytes
            "broadcast.store.bytes{} 130",
            "broadcast.store.sequence{} 10",
        ]
    );
}

#[test]
fn lag_is_counted_in_messages() {
    record(true, |series| {
        let lag = || {
            series()
                .into_iter()
                .find(|series| series.starts_with("broadcast.client.lag"))
        };
        let mut rig = Rig::new(8, 10);
        let client = rig.login(0, "DESK01", 0);
        assert_eq!(
            lag().as_deref(),
            Some("broadcast.client.lag{account=DESK01} 0")
        );

        rig.clients[client].set_window(0);
        rig.append(11..=50);
        // set once per heartbeat interval, not by every poll
        rig.poll(999);
        assert_eq!(
            lag().as_deref(),
            Some("broadcast.client.lag{account=DESK01} 0")
        );
        rig.poll(1000);
        assert_eq!(
            lag().as_deref(),
            Some("broadcast.client.lag{account=DESK01} 40")
        );

        // set to 40 again, then the client leaves: it is not shown as behind
        rig.poll(2000);
        rig.clients[client].close_peer();
        rig.poll(2000);
        assert_eq!(
            lag().as_deref(),
            Some("broadcast.client.lag{account=DESK01} 0")
        );
    });
}
