//! Cost of the plugin path against the native erased adapter, in ns per
//! record.
//!
//! The native pass boxes `NasdaqAdapter` as a `dyn DynAdapter`, the shape the
//! datafeed's venue descriptors build. The plugin passes run the same adapter
//! through `export_adapter!` and the host's `PluginAdapter`: an indirect call
//! into the vtable per feed and per drain, the plugin's copy of each event
//! into its handle, and the host's checks and rebuild of each record. One
//! takes the vtable of this binary's own export, and the other that of the
//! `plugin_bench_nasdaq` example, a shared library it loads as a host does.
//!
//! Every pass feeds one frame then drains it into a reused `Vec`, as the
//! session runner does, with a fresh adapter per round, and the rounds
//! alternate which pass goes first. Two inputs run apart: the order-book
//! reference fixture repeated [`REPEATS`] times (order events) and the ITCH
//! prefix fixture (definitions and trading states).
//!
//! `BENCH_ROUNDS` sets the rounds per pass, [`DEFAULT_ROUNDS`] when unset.

#[path = "../../datafeed/tests/support/plugins.rs"]
mod plugins;
#[path = "../tests/support/mod.rs"]
mod support;

use std::time::{Duration, Instant};

use libloading::Library;
use md_pipeline::{DynAdapter, MarketEvent, StreamId};
use polaris_plugin::{Plugin, PolarisAdapterEntry};

const REPEATS: usize = 1_000;
// the round count of the datafeed `feed_session` bench
const DEFAULT_ROUNDS: usize = 33;

fn rounds() -> usize {
    match std::env::var("BENCH_ROUNDS") {
        Ok(value) => value.parse().expect("BENCH_ROUNDS must be a usize"),
        Err(_) => DEFAULT_ROUNDS,
    }
}

/// The `plugin_bench_nasdaq` example as a loaded plugin. Nothing unloads it.
fn loaded_plugin() -> Plugin {
    let path = plugins::plugin("plugin_bench_nasdaq");
    // SAFETY: the library is this package's own example.
    let library = unsafe { Library::new(path) }.expect("the example loads");
    let library: &'static Library = Box::leak(Box::new(library));
    // SAFETY: `export_adapter!` gives the symbol this type.
    let entry = unsafe { library.get::<PolarisAdapterEntry>("polaris_adapter_entry") }
        .expect("the example exports its entry");
    // SAFETY: the entry returns the static vtable of a library that stays loaded.
    unsafe { Plugin::new(entry()) }.expect("the NASDAQ plugin loads")
}

/// Feeds and drains every frame through `adapter`. Returns the events and the
/// time they took. Never inlined, so no pass resolves its calls to `adapter`
/// at compile time.
#[inline(never)]
fn pass(adapter: &mut dyn DynAdapter, frames: &[Vec<u8>]) -> (usize, Duration) {
    let mut events: Vec<MarketEvent> = Vec::new();
    let mut count = 0;
    let started = Instant::now();
    for (seq, payload) in (1..).zip(frames) {
        adapter.feed(StreamId(0), payload, seq, seq);
        adapter.drain_into(&mut events);
        count += events.len();
        events.clear();
    }
    (count, started.elapsed())
}

fn native_pass(frames: &[Vec<u8>]) -> (usize, Duration) {
    let (_, native) = support::configs();
    let mut adapter: Box<dyn DynAdapter> = Box::new(native);
    pass(&mut *adapter, frames)
}

fn plugin_pass(plugin: &Plugin, frames: &[Vec<u8>]) -> (usize, Duration) {
    let (json, _) = support::configs();
    let mut adapter = plugin.create(&json).expect("the adapter builds");
    let timed = pass(&mut adapter, frames);
    assert_eq!(adapter.fault(), None, "the plugin path faulted");
    timed
}

fn median(mut values: Vec<f64>) -> f64 {
    values.sort_by(f64::total_cmp);
    values[values.len() / 2]
}

#[expect(
    clippy::cast_precision_loss,
    reason = "a pass takes far less than 2^52 ns and emits far fewer than 2^52 records"
)]
fn run(name: &str, frames: &[Vec<u8>], linked: &Plugin, loaded: &Plugin, rounds: usize) {
    let passes: [&dyn Fn() -> (usize, Duration); 3] = [
        &|| native_pass(frames),
        &|| plugin_pass(linked, frames),
        &|| plugin_pass(loaded, frames),
    ];
    let mut ns_per_record = [Vec::new(), Vec::new(), Vec::new()];
    let mut records = 0;
    for round in 0..rounds {
        let mut timed = [(0, Duration::ZERO); 3];
        for offset in 0..passes.len() {
            let at = (round + offset) % passes.len();
            timed[at] = passes[at]();
        }
        records = timed[0].0;
        for (samples, (emitted, elapsed)) in ns_per_record.iter_mut().zip(timed) {
            assert_eq!(emitted, records, "the passes emitted different records");
            samples.push(elapsed.as_nanos() as f64 / records as f64);
        }
    }

    let [native, linked, loaded] = ns_per_record;
    println!("{name}: {records} records per pass, {rounds} rounds, medians in ns per record");
    println!("  native dyn adapter: {:.2}", median(native.clone()));
    for (label, plugin) in [("plugin, in process:", linked), ("plugin, loaded:", loaded)] {
        let delta = plugin.iter().zip(&native).map(|(p, n)| p - n).collect();
        println!(
            "  {label:<19} {:.2}  paired delta {:+.2}",
            median(plugin),
            median(delta)
        );
    }
}

fn main() {
    let rounds = rounds();
    let (linked, loaded) = (support::plugin(), loaded_plugin());
    let book = support::book_frames();
    let repeated: Vec<Vec<u8>> = (0..REPEATS).flat_map(|_| book.iter().cloned()).collect();
    run("order book reference", &repeated, &linked, &loaded, rounds);
    run(
        "ITCH prefix",
        &support::prefix_frames(),
        &linked,
        &loaded,
        rounds,
    );
}
