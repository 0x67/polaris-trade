//! Renders the committed NASDAQ pipeline bench baseline as the two SVG charts
//! the READMEs show.
//!
//! Reads `benches/baseline/nasdaq_metrics.json` under this crate, or the report
//! that `BENCH_METRICS` names, and writes `nasdaq_stage_latency.svg` and
//! `nasdaq_percentiles.svg` to `docs/bench/` under this crate, or to the
//! directory that `BENCH_PLOT_DIR` names. SVG is text and one report always
//! renders the same bytes, so the charts are committed beside the baseline.
//!
//! ```bash
//! cargo run -p polaris-datafeed --example plot_nasdaq_pipeline
//! ```

use std::{
    error::Error,
    fs,
    path::{Path, PathBuf},
};

use plotters::{coord::Shift, prelude::*};
use serde::Deserialize;

const WIDTH: u32 = 760;
const HEIGHT: u32 = 440;
const SUBTITLE_GREY: RGBColor = RGBColor(90, 90, 90);
const P50_BLUE: RGBColor = RGBColor(46, 115, 191);
const P99_RED: RGBColor = RGBColor(214, 96, 77);
const STAGE_COLORS: [RGBColor; 4] = [
    P50_BLUE,
    P99_RED,
    RGBColor(90, 160, 90),
    RGBColor(150, 110, 190),
];

type Area<'a> = DrawingArea<SVGBackend<'a>, Shift>;
type Result<T> = std::result::Result<T, Box<dyn Error>>;

/// The fields of `benches/nasdaq_pipeline/report.rs::BenchReport` the charts
/// read.
#[derive(Deserialize)]
struct Report {
    host: Host,
    capture: Capture,
    throughput: Throughput,
    stages: Stages,
}

#[derive(Deserialize)]
struct Host {
    label: String,
}

#[derive(Deserialize)]
struct Capture {
    messages: u64,
}

#[derive(Deserialize)]
struct Throughput {
    msgs_per_sec: f64,
}

#[derive(Deserialize)]
struct Stages {
    parse_mean_ns: f64,
    feed: Stage,
    book_apply: Stage,
    book_derive: Stage,
    egress: Stage,
}

#[derive(Deserialize)]
struct Stage {
    p50_ns: u64,
    p90_ns: u64,
    p99_ns: u64,
    p999_ns: u64,
}

impl Stages {
    /// The four timed stages in pipeline order, with their chart labels.
    fn labelled(&self) -> [(&'static str, &Stage); 4] {
        [
            ("feed", &self.feed),
            ("book apply", &self.book_apply),
            ("book derive", &self.book_derive),
            ("egress", &self.egress),
        ]
    }
}

fn main() -> Result<()> {
    let crate_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let metrics = env_path("BENCH_METRICS")
        .unwrap_or_else(|| crate_dir.join("benches/baseline/nasdaq_metrics.json"));
    let out_dir = env_path("BENCH_PLOT_DIR").unwrap_or_else(|| crate_dir.join("docs/bench"));

    let bytes = fs::read(&metrics).map_err(|err| format!("read {}: {err}", metrics.display()))?;
    let report: Report = serde_json::from_slice(&bytes)
        .map_err(|err| format!("parse {}: {err}", metrics.display()))?;
    let stages = report.stages.labelled();
    let subtitle = format!(
        "{} | {:.2}M msg/s | decode {:.1} ns/msg | first {}M messages",
        report.host.label,
        report.throughput.msgs_per_sec / 1e6,
        report.stages.parse_mean_ns,
        report.capture.messages / 1_000_000,
    );

    fs::create_dir_all(&out_dir)?;
    let latency = out_dir.join("nasdaq_stage_latency.svg");
    draw_p50_p99(&latency, &stages, &subtitle)?;
    let percentiles = out_dir.join("nasdaq_percentiles.svg");
    draw_percentiles(&percentiles, &stages, &subtitle)?;

    for path in [latency, percentiles] {
        eprintln!("wrote {}", path.display());
    }
    Ok(())
}

fn env_path(name: &str) -> Option<PathBuf> {
    std::env::var_os(name).map(PathBuf::from)
}

/// Fills the canvas, writes the title and subtitle rows, and returns the area
/// below them.
fn header<'a>(root: &Area<'a>, title: &str, subtitle: &str) -> Result<Area<'a>> {
    root.fill(&WHITE)?;
    let (header, body) = root.split_vertically(58);
    let (title_row, subtitle_row) = header.split_vertically(34);
    title_row.titled(title, ("sans-serif", 22))?;
    subtitle_row.titled(
        subtitle,
        ("sans-serif", 13).into_font().color(&SUBTITLE_GREY),
    )?;
    Ok(body)
}

/// A p50 bar and a p99 bar per stage.
fn draw_p50_p99(path: &Path, stages: &[(&'static str, &Stage)], subtitle: &str) -> Result<()> {
    let root = SVGBackend::new(path, (WIDTH, HEIGHT)).into_drawing_area();
    let body = header(
        &root,
        "NASDAQ ITCH 5.0 pipeline stage latency (p50 / p99)",
        subtitle,
    )?;

    let y_max = stages.iter().map(|(_, s)| s.p99_ns).max().unwrap_or(1) as f64 * 1.18;
    let n = stages.len();
    let mut chart = ChartBuilder::on(&body)
        .margin(12)
        .x_label_area_size(38)
        .y_label_area_size(62)
        .build_cartesian_2d(-0.5f64..(n as f64 - 0.5), 0f64..y_max)?;

    chart
        .configure_mesh()
        .disable_x_mesh()
        .x_labels(n)
        .x_label_formatter(&|x| {
            stages
                .get(x.round() as usize)
                .map(|(name, _)| name.to_string())
                .unwrap_or_default()
        })
        .y_label_formatter(&|y| format!("{y:.0}"))
        .y_desc("latency (ns)")
        .axis_desc_style(("sans-serif", 14))
        .draw()?;

    let bar_width = 0.30f64;
    chart
        .draw_series(stages.iter().enumerate().map(|(i, (_, s))| {
            let x = i as f64;
            let mut bar = Rectangle::new(
                [(x - bar_width, 0.0), (x, s.p50_ns as f64)],
                P50_BLUE.filled(),
            );
            bar.set_margin(0, 0, 0, 1);
            bar
        }))?
        .label("p50")
        .legend(|(x, y)| Rectangle::new([(x, y - 5), (x + 11, y + 5)], P50_BLUE.filled()));
    chart
        .draw_series(stages.iter().enumerate().map(|(i, (_, s))| {
            let x = i as f64;
            let mut bar = Rectangle::new(
                [(x, 0.0), (x + bar_width, s.p99_ns as f64)],
                P99_RED.filled(),
            );
            bar.set_margin(0, 0, 1, 0);
            bar
        }))?
        .label("p99")
        .legend(|(x, y)| Rectangle::new([(x, y - 5), (x + 11, y + 5)], P99_RED.filled()));

    chart
        .configure_series_labels()
        .position(SeriesLabelPosition::UpperRight)
        .border_style(BLACK.mix(0.4))
        .background_style(WHITE.mix(0.85))
        .draw()?;
    root.present()?;
    Ok(())
}

/// One line per stage from p50 to p999, which shows where each stage's tail
/// leaves its median.
fn draw_percentiles(path: &Path, stages: &[(&'static str, &Stage)], subtitle: &str) -> Result<()> {
    let root = SVGBackend::new(path, (WIDTH, HEIGHT)).into_drawing_area();
    let body = header(
        &root,
        "NASDAQ ITCH 5.0 pipeline latency percentiles",
        subtitle,
    )?;

    let labels = ["p50", "p90", "p99", "p999"];
    let y_max = stages.iter().map(|(_, s)| s.p999_ns).max().unwrap_or(1) as f64 * 1.12;
    let mut chart = ChartBuilder::on(&body)
        .margin(12)
        .x_label_area_size(38)
        .y_label_area_size(70)
        .build_cartesian_2d(-0.2f64..3.2f64, 0f64..y_max)?;

    chart
        .configure_mesh()
        .x_labels(labels.len())
        .x_label_formatter(&|x| {
            labels
                .get(x.round() as usize)
                .map(|label| label.to_string())
                .unwrap_or_default()
        })
        .y_label_formatter(&|y| format!("{y:.0}"))
        .y_desc("latency (ns)")
        .axis_desc_style(("sans-serif", 14))
        .draw()?;

    for ((name, s), color) in stages.iter().zip(STAGE_COLORS) {
        let points = [s.p50_ns, s.p90_ns, s.p99_ns, s.p999_ns]
            .into_iter()
            .enumerate()
            .map(|(i, ns)| (i as f64, ns as f64));
        chart
            .draw_series(LineSeries::new(points.clone(), color.stroke_width(2)))?
            .label(*name)
            .legend(move |(x, y)| PathElement::new([(x, y), (x + 14, y)], color.stroke_width(2)));
        chart.draw_series(points.map(|point| Circle::new(point, 3, color.filled())))?;
    }

    chart
        .configure_series_labels()
        .position(SeriesLabelPosition::UpperLeft)
        .border_style(BLACK.mix(0.4))
        .background_style(WHITE.mix(0.85))
        .draw()?;
    root.present()?;
    Ok(())
}
