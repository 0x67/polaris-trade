#![cfg_attr(not(test), deny(clippy::print_stdout, clippy::print_stderr))]
//! Metrics exporter config and install, shared by the polaris binaries.
//!
//! The config types build in every configuration, so a binary parses an
//! `observability` block whether or not it can honor it. Feature `install`
//! adds [`install`], which brings up the recorder and exporter of the
//! `observability` crate and turns on the metrics gate in
//! `transport_core::telemetry`.

use std::{collections::BTreeMap, net::SocketAddr, time::Duration};

use serde::{Deserialize, Serialize};

#[cfg(feature = "install")]
mod install;

#[cfg(feature = "install")]
pub use install::{ExporterGuard, InstallError, install};

/// Runtime observability wiring of one binary. Present turns the metrics gate
/// on and picks a metrics exporter; absent runs blind, so a normal deployment
/// pays nothing. A binary built without its exporter refuses the block at
/// start, and so does a recorder that fails to install.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObservabilityConfig {
    /// `service.name` stamped on exported metrics. `None` (default) takes the
    /// name the binary passes to `install`.
    #[serde(default)]
    pub service_name: Option<String>,
    /// Where the metrics go.
    pub exporter: MetricsExporterConfig,
}

/// Which metrics recorder backs the `metrics` facade the polaris crates record
/// into: a Prometheus pull endpoint or an OTLP push bridge to a collector.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", tag = "kind")]
pub enum MetricsExporterConfig {
    /// Prometheus pull endpoint; scrape `http://<bind>/metrics`.
    Prometheus {
        /// Address the scrape endpoint listens on.
        bind: SocketAddr,
    },
    /// OTLP push to a collector `endpoint`. `grpc` picks gRPC transport over
    /// the default HTTP/protobuf. Over HTTP the endpoint is the collector's
    /// base URL (`http://127.0.0.1:4318`) and `/v1/metrics` is appended to it;
    /// over gRPC it is the collector address (`http://127.0.0.1:4317`). An
    /// `https://` endpoint is checked against the OS certificate store.
    Otlp {
        /// Collector base URL or address.
        endpoint: String,
        /// gRPC transport; `false` (default) is HTTP/protobuf.
        #[serde(default)]
        grpc: bool,
        /// Request headers for a collector that wants a credential: header
        /// name to the name of the secret holding its value. The value is read
        /// at start through `polaris_credentials::lookup`, so no secret sits in
        /// the config file, and a secret no source has fails the start.
        #[serde(default)]
        header_env: BTreeMap<String, String>,
        /// Resource attributes stamped on every exported metric and log
        /// record, next to `service.name`.
        #[serde(default)]
        resource: BTreeMap<String, String>,
        /// Also send log records to this collector, next to the JSON lines
        /// on stdout. `false` (default) keeps logs on stdout only.
        #[serde(default)]
        logs: bool,
        /// What each counter and histogram point counts. `None` (default)
        /// leaves it to `OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE`,
        /// then cumulative. `delta` suits a backend that computes increases
        /// between points.
        #[serde(default)]
        temporality: Option<Temporality>,
        /// Time between metric pushes, written like `"10s"`. `None`
        /// (default) leaves it to `OTEL_METRIC_EXPORT_INTERVAL`, then 60 s.
        /// Zero fails the start.
        #[serde(default, with = "humantime_serde::option")]
        export_interval: Option<Duration>,
        /// What to do when `OTEL_EXPORTER_OTLP_HEADERS` or a signal's
        /// `OTEL_EXPORTER_OTLP_<SIGNAL>_HEADERS` is set, whose headers the
        /// exporter would add to every push.
        #[serde(default)]
        env_headers: EnvHeaders,
    },
}

/// What each OTLP counter and histogram point counts.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Temporality {
    /// The total since the exporter started.
    Cumulative,
    /// The change since the previous push.
    Delta,
    /// Delta for histograms only; counters stay cumulative.
    LowMemory,
}

/// What the OTLP exporter does with headers from the
/// `OTEL_EXPORTER_OTLP_*HEADERS` environment variables.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum EnvHeaders {
    /// Fail the start when one of them is set, so credentials come from
    /// `header_env` only.
    #[default]
    Reject,
    /// Send them too, each replacing a `header_env` header of the same
    /// name, and log a warning with their names at start.
    Merge,
}
