#![cfg_attr(not(test), deny(clippy::print_stdout, clippy::print_stderr))]
//! Metrics exporter config and install, shared by the polaris binaries.
//!
//! The two config types build in every configuration, so a binary parses an
//! `observability` block whether or not it can honor it. Feature `install`
//! adds [`install`], which brings up the recorder and exporter of the
//! `observability` crate and turns on the metrics gate in
//! `transport_core::telemetry`.

use std::{collections::BTreeMap, net::SocketAddr};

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
        /// name to the name of the environment variable holding its value.
        /// The value is read at start, so no secret sits in the config file,
        /// and a variable that is not set fails the start.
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
    },
}
