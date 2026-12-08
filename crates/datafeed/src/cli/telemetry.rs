//! Logging and metrics installs for the binary: the one `tracing` subscriber
//! and, when the config asks for it, the metrics recorder and exporter.

#[cfg(feature = "exporter")]
use std::collections::BTreeMap;

#[cfg(feature = "exporter")]
use tokio::runtime::Runtime;
use tracing_subscriber::EnvFilter;

use crate::{FeedError, config::ObservabilityConfig};

/// The exporter guard and the runtime its background tasks run on. Dropping
/// it stops the exporter first, then the runtime.
#[cfg(feature = "exporter")]
pub struct Telemetry {
    _guard: observability::ObsGuard,
    _runtime: Runtime,
}

/// Without the feature no exporter exists, so no value is ever built.
#[cfg(not(feature = "exporter"))]
pub type Telemetry = std::convert::Infallible;

/// Install the process logging and metrics for one run. With an
/// observability config the recorder, exporter and JSON logs come up on a
/// fresh runtime; without one a stderr `fmt` subscriber honoring `RUST_LOG`
/// (default `warn`) is installed.
pub fn install(cfg: Option<&ObservabilityConfig>) -> Result<Option<Telemetry>, FeedError> {
    let Some(cfg) = cfg else {
        install_fallback_logging();
        return Ok(None);
    };
    install_exporter(cfg).map(Some)
}

/// `try_init` Err is ignored: only reachable if a subscriber already exists,
/// which this run path never installs first.
fn install_fallback_logging() {
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("warn")),
        )
        .try_init();
}

/// A config asking for observability without the feature is a hard error, so
/// a deployment never silently runs blind against its own request.
#[cfg(not(feature = "exporter"))]
fn install_exporter(_cfg: &ObservabilityConfig) -> Result<Telemetry, FeedError> {
    Err(crate::ConfigError::ObservabilityUnavailable.into())
}

/// Histogram bounds in seconds for every histogram the binary exports. The
/// pipeline stage timers are its only histograms; the NASDAQ bench baseline puts
/// their p50 at 1 to 42 ns and their p999 at 42 to 917 ns.
#[cfg(feature = "exporter")]
const HISTOGRAM_BOUNDS_SECONDS: [f64; 10] = [
    2.5e-8, 5e-8, 1e-7, 2.5e-7, 5e-7, 1e-6, 2.5e-6, 1e-5, 1e-4, 1e-3,
];

/// Read each OTLP header's value from the environment variable its config
/// entry names, through `lookup`. A variable that is not set fails the start,
/// so a run never exports without the credential its config asks it to send.
#[cfg(feature = "exporter")]
fn headers_from_env(
    header_env: &BTreeMap<String, String>,
    lookup: impl Fn(&str) -> Option<String>,
) -> Result<BTreeMap<String, String>, crate::ConfigError> {
    header_env
        .iter()
        .map(|(header, var)| match lookup(var) {
            Some(value) => Ok((header.clone(), value)),
            None => Err(crate::ConfigError::ObservabilityHeaderEnv {
                header: header.clone(),
                var: var.clone(),
            }),
        })
        .collect()
}

/// Install the metrics recorder and exporter, then turn on the runtime gate in
/// `transport_core::telemetry` that the stage timers, the SoupBinTCP client and
/// the transports read. A recorder that fails to install fails the run.
#[cfg(feature = "exporter")]
fn install_exporter(cfg: &ObservabilityConfig) -> Result<Telemetry, FeedError> {
    use observability::{
        MetricsConfig, MetricsExporter, ObsConfig, OtlpConfig, OtlpMetricsConfig, OtlpProtocol,
        PipelineConfig, PrometheusConfig, PrometheusHistograms,
    };

    use crate::config::MetricsExporterConfig;

    // Exporter background tasks (prometheus listener / otlp pusher) spawn on
    // this runtime; enter it during init so they attach here and keep serving
    // through the run.
    let runtime = Runtime::new().map_err(FeedError::Runtime)?;
    let _enter = runtime.enter();

    let (otlp, exporter) = match &cfg.exporter {
        MetricsExporterConfig::Prometheus { bind } => (
            None,
            MetricsExporter::Prometheus(PrometheusConfig {
                bind: *bind,
                histograms: PrometheusHistograms::Buckets(HISTOGRAM_BOUNDS_SECONDS.to_vec()),
                ..PrometheusConfig::default()
            }),
        ),
        MetricsExporterConfig::Otlp {
            endpoint,
            grpc,
            header_env,
            resource,
        } => (
            Some(OtlpConfig {
                endpoint: endpoint.clone(),
                protocol: if *grpc {
                    OtlpProtocol::Grpc
                } else {
                    OtlpProtocol::HttpProtobuf
                },
                headers: headers_from_env(header_env, |var| std::env::var(var).ok())?,
                resource: resource.clone(),
                ..OtlpConfig::default()
            }),
            MetricsExporter::Otlp(OtlpMetricsConfig {
                histogram_bounds: HISTOGRAM_BOUNDS_SECONDS.to_vec(),
            }),
        ),
    };

    // the default pipeline logs JSON lines on stdout at `info`
    let guard = observability::init(ObsConfig {
        pipeline: PipelineConfig {
            service_name: cfg.service_name.clone(),
            otlp,
            ..PipelineConfig::default()
        },
        metrics: Some(MetricsConfig {
            exporter,
            required: true,
        }),
    })?;

    transport_core::telemetry::set_metrics_enabled(true);
    drop(_enter);
    Ok(Telemetry {
        _guard: guard,
        _runtime: runtime,
    })
}

#[cfg(all(test, not(feature = "exporter")))]
mod tests {
    use super::*;
    use crate::{ConfigError, config::MetricsExporterConfig};

    #[test]
    fn observability_config_without_exporter_is_refused() {
        let cfg = ObservabilityConfig {
            service_name: "datafeed".into(),
            exporter: MetricsExporterConfig::Prometheus {
                bind: "127.0.0.1:0".parse().unwrap(),
            },
        };

        let err = install(Some(&cfg)).expect_err("a build without `exporter` refuses the config");
        assert!(
            matches!(
                err,
                FeedError::Config(ConfigError::ObservabilityUnavailable)
            ),
            "{err:?}"
        );
    }
}

#[cfg(all(test, feature = "exporter"))]
mod header_tests {
    use super::*;
    use crate::ConfigError;

    fn header_env() -> BTreeMap<String, String> {
        BTreeMap::from([("api-key".to_string(), "COLLECTOR_KEY".to_string())])
    }

    #[test]
    fn header_value_comes_from_the_named_variable() {
        let headers = headers_from_env(&header_env(), |var| {
            (var == "COLLECTOR_KEY").then(|| "s3cret".to_string())
        })
        .expect("the variable is set");

        assert_eq!(
            headers,
            BTreeMap::from([("api-key".to_string(), "s3cret".to_string())])
        );
    }

    #[test]
    fn unset_header_variable_fails_the_start() {
        let err =
            headers_from_env(&header_env(), |_| None).expect_err("an unset variable is refused");

        assert!(
            matches!(
                &err,
                ConfigError::ObservabilityHeaderEnv { header, var }
                    if header == "api-key" && var == "COLLECTOR_KEY"
            ),
            "{err:?}"
        );
    }
}
