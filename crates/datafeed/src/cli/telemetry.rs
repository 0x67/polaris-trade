//! Logging and metrics installs for the binary: the one `tracing` subscriber
//! and, when the config asks for it, the metrics recorder and exporter.

use tracing::Subscriber;
use tracing_subscriber::EnvFilter;

use crate::{FeedError, config::ObservabilityConfig};

/// Dropping it stops the exporter.
#[cfg(feature = "exporter")]
pub type Telemetry = polaris_exporter::ExporterGuard;

/// Without the feature no exporter exists, so no value is ever built.
#[cfg(not(feature = "exporter"))]
pub type Telemetry = std::convert::Infallible;

/// Filter of the fallback subscriber unless `RUST_LOG` is set: warnings, and
/// the lookups that say where each secret came from.
const DEFAULT_FILTER: &str = "warn,polaris_credentials=info";

/// Filter of the start logger unless `RUST_LOG` is set: the lookups alone. An
/// error at start reaches stderr once, as the line `run` prints.
const START_FILTER: &str = "polaris_credentials=info";

/// A stderr subscriber for the start, before the config says where logs go.
pub fn start_logger() -> impl Subscriber + Send + Sync {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(filter(START_FILTER))
        .finish()
}

fn filter(default: &str) -> EnvFilter {
    EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(default))
}

/// Install the process logging and metrics for one run. With an
/// observability config the recorder, exporter and JSON logs come up on a
/// fresh runtime; without one a stderr `fmt` subscriber honoring `RUST_LOG`
/// (default [`DEFAULT_FILTER`]) is installed.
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
        .with_env_filter(filter(DEFAULT_FILTER))
        .try_init();
}

/// A config asking for observability without the feature is a hard error, so
/// a deployment never silently runs blind against its own request.
#[cfg(not(feature = "exporter"))]
fn install_exporter(_cfg: &ObservabilityConfig) -> Result<Telemetry, FeedError> {
    Err(crate::ConfigError::ObservabilityUnavailable.into())
}

/// `service.name` of a config that sets none.
#[cfg(feature = "exporter")]
const SERVICE_NAME: &str = "datafeed";

/// Histogram bounds in seconds for every histogram the binary exports. The
/// pipeline stage timers are its only histograms; the NASDAQ bench baseline puts
/// their p50 at 1 to 42 ns and their p999 at 42 to 917 ns.
#[cfg(feature = "exporter")]
const HISTOGRAM_BOUNDS_SECONDS: [f64; 10] = [
    2.5e-8, 5e-8, 1e-7, 2.5e-7, 5e-7, 1e-6, 2.5e-6, 1e-5, 1e-4, 1e-3,
];

/// Install the shared exporter with this binary's service name and stage
/// timer bounds, then describe every metric. A recorder that fails to install
/// fails the run.
#[cfg(feature = "exporter")]
fn install_exporter(cfg: &ObservabilityConfig) -> Result<Telemetry, FeedError> {
    let telemetry = polaris_exporter::install(cfg, SERVICE_NAME, &HISTOGRAM_BOUNDS_SECONDS)?;
    crate::describe_metrics();
    Ok(telemetry)
}

#[cfg(all(test, not(feature = "exporter")))]
mod tests {
    use super::*;
    use crate::{ConfigError, config::MetricsExporterConfig};

    #[test]
    fn observability_config_without_exporter_is_refused() {
        let cfg = ObservabilityConfig {
            service_name: None,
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
