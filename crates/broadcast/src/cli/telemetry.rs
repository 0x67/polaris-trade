//! The process's one `tracing` subscriber and, when the config asks for it,
//! the metrics exporter.

use polaris_exporter::ObservabilityConfig;
use tracing_subscriber::EnvFilter;

use super::CliError;

/// Dropping it stops the exporter.
#[cfg(feature = "exporter")]
pub type Telemetry = polaris_exporter::ExporterGuard;

/// Without the feature no exporter exists, so no value is ever built.
#[cfg(not(feature = "exporter"))]
pub type Telemetry = std::convert::Infallible;

/// Install logging and metrics for the run. With an `observability` block
/// the exporter comes up and logs are JSON lines on stdout at `info`.
/// Without one, logs go to stderr and `RUST_LOG` sets the filter, which is
/// `warn` when unset.
pub fn install(config: Option<&ObservabilityConfig>) -> Result<Option<Telemetry>, CliError> {
    let Some(config) = config else {
        // an error means a subscriber exists, which nothing installs before
        // this call
        let _ = tracing_subscriber::fmt()
            .with_writer(std::io::stderr)
            .with_env_filter(
                EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("warn")),
            )
            .try_init();
        return Ok(None);
    };
    install_exporter(config).map(Some)
}

// a config that asks for metrics must not run without them
#[cfg(not(feature = "exporter"))]
fn install_exporter(_config: &ObservabilityConfig) -> Result<Telemetry, CliError> {
    Err(CliError::ExporterUnavailable)
}

// The server records counters and gauges only. The Prometheus exporter
// refuses an empty bucket list, so it gets one bound that nothing uses.
#[cfg(feature = "exporter")]
const HISTOGRAM_BOUNDS: [f64; 1] = [1.0];

#[cfg(feature = "exporter")]
fn install_exporter(config: &ObservabilityConfig) -> Result<Telemetry, CliError> {
    let telemetry = polaris_exporter::install(config, super::NAME, &HISTOGRAM_BOUNDS)?;
    polaris_broadcast::describe_metrics();
    Ok(telemetry)
}
