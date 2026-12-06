//! Logging and metrics installs for the binary: the one `tracing` subscriber
//! and, when the config asks for it, the metrics recorder and exporter.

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

/// Install the metrics recorder/exporter, then turn on the runtime gate in
/// `transport_core::telemetry` that the stage timers, the SoupBinTCP client and
/// the transports read.
#[cfg(feature = "exporter")]
fn install_exporter(cfg: &ObservabilityConfig) -> Result<Telemetry, FeedError> {
    use observability::{
        LogFormat, LogSink, LogSinkKind, LoggingConfig, MetricsConfig, MetricsExporter, ObsConfig,
        OtlpConfig, OtlpMetricsConfig, OtlpProtocol, PipelineConfig, PrometheusConfig,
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
                ..PrometheusConfig::default()
            }),
        ),
        MetricsExporterConfig::Otlp { endpoint, grpc } => (
            Some(OtlpConfig {
                endpoint: endpoint.clone(),
                protocol: if *grpc {
                    OtlpProtocol::Grpc
                } else {
                    OtlpProtocol::HttpProtobuf
                },
                ..OtlpConfig::default()
            }),
            MetricsExporter::Otlp(OtlpMetricsConfig::default()),
        ),
    };

    let guard = observability::init(ObsConfig {
        pipeline: PipelineConfig {
            service_name: cfg.service_name.clone(),
            level: "info".into(),
            otlp,
            // Service-mode logs: machine-scrapeable Json on stdout, matching
            // the OTLP attribute shape. Per-sink format knob deferred.
            logging: Some(LoggingConfig {
                sinks: vec![LogSink {
                    kind: LogSinkKind::Stdout,
                    format: LogFormat::Json,
                    level: None,
                    ..LogSink::default()
                }],
                ..LoggingConfig::default()
            }),
            tracing: None,
            ..PipelineConfig::default()
        },
        metrics: Some(MetricsConfig {
            exporter,
            ..MetricsConfig::default()
        }),
    })?;

    transport_core::telemetry::set_metrics_enabled(true);
    drop(_enter);
    Ok(Telemetry {
        _guard: guard,
        _runtime: runtime,
    })
}
