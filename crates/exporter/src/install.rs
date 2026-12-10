//! Recorder and exporter install, on a runtime the returned guard owns.

use std::{collections::BTreeMap, io};

use observability::{
    LogSink, LogSinkKind, LoggingConfig, MetricsConfig, MetricsExporter, ObsConfig, ObsGuard,
    OtlpConfig, OtlpEnvHeaders, OtlpMetricsConfig, OtlpProtocol, OtlpTemporality, PipelineConfig,
    PrometheusConfig, PrometheusHistograms,
};
use tokio::runtime::Runtime;

use crate::{EnvHeaders, MetricsExporterConfig, ObservabilityConfig, Temporality};

/// The exporter guard and the runtime its background tasks run on. Dropping
/// it stops the exporter first, then the runtime.
pub struct ExporterGuard {
    _guard: ObsGuard,
    _runtime: Runtime,
}

/// Why the exporter did not come up.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum InstallError {
    /// A configured header names an environment variable that is not set.
    #[error("observability header {header:?} reads environment variable {var:?}, which is not set")]
    HeaderEnv {
        /// Request header the config asks to send.
        header: String,
        /// Environment variable its value was to come from.
        var: String,
    },
    /// The runtime for the exporter's background tasks did not start.
    #[error("tokio runtime: {0}")]
    Runtime(#[source] io::Error),
    /// The metrics and logging pipeline did not install.
    #[error("observability init: {0}")]
    Pipeline(#[from] observability::PipelineError),
}

/// Read each OTLP header's value from the environment variable its config
/// entry names, through `lookup`. A variable that is not set fails the start,
/// so a run never exports without the credential its config asks it to send.
fn headers_from_env(
    header_env: &BTreeMap<String, String>,
    lookup: impl Fn(&str) -> Option<String>,
) -> Result<BTreeMap<String, String>, InstallError> {
    header_env
        .iter()
        .map(|(header, var)| match lookup(var) {
            Some(value) => Ok((header.clone(), value)),
            None => Err(InstallError::HeaderEnv {
                header: header.clone(),
                var: var.clone(),
            }),
        })
        .collect()
}

/// Install the metrics recorder and exporter, then turn on the runtime gate in
/// `transport_core::telemetry` that every polaris metric reads. Logs switch to
/// JSON lines on stdout at `info`; an OTLP exporter with `logs` also sends
/// them to its collector.
///
/// `default_service_name` is the `service.name` of a config that sets none.
/// `histogram_bounds` are the bucket bounds, in the unit the binary records,
/// of every histogram it exports.
///
/// # Errors
///
/// [`InstallError::HeaderEnv`] when a header's variable is not set,
/// [`InstallError::Runtime`] when the runtime does not start,
/// [`InstallError::Pipeline`] when the recorder or exporter fails to install.
pub fn install(
    cfg: &ObservabilityConfig,
    default_service_name: &str,
    histogram_bounds: &[f64],
) -> Result<ExporterGuard, InstallError> {
    // Exporter background tasks (prometheus listener / otlp pusher) spawn on
    // this runtime; enter it during init so they attach here and keep serving
    // through the run.
    let runtime = Runtime::new().map_err(InstallError::Runtime)?;
    let entered = runtime.enter();

    let mut logging = LoggingConfig::default();
    let (otlp, exporter) = match &cfg.exporter {
        MetricsExporterConfig::Prometheus { bind } => (
            None,
            MetricsExporter::Prometheus(PrometheusConfig {
                bind: *bind,
                histograms: PrometheusHistograms::Buckets(histogram_bounds.to_vec()),
                ..PrometheusConfig::default()
            }),
        ),
        MetricsExporterConfig::Otlp {
            endpoint,
            grpc,
            header_env,
            resource,
            logs,
            temporality,
            export_interval,
            env_headers,
        } => {
            // stdout stays, so the lines are still there on the host
            if *logs {
                logging.sinks.push(LogSink {
                    kind: LogSinkKind::Otlp,
                    ..LogSink::default()
                });
            }
            (
                Some(OtlpConfig {
                    endpoint: endpoint.clone(),
                    protocol: if *grpc {
                        OtlpProtocol::Grpc
                    } else {
                        OtlpProtocol::HttpProtobuf
                    },
                    headers: headers_from_env(header_env, |var| std::env::var(var).ok())?,
                    resource: resource.clone(),
                    env_headers: otlp_env_headers(*env_headers),
                    ..OtlpConfig::default()
                }),
                MetricsExporter::Otlp(OtlpMetricsConfig {
                    histogram_bounds: histogram_bounds.to_vec(),
                    temporality: temporality.map(otlp_temporality),
                    export_interval: *export_interval,
                    ..OtlpMetricsConfig::default()
                }),
            )
        }
    };

    // the pipeline logs at `info`
    let guard = observability::init(ObsConfig {
        pipeline: PipelineConfig {
            service_name: cfg
                .service_name
                .clone()
                .unwrap_or_else(|| default_service_name.to_string()),
            otlp,
            logging: Some(logging),
            ..PipelineConfig::default()
        },
        metrics: Some(MetricsConfig {
            exporter,
            required: true,
        }),
    })?;

    transport_core::telemetry::set_metrics_enabled(true);
    drop(entered);
    Ok(ExporterGuard {
        _guard: guard,
        _runtime: runtime,
    })
}

fn otlp_temporality(temporality: Temporality) -> OtlpTemporality {
    match temporality {
        Temporality::Cumulative => OtlpTemporality::Cumulative,
        Temporality::Delta => OtlpTemporality::Delta,
        Temporality::LowMemory => OtlpTemporality::LowMemory,
    }
}

fn otlp_env_headers(env_headers: EnvHeaders) -> OtlpEnvHeaders {
    match env_headers {
        EnvHeaders::Reject => OtlpEnvHeaders::Reject,
        EnvHeaders::Merge => OtlpEnvHeaders::Merge,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
                InstallError::HeaderEnv { header, var }
                    if header == "api-key" && var == "COLLECTOR_KEY"
            ),
            "{err:?}"
        );
    }
}
