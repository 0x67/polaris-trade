# Exporter

`polaris-exporter` under `crates/exporter/` holds the `observability` config block and the metrics exporter install that every polaris binary shares. A second binary exports the way `datafeed` does.

## Config types

[[crates/exporter/src/lib.rs#ObservabilityConfig]], [[crates/exporter/src/lib.rs#MetricsExporterConfig]] and the two value enums of its OTLP arm build in every configuration and depend on `serde` and `humantime-serde` alone.

A binary therefore parses the block whether or not it can honor it, and refuses it at start when it was built without its exporter ([[session#Pipeline stage observability]] for `datafeed`). `service_name` is optional: a config that sets none gets the name the binary passes to the install. `MetricsExporterConfig` picks a Prometheus pull endpoint or an OTLP push to a collector. Over OTLP an HTTP `endpoint` is the collector's base URL, and the exporter appends `/v1/metrics`. `header_env` maps a request header to the name of the secret holding its value, read through `polaris_credentials::lookup` at install ([[credentials#Lookup]]), so no secret sits in the config file. `resource` adds attributes to every exported metric and log record next to `service.name`. `logs: true` also sends the log lines to the same collector (at `/v1/logs` over HTTP), with the same headers and resource; they still go to stdout. It is off by default. An `https://` endpoint is checked against the OS certificate store.

Three more OTLP keys pass through to the `observability` crate. [[crates/exporter/src/lib.rs#Temporality]] (`cumulative`, `delta` or `low-memory`) sets what each counter and histogram point counts; left out, `OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE` decides, then cumulative. `delta` suits a backend that computes increases between points, such as SigNoz, which otherwise misses what was counted before the first push. `export_interval` (a string such as `10s`) sets the time between pushes; left out, `OTEL_METRIC_EXPORT_INTERVAL` decides, then 60 s, and zero fails the start. [[crates/exporter/src/lib.rs#EnvHeaders]] decides what happens when `OTEL_EXPORTER_OTLP_HEADERS` or a signal's `OTEL_EXPORTER_OTLP_<SIGNAL>_HEADERS` is set, whose headers opentelemetry-otlp adds to every push. The default `reject` fails the start naming the variable, because the config's credentials come from `header_env` only and a stray variable would send another value. `merge` sends them, and the library logs their names at start.

## Install

Feature `install` adds [[crates/exporter/src/install.rs#install]], which brings up the recorder and exporter of the `observability` crate (v0.8.0, with `metrics-otel` and `otel-logs`) and returns a guard that stops them on drop.

The function takes the config, the binary's default service name and the histogram bounds of the binary's own histograms. It starts a tokio runtime and enters it during init. The exporter's background tasks (the Prometheus listener or the OTLP pusher) attach to that runtime and serve through the run. [[crates/exporter/src/install.rs#lookup_headers]] reads each header's secret at start. The recorder is installed with `required: true`, and after it is in place the function turns on [[crates/transports/core/src/telemetry.rs#set_metrics_enabled]], so one call arms every polaris metric. Logs switch to JSON lines on stdout at `info`. With `logs: true` the install adds the library's OTLP log sink next to the stdout one, so the lines also reach the collector through the `tracing` bridge of `otel-logs`. Polaris logs lifecycle events only, never one per message, so the sink adds little traffic. [[crates/exporter/src/install.rs#ExporterGuard]] holds the exporter guard and the runtime, and drops the exporter first.

[[crates/exporter/src/install.rs#InstallError]] has three cases: `Header` for a header whose secret can't be read, with the lookup's error as its source, `Runtime` for a runtime that does not start, and `Pipeline` for a recorder or exporter that fails to install (a bind address in use, an endpoint that is not http or https).

## Placement

The code moved out of `polaris-datafeed` when a second binary needed it. Left in `datafeed`, it would make that binary depend on the entire feed runtime for one function.

The `install` feature is off by default because `datafeed` parses the block in builds that link no exporter: its `--no-default-features` and `observability`-only builds depend on this crate for the two types and must not pull in `observability`, any `opentelemetry` crate, `tonic`, `metrics-exporter-prometheus` or `polaris-credentials`. The CI `feature-checks` job checks that tree.

## Tests

In-crate tests in `src/install.rs` cover the header lookup, the one piece of logic the crate adds on top of the `observability` crate.

`header_value_comes_from_the_named_variable` checks, with a fake lookup, that a header takes its value from the secret its entry names, and `unset_header_variable_fails_the_start` that a missing secret is `InstallError::Header`, whose message gives the header and the secret's name. The install itself is exercised by running a binary against a local collector: [[tests#Deployed binary#Binary sends metrics and logs to an OTLP collector]], and with the header variable set, [[tests#Deployed binary#Binary refuses OTLP headers from the environment unless told to merge]].
