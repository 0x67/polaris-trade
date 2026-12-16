//! Command-line entry point shared by the datafeed binaries.
//!
//! Owns the process-global state the rest of the library leaves alone: the
//! shutdown signal handlers and the logging and metrics installs.

mod signals;
mod telemetry;

use std::{
    error::Error,
    path::PathBuf,
    process::ExitCode,
    sync::{Arc, atomic::AtomicBool},
};

use crate::{
    ConfigError, FeedError,
    app::{CliOverrides, load_config, run_config},
    venue::VenueRegistry,
};

/// Run one binary from its command line: print `name version` for
/// `--version`, print the usage when no config path is given, or run the
/// config file with the venues `registry` returns.
///
/// `name` prefixes the usage and every fatal error line on stderr.
#[cfg_attr(
    not(test),
    expect(
        clippy::print_stdout,
        clippy::print_stderr,
        reason = "binary entry point: usage, version and fatal startup output"
    )
)]
pub fn run(
    name: &str,
    version: &str,
    registry: impl FnOnce() -> Result<VenueRegistry, ConfigError>,
) -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|a| a == "--version") {
        println!("{name} {version}");
        return ExitCode::SUCCESS;
    }
    let Some(path) = args.iter().find(|a| !a.starts_with("--")).cloned() else {
        eprintln!(
            "usage: {name} <config.yaml|config.json> [--ohlcv-resolutions=1s,5m,1h]\n       {name} --version"
        );
        return ExitCode::FAILURE;
    };
    let overrides = CliOverrides::from_args(&args);

    // Arm shutdown before the session starts: a live capture must drain, close
    // writers, and write manifests on SIGINT/SIGTERM instead of truncating.
    let stop = Arc::new(AtomicBool::new(false));
    if let Err(err) = signals::install(&stop) {
        eprintln!(
            "{name}: cannot install signal handlers: {}",
            with_causes(&err)
        );
        return ExitCode::FAILURE;
    }

    match run_file(PathBuf::from(path), &overrides, registry, stop) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("{name}: {}", with_causes(&err));
            ExitCode::FAILURE
        }
    }
}

/// `err` and every cause under it that the text so far does not already show,
/// joined with `: `. Some errors print their source in their own message, so a
/// cause is skipped when the line already contains its text.
fn with_causes(err: &dyn Error) -> String {
    let mut line = err.to_string();
    let mut cause = err.source();
    while let Some(source) = cause {
        let text = source.to_string();
        if !line.contains(&text) {
            line.push_str(": ");
            line.push_str(&text);
        }
        cause = source.source();
    }
    line
}

fn run_file(
    path: PathBuf,
    overrides: &CliOverrides,
    registry: impl FnOnce() -> Result<VenueRegistry, ConfigError>,
    stop: Arc<AtomicBool>,
) -> Result<(), FeedError> {
    // The lookups of the config's secrets log where each came from, before the
    // config says where logs go, so the start has a stderr logger of its own.
    let (config, telemetry) = tracing::subscriber::with_default(telemetry::start_logger(), || {
        let config = load_config(&path, overrides, registry()?)?;
        // Held to the end of the run: dropping it stops the exporter.
        let telemetry = telemetry::install(config.observability.as_ref())?;
        Ok::<_, FeedError>((config, telemetry))
    })?;
    let outcome = run_config(config, stop);
    // `run` prints the error on stderr after the exporter has stopped, so a
    // run with an exporter also records it here. Without one, the fallback
    // subscriber writes to stderr and would print it twice.
    if let Err(err) = &outcome
        && telemetry.is_some()
    {
        tracing::error!(error = %with_causes(err), "feed run failed");
    }
    outcome
}
