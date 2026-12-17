//! The command line and the process-wide state: arguments, shutdown signals,
//! logging, and the exit code.

mod telemetry;

use std::{
    ffi::OsString,
    io,
    path::Path,
    process::ExitCode,
    sync::{Arc, atomic::AtomicBool},
};

use polaris_broadcast::{
    config::{BroadcastConfig, ConfigError},
    host::{Host, HostError},
};

const NAME: &str = env!("CARGO_PKG_NAME");

#[derive(Debug, thiserror::Error)]
pub enum CliError {
    #[error(transparent)]
    Config(#[from] ConfigError),
    #[error(transparent)]
    Host(#[from] HostError),
    #[error("cannot install signal handlers: {0}")]
    Signals(#[source] io::Error),
    #[cfg(not(feature = "exporter"))]
    #[error(
        "the config has an `observability` block, and this binary was built without the `exporter` feature"
    )]
    ExporterUnavailable,
    #[cfg(feature = "exporter")]
    #[error(transparent)]
    Exporter(#[from] polaris_exporter::InstallError),
}

/// Run from the arguments after the program name. Exit code 2 is a wrong
/// command line, 1 a config that was refused or a run that failed.
pub fn main(args: impl Iterator<Item = OsString>) -> ExitCode {
    let args: Vec<OsString> = args.collect();
    let path = match args.as_slice() {
        [flag] if flag == "--version" || flag == "-V" => {
            println!("{NAME} {}", env!("CARGO_PKG_VERSION"));
            return ExitCode::SUCCESS;
        }
        [flag] if flag == "--help" || flag == "-h" => {
            println!("{}", usage());
            return ExitCode::SUCCESS;
        }
        [path] if !path.as_encoded_bytes().starts_with(b"-") => Path::new(path),
        _ => {
            eprintln!("{}", usage());
            return ExitCode::from(2);
        }
    };

    match run(path) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("{NAME}: {err}");
            ExitCode::FAILURE
        }
    }
}

fn usage() -> String {
    format!("usage: {NAME} <config.yaml>\n       {NAME} --version | --help")
}

fn run(path: &Path) -> Result<(), CliError> {
    // The upstream password lookup logs where the value came from, before the
    // config says where logs go, so the start has a stderr logger of its own.
    let (config, _telemetry) =
        tracing::subscriber::with_default(telemetry::start_logger(), || {
            let mut config = BroadcastConfig::load(path)?;
            // held to the end of the run: dropping it stops the exporter
            let telemetry = telemetry::install(config.observability.take().as_ref())?;
            Ok::<_, CliError>((config, telemetry))
        })?;

    // SIGINT and SIGTERM set the flag the loop reads; storing into it is all
    // the handler does
    let stop = Arc::new(AtomicBool::new(false));
    for signal in [signal_hook::consts::SIGINT, signal_hook::consts::SIGTERM] {
        signal_hook::flag::register(signal, Arc::clone(&stop)).map_err(CliError::Signals)?;
    }

    let mut host = Host::bind(config)?;
    host.run(&stop)?;
    tracing::info!("stopped on a signal");
    Ok(())
}
