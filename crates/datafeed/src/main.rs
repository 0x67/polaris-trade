//! datafeed command-line entry point.

use std::process::ExitCode;

use datafeed::venue::VenueRegistry;

fn main() -> ExitCode {
    datafeed::cli::run("datafeed", env!("CARGO_PKG_VERSION"), || {
        Ok(VenueRegistry::default())
    })
}
