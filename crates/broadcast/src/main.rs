//! The standalone server: `polaris-broadcast <config.yaml>`.

mod cli;

use std::process::ExitCode;

fn main() -> ExitCode {
    cli::main(std::env::args_os().skip(1))
}
