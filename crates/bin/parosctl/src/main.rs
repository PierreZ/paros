//! The program `parosctl`, on real sockets. The work is in the library
//! ([`parosctl::program::run`]).

use std::io::Write as _;
use std::process::ExitCode;

use clap::Parser;
use moonpool_core::TokioProviders;
use parosctl::Cli;
use parosctl::program::{self, Error};

fn main() -> ExitCode {
    let cli = Cli::parse();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build();
    let printed = runtime
        .map_err(Error::Network)
        .and_then(|runtime| runtime.block_on(program::run(TokioProviders::new(), &cli)));
    match printed {
        // A reader that left, as in `parosctl list | head`, is not a bug.
        Ok(text) => match std::io::stdout().write_all(text.as_bytes()) {
            Ok(()) => ExitCode::SUCCESS,
            Err(_) => ExitCode::FAILURE,
        },
        Err(error) => {
            let _ = writeln!(std::io::stderr(), "ERROR: {error}");
            ExitCode::FAILURE
        }
    }
}
