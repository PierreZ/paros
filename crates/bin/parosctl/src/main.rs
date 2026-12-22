//! The program `parosctl`, on real sockets. The work is in the library
//! ([`parosctl::program::run`]).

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
        Ok(text) => {
            print!("{text}");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("ERROR: {error}");
            ExitCode::FAILURE
        }
    }
}
