//! The program `paros-bench`, on real sockets. The work is in the library
//! ([`paros_bench::program::run`]).

use std::fs;
use std::process::ExitCode;

use clap::Parser as _;
use moonpool_core::TokioProviders;
use paros_bench::expect::Limit;
use paros_bench::host::Host;
use paros_bench::program::{self, Error};
use paros_bench::report::Report;
use paros_bench::{Cli, Command, ReportArgs, RunArgs};
use paros_client::connect::this_host;
use paros_client::variables;

/// A wrong command line, or a variable that no program reads.
const USAGE: u8 = 2;

fn main() -> ExitCode {
    let cli = Cli::parse();
    if let Err(error) = variables::check(std::env::vars_os().map(|(name, _)| name)) {
        eprintln!("Error: {error}");
        return ExitCode::from(USAGE);
    }
    let ended = match cli.command {
        Command::Run(args) => run(args),
        Command::Report(args) => report(&args),
    };
    match ended {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::FAILURE,
        Err(error) => {
            eprintln!("Error: {error}");
            match error.downcast_ref() {
                Some(Error::NoCell) => ExitCode::from(USAGE),
                _ => ExitCode::FAILURE,
            }
        }
    }
}

/// Runs a load. The answer says whether the run is good.
fn run(mut args: RunArgs) -> Result<bool, Box<dyn std::error::Error>> {
    let first = args.reach.nodes.first().ok_or(Error::NoCell)?;
    args.reach.listen = args.reach.listen.or_else(|| this_host(*first));
    // Each role runs on one thread: more load needs more processes.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build_local(tokio::runtime::LocalOptions::default())?;
    let note = |text: &str| eprintln!("{text}");
    let mut report = runtime.block_on(program::run(TokioProviders::new(), &args, note))?;
    for run in &mut report.runs {
        run.host = Some(Host::read());
        run.commit = option_env!("BUILD_COMMIT").map(ToOwned::to_owned);
    }
    let good = show(&report, &args.expect);
    if let Some(path) = &args.json {
        let json = report.json()?.to_string();
        fs::write(path, json + "\n").map_err(|error| format!("{}: {error}", path.display()))?;
    }
    Ok(good)
}

/// Adds the reports of several programs.
fn report(args: &ReportArgs) -> Result<bool, Box<dyn std::error::Error>> {
    let mut sum: Option<Report> = None;
    for path in &args.files {
        let failed = |why: &dyn std::fmt::Display| format!("{}: {why}", path.display());
        let text = fs::read_to_string(path).map_err(|error| failed(&error))?;
        let one = Report::parse(&text).map_err(|error| failed(&error))?;
        match &mut sum {
            Some(sum) => sum.add(one).map_err(|error| failed(&error))?,
            None => sum = Some(one),
        }
    }
    let sum = sum.ok_or("no report is there")?;
    Ok(show(&sum, &args.expect))
}

/// Prints `report` and each of `limits`. The answer says whether every limit
/// holds and the run is good.
fn show(report: &Report, limits: &[Limit]) -> bool {
    print!("{report}");
    let mut good = report.good();
    for limit in limits {
        let verdict = limit.judge(report);
        println!("{verdict}");
        good &= verdict.holds();
    }
    good
}
