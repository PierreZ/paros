//! **paros-bench**: the load generator of a parosd cell.
//!
//! ```text
//! $ paros-bench run --cell 127.0.0.1:4501 --max-rate 2000 --expect 'errors == 0'
//! ```
//!
//! - [`program`]: one run, on any providers, and its [`report`].
//! - [`plan`]: when a writer sends each record. The loop is open.
//! - [`writer`]: one writer, which also reads its records back.
//! - [`record`]: the bytes of a record, and the check of a journal.
//! - [`target`]: the journal as a load sees it.
//! - [`expect`]: the limits of a run.
//! - [`host`]: the hardware, for the report.

pub mod expect;
pub mod host;
pub mod plan;
pub mod program;
pub mod record;
pub mod report;
pub mod target;
pub mod writer;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use clap::{Args, Parser, Subcommand, ValueEnum};
use paros_client::CellId;

use crate::expect::Limit;

/// Measures the journals of a paros cell
#[derive(Clone, Debug, Parser)]
#[command(name = "paros-bench", version)]
pub struct Cli {
    /// What to do.
    #[command(subcommand)]
    pub command: Command,
}

/// What to do.
#[derive(Clone, Debug, Subcommand)]
pub enum Command {
    /// Runs a load on a cell and prints what it measured
    Run(RunArgs),
    /// Prints the reports of --json as one, for programs that ran at the same time
    Report(ReportArgs),
}

/// The options of `paros-bench report`.
#[derive(Clone, Debug, Args)]
pub struct ReportArgs {
    /// The files that `run --json` wrote
    #[arg(required = true, value_name = "FILE")]
    pub files: Vec<PathBuf>,
    /// Fail when the sum breaks this limit, as in `run`
    #[arg(long, value_name = "LIMIT")]
    pub expect: Vec<Limit>,
}

/// What a run does.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum Load {
    /// Each writer appends to a journal of its own
    AppendOnly,
}

/// The options of `paros-bench run`.
#[derive(Clone, Debug, Args)]
pub struct RunArgs {
    /// How to reach the cell.
    #[command(flatten)]
    pub reach: Reach,
    /// What to run
    #[arg(long, value_enum, default_value = "append-only")]
    pub load: Load,
    /// How many writers run
    #[arg(long, value_name = "COUNT", default_value_t = 1, value_parser = clap::value_parser!(u32).range(1..=1024))]
    pub writers: u32,
    /// The bytes of a record, 28 or more
    #[arg(long, value_name = "BYTES", default_value = "512", value_parser = record_bytes)]
    pub record_bytes: usize,
    /// The records of each second, of all the writers together
    #[arg(long, value_name = "RECORDS", default_value_t = 1000, value_parser = clap::value_parser!(u32).range(1..))]
    pub max_rate: u32,
    /// The time before the first record that counts, as in 500ms, 5s or 2m
    #[arg(long, value_name = "TIME", default_value = "5s", value_parser = time)]
    pub warmup: Duration,
    /// How long the records count
    #[arg(long, value_name = "TIME", default_value = "30s", value_parser = some_time)]
    pub duration: Duration,
    /// Chooses the bytes of the records and their times
    #[arg(long, default_value_t = 1)]
    pub seed: u64,
    /// Write the report to this file, as JSON
    #[arg(long, value_name = "FILE")]
    pub json: Option<PathBuf>,
    /// Fail when the run breaks this limit, as in 'errors == 0' or 'write.p99 < 200ms'
    ///
    /// The names are errors, write.rate, write.throughput, write.p50, write.p90, write.p99,
    /// write.p99.9 and write.max.
    #[arg(long, value_name = "LIMIT")]
    pub expect: Vec<Limit>,
}

/// How to reach the cell: the options of `parosctl`, with their variables.
#[derive(Clone, Debug, PartialEq, Eq, Args)]
pub struct Reach {
    /// Nodes to ask, with commas between them: one that answers is enough
    #[arg(
        long = "cell",
        hide_env_values = true,
        env = "PAROS_CELL",
        value_name = "IP:PORT",
        value_delimiter = ','
    )]
    pub nodes: Vec<SocketAddr>,
    /// The id of the cell: with it, the run works with no other one
    #[arg(long, hide_env_values = true, env = "PAROS_CELL_ID", value_name = "ID")]
    pub cell_id: Option<CellId>,
    /// The address where the nodes reach this program
    ///
    /// The default is the address of this host on the network of the first node, with a
    /// free port.
    #[arg(long, value_name = "IP:PORT")]
    pub listen: Option<SocketAddr>,
}

fn record_bytes(text: &str) -> Result<usize, String> {
    let bytes = text.parse().ok();
    let bytes = bytes.filter(|bytes| *bytes >= record::HEADER);
    bytes.ok_or_else(|| format!("a record has {} bytes or more", record::HEADER))
}

fn time(text: &str) -> Result<Duration, String> {
    let units = [("ms", 1), ("s", 1000), ("m", 60_000)];
    let mut times = units.into_iter().filter_map(|(unit, ms)| {
        let count: u64 = text.strip_suffix(unit)?.parse().ok()?;
        count.checked_mul(ms).filter(|ms| *ms <= 86_400_000)
    });
    let ms = times.next();
    ms.map(Duration::from_millis)
        .ok_or_else(|| "a time is a number with ms, s or m, and a day at most, as in 5s".to_owned())
}

fn some_time(text: &str) -> Result<Duration, String> {
    let time = time(text)?;
    if time.is_zero() {
        return Err("no record would count".to_owned());
    }
    Ok(time)
}

/// A count as the number of a report.
#[expect(
    clippy::cast_precision_loss,
    reason = "a number that a person reads has fewer figures"
)]
pub(crate) fn float(count: u64) -> f64 {
    count as f64
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(words: &[&str]) -> Result<RunArgs, clap::Error> {
        let line = ["paros-bench", "run"].iter().chain(words);
        match Cli::try_parse_from(line)?.command {
            Command::Run(args) => Ok(args),
            Command::Report(_) => panic!("the line says run"),
        }
    }

    #[test]
    fn the_command_line_is_whole() {
        use clap::CommandFactory as _;
        Cli::command().debug_assert();
    }

    #[test]
    fn a_line_gives_each_option() {
        let line = "--cell 10.0.1.1:4500,10.0.1.2:4500 --writers 3 --record-bytes 28 \
                    --max-rate 50 --warmup 0s --duration 1500ms --seed 9 --load append-only";
        let args = run(&line.split_whitespace().collect::<Vec<_>>()).expect("a right line");
        assert_eq!(args.reach.nodes.len(), 2);
        assert_eq!(
            (args.writers, args.record_bytes, args.max_rate),
            (3, 28, 50)
        );
        assert_eq!(args.warmup, Duration::ZERO);
        assert_eq!(args.duration, Duration::from_millis(1500));
        assert_eq!((args.seed, args.load.name()), (9, "append-only"));
    }

    #[test]
    fn a_wrong_option_is_refused() {
        for (name, value) in [
            ("--writers", "0"),
            ("--record-bytes", "27"),
            ("--max-rate", "0"),
            ("--warmup", "5"),
            ("--duration", "0s"),
            ("--duration", "2000m"),
            ("--load", "none"),
            ("--expect", "errors"),
        ] {
            assert!(run(&[name, value]).is_err(), "{name} {value}");
        }
    }
}
