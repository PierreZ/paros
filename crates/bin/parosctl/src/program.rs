//! The program `parosctl`, apart from its process: a network runtime, a
//! [`Client`] and a [`Universe`] on it, and one command. It takes the providers from its
//! caller, so a simulation runs the same program.

use std::fmt;
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::pin::pin;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use futures::future::{Either, select};
use moonpool_core::LocalTimeProvider;
use moonpool_rpc::{RpcConfig, RpcDriver, RpcProviders};
use paros_client::{Client, ClientError, Patience, Universe, WriteLimits, rpc_config};
use paros_journal_moonpool::JournalRpc;

use crate::terminal::Terminal;
use crate::{Cli, Command, CommandError, JournalCommand, NoNodes, misplaced, print_completion};

#[cfg(test)]
mod tests;

/// How long a person waits before the program says that it still works.
pub(crate) const SILENCE: Duration = Duration::from_secs(3);

/// How often the program looks at the time of the last progress.
const TICK: Duration = Duration::from_millis(250);

/// The address of a program that has none: a free port of this host.
const LOCAL: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);

/// Why a command failed.
#[derive(Debug)]
pub enum Error {
    /// The person named no node.
    NoNodes(NoNodes),
    /// The nodes cannot call the address of `--listen`.
    Listen(SocketAddr),
    /// The network of the program failed.
    Network(io::Error),
    /// The cell gave nothing in the time of `--timeout`.
    TimedOut {
        /// The time that it had.
        after: Duration,
        /// The command changes the cell: the change can be there.
        changes: bool,
    },
    /// The command failed.
    Command(CommandError),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoNodes(error) => error.fmt(f),
            Self::Listen(socket) => {
                write!(
                    f,
                    "--listen {socket} is not an address that a node can call"
                )
            }
            Self::Network(error) => write!(f, "the network failed: {error}"),
            Self::TimedOut { after, changes } => {
                write!(f, "the command has no result after {} s", after.as_secs())?;
                if *changes {
                    f.write_str(": it can still do what the command asked, or have done it")?;
                }
                Ok(())
            }
            Self::Command(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Listen(_) | Self::TimedOut { .. } => None,
            Self::NoNodes(error) => Some(error),
            Self::Network(error) => Some(error),
            Self::Command(error) => Some(error),
        }
    }
}

/// The exit status after a wrong command line, or a variable that no program
/// reads.
pub const USAGE: u8 = 2;

/// The JSON line for a line of the person that is wrong.
#[must_use]
pub fn usage(text: &str, hint: &str) -> String {
    let error = serde_json::json!({"code": "usage", "message": text, "hint": hint});
    format!("{}\n", serde_json::json!({ "error": error }))
}

/// What the program prints for a line that the parser of [`Cli`] refused, as JSON or
/// for a person.
#[must_use]
pub fn wrong_line(error: &clap::Error, json: bool) -> String {
    let text = error.to_string();
    let misplaced = misplaced(error);
    if !json {
        // The tip of clap is wrong for an option at a wrong place.
        return misplaced.map_or_else(
            || text.clone(),
            |hint| format!("{}\n{hint}\n", text.lines().next().unwrap_or_default()),
        );
    }
    if error.kind() == clap::error::ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand {
        return usage("a command is missing", text.trim_end());
    }
    // What is wrong, with the names and the tip of clap.
    let ends = ["\n\nUsage:", "\n\nFor more information"];
    let ends = ends.iter().filter_map(|end| text.find(end));
    let wrong = &text[..ends.min().unwrap_or(text.len())];
    let wrong = wrong.strip_prefix("error: ").unwrap_or(wrong);
    usage(
        wrong.trim_end(),
        misplaced.unwrap_or("See the options: --help"),
    )
}

impl Error {
    /// The exit status of a command that ends with this error.
    #[must_use]
    pub fn status(&self) -> u8 {
        if matches!(self, Self::NoNodes(_)) {
            USAGE
        } else {
            1
        }
    }

    /// The error for a program, for the command of `cli`.
    #[must_use]
    pub fn json(&self, cli: &Cli) -> serde_json::Value {
        let code = match self {
            Self::NoNodes(error) => error.code(),
            Self::Listen(_) => "listen",
            Self::Network(_) => "network",
            Self::TimedOut { .. } => "timed_out",
            Self::Command(error) => error.code(),
        };
        let mut error = serde_json::json!({
            "code": code,
            "message": self.to_string(),
            "hint": self.hint(cli),
        });
        if let Self::Command(command) = self {
            if let CommandError::NoJournal { near, .. } = command.cause() {
                error["did_you_mean"] = near.as_ref().map(ToString::to_string).into();
            }
            if let CommandError::AmongOthers { others, .. } = command {
                let others = others.iter();
                error["in_other_cells"] = others
                    .map(|(at, cell)| (at.to_string(), cell.to_string().into()))
                    .collect::<serde_json::Map<_, _>>()
                    .into();
            }
        }
        serde_json::json!({ "error": error })
    }

    /// What the program prints beside the answer when the command of `cli` ends
    /// with this error: the error and what to do now, or the JSON of both. It is
    /// `None` when the answer said it already.
    #[must_use]
    pub fn report(&self, cli: &Cli) -> Option<String> {
        if matches!(self, Self::Command(CommandError::NotAvailable)) {
            return None;
        }
        if cli.json {
            return Some(format!("{}\n", self.json(cli)));
        }
        let mut report = format!("Error: {self}\n");
        if let Some(hint) = self.hint(cli) {
            report.push_str(&hint);
            report.push('\n');
        }
        Some(report)
    }

    /// What the person can do now, for the command of `cli`.
    #[must_use]
    pub fn hint(&self, cli: &Cli) -> Option<String> {
        match self {
            Self::NoNodes(error) => Some(error.hint().to_owned()),
            Self::Command(CommandError::Client(ClientError::NoAnswer)) => {
                let nodes = cli.nodes().unwrap_or_default();
                let nodes: Vec<String> = nodes.iter().map(ToString::to_string).collect();
                let others = match cli.command.cell() {
                    Some(cell) if !cell.machines.is_empty() => "--cell or PAROS_CELL",
                    _ => "--universe or PAROS_UNIVERSE",
                };
                Some(format!(
                    "The command named these nodes: {}\nName others with {others}",
                    nodes.join(", ")
                ))
            }
            Self::Command(error) => error.hint(),
            Self::TimedOut { .. } => Some(
                "See what is wrong: parosctl status cell\nWait longer: --timeout SECONDS"
                    .to_owned(),
            ),
            Self::Listen(_) | Self::Network(_) => None,
        }
    }
}

/// A [`Terminal`] that knows when the command last printed, so that the time
/// of a slow reader of the output is not the time of the cell.
struct Watched<'a, T, C> {
    inner: &'a T,
    time: &'a C,
    /// The last progress, and whether the command is idle.
    state: Mutex<(Duration, bool)>,
}

impl<T: Terminal, C: LocalTimeProvider> Watched<'_, T, C> {
    fn state(&self) -> MutexGuard<'_, (Duration, bool)> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Ends when the command waited for the cell for the time `after`, with no
    /// progress. When it `speaks`, it tells the person after [`SILENCE`].
    async fn limit(&self, after: Duration, speaks: bool) {
        let mut told = !speaks;
        loop {
            let (last, idle) = *self.state();
            let silent = self.time.now().saturating_sub(last);
            if idle || silent < SILENCE {
                told = !speaks;
            }
            let left = after.saturating_sub(silent);
            if !idle {
                if left.is_zero() {
                    return;
                }
                if silent >= SILENCE && !told {
                    told = true;
                    let left = left.as_secs() + u64::from(left.subsec_nanos() > 0);
                    self.inner.note(&format!(
                        "No answer yet. The command waits {left} s more at most.\n"
                    ));
                }
            }
            let next = if idle { TICK } else { TICK.min(left) };
            if self.time.sleep(next).await.is_err() {
                return;
            }
        }
    }
}

impl<T: Terminal, C: LocalTimeProvider + Sync> Terminal for Watched<'_, T, C> {
    fn print(&self, text: &str) -> io::Result<()> {
        let printed = self.inner.print(text);
        self.state().0 = self.time.now();
        printed
    }

    fn note(&self, text: &str) {
        self.inner.note(text);
    }

    fn idle(&self, idle: bool) {
        *self.state() = (self.time.now(), idle);
    }

    fn person(&self) -> bool {
        self.inner.person()
    }

    fn poll_record(&self, context: &mut Context<'_>) -> Poll<Option<io::Result<Vec<u8>>>> {
        self.inner.poll_record(context)
    }
}

/// Runs the command of `cli`, and prints its answer on `terminal`.
///
/// The program listens, because a journal sends each answer as a packet to
/// the address of its client. A command ends when the cell gave nothing for
/// [`Cli::timeout`]. One call of the cell gives up before that, so that its
/// error says what did not answer.
///
/// # Errors
///
/// An [`Error`]. Its text is the one to print.
pub async fn run<P: RpcProviders>(
    providers: P,
    cli: &Cli,
    terminal: &impl Terminal,
) -> Result<(), Error> {
    if let Command::Completion { shell } = cli.command {
        return print_completion(shell, terminal, cli.json).map_err(Error::Command);
    }
    let nodes = cli.nodes().map_err(Error::NoNodes)?.to_vec();
    let listen = cli.reach.listen.unwrap_or(LOCAL);
    if listen.ip().is_unspecified() {
        return Err(Error::Listen(listen));
    }
    let config = rpc_config(WriteLimits::DEFAULT, RpcConfig::default());
    let at = listen.to_string();
    let runtime = RpcDriver::listen(providers.clone(), &at, config.clone());
    let (driver, rpc) = runtime.await.map_err(Error::Network)?;
    let me = rpc.address().unwrap_or(listen);
    let journals = JournalRpc::register(&rpc, &config)
        .map_err(|error| Error::Network(io::Error::other(error)))?;
    let after = cli.timeout;
    let patience = Patience {
        total: after.mul_f64(0.75),
        ..Patience::DEFAULT
    };
    let time = providers.time().clone();
    let universe = Universe::new(
        providers.clone(),
        rpc.clone(),
        journals.clone(),
        me,
        nodes.clone(),
        patience,
    );
    let near = Client::new(providers, rpc, journals, me, nodes, patience);
    if let Some(cell) = cli.command.cell().and_then(|cell| cell.cell_id) {
        // It fails only for a client that knows another cell, and this one is new.
        let _ = near.calls().keep_to(cell);
    }
    let terminal = Watched {
        inner: terminal,
        time: &time,
        state: Mutex::new((time.now(), false)),
    };
    let ended = async {
        match select(
            pin!(cli.command.run(&near, &universe, &terminal, cli.json)),
            pin!(driver.run()),
        )
        .await
        {
            Either::Left((printed, _)) => printed.map_err(Error::Command),
            Either::Right((error, _)) => Err(Error::Network(error)),
        }
    };
    // `status` says by itself what does not answer.
    let speaks = !matches!(cli.command, Command::Status { .. });
    let limit = terminal.limit(after, speaks);
    match select(pin!(ended), pin!(limit)).await {
        Either::Left((ended, _)) => ended,
        Either::Right(_) => Err(match &cli.command {
            Command::Journal(JournalCommand::Write { journal, .. }) => {
                Error::Command(CommandError::MaybeWritten(journal.clone()))
            }
            Command::Journal(
                JournalCommand::Claim { journal } | JournalCommand::Release { journal },
            ) => Error::Command(CommandError::MaybeDone(journal.clone())),
            command => Error::TimedOut {
                after,
                changes: command.changes(),
            },
        }),
    }
}
