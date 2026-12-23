//! The program `parosctl`, apart from its process: a network runtime, a
//! [`Client`] on it, and one command. It takes the providers from its
//! caller, so a simulation runs the same program.

use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::pin::pin;
use std::time::Duration;

use futures::future::{Either, select};
use moonpool_core::LocalTimeProvider;
use moonpool_rpc::{RpcConfig, RpcDriver, RpcProviders};
use paros_client::{Client, ClientError, Patience, WriteLimits, rpc_config};
use paros_journal_moonpool::JournalRpc;

use crate::terminal::Terminal;
use crate::{Cli, Command, CommandError};

/// How long a person waits before the program says that it still works.
const SILENCE: Duration = Duration::from_secs(3);

/// Why a command failed.
#[derive(Debug)]
pub enum Error {
    /// The machines cannot call the address of `--listen`.
    Listen(SocketAddr),
    /// The network of the program failed.
    Network(io::Error),
    /// The command did not end in the time of `--timeout`.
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
            Self::Listen(socket) => {
                write!(
                    f,
                    "--listen {socket} is not an address that a machine can call"
                )
            }
            Self::Network(error) => write!(f, "the network failed: {error}"),
            Self::TimedOut { after, changes } => {
                write!(f, "the command did not end in {} s", after.as_secs())?;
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
            Self::Network(error) => Some(error),
            Self::Command(error) => Some(error),
        }
    }
}

impl Error {
    /// What the person can do now, for the command of `cli`.
    #[must_use]
    pub fn hint(&self, cli: &Cli) -> Option<String> {
        match self {
            Self::Command(CommandError::Client(ClientError::NoAnswer)) => {
                let machines = cli.reach.machines.iter().map(ToString::to_string);
                let machines: Vec<String> = machines.collect();
                Some(format!(
                    "It asked {}. `--cell' or the variable PAROS_CELL names the machines.",
                    machines.join(", ")
                ))
            }
            Self::Command(error) => error.hint(),
            Self::TimedOut { .. } => Some(
                "`parosctl status' says what is wrong. `--timeout' gives more time.".to_owned(),
            ),
            Self::Listen(_) | Self::Network(_) => None,
        }
    }
}

/// Runs the command of `cli`, and prints its answer on `terminal`.
///
/// The program listens, because a journal sends each answer as a packet to
/// the address of its client. A command that is not done after
/// [`Cli::timeout`] ends there, except one that goes on until the person ends
/// it ([`Command::goes_on`]). One call of the cell gives up before that, so
/// that its error says what did not answer.
///
/// # Errors
///
/// An [`Error`]. Its text is the one to print.
pub async fn run<P: RpcProviders>(
    providers: P,
    cli: &Cli,
    terminal: &impl Terminal,
) -> Result<(), Error> {
    let listen = cli.reach.listen;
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
    let machines = cli.reach.machines.clone();
    let after = cli.timeout;
    let patience = Patience {
        total: after.mul_f64(0.75),
        ..Patience::DEFAULT
    };
    let time = providers.time().clone();
    let client = Client::new(providers, rpc, journals, me, machines, patience);
    let ended = async {
        match select(pin!(cli.command.run(&client, terminal)), pin!(driver.run())).await {
            Either::Left((printed, _)) => printed.map_err(Error::Command),
            Either::Right((error, _)) => Err(Error::Network(error)),
        }
    };
    if cli.command.goes_on() {
        return ended.await;
    }
    let limit = async {
        let left = after.saturating_sub(SILENCE);
        let _ = time.sleep(after.min(SILENCE)).await;
        if !left.is_zero() && !matches!(cli.command, Command::Status { .. }) {
            let left = left.as_secs();
            terminal.note(&format!(
                "No answer yet. The command goes on for {left} s at most.\n"
            ));
        }
        let _ = time.sleep(left).await;
    };
    match select(pin!(ended), pin!(limit)).await {
        Either::Left((ended, _)) => ended,
        Either::Right(_) if matches!(cli.command, Command::Write { .. }) => {
            Err(Error::Command(CommandError::MaybeWritten))
        }
        Either::Right(_) => Err(Error::TimedOut {
            after,
            changes: cli.command.changes(),
        }),
    }
}
