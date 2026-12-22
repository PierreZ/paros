//! The program `parosctl`, apart from its process: a network runtime, a
//! [`Client`] on it, and one command. It takes the providers from its
//! caller, so a simulation runs the same program.

use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::pin::pin;

use futures::future::{Either, select};
use moonpool_rpc::{RpcConfig, RpcDriver, RpcProviders};
use paros_client::{Client, Patience, WriteLimits, rpc_config};
use paros_journal_moonpool::JournalRpc;

use crate::{Cli, CommandError};

/// Why a command printed nothing.
#[derive(Debug)]
pub enum Error {
    /// The machines cannot call the address of `--listen`.
    Listen(SocketAddr),
    /// The network of the program failed.
    Network(io::Error),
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
            Self::Command(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Listen(_) => None,
            Self::Network(error) => Some(error),
            Self::Command(error) => Some(error),
        }
    }
}

/// Runs the command of `cli`, and answers the text to print.
///
/// The program listens, because a journal sends each answer as a packet to
/// the address of its client.
///
/// # Errors
///
/// An [`Error`]. Its text is the one to print.
pub async fn run<P: RpcProviders>(providers: P, cli: &Cli) -> Result<String, Error> {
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
    let client = Client::new(providers, rpc, journals, me, machines, Patience::DEFAULT);
    match select(pin!(cli.command.run(&client)), pin!(driver.run())).await {
        Either::Left((printed, _)) => printed.map_err(Error::Command),
        Either::Right((error, _)) => Err(Error::Network(error)),
    }
}
