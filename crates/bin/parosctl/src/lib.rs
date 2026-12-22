//! **parosctl**: the command line of a parosd cell.
//!
//! ```text
//! $ parosctl --cell 10.0.1.1:4500,10.0.1.2:4500 create acme/orders
//! The journal `acme/orders' has been created
//! ```
//!
//! The library holds the commands and runs them on a [`Client`]. [`program`]
//! makes that client and runs one command. The output has the style of
//! `fdbcli`: short sections, one `name - value` on each line, and addresses
//! and names in place of ids. [`data`] writes a journal and reads it.
//! [`status`] holds the rules and the text of `status`; no command runs them
//! yet.

pub mod data;
pub mod program;
pub mod status;

use std::fmt::{self, Write as _};
use std::io;
use std::net::SocketAddr;
use std::str::FromStr;
use std::time::Duration;

use clap::{Args, Parser, Subcommand};
use moonpool_rpc::RpcProviders;
use paros_client::{
    Client, ClientError, Description, Formed, InitError, JournalError, JournalName, MachineId,
    TenantName, WriteLimits,
};

/// Works with the journals of a parosd cell.
#[derive(Clone, Debug, PartialEq, Eq, Parser)]
#[command(name = "parosctl", disable_help_subcommand = true)]
pub struct Cli {
    /// How to reach the cell.
    #[command(flatten)]
    pub reach: Reach,
    /// How long the command goes on, in seconds, before it gives up.
    #[arg(
        long,
        value_name = "SECONDS",
        default_value = "30",
        value_parser = seconds
    )]
    pub timeout: Duration,
    /// What to do.
    #[command(subcommand)]
    pub command: Command,
}

/// How to reach a cell.
#[derive(Clone, Debug, PartialEq, Eq, Args)]
pub struct Reach {
    /// Machines of the cell, with commas between them. One that answers is
    /// enough.
    #[arg(
        long = "cell",
        env = "PAROS_CELL",
        value_name = "IP:PORT",
        value_delimiter = ',',
        required = true
    )]
    pub machines: Vec<SocketAddr>,
    /// The address where the machines reach this command: a journal sends
    /// its answers there. Port 0 takes a free port.
    #[arg(long, value_name = "IP:PORT", default_value = "127.0.0.1:0")]
    pub listen: SocketAddr,
}

/// The name of a journal as a person types it: `tenant/journal`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JournalPath {
    /// The tenant.
    pub tenant: TenantName,
    /// The journal in the tenant.
    pub journal: JournalName,
}

impl fmt::Display for JournalPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.tenant, self.journal)
    }
}

impl FromStr for JournalPath {
    type Err = BadName;

    fn from_str(text: &str) -> Result<Self, BadName> {
        let (tenant, journal) = text.split_once('/').ok_or(BadName::NoTenant)?;
        Ok(Self {
            tenant: tenant_name(tenant)?,
            journal: JournalName::new(journal).ok_or(BadName::Letters)?,
        })
    }
}

/// A command.
#[derive(Clone, Debug, PartialEq, Eq, Subcommand)]
pub enum Command {
    /// Form a cell from new machines. Name every machine of it. Run the
    /// command again when it stopped in the middle.
    Init,
    /// Create or list the tenants.
    #[command(subcommand)]
    Tenant(TenantCommand),
    /// Create a journal. The command fails when the name is taken.
    Create {
        /// The journal, as in `acme/orders`.
        #[arg(value_name = "TENANT/JOURNAL")]
        journal: JournalPath,
    },
    /// Print the name of each journal of a tenant.
    List {
        /// The tenant.
        #[arg(value_parser = tenant_name)]
        tenant: TenantName,
    },
    /// Print the machines that the cell booked for a journal.
    Show {
        /// The journal, as in `acme/orders`.
        #[arg(value_name = "TENANT/JOURNAL")]
        journal: JournalPath,
    },
    /// Write records at the end of a journal, all of them or none.
    ///
    /// The command takes the place of the writer of the journal: a program
    /// that wrote it before is refused at its next write.
    Write {
        /// The journal, as in `acme/orders`.
        #[arg(value_name = "TENANT/JOURNAL")]
        journal: JournalPath,
        /// The records, in order. Put `--` before one that starts with `-`.
        #[arg(value_name = "RECORD", required = true)]
        records: Vec<String>,
    },
    /// Print the records of a journal, one on each line. A byte that is not
    /// printable ASCII is `\xNN`, and a backslash is `\\`.
    Read {
        /// The journal, as in `acme/orders`.
        #[arg(value_name = "TENANT/JOURNAL")]
        journal: JournalPath,
        /// The position of the first record to print. The first record of a
        /// new journal is at position 0.
        #[arg(long, value_name = "POSITION")]
        from: Option<u64>,
    },
}

/// A command on the tenants.
#[derive(Clone, Debug, PartialEq, Eq, Subcommand)]
pub enum TenantCommand {
    /// Create a tenant. The command fails when the name is taken.
    Create {
        /// The name of the tenant.
        #[arg(value_parser = tenant_name)]
        name: TenantName,
    },
    /// Print the name of each tenant.
    List,
}

/// Why a command failed. Its text is the one to print.
#[derive(Debug)]
pub enum CommandError {
    /// A call of the cell failed.
    Client(ClientError),
    /// A call of a journal failed.
    Journal(JournalError),
    /// The write of [`Command::Write`] has no answer.
    MaybeWritten,
    /// The network of the program failed.
    Network(io::Error),
}

impl fmt::Display for CommandError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Client(error) => error.fmt(f),
            Self::Journal(error) => error.fmt(f),
            Self::MaybeWritten => f.write_str(
                "the journal did not say that it took the records: they can be in it, now or later",
            ),
            Self::Network(error) => write!(f, "the network failed: {error}"),
        }
    }
}

impl std::error::Error for CommandError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Client(error) => Some(error),
            Self::Journal(error) => Some(error),
            Self::MaybeWritten => None,
            Self::Network(error) => Some(error),
        }
    }
}

impl From<ClientError> for CommandError {
    fn from(error: ClientError) -> Self {
        Self::Client(error)
    }
}

impl From<InitError> for CommandError {
    fn from(error: InitError) -> Self {
        Self::Client(error.into())
    }
}

impl From<JournalError> for CommandError {
    fn from(error: JournalError) -> Self {
        Self::Journal(error)
    }
}

impl Command {
    /// Whether the command changes the cell or a journal.
    #[must_use]
    pub fn changes(&self) -> bool {
        match self {
            Self::Init
            | Self::Tenant(TenantCommand::Create { .. })
            | Self::Create { .. }
            | Self::Write { .. } => true,
            Self::Tenant(TenantCommand::List)
            | Self::List { .. }
            | Self::Show { .. }
            | Self::Read { .. } => false,
        }
    }

    /// Runs the command, and answers the text to print.
    ///
    /// # Errors
    ///
    /// [`CommandError`]
    pub async fn run<P: RpcProviders>(&self, client: &Client<P>) -> Result<String, CommandError> {
        Ok(match self {
            Self::Init => formed(&client.init(WriteLimits::DEFAULT).await?),
            Self::Tenant(TenantCommand::Create { name }) => {
                client.create_tenant(name).await?;
                format!("The tenant `{name}' has been created\n")
            }
            Self::Tenant(TenantCommand::List) => {
                let tenants = client.tenants().await?;
                numbered(tenants.iter().map(|(name, _)| name))
                    .unwrap_or_else(|| "The cell has no tenants\n".to_owned())
            }
            Self::Create { journal } => {
                let tenant = client.tenant(journal.tenant.clone());
                tenant.create(&journal.journal).await?;
                format!("The journal `{journal}' has been created\n")
            }
            Self::List { tenant } => {
                let journals = client.tenant(tenant.clone()).list().await?;
                numbered(journals.iter().map(|(name, _)| format!("{tenant}/{name}")))
                    .unwrap_or_else(|| format!("The tenant `{tenant}' has no journals\n"))
            }
            Self::Show { journal } => {
                let tenant = client.tenant(journal.tenant.clone());
                show(journal, &tenant.describe(&journal.journal).await?)
            }
            Self::Write { journal, records } => data::write(client, journal, records).await?,
            Self::Read { journal, from } => data::read(client, journal, *from).await?,
        })
    }
}

/// What [`Command::Init`] prints.
#[must_use]
pub fn formed(machines: &[(SocketAddr, Formed)]) -> String {
    let mut text = String::from("Machines:\n");
    for (socket, formed) in machines {
        let state = match formed {
            Formed::Ready => "ready",
            Formed::LostItsDisk => "lost its disk, not in the cell",
        };
        let socket = socket.to_string();
        writeln!(text, "  {socket:<22} - {state}").expect("a String takes every text");
    }
    text.push_str("\nThe cell is ready\n");
    text
}

/// One line for each name, with its number, or `None` when there is no name.
#[must_use]
pub fn numbered(names: impl Iterator<Item = impl fmt::Display>) -> Option<String> {
    let mut text = String::new();
    for (n, name) in (1..).zip(names) {
        writeln!(text, "  {n}. {name}").expect("a String takes every text");
    }
    (!text.is_empty()).then_some(text)
}

/// What [`Command::Show`] prints.
#[must_use]
pub fn show(name: &JournalPath, journal: &Description) -> String {
    let booking = journal.booking();
    let at = |machines: Vec<&MachineId>| {
        let sockets = machines.iter().map(|on| journal.machines()[on].to_string());
        let sockets: Vec<String> = sockets.collect();
        if sockets.is_empty() {
            "none".to_owned()
        } else {
            sockets.join(", ")
        }
    };
    let lines = [
        ("Nodes", at(booking.nodes.members.values().collect())),
        ("Spare nodes", at(booking.nodes.spares.values().collect())),
        (
            "Matchmakers",
            at(booking.matchmakers.members.values().collect()),
        ),
        (
            "Spare matchmakers",
            at(booking.matchmakers.spares.values().collect()),
        ),
        ("Controllers", at(booking.controllers.values().collect())),
    ];
    let mut text = format!("Journal `{name}':\n");
    for (title, value) in lines {
        writeln!(text, "  {title:<22} - {value}").expect("a String takes every text");
    }
    text.push_str("\nThe cell booked these machines when it created the journal.\n");
    text
}

/// Why a text is no name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BadName {
    /// The name of a journal without its tenant.
    NoTenant,
    /// A letter that no name has, or too few or too many of them.
    Letters,
}

impl fmt::Display for BadName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::NoTenant => "a journal is named with its tenant, as in acme/orders",
            Self::Letters => "a name has 1 to 64 letters, digits, '-', '_' or '.'",
        })
    }
}

impl std::error::Error for BadName {}

/// A time limit: a whole number of seconds from 1 to one day.
fn seconds(text: &str) -> Result<Duration, String> {
    match text.parse() {
        Ok(seconds @ 1..=86_400) => Ok(Duration::from_secs(seconds)),
        _ => Err("a time limit is 1 to 86400 seconds".to_owned()),
    }
}

fn tenant_name(text: &str) -> Result<TenantName, BadName> {
    TenantName::new(text).ok_or(BadName::Letters)
}
