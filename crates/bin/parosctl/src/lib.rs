//! **parosctl**: the command line of a parosd cell.
//!
//! ```text
//! $ parosctl --cell 10.0.1.1:4500,10.0.1.2:4500 create orders
//! The journal `orders' has been created
//! ```
//!
//! The library holds the commands and runs them on a [`Client`]. It opens no
//! socket: the program that does comes later. The output has the style of
//! `fdbcli`: short sections, one `name - value` on each line, and addresses
//! and names in place of ids.

use std::fmt::{self, Write as _};
use std::net::SocketAddr;

use clap::{Args, Parser, Subcommand};
use moonpool_rpc::RpcProviders;
use paros_client::{Client, ClientError, Description, JournalId, JournalName, MachineId};

/// Works with the journals of a parosd cell.
#[derive(Clone, Debug, PartialEq, Eq, Parser)]
#[command(name = "parosctl", disable_help_subcommand = true)]
pub struct Cli {
    /// How to reach the cell.
    #[command(flatten)]
    pub reach: Reach,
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
}

/// A command.
#[derive(Clone, Debug, PartialEq, Eq, Subcommand)]
pub enum Command {
    /// Create a journal. The command fails when the name is taken.
    Create {
        /// The name of the journal.
        #[arg(value_parser = name)]
        name: JournalName,
    },
    /// Print the name of each journal.
    List,
    /// Print the machines that the cell booked for a journal.
    Show {
        /// The name of the journal.
        #[arg(value_parser = name)]
        name: JournalName,
    },
}

impl Command {
    /// Runs the command, and answers the text to print.
    ///
    /// # Errors
    ///
    /// The error of the call.
    pub async fn run<P: RpcProviders>(&self, client: &Client<P>) -> Result<String, ClientError> {
        Ok(match self {
            Self::Create { name } => {
                client.create(name).await?;
                format!("The journal `{name}' has been created\n")
            }
            Self::List => list(&client.list().await?),
            Self::Show { name } => show(name, &client.describe(name).await?),
        })
    }
}

/// What [`Command::List`] prints.
#[must_use]
pub fn list(journals: &[(JournalName, JournalId)]) -> String {
    if journals.is_empty() {
        return "The cell has no journals\n".to_owned();
    }
    let mut text = String::new();
    for (n, (name, _)) in (1..).zip(journals) {
        writeln!(text, "  {n}. {name}").expect("a String takes every text");
    }
    text
}

/// What [`Command::Show`] prints.
#[must_use]
pub fn show(name: &JournalName, journal: &Description) -> String {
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

/// Why a text is not the name of a journal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct BadName;

impl fmt::Display for BadName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a name has 1 to 64 letters, digits, '-', '_' or '.'")
    }
}

impl std::error::Error for BadName {}

fn name(text: &str) -> Result<JournalName, BadName> {
    JournalName::new(text).ok_or(BadName)
}
