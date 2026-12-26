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
//! and names in place of ids. [`data`] writes a journal, claims it and reads it.
//! [`show`] prints the roles of a journal. [`status`] holds the calls, the
//! rules and the text of `status`. [`terminal`] is what a command reads and
//! where it prints.

pub mod data;
pub mod program;
pub mod show;
pub mod status;
pub mod terminal;

use std::fmt::{self, Write as _};
use std::io;
use std::net::SocketAddr;
use std::str::FromStr;
use std::time::Duration;

use clap::{Args, Parser, Subcommand, ValueEnum};
use futures::future::join;
use moonpool_rpc::RpcProviders;
use paros_client::{
    CellId, Client, ClientError, Formed, InitError, JournalError, JournalName, ListedTenant,
    NamespacePath, Owner, TenantName, WriteLimits,
};
use paros_control::cell::Shape;

use crate::terminal::Terminal;

/// Works with the journals of a parosd cell.
#[derive(Clone, Debug, PartialEq, Eq, Parser)]
#[command(name = "parosctl", version)]
pub struct Cli {
    /// How to reach the cell.
    #[command(flatten)]
    pub reach: Reach,
    /// How long the command waits for the cell, in seconds, before it gives
    /// up.
    #[arg(
        long,
        global = true,
        env = "PAROS_TIMEOUT",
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
        required = true,
        value_parser = address
    )]
    pub machines: Vec<SocketAddr>,
    /// The id of the cell, as `parosctl status` prints it. With it, the command
    /// works with no other cell, also when --cell names the wrong machines.
    #[arg(long, global = true, env = "PAROS_CELL_ID", value_name = "ID")]
    pub cell_id: Option<CellId>,
    /// The address where the machines reach this command: a journal sends
    /// its answers there. The default is the address of this host on the
    /// network of the first machine, with a free port.
    #[arg(long, value_name = "IP:PORT", value_parser = address)]
    pub listen: Option<SocketAddr>,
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
    /// Print who writes a journal, its roles, the machines that the cell
    /// booked for each one, and which of these machines do not answer.
    Show {
        /// The journal, as in `acme/orders`.
        #[arg(value_name = "TENANT/JOURNAL")]
        journal: JournalPath,
    },
    /// Write records at the end of a journal.
    ///
    /// The records of the command line go in one write: all of them, or none.
    /// With none there, each line of the input is a record, as in
    /// `parosctl write acme/orders < FILE`: the lines that are there at the
    /// same time go in one write.
    ///
    /// The command fails while the journal is claimed.
    Write {
        /// The journal, as in `acme/orders`.
        #[arg(value_name = "TENANT/JOURNAL")]
        journal: JournalPath,
        /// The records, in order. Put `--` before one that starts with `-`.
        #[arg(value_name = "RECORD")]
        records: Vec<String>,
    },
    /// Claim a journal: `write` is refused, until `release`.
    ///
    /// The command takes the journal also from a program that claimed it, and
    /// that program is refused at its next write. A program that claims the
    /// journal after this command can write it.
    Claim {
        /// The journal, as in `acme/orders`.
        #[arg(value_name = "TENANT/JOURNAL")]
        journal: JournalPath,
    },
    /// Open a claimed journal to everyone.
    ///
    /// A program that claimed the journal and still runs is refused at its
    /// next write.
    Release {
        /// The journal, as in `acme/orders`.
        #[arg(value_name = "TENANT/JOURNAL")]
        journal: JournalPath,
    },
    /// Print the records of a journal, one on each line.
    ///
    /// A control character or a byte that is no UTF-8 is `\xNN`, and a
    /// backslash is `\\`.
    Read {
        /// The journal, as in `acme/orders`.
        #[arg(value_name = "TENANT/JOURNAL")]
        journal: JournalPath,
        /// Which records.
        #[command(flatten)]
        range: Range,
    },
    /// Print the state of the cell: its machines, its controller and its
    /// journals. The exit code is 0 when the cell is available.
    Status {
        /// Print each machine and each journal too.
        #[arg(value_enum)]
        details: Option<Details>,
    },
}

/// The records that [`Command::Read`] prints.
#[derive(Clone, Debug, Default, PartialEq, Eq, Args)]
pub struct Range {
    /// The position of the first record to print. The first record of a new
    /// journal is at position 0.
    #[arg(long, value_name = "POSITION")]
    pub from: Option<u64>,
    /// Print at most this many records.
    #[arg(long, value_name = "COUNT", value_parser = clap::value_parser!(u64).range(1..))]
    pub limit: Option<u64>,
    /// Print each new record when it comes, until Ctrl-C.
    #[arg(long, short)]
    pub follow: bool,
}

/// The word after [`Command::Status`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum Details {
    /// One line for each machine and one for each journal.
    Details,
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
    /// The tenant to create is there already.
    TenantExists(TenantName),
    /// The journal to create is there already.
    JournalExists(JournalPath),
    /// The cell has no such tenant.
    NoTenant(TenantName),
    /// The tenant has no such journal.
    NoJournal(JournalPath),
    /// The write of [`Command::Write`] has no answer.
    MaybeWritten,
    /// This line of the input is larger than one write.
    LineTooLarge(u64),
    /// [`Command::Claim`] or [`Command::Release`] has no answer.
    MaybeDone,
    /// [`Command::Write`] on a journal that is claimed.
    Claimed(JournalPath),
    /// The network of the program failed.
    Network(io::Error),
    /// The output takes no more text, or the input failed.
    Terminal(io::Error),
    /// [`Command::Status`] printed that the cell is not available, or that it
    /// is not known. The person needs no other text.
    NotAvailable,
}

impl CommandError {
    /// The error of a call on the journal `path`, with its names.
    pub(crate) fn of(error: ClientError, path: &JournalPath) -> Self {
        match error {
            ClientError::NameTaken => Self::JournalExists(path.clone()),
            ClientError::NotFound => Self::NoJournal(path.clone()),
            error => Self::of_tenant(error, &path.tenant),
        }
    }

    /// The error of a call on `tenant`, with its name.
    fn of_tenant(error: ClientError, tenant: &TenantName) -> Self {
        match error {
            ClientError::NameTaken => Self::TenantExists(tenant.clone()),
            ClientError::UnknownTenant => Self::NoTenant(tenant.clone()),
            // No command names a namespace: a person asked for the tenant.
            ClientError::UnknownNamespace if *tenant == TenantName::paros() => {
                Self::Client(ClientError::OfParos)
            }
            error => Self::Client(error),
        }
    }

    /// What the person can do now.
    #[must_use]
    pub fn hint(&self) -> Option<String> {
        const STATUS: &str = "`parosctl status' says what is wrong.";
        match self {
            Self::NoTenant(tenant) => {
                Some(format!("`parosctl tenant create {tenant}' creates it."))
            }
            Self::NoJournal(path) => Some(format!(
                "`parosctl list {}' gives the journals, and `parosctl create {path}' creates this one.",
                path.tenant
            )),
            Self::Client(ClientError::NotReady) => Some(format!(
                "{STATUS} `parosctl init' forms a cell of new machines. A new journal needs {} machines that answer.",
                Shape::CELL.least_machines()
            )),
            Self::Client(
                ClientError::OtherCell(_) | ClientError::Init(InitError::OtherCell(_)),
            ) => Some(
                "`--cell' or PAROS_CELL names the machines, and `--cell-id' or PAROS_CELL_ID \
                 names the cell. One of the two is wrong."
                    .to_owned(),
            ),
            Self::Client(ClientError::Init(InitError::WaitsFor(..))) => Some(
                "Name the machines of that cell, or start this machine again without \
                 `parosd --cell-id' and PAROS_CELL_ID."
                    .to_owned(),
            ),
            Self::Client(ClientError::Init(InitError::NoSuchCell(_))) => Some(
                "`parosctl init' without `--cell-id' and PAROS_CELL_ID forms a new cell."
                    .to_owned(),
            ),
            Self::Journal(JournalError::NoAnswer) => Some(STATUS.to_owned()),
            Self::MaybeWritten => Some(format!(
                "{STATUS} A `parosctl read' that shows the records ends the doubt."
            )),
            Self::MaybeDone => Some(
                "Look at `parosctl show' first: a second run stops whoever claimed the journal \
                 since."
                    .to_owned(),
            ),
            Self::Claimed(path) => Some(format!(
                "`parosctl release {path}' opens it to everyone, and stops whoever claimed it."
            )),
            _ => None,
        }
    }
}

impl fmt::Display for CommandError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Client(error) => error.fmt(f),
            Self::Journal(error) => error.fmt(f),
            Self::TenantExists(tenant) => write!(f, "the tenant `{tenant}' exists already"),
            Self::JournalExists(path) => write!(f, "the journal `{path}' exists already"),
            Self::NoTenant(tenant) => write!(f, "the cell has no tenant `{tenant}'"),
            Self::NoJournal(path) => write!(f, "the cell has no journal `{path}'"),
            Self::MaybeWritten => f.write_str(
                "the journal did not say that it took the records: they can be in it, now or later",
            ),
            Self::LineTooLarge(line) => write!(
                f,
                "line {line} of the input is larger than one write ({} bytes): \
                 it is not written, and no line after it",
                WriteLimits::DEFAULT.bytes
            ),
            Self::MaybeDone => f.write_str(
                "the journal did not answer: it can still do what the command asked, or have done it",
            ),
            Self::Claimed(path) => write!(
                f,
                "the journal `{path}' is claimed: the records are not in it"
            ),
            Self::Network(error) => write!(f, "the network failed: {error}"),
            Self::Terminal(error) => write!(f, "the input or the output failed: {error}"),
            Self::NotAvailable => f.write_str("the cell is not available"),
        }
    }
}

impl std::error::Error for CommandError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Client(error) => Some(error),
            Self::Journal(error) => Some(error),
            Self::TenantExists(_)
            | Self::JournalExists(_)
            | Self::NoTenant(_)
            | Self::NoJournal(_)
            | Self::LineTooLarge(_)
            | Self::MaybeWritten
            | Self::MaybeDone
            | Self::Claimed(_)
            | Self::NotAvailable => None,
            Self::Network(error) | Self::Terminal(error) => Some(error),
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
            | Self::Write { .. }
            | Self::Claim { .. }
            | Self::Release { .. } => true,
            Self::Tenant(TenantCommand::List)
            | Self::List { .. }
            | Self::Status { .. }
            | Self::Show { .. }
            | Self::Read { .. } => false,
        }
    }

    /// Runs the command, and prints its answer on `terminal`.
    ///
    /// # Errors
    ///
    /// [`CommandError`]
    pub async fn run<P: RpcProviders>(
        &self,
        client: &Client<P>,
        terminal: &impl Terminal,
    ) -> Result<(), CommandError> {
        let text = match self {
            Self::Init => formed(&client.init(WriteLimits::DEFAULT).await?),
            Self::Tenant(TenantCommand::Create { name }) => {
                let created = client.create_tenant(name).await;
                created.map_err(|error| CommandError::of_tenant(error, name))?;
                format!("The tenant `{name}' has been created\n")
            }
            Self::Tenant(TenantCommand::List) => {
                let tenants = client.tenants().await?;
                let names = numbered(of_people(&tenants));
                names.unwrap_or_else(|| {
                    terminal.note("The cell has no tenants\n");
                    String::new()
                })
            }
            Self::Create { journal } => {
                let tenant = client.namespace(NamespacePath::default_of(journal.tenant.clone()));
                let created = tenant.create(&journal.journal).await;
                created.map_err(|error| CommandError::of(error, journal))?;
                format!("The journal `{journal}' has been created\n")
            }
            Self::List { tenant } => {
                let journals = client
                    .namespace(NamespacePath::default_of(tenant.clone()))
                    .list()
                    .await;
                let journals = journals.map_err(|error| CommandError::of_tenant(error, tenant))?;
                let names = journals.iter().map(|(name, _)| format!("{tenant}/{name}"));
                numbered(names).unwrap_or_else(|| {
                    terminal.note(&format!("The tenant `{tenant}' has no journals\n"));
                    String::new()
                })
            }
            Self::Status { details } => {
                let report = status::report(&status::gather(client, status::FACTS).await);
                let text = match details {
                    Some(Details::Details) => status::print_details(&report),
                    None => status::print(&report),
                };
                terminal.print(&text).map_err(CommandError::Terminal)?;
                return if report.is_available() {
                    Ok(())
                } else {
                    Err(CommandError::NotAvailable)
                };
            }
            Self::Show { journal } => {
                let tenant = client.namespace(NamespacePath::default_of(journal.tenant.clone()));
                let described = tenant.describe(&journal.journal).await;
                let described = described.map_err(|error| CommandError::of(error, journal))?;
                let machines = described.machines().values().copied();
                let asked = status::who(client, machines);
                let (asked, writer) = join(asked, data::writer(client, &described)).await;
                show::show(journal, &described, writer, &asked)
            }
            Self::Write { journal, records } if records.is_empty() => {
                return data::write_input(client, terminal, journal).await;
            }
            Self::Write { journal, records } => {
                return data::write(client, terminal, journal, records).await;
            }
            Self::Claim { journal } => data::claim(client, journal).await?,
            Self::Release { journal } => data::release(client, journal).await?,
            Self::Read { journal, range } => {
                return data::read(client, terminal, journal, range).await;
            }
        };
        terminal.print(&text).map_err(CommandError::Terminal)
    }
}

/// The tenants of the persons, by name.
fn of_people(tenants: &[ListedTenant]) -> impl Iterator<Item = &TenantName> {
    let tenants = tenants.iter().filter(|one| one.owner == Owner::Person);
    tenants.map(|one| &one.name)
}

/// What [`Command::Init`] prints.
#[must_use]
pub fn formed(machines: &[(SocketAddr, Formed)]) -> String {
    let mut text = String::from("Machines:\n");
    for (socket, formed) in machines {
        let state = match formed {
            Formed::Ready => "ready",
            Formed::LostItsDisk => "a new machine since it lost its disk",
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

/// An address of a machine.
fn address(text: &str) -> Result<SocketAddr, String> {
    if text.is_empty() {
        return Err("no address is there: name a machine, as in 127.0.0.1:4501".to_owned());
    }
    let bad = |_| "an address is IP:PORT, as in 127.0.0.1:4501".to_owned();
    text.parse().map_err(bad)
}

fn tenant_name(text: &str) -> Result<TenantName, BadName> {
    TenantName::new(text).ok_or(BadName::Letters)
}
