//! **parosctl**: the command line of a parosd cell.
//!
//! ```text
//! $ parosctl --universe 10.0.1.1:4500 journal create acme/default/orders
//! Journal acme/default/orders created on 5 nodes, survives the loss of 1 (17 ms)
//! ```
//!
//! The library holds the commands. One on a name finds the cell of its namespace with a
//! [`Universe`], and one on nodes asks the nodes that the person names, with a [`Client`].
//! [`program`] makes both and runs one command. Each line of the output names the
//! thing that it is about, by its name or its address and never by an id. [`data`] writes a journal, claims it and reads it.
//! Each command names its thing first, then what to do: `journal create`, `cell status`.
//! [`status`] holds the calls, the rules and the text of each `status`. [`terminal`] is what a command reads and
//! where it prints.

pub mod data;
pub mod history;
pub mod program;
pub mod status;
pub mod terminal;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::str::FromStr;
use std::time::Duration;

use clap::{Args, CommandFactory as _, Parser, Subcommand};
use clap_complete::Shell;
use moonpool_core::LocalTimeProvider as _;
use moonpool_rpc::RpcProviders;
use paros_client::{
    CellId, Client, ClientError, Formed, InitError, JournalError, JournalName, ListedNamespace,
    ListedTenant, NamespaceName, NamespacePath, Owner, TenantName, Universe, WriteLimits,
};
use paros_control::cell::Shape;
use paros_control::universe::Map;
use paros_protocol::{MachineOf, MachinesReply, MachinesRequest};
use serde_json::{Value as Json, json};

use crate::terminal::Terminal;

/// Works with a paros universe: its cells, nodes, tenants and journals
#[derive(Clone, Debug, PartialEq, Eq, Parser)]
#[command(name = "parosctl", version)]
pub struct Cli {
    /// How to reach the universe.
    #[command(flatten)]
    pub reach: Reach,
    /// Give up after this time with no progress
    #[arg(
        long,
        global = true,
        hide_env_values = true,
        env = "PAROS_TIMEOUT",
        value_name = "SECONDS",
        default_value = "30",
        value_parser = seconds
    )]
    pub timeout: Duration,
    /// Print JSON, errors too
    #[arg(long, global = true)]
    pub json: bool,
    /// What to do.
    #[command(subcommand)]
    pub command: Command,
}

/// How to reach a universe.
#[derive(Clone, Debug, Default, PartialEq, Eq, Args)]
pub struct Reach {
    /// Nodes to ask, of any cell, with commas between them: one that answers is enough
    #[arg(
        id = "universe",
        long,
        global = true,
        hide_env_values = true,
        env = "PAROS_UNIVERSE",
        value_name = "IP:PORT",
        value_delimiter = ',',
        value_parser = address
    )]
    pub machines: Vec<SocketAddr>,
    /// The address where the nodes reach this command
    ///
    /// A journal sends its answers there. The default is the address of this host on the
    /// network of the first node, with a free port.
    #[arg(long, global = true, value_name = "IP:PORT", value_parser = address)]
    pub listen: Option<SocketAddr>,
}

/// Which cell a command on nodes is for.
#[derive(Clone, Debug, Default, PartialEq, Eq, Args)]
pub struct CellReach {
    /// Nodes of the cell, with commas between them
    ///
    /// `cell init` needs every node of the new cell. The other commands need one that
    /// answers, and without --cell they ask the nodes of --universe.
    #[arg(
        id = "cell",
        long,
        hide_env_values = true,
        env = "PAROS_CELL",
        value_name = "IP:PORT",
        value_delimiter = ',',
        value_parser = address
    )]
    pub machines: Vec<SocketAddr>,
    /// The id of the cell, as `parosctl cell status` prints it
    ///
    /// With it, the command works with no other cell, also when the nodes are the wrong
    /// ones.
    #[arg(long, hide_env_values = true, env = "PAROS_CELL_ID", value_name = "ID")]
    pub cell_id: Option<CellId>,
}

impl Cli {
    /// The nodes to ask first.
    ///
    /// # Errors
    ///
    /// [`NoNodes`], when the person named none.
    pub fn nodes(&self) -> Result<&[SocketAddr], NoNodes> {
        let near = self.command.cell().map(|cell| cell.machines.as_slice());
        let any = self.reach.machines.as_slice();
        let (nodes, none) = match (&self.command, near) {
            (Command::Cell(CellCommand::Init(_)), near) => {
                (near.unwrap_or_default(), NoNodes::NewCell)
            }
            (_, Some([])) => (any, NoNodes::Cell),
            (_, Some(near)) => (near, NoNodes::Cell),
            (_, None) => (any, NoNodes::Universe),
        };
        if nodes.is_empty() {
            Err(none)
        } else {
            Ok(nodes)
        }
    }
}

/// What a person can do after the wrong line of `error`, when clap knows no better tip:
/// an option of a cell at a wrong place, or an action before its thing.
#[must_use]
pub fn misplaced(error: &clap::Error) -> Option<&'static str> {
    use clap::error::{ContextKind, ContextValue, ErrorKind};
    match (error.kind(), error.get(ContextKind::InvalidArg)) {
        (ErrorKind::UnknownArgument, Some(ContextValue::String(option)))
            if matches!(option.as_str(), "--cell" | "--cell-id") =>
        {
            Some(
                "--cell and --cell-id go after `cell init', `cell status', `cell history', `node list' or `node status'\n\
                 Every other command finds the cell itself: name any node with --universe",
            )
        }
        (ErrorKind::InvalidSubcommand, _) => {
            let Some(ContextValue::String(word)) = error.get(ContextKind::InvalidSubcommand) else {
                return None;
            };
            // Only a word in the place of the thing: after a thing, clap lists its actions.
            let usage = error.get(ContextKind::Usage).map(ToString::to_string);
            let is_first =
                usage.is_some_and(|usage| usage.contains("parosctl [OPTIONS] <COMMAND>"));
            let is_action = Cli::command().get_subcommands().any(|thing| {
                thing
                    .get_subcommands()
                    .any(|action| action.get_name() == word)
            });
            (is_first && is_action).then_some(
                "The thing goes first, then what to do with it, as in `parosctl cell status'\n\
                 See the things: parosctl --help",
            )
        }
        _ => None,
    }
}

/// The person did not say where the command goes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NoNodes {
    /// The command forms a cell.
    NewCell,
    /// The command is about a cell or a node.
    Cell,
    /// The command is about a name.
    Universe,
}

impl NoNodes {
    /// What the person can do now.
    #[must_use]
    pub fn hint(self) -> &'static str {
        match self {
            Self::NewCell => {
                "Name every node of it: parosctl cell init --cell 127.0.0.1:4501,127.0.0.1:4502,..."
            }
            Self::Cell => {
                "Name a node of it with --cell, as in --cell 127.0.0.1:4501\n\
                 Or a node of the universe for every command: export PAROS_UNIVERSE=127.0.0.1:4501"
            }
            Self::Universe => {
                "Name any node of it with --universe, as in --universe 127.0.0.1:4501\n\
                 Or for every command: export PAROS_UNIVERSE=127.0.0.1:4501"
            }
        }
    }

    /// The name of this error for a program.
    #[must_use]
    pub fn code(self) -> &'static str {
        match self {
            Self::NewCell | Self::Cell => "no_cell",
            Self::Universe => "no_universe",
        }
    }
}

impl fmt::Display for NoNodes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::NewCell => "which nodes form the cell? None is named",
            Self::Cell => "which cell? No node of it is named",
            Self::Universe => "which universe? No node of it is named",
        })
    }
}

impl std::error::Error for NoNodes {}

/// The name of a journal as a person types it: `tenant/namespace/journal`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct JournalPath {
    /// The tenant and its namespace.
    pub of: NamespacePath,
    /// The journal in the namespace.
    pub journal: JournalName,
}

impl JournalPath {
    /// Whether paros keeps this journal for itself: a person only reads it.
    pub(crate) fn is_own(&self) -> bool {
        self.of.tenant == TenantName::paros()
    }
}

impl fmt::Display for JournalPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.of, self.journal)
    }
}

impl FromStr for JournalPath {
    type Err = BadName;

    fn from_str(text: &str) -> Result<Self, BadName> {
        let names: Vec<&str> = text.split('/').collect();
        let (tenant, namespace, journal) = match names[..] {
            [tenant, namespace, journal] => (tenant, namespace, journal),
            [tenant, journal] => {
                let meant = format!("{tenant}/{}/{journal}", NamespaceName::default());
                let meant: Option<JournalPath> = meant.parse().ok();
                let meant = meant.filter(|path| !path.is_own()).map(Box::new);
                return Err(BadName::NotThree { meant });
            }
            _ => return Err(BadName::NotThree { meant: None }),
        };
        Ok(Self {
            of: namespace_path(&format!("{tenant}/{namespace}"))?,
            journal: JournalName::new(journal).ok_or(BadName::Letters)?,
        })
    }
}

/// A command: a thing, then what to do with it.
#[derive(Clone, Debug, PartialEq, Eq, Subcommand)]
pub enum Command {
    /// Show the health of the universe
    #[command(subcommand)]
    Universe(UniverseCommand),
    /// Form, list and check cells
    #[command(subcommand)]
    Cell(CellCommand),
    /// List and check the nodes of a cell
    #[command(subcommand)]
    Node(NodeCommand),
    /// Create, list and check tenants
    #[command(subcommand)]
    Tenant(TenantCommand),
    /// Create, list and check the namespaces of a tenant
    #[command(subcommand)]
    Namespace(NamespaceCommand),
    /// Create, list, write, read and check journals
    #[command(subcommand)]
    Journal(JournalCommand),
    /// Print the completion of a shell, for its start file
    ///
    /// For bash: `source <(parosctl completion bash)`. It needs no cell.
    Completion {
        /// The shell.
        shell: Shell,
    },
}

/// The text that makes `shell` complete the commands of `parosctl`.
#[must_use]
pub fn completion(shell: Shell) -> String {
    let mut text = Vec::new();
    clap_complete::generate(shell, &mut Cli::command(), "parosctl", &mut text);
    String::from_utf8_lossy(&text).into_owned()
}

/// Prints the answer of [`Command::Completion`], which needs no cell.
pub(crate) fn print_completion(
    shell: Shell,
    terminal: &impl Terminal,
    json: bool,
) -> Result<(), CommandError> {
    let script = completion(shell);
    let text = if json {
        format!(
            "{}\n",
            json!({"shell": shell.to_string(), "script": script})
        )
    } else {
        script
    };
    terminal.print(&text).map_err(CommandError::Terminal)
}

/// A command on the universe.
#[derive(Clone, Debug, PartialEq, Eq, Subcommand)]
pub enum UniverseCommand {
    /// Show the health of every cell
    ///
    /// The exit code is 0 when the universe is available.
    Status,
}

/// A command on a cell.
#[derive(Clone, Debug, PartialEq, Eq, Subcommand)]
pub enum CellCommand {
    /// Form a cell from new nodes
    ///
    /// `--cell` names every node of it. Run the command again when it stopped
    /// in the middle.
    Init(CellReach),
    /// List the cells of the universe
    List,
    /// Show the health of the nodes and the journals of the cell
    ///
    /// The exit code is 0 when the cell is available.
    Status(CellReach),
    /// Show what the cell decided: the nodes that joined, what it created, and each role
    /// that it moved, with the reason
    ///
    /// The oldest decision comes first. The cell keeps the ones since its last checkpoint.
    History(CellReach),
}

/// A command on the nodes of a cell.
#[derive(Clone, Debug, PartialEq, Eq, Subcommand)]
pub enum NodeCommand {
    /// List the nodes of the cell
    List(CellReach),
    /// Show the health of one node, and its roles in each journal
    ///
    /// The exit code is 0 when the node is up.
    Status {
        /// The address of the node.
        #[arg(value_name = "IP:PORT", value_parser = address)]
        node: SocketAddr,
        /// Its cell.
        #[command(flatten)]
        cell: CellReach,
    },
}

/// A command on the journals.
#[derive(Clone, Debug, PartialEq, Eq, Subcommand)]
pub enum JournalCommand {
    /// Create a journal
    Create {
        /// The journal, as in `acme/default/orders`.
        #[arg(value_name = "TENANT/NAMESPACE/JOURNAL")]
        journal: JournalPath,
    },
    /// List the journals of a tenant, or of one of its namespaces
    List {
        /// The tenant, as in `acme`, or one namespace of it, as in `acme/billing`.
        #[arg(value_name = "TENANT[/NAMESPACE]", value_parser = journals_of_text)]
        of: JournalsOf,
    },
    /// Write records at the end of a journal
    ///
    /// The records of the command line go in one write: all of them, or none.
    /// With none there, each line of the input is a record, as in
    /// `parosctl journal write acme/default/orders < FILE`.
    ///
    /// The command fails while the journal is claimed.
    Write {
        /// The journal, as in `acme/default/orders`.
        #[arg(value_name = "TENANT/NAMESPACE/JOURNAL")]
        journal: JournalPath,
        /// The records, in order. Put `--` before one that starts with `-`.
        #[arg(value_name = "RECORD")]
        records: Vec<String>,
    },
    /// Claim a journal: `journal write` is refused until a release
    ///
    /// The command takes the journal also from a program that claimed it, and
    /// that program is refused at its next write. A program that claims the
    /// journal after this command can write it.
    Claim {
        /// The journal, as in `acme/default/orders`.
        #[arg(value_name = "TENANT/NAMESPACE/JOURNAL")]
        journal: JournalPath,
    },
    /// Open a claimed journal to everyone
    ///
    /// A program that claimed the journal and still runs is refused at its
    /// next write.
    Release {
        /// The journal, as in `acme/default/orders`.
        #[arg(value_name = "TENANT/NAMESPACE/JOURNAL")]
        journal: JournalPath,
    },
    /// Read the records of a journal
    ///
    /// A terminal gets the position of each record too. A pipe gets the
    /// records only, one on each line. A control character or a byte that is
    /// no UTF-8 is `\xNN`, and a backslash is `\\`.
    Read {
        /// The journal, as in `acme/default/orders`.
        #[arg(value_name = "TENANT/NAMESPACE/JOURNAL")]
        journal: JournalPath,
        /// Which records.
        #[command(flatten)]
        range: Range,
    },
    /// Show the health of a journal, and the nodes of each role
    ///
    /// The exit code is 0 when the journal is available.
    Status {
        /// The journal, as in `acme/default/orders`.
        #[arg(value_name = "TENANT/NAMESPACE/JOURNAL")]
        journal: JournalPath,
    },
}

/// What a `status` command is about ([`Command::level`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Level {
    /// Every cell
    Universe,
    /// The nodes and the journals of the cell
    Cell(CellReach),
    /// One node, and its roles in each journal
    Node {
        /// The address of the node.
        node: SocketAddr,
        /// Its cell.
        cell: CellReach,
    },
    /// One tenant, and its journals
    Tenant {
        /// The tenant.
        tenant: TenantName,
    },
    /// One namespace, and its journals
    Namespace {
        /// The namespace.
        namespace: NamespacePath,
    },
    /// One journal, and the nodes of each role
    Journal {
        /// The journal.
        journal: JournalPath,
    },
}

/// Whose journals [`JournalCommand::List`] prints.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum JournalsOf {
    /// Every namespace of a tenant.
    Tenant(TenantName),
    /// One namespace.
    Namespace(NamespacePath),
}

/// [`JournalsOf`] as a person types it: `tenant` or `tenant/namespace`.
fn journals_of_text(text: &str) -> Result<JournalsOf, BadName> {
    if text.contains('/') {
        namespace_path(text).map(JournalsOf::Namespace)
    } else {
        tenant_name(text).map(JournalsOf::Tenant)
    }
}

/// The records that [`JournalCommand::Read`] prints.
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

/// A command on the tenants.
#[derive(Clone, Debug, PartialEq, Eq, Subcommand)]
pub enum TenantCommand {
    /// Create a tenant
    Create {
        /// The name of the tenant.
        #[arg(value_parser = tenant_name)]
        name: TenantName,
    },
    /// List the tenants
    List,
    /// Show the health of one tenant, and its journals
    ///
    /// The exit code is 0 when the tenant is available.
    Status {
        /// The tenant.
        #[arg(value_parser = tenant_name)]
        tenant: TenantName,
    },
}

/// A command on the namespaces.
#[derive(Clone, Debug, PartialEq, Eq, Subcommand)]
pub enum NamespaceCommand {
    /// Create a namespace in a tenant
    Create {
        /// The namespace, as in `acme/billing`.
        #[arg(value_name = "TENANT/NAMESPACE", value_parser = namespace_path)]
        namespace: NamespacePath,
    },
    /// List the namespaces of a tenant
    List {
        /// The tenant.
        #[arg(value_parser = tenant_name)]
        tenant: TenantName,
    },
    /// Show the health of one namespace, and its journals
    ///
    /// The exit code is 0 when the namespace is available.
    Status {
        /// The namespace, as in `acme/default`.
        #[arg(value_name = "TENANT/NAMESPACE", value_parser = namespace_path)]
        namespace: NamespacePath,
    },
}

/// Why a command failed. Its text is the one to print.
#[derive(Debug)]
pub enum CommandError {
    /// A call of the cell failed.
    Client(ClientError),
    /// A call of this journal failed.
    Journal(Box<JournalPath>, JournalError),
    /// The tenant to create is there already.
    TenantExists(TenantName),
    /// The namespace to create is there already.
    NamespaceExists(NamespacePath),
    /// The journal to create is there already.
    JournalExists(JournalPath),
    /// The cell has no such tenant.
    NoTenant(TenantName),
    /// The tenant has no such namespace.
    NoNamespace(NamespacePath),
    /// The namespace has no such journal.
    NoJournal {
        /// The name that the person gave.
        path: JournalPath,
        /// The journal of the namespace with the nearest name.
        near: Option<Box<JournalPath>>,
    },
    /// The cell has no node at this address.
    NoNode(SocketAddr),
    /// The state of the cell is not known well enough to answer.
    Unknown(&'static str),
    /// `error`, from a list of nodes where other cells have some addresses.
    AmongOthers {
        /// What the cell answered.
        error: Box<Self>,
        /// These addresses, each with its cell.
        others: BTreeMap<SocketAddr, CellId>,
    },
    /// The write to this journal has no answer.
    MaybeWritten(JournalPath),
    /// The claim or the release of this journal has no answer.
    MaybeDone(JournalPath),
    /// The write to this journal is refused, because the journal is claimed.
    Claimed(JournalPath),
    /// This line of the input is larger than one write.
    LineTooLarge(u64),
    /// The network of the program failed.
    Network(io::Error),
    /// The output takes no more text, or the input failed.
    Terminal(io::Error),
    /// A `status` command ([`Command::level`]) printed that the cell is not available, or that it
    /// is not known. The person needs no other text.
    NotAvailable,
}

impl CommandError {
    /// The error of a call on the journal `path`, with its names.
    pub(crate) fn of(error: ClientError, path: &JournalPath) -> Self {
        match error {
            ClientError::NameTaken => Self::JournalExists(path.clone()),
            ClientError::NotFound => Self::NoJournal {
                path: path.clone(),
                near: None,
            },
            error => Self::of_namespace(error, &path.of),
        }
    }

    /// The error of a call on the namespace `path`, with its names.
    fn of_namespace(error: ClientError, path: &NamespacePath) -> Self {
        match error {
            ClientError::NameTaken => Self::NamespaceExists(path.clone()),
            ClientError::UnknownNamespace => Self::NoNamespace(path.clone()),
            error => Self::of_tenant(error, &path.tenant),
        }
    }

    /// The error of a call on `tenant`, with its name.
    fn of_tenant(error: ClientError, tenant: &TenantName) -> Self {
        match error {
            ClientError::NameTaken => Self::TenantExists(tenant.clone()),
            ClientError::UnknownTenant => Self::NoTenant(tenant.clone()),
            error => Self::Client(error),
        }
    }

    /// The error itself, without the addresses of other cells.
    #[must_use]
    pub fn cause(&self) -> &Self {
        match self {
            Self::AmongOthers { error, .. } => error.cause(),
            error => error,
        }
    }

    fn cause_mut(&mut self) -> &mut Self {
        match self {
            Self::AmongOthers { error, .. } => error.cause_mut(),
            error => error,
        }
    }

    /// The name of this error for a program.
    #[must_use]
    pub fn code(&self) -> &'static str {
        match self {
            Self::Client(ClientError::NoAnswer) => "cell_no_answer",
            Self::Client(ClientError::NotReady) => "cell_not_ready",
            Self::Client(
                ClientError::OtherCell(_) | ClientError::Init(InitError::OtherCell(_)),
            ) => "other_cell",
            Self::Client(_) => "cell",
            Self::Journal(_, JournalError::NoAnswer) => "journal_no_answer",
            Self::Journal(_, JournalError::Busy) => "journal_busy",
            Self::Journal(_, JournalError::Trimmed(_)) => "records_gone",
            Self::Journal(..) => "journal",
            Self::TenantExists(_) => "tenant_exists",
            Self::NamespaceExists(_) => "namespace_exists",
            Self::JournalExists(_) => "journal_exists",
            Self::NoTenant(_) => "tenant_not_found",
            Self::NoNamespace(_) => "namespace_not_found",
            Self::NoJournal { .. } => "journal_not_found",
            Self::NoNode(_) => "node_not_found",
            Self::Unknown(_) => "unknown",
            Self::AmongOthers { error, .. } => error.code(),
            Self::MaybeWritten(_) => "maybe_written",
            Self::MaybeDone(_) => "maybe_done",
            Self::Claimed(_) => "journal_claimed",
            Self::LineTooLarge(_) => "line_too_large",
            Self::Network(_) => "network",
            Self::Terminal(_) => "input_or_output",
            Self::NotAvailable => "not_available",
        }
    }

    /// What the person can do now.
    #[must_use]
    pub fn hint(&self) -> Option<String> {
        const STATUS: &str = "See what is wrong: parosctl cell status";
        match self {
            Self::NoTenant(tenant) => Some(format!(
                "See all: parosctl tenant list\nCreate it: parosctl tenant create {tenant}"
            )),
            Self::NoNamespace(path) => {
                let all = format!("See all: parosctl namespace list {}", path.tenant);
                // Nobody creates a namespace in the tenant of paros.
                if path.tenant == TenantName::paros() {
                    return Some(all);
                }
                Some(format!(
                    "{all}\nCreate it: parosctl namespace create {path}"
                ))
            }
            Self::NoJournal { path, near } => {
                let near = near.as_ref();
                let near = near.map(|near| format!("Did you mean {near}?\n"));
                Some(format!(
                    "{}See all: parosctl journal list {}",
                    near.unwrap_or_default(),
                    path.of.tenant
                ))
            }
            Self::NoNode(_) => Some("See all: parosctl cell status".to_owned()),
            Self::AmongOthers { error, others } => {
                let others = others.iter();
                let lines = others.map(|(at, cell)| status::in_other_cell(*at, *cell));
                let lines: Vec<String> = lines.chain(error.hint()).collect();
                Some(lines.join("\n"))
            }
            Self::Unknown(_) | Self::Journal(_, JournalError::NoAnswer) => Some(STATUS.to_owned()),
            Self::Client(ClientError::NotReady) => Some(format!(
                "{STATUS}\nForm a cell of new nodes: parosctl cell init\nA new journal needs {} nodes that are up.",
                Shape::CELL.least_machines()
            )),
            Self::Client(
                ClientError::OtherCell(_) | ClientError::Init(InitError::OtherCell(_)),
            ) => Some(
                "--cell or PAROS_CELL names the nodes, and --cell-id or PAROS_CELL_ID names the \
                 cell: one of the two is wrong"
                    .to_owned(),
            ),
            Self::Client(ClientError::Init(InitError::WaitsFor(..))) => Some(
                "Name the nodes of that cell\n\
                 Or start parosd on this node again without --cell-id and PAROS_CELL_ID"
                    .to_owned(),
            ),
            Self::Client(ClientError::Init(InitError::NoSuchCell(_))) => Some(
                "Form a new cell, without --cell-id and PAROS_CELL_ID: parosctl cell init"
                    .to_owned(),
            ),
            Self::MaybeWritten(path) => Some(format!(
                "{STATUS}\nLook for the records: parosctl journal read {path}"
            )),
            // A second run stops whoever claimed the journal since.
            Self::MaybeDone(path) => Some(look_first(path)),
            Self::Journal(path, JournalError::Busy) => Some(look_first(path)),
            Self::Claimed(path) => Some(format!(
                "Open it to everyone, and stop whoever claimed it: parosctl journal release {path}"
            )),
            _ => None,
        }
    }
}

/// The next step after a claim or a release that is not known to be done.
fn look_first(path: &JournalPath) -> String {
    format!("See who writes it before you try again: parosctl journal status {path}")
}

impl fmt::Display for CommandError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Client(error) => error.fmt(f),
            Self::Journal(path, error) => write!(f, "journal {path}: {error}"),
            Self::TenantExists(tenant) => write!(f, "tenant {tenant} exists already"),
            Self::NamespaceExists(path) => write!(f, "namespace {path} exists already"),
            Self::JournalExists(path) => write!(f, "journal {path} exists already"),
            Self::NoTenant(tenant) => write!(f, "tenant {tenant} does not exist"),
            Self::NoNamespace(path) => write!(f, "namespace {path} does not exist"),
            Self::NoJournal { path, .. } => write!(f, "journal {path} does not exist"),
            Self::NoNode(node) => write!(f, "the cell has no node {node}"),
            Self::Unknown(what) => write!(f, "nobody could say {what}"),
            Self::AmongOthers { error, .. } => error.fmt(f),
            Self::MaybeWritten(path) => write!(
                f,
                "journal {path} did not say that it took the records: they can be in it, now or later"
            ),
            Self::MaybeDone(path) => write!(
                f,
                "journal {path} did not answer: it can still do what the command asked, or have done it"
            ),
            Self::Claimed(path) => {
                write!(f, "journal {path} is claimed: these records are not in it")
            }
            Self::LineTooLarge(line) => write!(
                f,
                "line {line} of the input is larger than one write ({} bytes): \
                 it is not written, and no line after it",
                WriteLimits::DEFAULT.bytes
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
            Self::Journal(_, error) => Some(error),
            Self::TenantExists(_)
            | Self::NamespaceExists(_)
            | Self::JournalExists(_)
            | Self::NoTenant(_)
            | Self::NoNamespace(_)
            | Self::NoJournal { .. }
            | Self::NoNode(_)
            | Self::Unknown(_)
            | Self::LineTooLarge(_)
            | Self::MaybeWritten(_)
            | Self::MaybeDone(_)
            | Self::Claimed(_)
            | Self::NotAvailable => None,
            Self::Network(error) | Self::Terminal(error) => Some(error),
            Self::AmongOthers { error, .. } => error.source(),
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

/// The answer of a command, for a person and for a program.
pub struct Answer {
    /// The text for a person.
    pub text: String,
    /// The same facts for a program.
    pub json: Json,
}

impl Answer {
    /// Whether the text says that a fact is not known. Each such line of a `status`
    /// says "unknown", "Nobody could", "no answer yet" or "not answer here", and no name of a journal has a
    /// space.
    #[must_use]
    pub fn has_unknown(&self) -> bool {
        let mut words = (self.text).split(|c: char| c.is_whitespace() || "(),:;".contains(c));
        let says = ["Nobody could ", "no answer yet", "not answer here"];
        says.iter().any(|says| self.text.contains(says)) || words.any(|word| word == "unknown")
    }
}

/// What a command runs with, beside the cell.
pub(crate) struct Out<'a, T> {
    pub(crate) terminal: &'a T,
    /// The time of the runtime.
    pub(crate) now: &'a (dyn Fn() -> Duration + Sync),
    /// Whether the answers are JSON.
    pub(crate) json: bool,
}

impl<T: Terminal> Out<'_, T> {
    pub(crate) fn clock(&self) -> Duration {
        (self.now)()
    }

    /// Prints one answer.
    pub(crate) fn say(&self, answer: &Answer) -> Result<(), CommandError> {
        let printed = if self.json {
            self.terminal.print(&format!("{}\n", answer.json))
        } else {
            self.terminal.print(&answer.text)
        };
        printed.map_err(CommandError::Terminal)
    }
}

impl Command {
    /// Whether the command changes the cell or a journal.
    #[must_use]
    pub fn changes(&self) -> bool {
        match self {
            Self::Cell(CellCommand::Init(_))
            | Self::Tenant(TenantCommand::Create { .. })
            | Self::Namespace(NamespaceCommand::Create { .. })
            | Self::Journal(
                JournalCommand::Create { .. }
                | JournalCommand::Write { .. }
                | JournalCommand::Claim { .. }
                | JournalCommand::Release { .. },
            ) => true,
            Self::Universe(_)
            | Self::Cell(CellCommand::List | CellCommand::Status(_) | CellCommand::History(_))
            | Self::Node(_)
            | Self::Tenant(TenantCommand::List | TenantCommand::Status { .. })
            | Self::Namespace(NamespaceCommand::List { .. } | NamespaceCommand::Status { .. })
            | Self::Journal(
                JournalCommand::List { .. }
                | JournalCommand::Read { .. }
                | JournalCommand::Status { .. },
            )
            | Self::Completion { .. } => false,
        }
    }

    /// What the command asks the `status` of. `None`: it is no `status`.
    #[must_use]
    pub fn level(&self) -> Option<Level> {
        let level = match self {
            Self::Universe(UniverseCommand::Status) => Level::Universe,
            Self::Cell(CellCommand::Status(cell)) => Level::Cell(cell.clone()),
            Self::Node(NodeCommand::Status { node, cell }) => Level::Node {
                node: *node,
                cell: cell.clone(),
            },
            Self::Tenant(TenantCommand::Status { tenant }) => Level::Tenant {
                tenant: tenant.clone(),
            },
            Self::Namespace(NamespaceCommand::Status { namespace }) => Level::Namespace {
                namespace: namespace.clone(),
            },
            Self::Journal(JournalCommand::Status { journal }) => Level::Journal {
                journal: journal.clone(),
            },
            _ => return None,
        };
        Some(level)
    }

    /// The cell that the command names. `None`: the command is on a name, or on the
    /// whole universe.
    #[must_use]
    pub fn cell(&self) -> Option<&CellReach> {
        match self {
            Self::Cell(
                CellCommand::Init(cell) | CellCommand::Status(cell) | CellCommand::History(cell),
            )
            | Self::Node(NodeCommand::List(cell) | NodeCommand::Status { cell, .. }) => Some(cell),
            Self::Universe(_)
            | Self::Cell(CellCommand::List)
            | Self::Tenant(_)
            | Self::Namespace(_)
            | Self::Journal(_)
            | Self::Completion { .. } => None,
        }
    }

    /// The namespace that the command is about: it runs in the cell of it.
    fn namespace(&self) -> Option<NamespacePath> {
        match self {
            Self::Tenant(
                TenantCommand::Create { name: tenant } | TenantCommand::Status { tenant },
            )
            | Self::Namespace(NamespaceCommand::List { tenant })
            | Self::Journal(JournalCommand::List {
                of: JournalsOf::Tenant(tenant),
            }) => Some(NamespacePath::default_of(tenant.clone())),
            Self::Journal(JournalCommand::List {
                of: JournalsOf::Namespace(namespace),
            })
            | Self::Namespace(
                NamespaceCommand::Create { namespace } | NamespaceCommand::Status { namespace },
            ) => Some(namespace.clone()),
            Self::Journal(
                JournalCommand::Create { journal }
                | JournalCommand::Write { journal, .. }
                | JournalCommand::Claim { journal }
                | JournalCommand::Release { journal }
                | JournalCommand::Read { journal, .. }
                | JournalCommand::Status { journal },
            ) => Some(journal.of.clone()),
            Self::Universe(_)
            | Self::Cell(_)
            | Self::Node(_)
            | Self::Tenant(TenantCommand::List)
            | Self::Completion { .. } => None,
        }
    }

    /// Runs the command, and prints its answer on `terminal`, as JSON when
    /// `json` says so. `near` asks the nodes that the person named, and `universe`
    /// finds the cell of a namespace.
    ///
    /// # Errors
    ///
    /// [`CommandError`]
    pub async fn run<P: RpcProviders>(
        &self,
        near: &Client<P>,
        universe: &Universe<P>,
        terminal: &impl Terminal,
        json: bool,
    ) -> Result<(), CommandError> {
        let time = near.calls().providers().time();
        let now = || time.now();
        let out = &Out {
            terminal,
            now: &now,
            json,
        };
        let ended = match (self.level(), self.namespace()) {
            (Some(level), Some(path)) => {
                // `status` says by itself which node is silent, so the map gets only a
                // part of its time.
                let within = status::time_for(near.calls().patience());
                let started = time.now();
                let found = time
                    .timeout(within / status::MAP_PART, universe.client_of(&path))
                    .await;
                let there = found.ok().and_then(Result::ok);
                let within = (started + within).saturating_sub(time.now());
                status_of(&level, there.as_deref().unwrap_or(near), within, out).await
            }
            (Some(level), None) => {
                let within = status::time_for(near.calls().patience());
                status_of(&level, near, within, out).await
            }
            (None, None) => self.answer(near, universe, out).await,
            (_, Some(path)) => {
                let called = universe.call(&path, |there| async move {
                    match self.answer(&there, universe, out).await {
                        Err(CommandError::Client(ClientError::NotHere(map))) => {
                            Err(ClientError::NotHere(map))
                        }
                        ended => Ok(ended),
                    }
                });
                called.await?
            }
        };
        let Err(mut error) = ended else {
            return Ok(());
        };
        if let CommandError::NoJournal { path, near } = error.cause_mut() {
            // The nearest name is a help only: with no list, there is none.
            let of = &path.of;
            let names = universe.call(of, |there| async move {
                there.namespace(of.clone()).list().await
            });
            let names = names
                .await
                .unwrap_or_default()
                .into_iter()
                .map(|(name, _)| name);
            *near = nearest(&path.journal, names).map(|journal| {
                Box::new(JournalPath {
                    of: path.of.clone(),
                    journal,
                })
            });
        }
        Err(error)
    }

    /// The answer of a command that is no `status`.
    async fn answer<P: RpcProviders, T: Terminal>(
        &self,
        client: &Client<P>,
        universe: &Universe<P>,
        out: &Out<'_, T>,
    ) -> Result<(), CommandError> {
        let start = out.clock();
        let millis = || out.clock().saturating_sub(start).as_millis();
        let answer = match self {
            Self::Cell(CellCommand::Init(_)) => formed(&client.init(WriteLimits::DEFAULT).await?),
            Self::Cell(CellCommand::List) => cells(&*universe.map().await?),
            Self::Cell(CellCommand::History(_)) => return history::show(client, out).await,
            Self::Node(NodeCommand::List(_)) => {
                let request = MachinesRequest::default();
                let reply = client.calls().catalog(|at| at.machines(), &request).await;
                listed_nodes(&reply.map_err(ClientError::from)?)?
            }
            Self::Tenant(TenantCommand::Create { name }) => {
                let created = client.create_tenant(name).await;
                created.map_err(|error| CommandError::of_tenant(error, name))?;
                let millis = millis();
                Answer {
                    text: format!("Tenant {name} created ({millis} ms)\n"),
                    json: json!({"tenant": name.to_string(), "millis": millis}),
                }
            }
            Self::Tenant(TenantCommand::List) => {
                let tenants = client.tenants().await?;
                listed(&tenants)
            }
            Self::Namespace(NamespaceCommand::Create { namespace }) => {
                let created = client.create_namespace(namespace).await;
                created.map_err(|error| CommandError::of_namespace(error, namespace))?;
                let millis = millis();
                Answer {
                    text: format!("Namespace {namespace} created ({millis} ms)\n"),
                    json: json!({"namespace": namespace.to_string(), "millis": millis}),
                }
            }
            Self::Namespace(NamespaceCommand::List { tenant }) => {
                let namespaces = client.namespaces(tenant).await;
                let namespaces =
                    namespaces.map_err(|error| CommandError::of_tenant(error, tenant))?;
                listed_in(tenant, &namespaces)
            }
            Self::Journal(JournalCommand::Create { journal }) => {
                let tenant = client.namespace(journal.of.clone());
                let created = tenant.create(&journal.journal).await;
                created.map_err(|error| CommandError::of(error, journal))?;
                let millis = millis();
                // The journal is there, also when nobody describes it now.
                let described = tenant.describe(&journal.journal).await.ok();
                let on = described.map(|of| {
                    let nodes: BTreeSet<_> = of.machines().values().collect();
                    (nodes.len(), of.booking().shape.tolerates())
                });
                let text = on.map_or_else(String::new, |(nodes, lose)| {
                    format!(" on {nodes} nodes, survives the loss of {lose}")
                });
                Answer {
                    text: format!("Journal {journal} created{text} ({millis} ms)\n"),
                    json: json!({
                        "journal": journal.to_string(),
                        "nodes": on.map(|on| on.0),
                        "can_lose_nodes": on.map(|on| on.1),
                        "millis": millis,
                    }),
                }
            }
            Self::Journal(JournalCommand::List { of }) => {
                names(&listed_journals(client, of).await?)
            }
            Self::Journal(JournalCommand::Write { journal, records }) => {
                return if records.is_empty() {
                    data::write_input(client, out, journal).await
                } else {
                    data::write(client, out, journal, records).await
                };
            }
            Self::Journal(JournalCommand::Claim { journal }) => {
                return data::claim(client, out, journal).await;
            }
            Self::Journal(JournalCommand::Release { journal }) => {
                return data::release(client, out, journal).await;
            }
            Self::Journal(JournalCommand::Read { journal, range }) => {
                return data::read(client, out, journal, range).await;
            }
            Self::Completion { shell } => {
                return print_completion(*shell, out.terminal, out.json);
            }
            Self::Universe(UniverseCommand::Status)
            | Self::Cell(CellCommand::Status(_))
            | Self::Node(NodeCommand::Status { .. })
            | Self::Tenant(TenantCommand::Status { .. })
            | Self::Namespace(NamespaceCommand::Status { .. })
            | Self::Journal(JournalCommand::Status { .. }) => {
                unreachable!("`run` answers a status")
            }
        };
        out.say(&answer)
    }
}

/// Prints the `status` of `level`, which takes `within` at most. It fails when what it is about is
/// not available.
async fn status_of<P: RpcProviders, T: Terminal>(
    level: &Level,
    client: &Client<P>,
    within: Duration,
    out: &Out<'_, T>,
) -> Result<(), CommandError> {
    let mut facts = status::gather_about(client, within, status::About::of(level)).await;
    facts.is_short = status::time_for(client.calls().patience()) < status::LONGEST;
    let viewed = status::view(level, &facts);
    if let Ok((answer, _)) = &viewed {
        out.say(answer)?;
    }
    // The note follows what the person sees.
    let unknown = match &viewed {
        Ok((answer, _)) => answer.has_unknown(),
        Err(error) => matches!(error.cause(), CommandError::Unknown(_)),
    };
    if facts.is_short && unknown && !out.json {
        let more = "This status had little time. Give it more: --timeout SECONDS\n";
        out.terminal.note(more);
    }
    let (_, available) = viewed?;
    if available {
        Ok(())
    } else {
        Err(CommandError::NotAvailable)
    }
}

/// The journals that `journal list` prints for `of`.
async fn listed_journals<P: RpcProviders>(
    client: &Client<P>,
    of: &JournalsOf,
) -> Result<Vec<JournalPath>, CommandError> {
    match of {
        JournalsOf::Tenant(tenant) => (journals_of(client, tenant).await)
            .map_err(|error| CommandError::of_tenant(error, tenant)),
        JournalsOf::Namespace(namespace) => {
            let listed = client.namespace(namespace.clone()).list().await;
            let listed = listed.map_err(|error| CommandError::of_namespace(error, namespace))?;
            let journals = listed.into_iter().map(|(journal, _)| JournalPath {
                of: namespace.clone(),
                journal,
            });
            Ok(journals.collect())
        }
    }
}

/// Every journal of `tenant`, in all its namespaces.
pub(crate) async fn journals_of<P: RpcProviders>(
    client: &Client<P>,
    tenant: &TenantName,
) -> Result<Vec<JournalPath>, ClientError> {
    let mut all = Vec::new();
    for namespace in client.namespaces(tenant).await? {
        let of = NamespacePath {
            tenant: tenant.clone(),
            namespace: namespace.name,
        };
        let journals = client.namespace(of.clone()).list().await?;
        all.extend(journals.into_iter().map(|(journal, _)| JournalPath {
            of: of.clone(),
            journal,
        }));
    }
    Ok(all)
}

/// What `namespace list` prints for `tenant`. The ones of paros show with a note.
#[must_use]
pub fn listed_in(tenant: &TenantName, namespaces: &[ListedNamespace]) -> Answer {
    let is_own = *tenant == TenantName::paros();
    let path = |one: &ListedNamespace| NamespacePath {
        tenant: tenant.clone(),
        namespace: one.name.clone(),
    };
    let rows = (namespaces.iter())
        .map(|one| vec![path(one).to_string(), status::note(is_own, one.pinned)]);
    let each = namespaces.iter().map(|one| {
        json!({
            "namespace": path(one).to_string(),
            "used_by_paros": is_own,
            "pinned": one.pinned,
        })
    });
    Answer {
        text: table(&["NAMESPACE", "NOTE"], rows),
        json: json!({"namespaces": each.collect::<Vec<_>>()}),
    }
}

/// What `tenant list` prints. The tenant of paros itself is there too, with a note.
#[must_use]
pub fn listed(tenants: &[ListedTenant]) -> Answer {
    let is_own = |one: &ListedTenant| one.owner == Owner::Paros;
    let rows = tenants
        .iter()
        .map(|one| vec![one.name.to_string(), status::note(is_own(one), false)]);
    let each = tenants
        .iter()
        .map(|one| json!({"tenant": one.name.to_string(), "used_by_paros": is_own(one)}));
    Answer {
        text: table(&["TENANT", "NOTE"], rows),
        json: json!({"tenants": each.collect::<Vec<_>>()}),
    }
}

/// What `cell list` prints: each cell of the `map`, with the addresses that the map
/// knows. They are some of its nodes: `node list` gives all of them.
#[must_use]
pub fn cells(map: &Map) -> Answer {
    let addresses = |nodes: &BTreeSet<SocketAddr>| -> Vec<String> {
        nodes.iter().map(ToString::to_string).collect()
    };
    let rows = (map.cells().iter())
        .map(|(cell, nodes)| vec![cell.to_string(), addresses(nodes).join(", ")]);
    let each = map
        .cells()
        .iter()
        .map(|(cell, nodes)| json!({"cell": cell.to_string(), "addresses": addresses(nodes)}));
    Answer {
        text: table(&["CELL", "ADDRESSES"], rows),
        json: json!({
            "universe": map.universe().to_string(),
            "cells": each.collect::<Vec<_>>(),
        }),
    }
}

/// What `node list` prints: each node that `reply` names, in the order of the addresses,
/// and whether it is in service. A node that lost its disk is out of service, and a new
/// node can have its address.
///
/// # Errors
///
/// [`ClientError::Version`], when the reply has an address that is no address: this
/// program does not read what the cell writes.
pub fn listed_nodes(reply: &MachinesReply) -> Result<Answer, CommandError> {
    let node = |one: &MachineOf| Some((one.socket.parse::<SocketAddr>().ok()?, !one.in_service));
    let nodes: Option<BTreeSet<(SocketAddr, bool)>> = reply.machines.iter().map(node).collect();
    let nodes = nodes.ok_or(CommandError::Client(ClientError::Version))?;
    let word = |out: bool| if out { "no" } else { "yes" };
    let rows = (nodes.iter()).map(|(socket, out)| vec![socket.to_string(), word(*out).to_owned()]);
    let each =
        (nodes.iter()).map(|(socket, out)| json!({"node": socket.to_string(), "in_service": !out}));
    Ok(Answer {
        text: table(&["NODE", "IN SERVICE"], rows),
        json: json!({"nodes": each.collect::<Vec<_>>()}),
    })
}

/// What `cell init` prints.
#[must_use]
pub fn formed(machines: &[(SocketAddr, Formed)]) -> Answer {
    let state = |formed: &Formed| match formed {
        Formed::Ready => "ready",
        Formed::LostItsDisk => "new, because it lost its disk",
    };
    let rows = machines
        .iter()
        .map(|(socket, formed)| vec![socket.to_string(), state(formed).to_owned()]);
    let nodes = machines.iter().map(|(socket, formed)| {
        json!({"node": socket.to_string(), "lost_its_disk": *formed == Formed::LostItsDisk})
    });
    Answer {
        text: format!(
            "Cell formed with {} nodes\n\n{}",
            machines.len(),
            table(&["NODE", "STATE"], rows)
        ),
        json: json!({"nodes": nodes.collect::<Vec<_>>()}),
    }
}

/// What `journal list` prints.
fn names(journals: &[JournalPath]) -> Answer {
    let names: Vec<String> = journals.iter().map(ToString::to_string).collect();
    let text = if names.is_empty() {
        "No journals\n".to_owned()
    } else {
        table(&["JOURNAL"], names.iter().map(|name| vec![name.clone()]))
    };
    Answer {
        text,
        json: json!({"journals": names}),
    }
}

/// Rows in columns below their titles. The last column can be missing.
pub(crate) fn table(titles: &[&str], rows: impl Iterator<Item = Vec<String>>) -> String {
    let mut all = vec![titles.iter().map(|title| (*title).to_owned()).collect()];
    all.extend(rows);
    let mut widths = vec![0; titles.len()];
    for row in &all {
        for (width, cell) in widths.iter_mut().zip(row) {
            *width = (*width).max(cell.chars().count());
        }
    }
    let line = |row: &Vec<String>| {
        let cells = row.iter().zip(&widths);
        let cells = cells.map(|(cell, width)| format!("{cell:<width$}  "));
        format!("{}\n", cells.collect::<String>().trim_end())
    };
    all.iter().map(line).collect()
}

/// The name of `names` that a person most likely wanted with `typed`: at most
/// two letters are wrong, and fewer than half of them.
fn nearest(typed: &JournalName, names: impl Iterator<Item = JournalName>) -> Option<JournalName> {
    let typed: Vec<char> = typed.to_string().chars().collect();
    let far = |name: &JournalName| {
        // The edit distance, with a swap of two neighbours as two edits.
        let mut row: Vec<usize> = (0..=typed.len()).collect();
        for (n, letter) in name.to_string().chars().enumerate() {
            let mut corner = std::mem::replace(&mut row[0], n + 1);
            for (at, other) in typed.iter().enumerate() {
                let change = corner + usize::from(*other != letter);
                corner = row[at + 1];
                row[at + 1] = change.min(corner + 1).min(row[at] + 1);
            }
        }
        row[typed.len()]
    };
    let near = names.map(|name| (far(&name), name));
    let near = near.filter(|(far, _)| *far <= 2 && *far * 2 < typed.len());
    near.min_by_key(|(far, _)| *far).map(|(_, name)| name)
}

/// Why a text is no name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BadName {
    /// The name of a journal that is not `tenant/namespace/journal`.
    NotThree {
        /// The journal in the namespace `default`, for a name with no namespace.
        meant: Option<Box<JournalPath>>,
    },
    /// The name of a namespace that is not `tenant/namespace`.
    NotTwo,
    /// A letter that no name has, or too few or too many of them.
    Letters,
}

impl fmt::Display for BadName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        const THREE: &str = "a journal is named tenant/namespace/journal";
        match self {
            Self::NotThree { meant: Some(meant) } => write!(f, "{THREE}. Did you mean {meant}?"),
            Self::NotThree { meant: None } => write!(f, "{THREE}, as in acme/default/orders"),
            Self::NotTwo => {
                f.write_str("a namespace is named tenant/namespace, as in acme/billing")
            }
            Self::Letters => f.write_str("a name has 1 to 64 letters, digits, '-', '_' or '.'"),
        }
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

/// An address of a node.
fn address(text: &str) -> Result<SocketAddr, String> {
    if text.is_empty() {
        return Err("no address is there: name a node, as in 127.0.0.1:4501".to_owned());
    }
    let bad = |_| "an address is IP:PORT, as in 127.0.0.1:4501".to_owned();
    text.parse().map_err(bad)
}

fn tenant_name(text: &str) -> Result<TenantName, BadName> {
    TenantName::new(text).ok_or(BadName::Letters)
}

/// The name of a namespace as a person types it: `tenant/namespace`.
fn namespace_path(text: &str) -> Result<NamespacePath, BadName> {
    let names: Vec<&str> = text.split('/').collect();
    let [tenant, namespace] = names[..] else {
        return Err(BadName::NotTwo);
    };
    Ok(NamespacePath {
        tenant: tenant_name(tenant)?,
        namespace: NamespaceName::new(namespace).ok_or(BadName::Letters)?,
    })
}
