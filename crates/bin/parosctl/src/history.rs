//! `cell history`: what the cell decided, from the records of its control journal.
//!
//! Each record is a [`Command`] of the cell, and it holds ids only. The names come from the
//! records, and from the cell for what an older record created. The controller truncates the
//! control journal to its last checkpoint, so the history starts there.
//!
//! [`report`] is pure: `show` makes the calls.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::net::SocketAddr;

use moonpool_rpc::RpcProviders;
use paros_client::{
    Client, ClientError, JournalError, JournalName, ListedTenant, NamespacePath, Seq, Value,
};
use paros_consensus::journal::JournalId;
use paros_control::cell::{Command, MachineId, Move, TenantId};
use paros_journal::config::Role;
use paros_protocol::MachinesRequest;
use paros_replicated_state_machine::record::Record;
use serde_json::{Value as Json, json};

use crate::data::on_journal;
use crate::terminal::Terminal;
use crate::{Answer, CommandError, JournalPath, Out, journals_of, table};

/// The names of what the records name by an id.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Names {
    /// The address of each machine that was in the cell.
    pub nodes: BTreeMap<MachineId, SocketAddr>,
    /// The tenants.
    pub tenants: BTreeMap<TenantId, String>,
    /// The journals, by their whole name.
    pub journals: BTreeMap<JournalId, String>,
}

/// The commands among `records`, the first one at `from`, each with its position. `None`: this
/// program does not know the command. A checkpoint decides nothing, so it is not there.
#[must_use]
pub fn commands(from: Seq, records: &[Value]) -> Vec<(Seq, Option<Command>)> {
    let each = (from.0..).map(Seq).zip(records);
    let each = each.filter_map(|(at, record)| match Record::decode(record.as_bytes()) {
        Some(Record::Command(bytes)) => Some((at, Command::from_bytes(&bytes))),
        Some(_) => None,
        None => Some((at, None)),
    });
    each.collect()
}

impl Names {
    /// Takes the names that `commands` give.
    pub fn learn(&mut self, commands: &[(Seq, Option<Command>)]) {
        for command in commands.iter().filter_map(|(_, command)| command.as_ref()) {
            match command {
                Command::Register {
                    machine, socket, ..
                } => {
                    self.nodes.insert(*machine, *socket);
                }
                Command::CreateTenant { name, tenant, .. } => {
                    self.tenants.insert(*tenant, name.to_string());
                }
                Command::Create {
                    namespace,
                    name,
                    booking,
                    ..
                } => {
                    if let Some(tenant) = self.tenants.get(&booking.tenant) {
                        let name = format!("{tenant}/{namespace}/{name}");
                        self.journals.insert(booking.journal, name);
                    }
                }
                _ => {}
            }
        }
    }

    /// The journals of `commands` that have no name here.
    fn missing(&self, commands: &[(Seq, Option<Command>)]) -> BTreeSet<JournalId> {
        let of = |command: &Command| -> Vec<JournalId> {
            match command {
                Command::Create { booking, .. } => vec![booking.journal],
                Command::Seat { journal, .. } | Command::Withdraw { journal, .. } => {
                    vec![*journal]
                }
                Command::Replace { moves } | Command::Balance { moves } => {
                    moves.iter().map(|one| one.journal).collect()
                }
                Command::Register { .. }
                | Command::CreateTenant { .. }
                | Command::CreateNamespace { .. } => Vec::new(),
            }
        };
        let named = commands.iter().filter_map(|(_, command)| command.as_ref());
        let named = named.flat_map(of);
        named.filter(|id| !self.journals.contains_key(id)).collect()
    }

    fn node(&self, id: MachineId) -> Option<String> {
        self.nodes.get(&id).map(ToString::to_string)
    }

    fn journal(&self, id: JournalId) -> Option<&String> {
        self.journals.get(&id)
    }
}

/// `name`, or the word for a fact that nobody knows.
fn or_unknown(name: Option<impl Into<String>>) -> String {
    name.map_or_else(|| "unknown".to_owned(), Into::into)
}

/// Each new place of `one`: the role and its machine. A node and a matchmaker keep their vote on
/// the old machine, and the new one is a spare.
fn places(one: &Move) -> Vec<(&'static str, MachineId)> {
    let spares = [
        one.node.map(|(_, on)| ("spare acceptor", on)),
        one.matchmaker.map(|(_, on)| ("spare matchmaker", on)),
        one.controller.map(|(_, on)| ("controller", on)),
    ];
    let places = one.places.iter().map(|(seat, on)| (seat.role.name(), *on));
    places.chain(spares.into_iter().flatten()).collect()
}

/// Why a record moves roles: the word of the JSON, and the text for the node that gives them.
struct Reason {
    word: &'static str,
    text: fn(from: &str) -> String,
}

/// The node gave no answer, or another one with an empty disk answers there.
const NODE_LOST: Reason = Reason {
    word: "node_lost",
    text: |from| format!("because {from} was lost"),
};

/// A node that answers had more roles than another one.
const EVEN_OUT: Reason = Reason {
    word: "even_out",
    text: |_| "to even out the nodes".to_owned(),
};

/// What a record of `moves` decided, for `reason`.
fn moved(moves: &[Move], reason: &Reason, names: &Names) -> Vec<(String, Json)> {
    let each = moves.iter().flat_map(|one| {
        let journal = names.journal(one.journal);
        let from = names.node(one.from);
        places(one).into_iter().map(move |(role, to)| {
            let to = names.node(to);
            let (from_text, to_text) = (or_unknown(from.clone()), or_unknown(to.clone()));
            let change = if role.starts_with("spare ") {
                format!("{to_text} gets a {role} in place of the one on {from_text}")
            } else {
                format!("{role} goes from {from_text} to {to_text}")
            };
            let text = format!(
                "Journal {}: {change}, {}",
                or_unknown(journal.cloned()),
                (reason.text)(&from_text)
            );
            let json = json!({
                "what": "role_moved",
                "reason": reason.word,
                "journal": journal,
                "role": role,
                "from": from,
                "to": to,
            });
            (text, json)
        })
    });
    each.collect()
}

/// What one command decided: a text and its JSON for each thing.
fn decisions(command: Option<&Command>, names: &Names) -> Vec<(String, Json)> {
    let Some(command) = command else {
        let text = "This version of parosctl does not know this decision".to_owned();
        return vec![(text, json!({"what": null}))];
    };
    let one = match command {
        Command::Replace { moves } => return moved(moves, &NODE_LOST, names),
        Command::Balance { moves } => return moved(moves, &EVEN_OUT, names),
        Command::Register {
            socket, replaces, ..
        } => {
            let text = match replaces {
                Some(_) => {
                    format!("Node {socket} joins with an empty disk, in place of the old one")
                }
                None => format!("Node {socket} joins the cell"),
            };
            let json = json!({
                "what": "node_joined",
                "node": socket.to_string(),
                "lost_its_disk": replaces.is_some(),
            });
            (text, json)
        }
        Command::CreateTenant { name, .. } => (
            format!("Tenant {name} is created"),
            json!({"what": "tenant_created", "tenant": name.to_string()}),
        ),
        Command::CreateNamespace { name, tenant, .. } => {
            let path = names.tenants.get(tenant).map(|of| format!("{of}/{name}"));
            (
                format!("Namespace {} is created", or_unknown(path.clone())),
                json!({"what": "namespace_created", "namespace": path}),
            )
        }
        Command::Create { booking, .. } => {
            let journal = names.journal(booking.journal);
            let on: BTreeSet<MachineId> = booking.tasks().map(|(_, on)| on).collect();
            let on: Vec<String> = on
                .into_iter()
                .map(|on| or_unknown(names.node(on)))
                .collect();
            (
                format!(
                    "Journal {} is created on {}",
                    or_unknown(journal.cloned()),
                    on.join(", ")
                ),
                json!({"what": "journal_created", "journal": journal, "nodes": on}),
            )
        }
        Command::Seat {
            journal,
            on,
            node,
            matchmaker,
            controller,
            places,
            ..
        } => {
            let (journal, on) = (names.journal(*journal), names.node(*on));
            let new = [
                node.map(|_| "spare acceptor"),
                matchmaker.map(|_| "spare matchmaker"),
                controller.map(|_| "controller"),
            ];
            let roles = places.iter().map(|seat| seat.role.name());
            let roles: Vec<&str> = roles.chain(new.into_iter().flatten()).collect();
            (
                format!(
                    "Journal {}: {} gets the roles that it lost with its disk: {}",
                    or_unknown(journal.cloned()),
                    or_unknown(on.clone()),
                    roles.join(", ")
                ),
                json!({"what": "roles_given_back", "journal": journal, "node": on, "roles": roles}),
            )
        }
        Command::Withdraw {
            journal, role, on, ..
        } => {
            let (journal, on) = (names.journal(*journal), names.node(*on));
            let (kind, what) = match role {
                Role::Matchmaker(_) => ("matchmaker", "matchmaker_left"),
                _ => ("acceptor", "acceptor_left"),
            };
            (
                format!(
                    "Journal {}: the old {kind} on {} is gone, because another node has its place",
                    or_unknown(journal.cloned()),
                    or_unknown(on.clone())
                ),
                json!({"what": what, "journal": journal, "node": on}),
            )
        }
    };
    vec![one]
}

/// What `cell history` prints for the `commands` of a control journal that starts at `first`.
#[must_use]
pub fn report(first: Seq, commands: &[(Seq, Option<Command>)], names: &Names) -> Answer {
    let each = commands.iter().flat_map(|(at, command)| {
        let decided = decisions(command.as_ref(), names).into_iter();
        decided.map(|(text, json)| (at.0, text, json))
    });
    let each: Vec<(u64, String, Json)> = each.collect();
    let rows = each.iter();
    let rows = rows.map(|(at, text, _)| vec![at.to_string(), text.clone()]);
    let mut text = table(&["POSITION", "DECISION"], rows);
    if first > Seq(0) {
        let gone = "The cell keeps no decision before position";
        let _ = writeln!(text, "\n{gone} {}: a checkpoint has their result.", first.0);
    }
    let decisions = each.into_iter().map(|(at, _, mut json)| {
        json["position"] = at.into();
        json
    });
    let decisions: Vec<Json> = decisions.collect();
    Answer {
        text,
        json: json!({"first_position": first.0, "decisions": decisions}),
    }
}

/// Learns the names of the journals of `missing` from the lists of `tenants`. It stops at the
/// first call with no answer, because the next one would wait too: the names left are unknown.
async fn look_up<P: RpcProviders>(
    client: &Client<P>,
    tenants: &[ListedTenant],
    mut missing: BTreeSet<JournalId>,
    names: &mut Names,
) {
    for tenant in tenants {
        if missing.is_empty() {
            return;
        }
        let Ok(paths) = journals_of(client, &tenant.name).await else {
            return;
        };
        for path in paths {
            if missing.is_empty() {
                return;
            }
            let namespace = client.namespace(path.of.clone());
            let Ok(described) = namespace.describe(&path.journal).await else {
                return;
            };
            let id = described.booking().journal;
            missing.remove(&id);
            names.journals.insert(id, path.to_string());
        }
    }
}

/// Reads the control journal of the cell of `client`, and prints its decisions.
pub(crate) async fn show<P: RpcProviders, T: Terminal>(
    client: &Client<P>,
    out: &Out<'_, T>,
) -> Result<(), CommandError> {
    let request = MachinesRequest::default();
    let reply = client.calls().catalog(|at| at.machines(), &request).await;
    let reply = reply.map_err(ClientError::from)?;
    let cell = client.calls().cell();
    let cell = cell.ok_or(CommandError::Unknown("the id of the cell"))?;
    let path = JournalPath {
        of: NamespacePath::of_cell(cell),
        journal: JournalName::control(),
    };
    let (first, records) = on_journal(client, &path, async |journal| {
        loop {
            let failed = |error| CommandError::Journal(Box::new(path.clone()), error);
            let view = journal.view().await.map_err(failed)?;
            match journal.read(view.first_seq, view.next_seq).await {
                // The controller truncated it since the view.
                Err(JournalError::Trimmed(_)) => {}
                read => return Ok((view.first_seq, read.map_err(failed)?)),
            }
        }
    })
    .await?;
    let commands = commands(first, &records);
    let nodes = reply.machines.iter();
    let nodes = nodes.map(|one| Some((MachineId(one.machine), one.socket.parse().ok()?)));
    let nodes: Option<BTreeMap<_, _>> = nodes.collect();
    let tenants = client.tenants().await.unwrap_or_default();
    let mut names = Names {
        nodes: nodes.ok_or(ClientError::Version)?,
        tenants: (tenants.iter())
            .map(|one| (one.id, one.name.to_string()))
            .collect(),
        journals: BTreeMap::new(),
    };
    names.learn(&commands);
    let missing = names.missing(&commands);
    look_up(client, &tenants, missing, &mut names).await;
    out.say(&report(first, &commands, &names))
}
