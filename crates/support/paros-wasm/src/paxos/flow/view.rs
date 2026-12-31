//! What the flow page draws: the lanes and the state of each role, the
//! messages in flight, the log as each role learned it, and the safety line.

use paros_consensus::Message;
use paros_consensus::NodeId;
use paros_consensus::contract::reply::Reply;
use paros_consensus::journal::{Command, Outcome};
use paros_consensus::matchmaker::{RegistrationKind, ToMatchmaker};
use paros_consensus::membership::{MatchmakerId, ProxyId};
use paros_consensus::node::ProposeResult;
use serde::Serialize;
use std::collections::BTreeMap;

use super::parts::{self, Who};
use super::wire::Carried;
use super::{Flow, GRID_COLS, index};
use crate::paxos::view::{message_view, value_text};

/// The whole page.
#[derive(Clone, Debug, Serialize)]
pub struct FlowView {
    pub lanes: Vec<LaneView>,
    /// The messages in flight, oldest first.
    pub wire: Vec<WireView>,
    /// Each slot that a role learned, in order.
    pub log: Vec<SlotView>,
    /// Whether each slot has one value at every role that learned it: the
    /// safety rule of consensus, checked on the roles themselves.
    pub safe: bool,
    /// What the client heard back, newest last.
    pub heard: Vec<String>,
    /// What the last move did.
    pub said: Vec<String>,
    /// The acceptor that leads, if one does.
    pub leader: Option<String>,
    /// The grids that the matchmakers hold, by ballot: what a new leader
    /// learns before its phase 1.
    pub grids: Vec<GridView>,
}

/// One grid that a matchmaker registered at one ballot.
#[derive(Clone, Debug, Serialize)]
pub struct GridView {
    pub ballot: String,
    /// The rows of the grid: its members by id, laid out row by row.
    pub rows: Vec<Vec<String>>,
    /// `belief` (a candidate restates the grid it stores) or
    /// `reconfiguration` (a leader moves to a new grid).
    pub kind: &'static str,
    /// The matchmakers that run and hold it.
    pub at: Vec<String>,
}

/// One lane: one party, and its state in a few lines.
#[derive(Clone, Debug, Serialize)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "a JSON view for the page: each flag is one fact that the page draws"
)]
pub struct LaneView {
    pub id: String,
    /// `client`, `batcher`, `matchmaker`, `acceptor`, `proxy`, `replica` or
    /// `unbatcher`.
    pub kind: &'static str,
    pub name: String,
    pub up: bool,
    pub leads: bool,
    /// An acceptor of the pool outside the grid in force.
    pub spare: bool,
    /// An acceptor that runs, does not lead and waits for no matchmaker:
    /// the campaign move takes it.
    pub can_campaign: bool,
    /// The network cuts it from the others.
    pub partitioned: bool,
    /// The row and the column of an acceptor in the grid in force.
    pub grid: Option<(usize, usize)>,
    pub lines: Vec<String>,
}

/// One message in flight.
#[derive(Clone, Debug, Serialize)]
pub struct WireView {
    pub id: u64,
    pub from: String,
    pub to: String,
    pub kind: String,
    pub ballot: Option<String>,
    pub slot: Option<u64>,
    /// One sentence on what it carries.
    pub summary: String,
}

/// One slot of the log.
#[derive(Clone, Debug, Serialize)]
pub struct SlotView {
    pub slot: u64,
    /// Each value that a role learned at the slot, with the lanes that
    /// learned it. One entry when the rule holds.
    pub values: Vec<(String, Vec<String>)>,
}

pub(super) fn of(flow: &Flow) -> FlowView {
    let leader = flow.leader();
    let members: Vec<NodeId> = leader
        .or_else(|| flow.nodes.keys().next().copied())
        .map_or_else(Vec::new, |id| {
            flow.nodes[&id].acceptors().members().to_vec()
        });
    let lanes = parts::lanes()
        .into_iter()
        .map(|who| lane(flow, who, &members))
        .collect();
    let wire = flow
        .wire
        .iter()
        .map(|packet| {
            let (ballot, slot, summary) = match &packet.carried {
                Carried::Peer(message) => peer(message),
                carried => (None, None, driver(carried)),
            };
            WireView {
                id: packet.id,
                from: parts::lane(packet.from),
                to: parts::lane(packet.to),
                kind: packet.carried.kind(),
                ballot,
                slot,
                summary,
            }
        })
        .collect();
    let log: Vec<SlotView> = flow
        .chosen
        .iter()
        .map(|(slot, by)| {
            let mut values: Vec<(String, Vec<String>)> = Vec::new();
            for (lane, value) in by {
                match values.iter_mut().find(|(v, _)| v == value) {
                    Some((_, lanes)) => lanes.push(lane.clone()),
                    None => values.push((value.clone(), vec![lane.clone()])),
                }
            }
            SlotView {
                slot: slot.0,
                values,
            }
        })
        .collect();
    let safe = log.iter().all(|slot| slot.values.len() <= 1);
    FlowView {
        lanes,
        wire,
        log,
        safe,
        heard: flow.heard.iter().rev().take(8).rev().cloned().collect(),
        said: flow.said.clone(),
        leader: leader.map(|id| parts::lane(Who::of(id))),
        grids: grids(flow),
    }
}

/// The grids of every matchmaker that runs, newest ballot first.
fn grids(flow: &Flow) -> Vec<GridView> {
    let mut by: BTreeMap<paros_consensus::Ballot, GridView> = BTreeMap::new();
    for (id, registry) in &flow.registries {
        let Some(matchmaker) = registry.matchmaker.as_ref() else {
            continue;
        };
        for (ballot, registration) in matchmaker.registry() {
            let grid = by.entry(*ballot).or_insert_with(|| GridView {
                ballot: ballot.to_string(),
                rows: registration
                    .config
                    .members()
                    .chunks(GRID_COLS)
                    .map(|row| row.iter().map(|m| parts::lane(Who::of(*m))).collect())
                    .collect(),
                kind: match registration.kind {
                    RegistrationKind::Belief => "belief",
                    RegistrationKind::Reconfiguration => "reconfiguration",
                },
                at: Vec::new(),
            });
            grid.at.push(parts::lane(Who::Matchmaker(id.0)));
        }
    }
    by.into_values().rev().collect()
}

fn lane(flow: &Flow, who: Who, members: &[NodeId]) -> LaneView {
    let up = flow.runs(who);
    let mut leads = false;
    let mut can_campaign = false;
    let mut spare = false;
    let mut grid = None;
    let mut lines = Vec::new();
    let kind = match who {
        Who::Client => {
            lines.push(format!("{} answers heard", flow.heard.len()));
            "client"
        }
        Who::Batcher(b) => {
            if let Some(Some(batcher)) = flow.batchers.get(index(b)) {
                lines.push(format!("holds {} write(s)", batcher.pending()));
            }
            "batcher"
        }
        Who::Matchmaker(m) => {
            if let Some(matchmaker) = flow.registries[&MatchmakerId(m)].matchmaker.as_ref() {
                lines.push(format!(
                    "holds {} configuration(s)",
                    matchmaker.registry().len()
                ));
            }
            "matchmaker"
        }
        Who::Node(id) => {
            let at = members.iter().position(|m| m.0 == id);
            spare = at.is_none();
            grid = at.map(|n| (n / GRID_COLS, n % GRID_COLS));
            if let Some(node) = flow.nodes.get(&NodeId(id)) {
                leads = node.is_leader();
                can_campaign = !leads && !node.matchmaking_pending();
                let role = if leads {
                    "leads"
                } else if node.matchmaking_pending()
                    || matches!(node.role(), paros_consensus::node::NodeRole::Candidate)
                {
                    "campaigns"
                } else if spare {
                    "spare"
                } else {
                    "votes"
                };
                lines.push(format!("{role}, ballot {}", node.ballot()));
            }
            "acceptor"
        }
        Who::Proxy(p) => {
            if let Some(Some(proxy)) = flow.proxies.get(&ProxyId(p)) {
                lines.push(format!("decided {} slot(s)", proxy.counters().decided));
            }
            "proxy"
        }
        Who::Replica(_) => {
            let me = parts::lane(who);
            let learned = flow
                .chosen
                .values()
                .filter(|by| by.contains_key(&me))
                .count();
            if up {
                lines.push(format!("learned {learned} slot(s)"));
            }
            "replica"
        }
        Who::Unbatcher(_) => "unbatcher",
        Who::Reader(_) => unreachable!("a reader has no lane of its own"),
    };
    if !up {
        lines.push("down".to_string());
    }
    LaneView {
        id: parts::lane(who),
        kind,
        name: parts::name(who),
        up,
        leads,
        spare,
        can_campaign,
        partitioned: flow.partitioned.contains(&parts::lane(who)),
        grid,
        lines,
    }
}

/// The ballot, the slot and the sentence of a message of the core.
fn peer(message: &Message) -> (Option<String>, Option<u64>, String) {
    let view = message_view(0, 0, 0, 0, message, None);
    (view.ballot, view.slot, view.summary)
}

/// The sentence of a message of the driver's own wire.
fn driver(carried: &Carried) -> String {
    match carried {
        Carried::Request(request) => format!(
            "a write of {}",
            value_text(&Command::single((**request).clone()))
        ),
        Carried::Batch(batch) => format!("{} write(s) in one batch", batch.requests.len()),
        Carried::Results(batch) => format!("the results of slot {}", batch.slot.0),
        Carried::Reply(reply) => reply_text(reply),
        Carried::ToMatchmaker(ToMatchmaker::Match(request)) => {
            crate::paxos::trace::content::match_request(request).voice
        }
        Carried::ToMatchmaker(ToMatchmaker::Gc(_)) => {
            "Drop the configurations below the floor: no ballot needs them now.".to_string()
        }
        Carried::ToMatchmaker(ToMatchmaker::Reconfigure(_)) => {
            unreachable!("the flow moves no matchmaker set")
        }
        Carried::FromMatchmaker(_) => "the matchmaker's answer".to_string(),
        Carried::Peer(_) => unreachable!("a message of the core"),
    }
}

/// What the client hears in one answer.
pub(super) fn reply_text(reply: &Reply) -> String {
    match &reply.outcome {
        Outcome::Accepted { seq, count: 1 } | Outcome::Duplicate { seq, count: 1 } => {
            format!(
                "The client hears: written at position {}, slot {}.",
                seq.0, reply.slot.0
            )
        }
        Outcome::Accepted { seq, count } | Outcome::Duplicate { seq, count } => format!(
            "The client hears: written at positions {} to {}, slot {}.",
            seq.0,
            seq.0 + count - 1,
            reply.slot.0
        ),
        other => format!("The client hears: {other:?}, slot {}.", reply.slot.0),
    }
}

/// Why a leader did not take a batch, in words.
pub(super) fn refusal_text(result: &ProposeResult) -> String {
    match result {
        ProposeResult::NotLeader(Some(id)) => format!("it does not lead; acceptor {} may", id.0),
        ProposeResult::NotLeader(None) => "it does not lead, and knows no leader".to_string(),
        other => format!("{other:?}"),
    }
}
