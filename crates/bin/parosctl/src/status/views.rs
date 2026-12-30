//! What `status` prints for each [`Level`], from the [`Facts`]. It is pure.
//!
//! The text has the layout of `status` in `fdbcli` ([`Page`]), and the JSON has
//! the same facts. A fact that nobody could say is `unknown` in the text and
//! `null` in the JSON. The load of a node is what it
//! measured (`load.rs`).

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;

use paros_client::{Description, NamespacePath, TenantName};
use paros_consensus::membership::QuorumSystem;
use paros_control::cell::{CellId, IndexRole, Shape};
use serde_json::{Value as Json, json};

use super::issue::{self, Issue, IssueName};
use super::layout::Page;
use super::{
    Asked, Controller, Duty, Facts, Healing, JournalFact, JournalLine, JournalState, MachineLine,
    MachineState, NamespaceFact, Report, RoleLine, note, report,
};
use super::{load, waits};
use crate::{Answer, CommandError, JournalPath, Level};

/// The answer for `level`, and whether what it asks about is available.
///
/// # Errors
///
/// [`CommandError`], when the cell has no such thing, or nobody could say.
pub fn view(level: &Level, facts: &Facts) -> Result<(Answer, bool), CommandError> {
    let report = report(facts);
    if !report.answers() {
        return Ok((no_answer(&report), false));
    }
    let answer = view_of_a_cell(level, facts, &report);
    answer.map_err(|error| {
        if report.others.is_empty() {
            return error;
        }
        // The thing can be in the other cell.
        CommandError::AmongOthers {
            error: Box::new(error),
            others: report.others.clone(),
        }
    })
}

fn view_of_a_cell(
    level: &Level,
    facts: &Facts,
    report: &Report,
) -> Result<(Answer, bool), CommandError> {
    match level {
        Level::Universe => Ok((universe(report), report.is_available())),
        Level::Cell(_) => Ok((cell(report, records(facts)), report.is_available())),
        Level::Node { node, .. } => self::node(*node, report),
        Level::Tenant { tenant } if *tenant == TenantName::paros() => {
            Ok(part(&Part::Tenant(tenant), facts, report))
        }
        Level::Tenant { tenant } => {
            let tenants = facts.tenants.as_ref();
            let tenants = tenants.ok_or(CommandError::Unknown("which tenants the cell has"))?;
            let journals = tenants.get(tenant);
            let journals = journals.ok_or_else(|| CommandError::NoTenant(tenant.clone()))?;
            if journals.is_none() {
                return Err(CommandError::Unknown("which journals the tenant has"));
            }
            Ok(part(&Part::Tenant(tenant), facts, report))
        }
        Level::Namespace { namespace } => {
            let pinned = match facts.namespace {
                NamespaceFact::There { pinned } => pinned,
                // The list of the namespaces comes from the control journal. The cell
                // knows its own namespace without it, when that journal is out too.
                NamespaceFact::Unknown
                    if report.cell.map(NamespacePath::of_cell).as_ref() == Some(namespace) =>
                {
                    true
                }
                NamespaceFact::NoTenant => {
                    return Err(CommandError::NoTenant(namespace.tenant.clone()));
                }
                NamespaceFact::Missing => {
                    return Err(CommandError::NoNamespace(namespace.clone()));
                }
                NamespaceFact::Unknown => {
                    return Err(CommandError::Unknown("whether the cell has this namespace"));
                }
            };
            let journals = facts
                .tenants
                .as_ref()
                .and_then(|all| all.get(&namespace.tenant));
            if namespace.tenant != TenantName::paros() && journals.is_none_or(Option::is_none) {
                return Err(CommandError::Unknown("which journals the namespace has"));
            }
            Ok(part(&Part::Namespace(namespace, pinned), facts, report))
        }
        Level::Journal { journal } => self::journal(journal, facts, report),
    }
}

/// The whole answer when no node answered: nothing else is known. After a time that
/// was too short, that is no outage.
fn no_answer(report: &Report) -> Answer {
    let nodes = report.asked.keys();
    let nodes = nodes.filter(|node| !report.others.contains_key(node));
    let nodes: Vec<String> = nodes.map(ToString::to_string).collect();
    let silent = nodes
        .iter()
        .map(|node| (node.clone(), vec!["no answer".to_owned()]));
    let cell = report.cell.map(|cell| cell.to_string());
    let name = cell.as_ref().map(|cell| format!(" {cell}"));
    let name = name.unwrap_or_default();
    let (sentence, available, state) = if report.late {
        let sentence = format!(
            "Nobody could say if the cell{name} is available: no node answered in the short time."
        );
        (sentence, None, "unknown")
    } else {
        let why = if nodes.is_empty() {
            "none of its nodes was asked"
        } else {
            "no node answered"
        };
        let sentence = format!("The cell{name} is unavailable: {why}.");
        (sentence, Some(false), "no_answer")
    };
    let issues = in_other_cells(report);
    let mut page = Page::says(&sentence, &issues);
    if !nodes.is_empty() {
        page = page.details("Nodes that were asked", Some(silent.collect()));
    }
    Answer {
        text: page.end(),
        json: json!({
            "available": available,
            "state": state,
            "cell": cell,
            "asked": nodes,
            "issues": issue::json(&issues),
        }),
    }
}

/// One line for each address that was asked, and that another cell has.
fn in_other_cells(report: &Report) -> Vec<Issue> {
    let others = report.others.iter();
    others.map(|(node, cell)| in_other(*node, *cell)).collect()
}

/// The issue of one address that another cell has.
fn in_other(node: SocketAddr, cell: CellId) -> Issue {
    let line = in_other_cell(node, cell);
    Issue::of_node(IssueName::NodeInOtherCell, node, line)
}

/// The line of one address that another cell has.
pub(crate) fn in_other_cell(node: SocketAddr, cell: CellId) -> String {
    format!("The address {node} is in another cell: {cell}.")
}

/// Why the journal of `line` is not healthy, or `None` when it is, or when
/// nobody could say.
fn reason(line: &JournalLine) -> Option<&'static str> {
    Some(match line.state {
        JournalState::Healthy | JournalState::Unknown => return None,
        JournalState::Short => "a role is short of a task, until another node runs it",
        JournalState::Healing(Healing::Moving) => "it moves to other nodes",
        JournalState::Healing(Healing::Silent) => {
            "a spare takes the place of a member that is down or lost its disk"
        }
        JournalState::Healing(Healing::Replicas) => {
            "too few replicas are up to move it, until other nodes run them"
        }
        JournalState::Healing(Healing::Unknown) => "the state of a node is unknown",
        JournalState::CannotHeal => "no spare is left for a member that is down or lost its disk",
        JournalState::Unavailable => "too many tasks of one role are down or lost their store",
        JournalState::NoAnswer => "no leader of it answered",
    })
}

/// The value of a line on the health of the worst journal, or of the one.
fn health(worst: Option<&JournalLine>) -> String {
    let state = worst.map_or(JournalState::Healthy, |line| line.state);
    let word = match state {
        JournalState::Healthy => "Healthy".to_owned(),
        JournalState::NoAnswer | JournalState::Unknown => "unknown".to_owned(),
        state => state.word().to_uppercase(),
    };
    let Some(why) = worst.and_then(reason) else {
        return word;
    };
    format!("{word}: {why}")
}

/// How bad a state is: the worst one is the state of the cell.
fn rank(state: JournalState) -> u8 {
    match state {
        JournalState::Healthy => 0,
        JournalState::Short => 1,
        JournalState::Healing(_) => 2,
        JournalState::CannotHeal => 3,
        JournalState::Unknown => 4,
        JournalState::NoAnswer => 5,
        JournalState::Unavailable => 6,
    }
}

/// The line of the worst journal.
fn worst(lines: &[JournalLine]) -> Option<&JournalLine> {
    lines.iter().max_by_key(|line| rank(line.state))
}

/// The state of the cell: the one of its worst journal. A journal that no list
/// names can be in any state.
fn overall(report: &Report) -> JournalState {
    let state = worst(&report.journals).map_or(JournalState::Healthy, |line| line.state);
    if report.count.is_none() && rank(state) < rank(JournalState::Unknown) {
        JournalState::Unknown
    } else {
        state
    }
}

/// The health of the journals of the cell, as [`overall`] gives it.
fn cell_health(report: &Report) -> String {
    let worst = worst(&report.journals);
    if worst.map(|line| line.state) == Some(overall(report)) {
        health(worst)
    } else {
        "unknown: nobody could list all the journals".to_owned()
    }
}

/// Whether a thing with the journals `lines` works, which are `all` of them or
/// not. `None` when nobody could say.
fn works(lines: &[JournalLine], all: bool) -> Option<bool> {
    let is = |state| lines.iter().any(|line| line.state == state);
    if is(JournalState::Unavailable) || is(JournalState::NoAnswer) {
        Some(false)
    } else {
        (all && !is(JournalState::Unknown)).then_some(true)
    }
}

/// The word for the state of a thing with several journals. One of them that is
/// out does not take the others with it.
fn word_of_all(state: JournalState) -> &'static str {
    match state {
        JournalState::Unavailable | JournalState::NoAnswer => "degraded",
        state => state.word(),
    }
}

/// The first sentence on a `thing` that has the journals `lines`, which are
/// `all` of them or not. An answer that is not there is never an outage.
fn verdict(thing: &str, lines: &[JournalLine], all: bool, issues: &[Issue]) -> String {
    let of = |state| lines.iter().filter(|line| line.state == state).count();
    let dead = of(JournalState::Unavailable);
    let silent = of(JournalState::NoAnswer);
    let mut why = Vec::new();
    if dead > 0 {
        why.push(count(
            dead,
            "journal is unavailable",
            "journals are unavailable",
        ));
    }
    if silent > 0 {
        why.push(count(
            silent,
            "journal does not answer",
            "journals do not answer",
        ));
    }
    if !why.is_empty() {
        format!("The {thing} is degraded: {}.", why.join(", "))
    } else if works(lines, all).is_none() {
        format!("Nobody could say if the {thing} is available.")
    } else if issues.is_empty() {
        format!("The {thing} is available.")
    } else {
        format!("The {thing} is available, but has issues.")
    }
}

/// The sentence on the levels that show the whole cell.
fn cell_verdict(thing: &str, report: &Report, issues: &[Issue]) -> String {
    verdict(thing, &report.journals, report.count.is_some(), issues)
}

fn count(n: usize, one: &str, many: &str) -> String {
    format!("{n} {}", if n == 1 { one } else { many })
}

fn nodes(count: Option<usize>) -> String {
    number(count.map(|n| self::count(n, "node", "nodes")))
}

/// How many nodes a thing can lose, in its details.
fn can_lose(tolerance: Option<usize>) -> String {
    format!("fault tolerance {}", nodes(tolerance))
}

/// How many tenants the persons have. `tenant list` shows the one of paros too.
fn tenants(report: &Report) -> String {
    number(report.tenants.map(|count| format!("{count}, and paros")))
}

fn number(value: Option<impl ToString>) -> String {
    value.map_or_else(|| "unknown".to_owned(), |value| value.to_string())
}

impl JournalFact {
    /// How many records it has.
    fn len(&self) -> Option<u64> {
        self.records.map(|(first, next)| next - first)
    }
}

/// How many records the journals of the tenants have.
fn records(facts: &Facts) -> Option<u64> {
    let journals = facts.tenants.as_ref()?.values();
    let of_tenant = |journals: &Option<BTreeMap<_, JournalFact>>| {
        journals
            .as_ref()?
            .values()
            .map(JournalFact::len)
            .sum::<Option<u64>>()
    };
    journals.map(of_tenant).sum()
}

/// The machines in service, and how many of them answer.
fn up(report: &Report) -> Option<(usize, usize)> {
    let machines = report.machines.as_ref()?.iter();
    let of: Vec<_> = machines
        .filter(|line| line.state != MachineState::Lost)
        .collect();
    let up = of.iter().filter(|line| line.state == MachineState::Answers);
    Some((up.count(), of.len()))
}

fn universe(report: &Report) -> Answer {
    let state = overall(report);
    let works = works(&report.journals, report.count.is_some());
    let address = if let Controller::At(socket) = report.controller {
        Some(socket)
    } else {
        let mut asked = report.asked.iter();
        asked
            .find(|(_, asked)| !asked.is_silent())
            .map(|(node, _)| *node)
    };
    let address = number(address);
    // A cell has no name, and nobody may have said its id.
    let name = report.cell.map(|id| id.to_string());
    let name = name.unwrap_or_else(|| address.clone());
    let up = up(report);
    let unknown = report.machines.as_ref().map(|all| {
        let unknown = |line: &&MachineLine| line.state == MachineState::Unknown;
        all.iter().filter(unknown).count()
    });
    let issues = if issues(report).is_empty() && state == JournalState::Healthy {
        Vec::new()
    } else {
        let line = format!("The cell {name} has issues: parosctl cell status");
        vec![Issue::of_cell(IssueName::CellHasIssues, line)]
    };
    let mut details = vec![
        word_of_all(state).to_owned(),
        up.map_or_else(
            || "nodes unknown".to_owned(),
            |(up, of)| match unknown {
                None | Some(0) => format!("{up} of {of} nodes up"),
                Some(unknown) => format!("{up} of {of} nodes up, {unknown} unknown"),
            },
        ),
        can_lose(report.tolerance),
        format!("at {address}"),
    ];
    if report.controller == Controller::Unknown {
        details.push("controller unknown".to_owned());
    }
    let page = Page::says(&cell_verdict("universe", report, &issues), &issues)
        .section(
            "Universe",
            [
                ("Id", number(report.universe)),
                ("Cells", "1".to_owned()),
                ("Nodes", number(up.map(|(_, of)| of))),
                ("Tenants", tenants(report)),
                ("Journals", number(report.count)),
                ("Fault tolerance", nodes(report.tolerance)),
            ],
        )
        .details("Cell details", Some(vec![(name.clone(), details)]));
    let json = json!({
        "available": works,
        "universe": report.universe.map(|id| id.to_string()),
        "cells": [{
            "cell": report.cell.map(|id| id.to_string()),
            "address": address,
            "available": works,
            "state": word_of_all(state),
            "nodes": up.map(|up| up.1),
            "nodes_up": up.map(|up| up.0),
            "nodes_unknown": unknown,
            "tenants": report.tenants,
            "journals": report.count,
            "can_lose_nodes": report.tolerance,
        }],
        "issues": issue::json(&issues),
    });
    Answer {
        text: page.end(),
        json,
    }
}

/// The state of the node of `line`, for a person.
fn state_of(report: &Report, line: &MachineLine) -> &'static str {
    match (line.state, report.asked.get(&line.socket)) {
        (MachineState::Unknown, Some(Asked::Late)) => "no answer yet",
        (MachineState::Unknown, Some(Asked::Silent)) => "no answer",
        (state, _) => node_state(state),
    }
}

fn node_state(state: MachineState) -> &'static str {
    match state {
        MachineState::Answers => "up",
        MachineState::Silent => "DOWN",
        MachineState::Lost => "lost its disk",
        MachineState::New => "new",
        MachineState::Unknown => "unknown",
    }
}

/// The same for a program.
pub(super) fn node_word(state: MachineState) -> &'static str {
    match state {
        MachineState::Silent => "down",
        state => node_state(state),
    }
}

/// The lines of the machines that a person must see: not the ones that lost
/// their disk, when another one has the address.
fn shown(report: &Report) -> Vec<&MachineLine> {
    let machines = report.machines.as_deref().unwrap_or_default();
    let replaced = |line: &MachineLine| {
        let at = machines.iter().filter(|other| other.socket == line.socket);
        line.state == MachineState::Lost && at.count() > 1
    };
    machines.iter().filter(|line| !replaced(line)).collect()
}

/// What `cell status` prints. `records` are the records of the tenants.
#[must_use]
pub fn cell(report: &Report, records: Option<u64>) -> Answer {
    if !report.answers() {
        return no_answer(report);
    }
    let state = overall(report);
    let issues = issues(report);
    let shown = shown(report);
    let details = shown.iter().map(|line| {
        let journals = held(report, line).map(|held| held.len());
        let journals = journals.map(|n| count(n, "journal", "journals"));
        let mut facts = vec![
            state_of(report, line).to_owned(),
            journals.unwrap_or_else(|| "journals unknown".to_owned()),
        ];
        if line.controller {
            facts.push("controller".to_owned());
        }
        if line.is_unheard() {
            facts.push("not heard by the controller".to_owned());
        }
        facts.extend(load::facts(line));
        (line.socket.to_string(), facts)
    });
    let details = report.machines.is_some().then(|| details.collect());
    let controller = match report.controller {
        Controller::At(node) => node.to_string(),
        Controller::Silent(node) => format!("{node} (DOWN)"),
        Controller::None => "none".to_owned(),
        Controller::Unknown => "unknown".to_owned(),
    };
    let journals = report.count.map(|count| {
        let own = report.journals.len() - count;
        format!("{count}, and {own} of paros")
    });
    let page = Page::says(&cell_verdict("cell", report, &issues), &issues)
        .section("Configuration", configuration())
        .section(
            "Cell",
            [
                ("Id", number(report.cell)),
                ("Universe", number(report.universe)),
                ("Nodes", cell_nodes(report)),
                ("Controller", controller),
                ("Fault tolerance", nodes(report.tolerance)),
            ],
        )
        .section(
            "Data",
            [
                ("Journal health", cell_health(report)),
                ("Tenants", tenants(report)),
                ("Journals", number(journals)),
                ("Records", number(records)),
                ("Fewest spares left", number(report.spares)),
            ],
        )
        .details("Node details", details);

    let each = shown.iter().map(|line| {
        json!({
            "node": line.socket.to_string(),
            "state": node_word(line.state),
            "heard_by_controller": line.heard,
            "journals": held(report, line).map(|held| held.len()),
            "load": load::json(line),
        })
    });
    let each: Vec<Json> = each.collect();
    let journals = report.journals.iter().map(|line| {
        json!({
            "journal": line.name,
            "state": line.state.word(),
            "reason": reason(line),
            "can_lose_nodes": line.tolerance,
            "spares": line.spares,
        })
    });
    let json = json!({
        "available": works(&report.journals, report.count.is_some()),
        "state": word_of_all(state),
        "cell": report.cell.map(|id| id.to_string()),
        "universe": report.universe.map(|id| id.to_string()),
        "can_lose_nodes": report.tolerance,
        "controller": match report.controller {
            Controller::At(node) | Controller::Silent(node) => Some(node.to_string()),
            Controller::None | Controller::Unknown => None,
        },
        "controller_state": controller_word(report.controller),
        "new_journals": configuration_json(),
        "fewest_spares": report.spares,
        "tenants": report.tenants,
        "records": records,
        "nodes": report.machines.as_ref().map(|_| each),
        "journals": journals.collect::<Vec<_>>(),
        "every_journal_is_known": report.count.is_some(),
        "issues": issue::json(&issues),
    });
    Answer {
        text: page.end(),
        json,
    }
}

/// The state of the controller of the cell, for a program.
fn controller_word(controller: Controller) -> &'static str {
    match controller {
        Controller::At(_) => "up",
        Controller::Silent(_) => "down",
        Controller::None => "none",
        Controller::Unknown => "unknown",
    }
}

/// The shape of a new journal.
fn configuration() -> Vec<(&'static str, String)> {
    let members = Shape::CELL.members();
    let acceptors = match Shape::CELL.quorum {
        QuorumSystem::Majority => members.to_string(),
        QuorumSystem::Grid { rows, cols } => format!("{members} (grid {rows} x {cols})"),
    };
    vec![
        ("Acceptors per journal", acceptors),
        ("Replicas per journal", replicas().to_string()),
        ("Spares per journal", format!("up to {}", Shape::SPARES)),
    ]
}

/// The same for a program.
fn configuration_json() -> Json {
    json!({
        "acceptors": Shape::CELL.members(),
        "grid": match Shape::CELL.quorum {
            QuorumSystem::Majority => Json::Null,
            QuorumSystem::Grid { rows, cols } => json!({"rows": rows, "columns": cols}),
        },
        "replicas": replicas(),
        "most_spares": Shape::SPARES,
    })
}

/// The replicas of a new journal.
fn replicas() -> u32 {
    let counts = Shape::CELL.counts();
    let replicas = counts.filter(|(role, _)| *role == IndexRole::Replica);
    replicas.map(|(_, count)| count).sum()
}

/// The nodes in service, with those that are not up.
fn cell_nodes(report: &Report) -> String {
    let Some(machines) = &report.machines else {
        return "unknown".to_owned();
    };
    let of = |state| machines.iter().filter(|line| line.state == state).count();
    let not_up = [
        MachineState::Silent,
        MachineState::New,
        MachineState::Unknown,
    ];
    let not_up = not_up.into_iter().filter(|state| of(*state) > 0);
    let not_up = not_up.map(|state| format!("{} {}", of(state), node_state(state)));
    let not_up: Vec<String> = not_up.collect();
    let in_service = machines.len() - of(MachineState::Lost);
    if not_up.is_empty() {
        in_service.to_string()
    } else {
        format!("{in_service} ({})", not_up.join(", "))
    }
}

/// What is wrong in the cell.
fn issues(report: &Report) -> Vec<Issue> {
    let mut issues = Vec::new();
    for line in shown(report) {
        let node = line.socket;
        let of = |name, message| Some(Issue::of_node(name, node, message));
        issues.extend(match line.state {
            MachineState::Silent => of(IssueName::NodeDown, down(report, node)),
            MachineState::New => of(
                IssueName::NodeNew,
                format!("Node {node} is new. The cell did not take it yet."),
            ),
            MachineState::Unknown => Some(node_unknown(report, node)),
            MachineState::Lost => of(
                IssueName::NodeLostDisk,
                format!("Node {node} lost its disk."),
            ),
            MachineState::Answers => unheard(line),
        });
    }
    if report.machines.is_none() {
        issues.push(Issue::of_cell(
            IssueName::NodesNotListed,
            "Nobody could list the nodes of the cell.",
        ));
        issues.extend(no_answers(report));
    }
    if report.count.is_none() {
        issues.push(journals_not_listed());
    }
    issues.extend(sick(report));
    match report.controller {
        Controller::At(_) => {}
        Controller::Silent(node) => issues.push(Issue::of_node(
            IssueName::ControllerDown,
            node,
            "The controller is down. Another node takes its place, and a create waits.",
        )),
        Controller::None => issues.push(Issue::of_cell(
            IssueName::NoController,
            "The cell has no controller now. A create waits.",
        )),
        Controller::Unknown => issues.push(Issue::of_cell(
            IssueName::ControllerUnknown,
            "Nobody could say which node is the controller.",
        )),
    }
    let machines = report.machines.as_deref().unwrap_or_default();
    let of = |state| machines.iter().filter(|line| line.state == state).count();
    // The controller puts a journal only on the nodes that it hears.
    let unheard = machines.iter().filter(|line| line.is_unheard()).count();
    let up = of(MachineState::Answers) - unheard;
    let needed = Shape::CELL.least_machines();
    // A node whose state is unknown can be up.
    if report.machines.is_some() && up + of(MachineState::Unknown) < needed {
        let up = if unheard > 0 {
            format!("the controller hears {}", count(up, "node", "nodes"))
        } else {
            count(up, "node is up", "nodes are up")
        };
        issues.push(Issue::of_cell(
            IssueName::CreateWaits,
            format!("A create waits: {up}, and a new journal needs {needed}."),
        ));
    }
    // Nobody passes over a silent replica or a silent unbatcher: the client
    // waits for its own re-send.
    let waits = |line: &JournalLine| {
        let waits = [
            (IndexRole::Replica, "a replica"),
            (IndexRole::Unbatcher, "an unbatcher"),
        ];
        waits.map(|(role, name)| line.down.contains(&role).then_some(name))
    };
    let slow = report.journals.iter();
    let slow = slow.filter(|line| line.state != JournalState::Unavailable);
    let slow = slow.map(|line| (line.name.as_str(), waits(line)));
    let slow: Vec<_> = slow.filter(|(_, down)| *down != [None; 2]).collect();
    if !slow.is_empty() {
        let who = count(slow.len(), "journal", "journals");
        let down: BTreeSet<&str> = slow
            .iter()
            .flat_map(|(_, down)| down)
            .flatten()
            .copied()
            .collect();
        let down = down.into_iter().collect::<Vec<_>>().join(" or ");
        issues.push(Issue::of_journals(
            IssueName::WritesSlow,
            slow.into_iter().map(|(name, _)| name),
            format!("Some writes are slow: {down} of {who} is down."),
        ));
    }
    issues.extend(no_spare_left(report));
    // The line of a node that is down says it already.
    let is_down = |at: &SocketAddr| {
        let mut machines = machines.iter();
        machines.any(|line| line.socket == *at && line.state == MachineState::Silent)
    };
    let others = report.others.iter().filter(|(at, _)| !is_down(at));
    issues.extend(others.map(|(at, cell)| in_other(*at, *cell)));
    issues
}

/// One issue for each address of this cell that did not answer.
fn no_answers(report: &Report) -> impl Iterator<Item = Issue> + '_ {
    let silent = report.asked.iter().filter(|(_, asked)| asked.is_silent());
    let silent = silent.filter(|(node, _)| !report.others.contains_key(node));
    silent.map(|(node, _)| {
        let line = format!("Node {node} did not answer.");
        Issue::of_node(IssueName::NodeNoAnswer, *node, line)
    })
}

/// Why the state of `node` is not known.
fn not_known(report: &Report, node: SocketAddr) -> String {
    match report.asked.get(&node) {
        Some(Asked::Late) => format!("Node {node} gave no answer yet: it can be only slow."),
        Some(Asked::Silent) => {
            format!(
                "Node {node} does not answer here, but the controller does not say that it is down."
            )
        }
        _ => format!("Nobody could say if node {node} is up."),
    }
}

/// The issue of a node, when nobody could say its state.
fn node_unknown(report: &Report, node: SocketAddr) -> Issue {
    let line = not_known(report, node);
    Issue::of_node(IssueName::NodeUnknown, node, line)
}

fn journals_not_listed() -> Issue {
    Issue::of_cell(
        IssueName::JournalsNotListed,
        "Nobody could list all the journals of the cell.",
    )
}

/// The issue of a node that answers here, and that the controller does not hear.
fn unheard(line: &MachineLine) -> Option<Issue> {
    let node = line.socket;
    let why = if line.controller {
        "It is the controller, so it can be slow."
    } else {
        "If this stays, look at the network between them."
    };
    let says = format!("Node {node} is up, but the controller does not hear it. {why}");
    let issue = || Issue::of_node(IssueName::NodeNotHeard, node, says);
    line.is_unheard().then(issue)
}

/// The line of a node that does not answer. When a node of another cell has its
/// address, a new start there cannot bring it back.
fn down(report: &Report, node: SocketAddr) -> String {
    match report.others.get(&node) {
        Some(cell) => format!("Node {node} is DOWN: its address is in another cell: {cell}."),
        None => format!("Node {node} is DOWN. Start it again."),
    }
}

/// One issue for each state but the healthy one, the worst first. Its message names
/// the first journals.
fn sick(report: &Report) -> Vec<Issue> {
    const NAMED: usize = 3;
    let mut states: BTreeMap<u8, Vec<&JournalLine>> = BTreeMap::new();
    for line in &report.journals {
        if line.state != JournalState::Healthy {
            states.entry(rank(line.state)).or_default().push(line);
        }
    }
    let issue = |lines: &Vec<&JournalLine>| {
        let all = lines.iter().map(|line| line.name.as_str());
        let names: Vec<&str> = all.clone().take(NAMED).collect();
        let more = match lines.len().saturating_sub(NAMED) {
            0 => String::new(),
            more => format!(" and {more} more"),
        };
        let n = lines.len();
        let what = if lines[0].state == JournalState::NoAnswer {
            count(n, "journal does not answer", "journals do not answer")
        } else {
            let state = lines[0].state.word();
            format!("{} {state}", count(n, "journal is", "journals are"))
        };
        let message = format!("{what}: {}{more}.", names.join(", "));
        let name = IssueName::of_state(lines[0].state)?;
        Some(Issue::of_journals(name, all, message))
    };
    states.values().rev().filter_map(issue).collect()
}

/// The issue of the journals that cannot replace one more node.
fn no_spare_left(report: &Report) -> Option<Issue> {
    // A spare on a node that is away comes back with it. Without the list of
    // the nodes, nobody knows whether one is.
    let machines = report.machines.as_ref()?;
    let holds_a_spare = |line: &MachineLine| {
        matches!(line.state, MachineState::Silent | MachineState::Unknown)
            && line.journals.is_none_or(|(_, spares)| spares > 0)
    };
    let bare = report.journals.iter();
    let bare = bare.filter(|line| line.spares == Some(0));
    let bare: Vec<&str> = bare.map(|line| line.name.as_str()).collect();
    if bare.is_empty() || machines.iter().any(holds_a_spare) {
        return None;
    }
    let who = count(bare.len(), "journal has", "journals have");
    let message = format!(
        "{who} no spare left: the next node that loses its disk must join again before they heal."
    );
    Some(Issue::of_journals(IssueName::NoSpareLeft, bare, message))
}

/// The roles of the machine of `line` in each journal where it has one. `None`
/// when a journal is not known. A new machine that the cell did not take has
/// none: the line still has the id of the machine that lost its disk.
fn held<'a>(report: &'a Report, line: &MachineLine) -> Option<Vec<(&'a str, Vec<&'a RoleLine>)>> {
    if line.state == MachineState::New {
        return Some(Vec::new());
    }
    report.count?;
    let of = |journal: &'a JournalLine| {
        let roles = journal.roles.as_ref()?.iter();
        let roles: Vec<_> = roles.filter(|role| role.on == line.id).collect();
        Some((journal.name.as_str(), roles))
    };
    let mut held = report.journals.iter().map(of).collect::<Option<Vec<_>>>()?;
    held.retain(|(_, roles)| !roles.is_empty());
    Some(held)
}

fn node(node: SocketAddr, report: &Report) -> Result<(Answer, bool), CommandError> {
    let machines = report.machines.as_ref();
    machines.ok_or(CommandError::Unknown("which nodes the cell has"))?;
    let shown = shown(report);
    let line = shown.into_iter().find(|line| line.socket == node);
    let line = line.ok_or(CommandError::NoNode(node))?;
    let mut known: Vec<(String, Vec<String>)> = Vec::new();
    let mut unknown = Vec::new();
    let new = line.state == MachineState::New;
    for journal in report.journals.iter().filter(|_| !new) {
        let Some(roles) = &journal.roles else {
            unknown.push(journal.name.as_str());
            continue;
        };
        let here = roles.iter().filter(|role| role.on == line.id);
        let here: Vec<String> = here
            .map(|role| {
                let spare = if role.spare { "spare " } else { "" };
                let lost = if role.lost { ", lost its store" } else { "" };
                format!("{spare}{}{lost}", title(role.duty))
            })
            .collect();
        if !here.is_empty() {
            known.push((journal.name.clone(), here));
        }
    }
    let sentence = match line.state {
        MachineState::Answers => format!("The node {node} is up."),
        MachineState::Silent => down(report, node),
        MachineState::New => format!("The node {node} is new: the cell did not take it yet."),
        MachineState::Lost => format!("The node {node} lost its disk."),
        MachineState::Unknown => not_known(report, node),
    };
    let mut issues: Vec<Issue> = unheard(line).into_iter().collect();
    if !unknown.is_empty() {
        let message = format!("Nobody could say its roles in: {}.", unknown.join(", "));
        let journals = unknown.iter().copied();
        issues.push(Issue::of_journals(
            IssueName::RolesUnknown,
            journals,
            message,
        ));
    }
    if report.count.is_none() && !new {
        issues.push(journals_not_listed());
    }
    let mut others = report.others.clone();
    if line.state == MachineState::Silent {
        // The sentence says it.
        others.remove(&node);
    }
    issues.extend(others.iter().map(|(at, cell)| in_other(*at, *cell)));
    let every = held(report, line).map(|held| held.len());
    let journals = match every {
        Some(every) => every.to_string(),
        None => format!("{} known, and others can be there", known.len()),
    };
    let controls = match report.controller {
        // The controller was the machine that lost its disk.
        _ if new => Some(false),
        Controller::At(at) | Controller::Silent(at) => Some(at == node),
        Controller::None => Some(false),
        Controller::Unknown => None,
    };
    let controller = match (controls, report.controller) {
        (Some(true), Controller::Silent(_)) => "yes, and it does not answer",
        (Some(true), _) => "yes",
        (Some(false), _) => "no",
        (None, _) => "unknown",
    };
    let page = Page::says(&sentence, &issues).section(
        "Node",
        [
            ("Address", node.to_string()),
            ("State", state_of(report, line).to_owned()),
            ("Controls the cell", controller.to_owned()),
            ("Journals", journals),
        ],
    );
    let page = match load::section(line) {
        Some((title, lines)) => page.section(title, lines),
        None => page,
    };
    let page = page.details("Role details", Some(known.clone()));
    let json = json!({
        "node": node.to_string(),
        "state": node_word(line.state),
        "heard_by_controller": line.heard,
        "address_in_cell": report.others.get(&node).map(ToString::to_string),
        "controller": controls,
        "controller_state": controller_word(report.controller),
        "load": load::json(line),
        "every_journal_is_known": every.is_some(),
        "issues": issue::json(&issues),
        "journals": known.iter().map(|(name, roles)| json!({
            "journal": name,
            "roles": roles,
        })).collect::<Vec<_>>(),
        "unknown_journals": unknown,
    });
    let text = page.end();
    Ok((Answer { text, json }, line.state == MachineState::Answers))
}

/// A part of the names of a cell: it holds journals.
enum Part<'a> {
    Tenant(&'a TenantName),
    /// A namespace, and whether it stays in its cell.
    Namespace(&'a NamespacePath, bool),
}

/// The page of `part`, with the health of its journals.
fn part(part: &Part<'_>, facts: &Facts, report: &Report) -> (Answer, bool) {
    let (kind, name, tenant, pinned) = match part {
        Part::Tenant(tenant) => ("tenant", tenant.to_string(), *tenant, false),
        Part::Namespace(path, pinned) => ("namespace", path.to_string(), &path.tenant, *pinned),
    };
    let start = format!("{name}/");
    let facts = facts.named().into_iter();
    let facts: BTreeMap<String, &JournalFact> =
        facts.filter(|(name, _)| name.starts_with(&start)).collect();
    let lines = report.journals.iter();
    let lines = lines.filter(|line| facts.contains_key(&line.name)).cloned();
    // The same report, of this part alone.
    let of = Report {
        journals: lines.collect(),
        ..report.clone()
    };
    let lines = &of.journals;
    let worst = worst(lines);
    let state = worst.map_or(JournalState::Healthy, |line| line.state);
    let every: Option<Vec<usize>> = lines.iter().map(|line| line.tolerance).collect();
    let least = every.map(|every| every.into_iter().min());
    let tolerance = match least {
        // No journal is there to lose.
        Some(None) => "no journals".to_owned(),
        Some(tolerance) => nodes(tolerance),
        None => nodes(None),
    };
    let health_of_all = if lines.is_empty() {
        "no journals".to_owned()
    } else {
        health(worst)
    };
    let details = lines.iter().map(|line| {
        let records = facts[&line.name].len();
        let of = vec![
            line.state.word().replace('_', " "),
            records.map_or_else(
                || "records unknown".to_owned(),
                |n| {
                    if n == 1 {
                        "1 record".to_owned()
                    } else {
                        format!("{n} records")
                    }
                },
            ),
            can_lose(line.tolerance),
        ];
        (line.name.clone(), of)
    });
    let available = lines.iter().all(|line| line.state.works());
    let records = facts.values().map(|fact| fact.len()).sum::<Option<u64>>();
    let mut issues = sick(&of);
    issues.extend(in_other_cells(report));
    let sentence = verdict(&format!("{kind} {name}"), lines, true, &issues);
    let is_own = *tenant == TenantName::paros();
    let note = Some(note(is_own, pinned)).filter(|note| !note.is_empty());
    let note = note.map(|note| ("Note", note));
    let values = [
        ("Journal health", health_of_all),
        ("Journals", lines.len().to_string()),
        ("Records", number(records)),
        ("Fault tolerance", tolerance),
    ];
    let page = Page::says(&sentence, &issues)
        .section(&capital(kind), note.into_iter().chain(values))
        .details("Journal details", Some(details.collect()));
    let mut json = json!({
        (kind): name,
        "used_by_paros": is_own,
        "available": works(lines, true),
        "state": worst.map(|_| word_of_all(state)),
        "reason": worst.and_then(reason),
        "can_lose_nodes": least.flatten(),
        "issues": issue::json(&issues),
        "records": records,
        "journals": lines.iter().map(|line| json!({
            "journal": line.name,
            "state": line.state.word(),
            "records": facts[&line.name].len(),
            "can_lose_nodes": line.tolerance,
        })).collect::<Vec<_>>(),
    });
    if let Part::Namespace(..) = part {
        json["pinned"] = pinned.into();
    }
    let text = page.end();
    (Answer { text, json }, available)
}

/// The issue of a journal on a node of it that does not answer.
fn down_node(node: SocketAddr) -> Issue {
    let line = format!("Node {node} is DOWN: parosctl node status {node}");
    Issue::of_node(IssueName::NodeDown, node, line)
}

/// What is wrong with the nodes of `roles`: one issue for each node and state,
/// with the tasks in it.
fn away(report: &Report, roles: &[RoleLine]) -> Vec<Issue> {
    let mut nodes: BTreeMap<(SocketAddr, &str), Vec<&RoleLine>> = BTreeMap::new();
    for role in roles {
        if role.lost || role.state != MachineState::Answers {
            let at = nodes.entry((role.socket, role_word(role))).or_default();
            at.push(role);
        }
    }
    let issue = |((node, _), roles): (&(SocketAddr, &str), &Vec<&RoleLine>)| {
        let tasks: Vec<&str> = roles.iter().map(|role| title(role.duty)).collect();
        let tasks = tasks.join(", ");
        match roles[0].state {
            MachineState::Silent => down_node(*node),
            MachineState::Unknown => node_unknown(report, *node),
            MachineState::Lost | MachineState::New => Issue::of_node(
                IssueName::NodeLostDisk,
                *node,
                format!("Node {node} lost its disk, and these tasks of the journal: {tasks}."),
            ),
            MachineState::Answers => Issue::of_node(
                IssueName::TasksLostStore,
                *node,
                format!("Node {node} is up, and these tasks on it lost their store: {tasks}."),
            ),
        }
    };
    nodes.iter().map(issue).collect()
}

/// What the calls answered for the journal `path`.
fn find<'a>(path: &JournalPath, facts: &'a Facts) -> Result<&'a JournalFact, CommandError> {
    const WHERE: CommandError = CommandError::Unknown("whether the cell has this journal");
    let tenant = &path.of.tenant;
    let fact = if path.is_own() {
        facts.cell.ok_or(WHERE)?;
        let name = path.to_string();
        let mut own = facts.own().into_iter();
        own.find_map(|(one, fact)| (one == name).then_some(fact))
    } else {
        let journals = facts.tenants.as_ref().ok_or(WHERE)?.get(tenant);
        let journals = journals.ok_or_else(|| CommandError::NoTenant(tenant.clone()))?;
        journals.as_ref().ok_or(WHERE)?.get(path)
    };
    fact.ok_or_else(|| CommandError::NoJournal {
        path: path.clone(),
        near: None,
    })
}

fn journal(
    path: &JournalPath,
    facts: &Facts,
    report: &Report,
) -> Result<(Answer, bool), CommandError> {
    let fact = find(path, facts)?;
    let name = path.to_string();
    let line = report.journals.iter().find(|line| line.name == name);
    let line = line.ok_or(CommandError::Unknown("the state of the journal"))?;
    let records = match fact.records {
        Some((first, next)) if first < next => {
            format!("{} (positions {first} to {})", next - first, next - 1)
        }
        _ => number(fact.len()),
    };
    let writer = match fact.claimed {
        _ if path.is_own() => "only paros itself",
        Some(true) => "only the program that claimed it",
        Some(false) => "everyone",
        None => "unknown",
    };
    let controllers = waits::lines(fact, report);
    let mut issues = line
        .roles
        .as_deref()
        .map_or_default(|roles| away(report, roles));
    if line.roles.is_none() {
        // The nodes that the cell booked for it can still say what is wrong.
        let booked = fact.description.as_ref().map(Description::machines);
        let machines = report.machines.iter().flatten();
        let down = machines.filter(|machine| {
            machine.state == MachineState::Silent
                && booked.is_some_and(|booked| booked.contains_key(&machine.id))
        });
        issues.extend(down.map(|machine| down_node(machine.socket)));
        issues.push(Issue::of_journals(
            IssueName::RolesUnknown,
            [&name],
            "Nobody could say which nodes have its roles.",
        ));
    }
    issues.extend(waits::issues(&name, &controllers));
    if issues.is_empty()
        && let Some(state) = IssueName::of_state(line.state)
    {
        issues.push(Issue::of_journals(state, [&name], health(Some(line))));
    }
    issues.extend(in_other_cells(report));
    let sentence = match line.state {
        JournalState::Unavailable => format!("The journal {path} is unavailable."),
        JournalState::NoAnswer => format!("The journal {path} does not answer."),
        _ => verdict(
            &format!("journal {path}"),
            std::slice::from_ref(line),
            true,
            &issues,
        ),
    };
    let page = Page::says(&sentence, &issues).section(
        "Journal",
        [
            ("Health", health(Some(line))),
            ("Writer", writer.to_owned()),
            ("Records", records),
            ("Fault tolerance", nodes(line.tolerance)),
            ("Spares left", number(line.spares)),
        ],
    );
    let page = match &line.roles {
        Some(roles) => page.section("Roles", role_lines(roles)),
        None => page,
    };
    let known = fact.description.as_ref();
    let details = known.map(|_| waits::details(&controllers));
    let page = page.details("Controller details", details);
    let object = |role: &RoleLine| -> Json {
        json!({
            "role": title(role.duty),
            "node": role.socket.to_string(),
            "spare": role.spare,
            "state": role_word(role),
            "grid_row": role.row,
            "log_percent": role.log,
        })
    };
    let json = json!({
        "journal": name,
        "available": works(std::slice::from_ref(line), true),
        "state": line.state.word(),
        "reason": reason(line),
        "issues": issue::json(&issues),
        "writer": if path.is_own() { Some("paros") } else { fact.claimed.map(crate::data::writer) },
        "can_lose_nodes": line.tolerance,
        "spares": line.spares,
        "first_position": fact.records.map(|records| records.0),
        "next_position": fact.records.map(|records| records.1),
        "roles": line.roles.as_ref().map(|roles| roles.iter().map(object).collect::<Vec<_>>()),
        "controllers": known.map(|_| waits::json(&controllers)),
    });
    let text = page.end();
    Ok((Answer { text, json }, line.state.works()))
}

/// The state of a task for a program. The disk of its own machine is gone when
/// another machine answers at the address.
fn role_word(role: &RoleLine) -> &'static str {
    match role.state {
        MachineState::Answers if role.lost => "lost its store",
        MachineState::New => node_word(MachineState::Lost),
        state => node_word(state),
    }
}

/// One line for each role, one for each row of the grid, and one for the
/// spares of a role.
fn role_lines(roles: &[RoleLine]) -> Vec<(String, String)> {
    let mut lines: Vec<(String, String)> = Vec::new();
    for role in roles {
        let name = title(role.duty);
        let title = match (role.spare, role.row) {
            (true, _) => format!("Spare {name}s"),
            (false, Some(row)) => format!("{}s, grid row {row}", capital(name)),
            (false, None) => format!("{}s", capital(name)),
        };
        let state = match (role.state, role_word(role)) {
            (_, "up") => match role.log.filter(|percent| *percent < 100) {
                Some(percent) => format!(" (has {percent}% of the log)"),
                None => String::new(),
            },
            (MachineState::Silent, _) => format!(" ({})", node_state(role.state)),
            (_, word) => format!(" ({word})"),
        };
        let node = format!("{}{state}", role.socket);
        match lines.last_mut() {
            Some((last, nodes)) if *last == title => {
                nodes.push_str(", ");
                nodes.push_str(&node);
            }
            _ => lines.push((title, node)),
        }
    }
    lines
}

/// `word` with a capital letter.
fn capital(word: &str) -> String {
    let (first, rest) = word.split_at(1);
    format!("{}{rest}", first.to_uppercase())
}

/// The name of one task.
fn title(duty: Duty) -> &'static str {
    match duty {
        Duty::Acceptor => "acceptor",
        Duty::Matchmaker => "matchmaker",
        Duty::Index(IndexRole::Replica) => "replica",
        Duty::Index(IndexRole::ProxyLeader) => "proxy leader",
        Duty::Index(IndexRole::Batcher) => "batcher",
        Duty::Index(IndexRole::Unbatcher) => "unbatcher",
        Duty::Controller => "controller",
    }
}
