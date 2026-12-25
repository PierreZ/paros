//! What `status` prints for each [`Level`], from the [`Facts`]. It is pure.
//!
//! The text has the layout of `status` in `fdbcli` ([`Page`]), and the JSON has
//! the same facts. A fact that nobody could say is `unknown` in the text and
//! `null` in the JSON. A value that no call gives, such as the load of a disk, is
//! in neither.

use std::collections::BTreeMap;
use std::net::SocketAddr;

use paros_client::MachineId;
use paros_consensus::membership::QuorumSystem;
use paros_control::cell::{IndexRole, Shape};
use serde_json::{Value as Json, json};

use super::layout::Page;
use super::{
    Controller, Facts, Healing, JournalFact, JournalLine, JournalState, MachineLine, MachineState,
    Report, Seat, report,
};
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
    match level {
        Level::Universe => Ok((universe(&report), report.is_available())),
        Level::Cell => Ok((cell(&report, records(facts)), report.is_available())),
        Level::Node { node } => self::node(*node, facts, &report),
        Level::Tenant { tenant } => {
            let tenants = facts.tenants.as_ref();
            let tenants = tenants.ok_or(CommandError::Unknown("which tenants the cell has"))?;
            let journals = tenants.get(tenant);
            let journals = journals.ok_or_else(|| CommandError::NoTenant(tenant.clone()))?;
            if journals.is_none() {
                return Err(CommandError::Unknown("which journals the tenant has"));
            }
            Ok(self::tenant(&tenant.to_string(), facts, &report))
        }
        Level::Journal { journal } => self::journal(journal, facts, &report),
    }
}

/// The whole answer when no node answered: nothing else is known.
fn no_answer(report: &Report) -> Answer {
    let nodes: Vec<String> = report.asked.keys().map(ToString::to_string).collect();
    let silent = nodes
        .iter()
        .map(|node| (node.clone(), vec!["no answer".to_owned()]));
    let page = Page::says("The cell is unavailable: no node answered.", &[]);
    Answer {
        text: page
            .details("Nodes that were asked", Some(silent.collect()))
            .end(),
        json: json!({"available": false, "state": "no_answer", "asked": nodes}),
    }
}

/// The word for a state, in the text and in the JSON.
fn word(state: JournalState) -> &'static str {
    match state {
        JournalState::Healthy => "healthy",
        JournalState::Short => "short",
        JournalState::Healing(_) => "healing",
        JournalState::CannotHeal => "stuck",
        JournalState::Unavailable => "unavailable",
        JournalState::NoAnswer | JournalState::Unknown => "unknown",
    }
}

/// The value of a line on the health: a state that is not healthy says why.
fn health(state: JournalState) -> String {
    let why = match state {
        JournalState::Healthy => return "Healthy".to_owned(),
        JournalState::Unknown => return "unknown".to_owned(),
        JournalState::Short => "a role that has no spare is down",
        JournalState::Healing(Healing::Moving) => "it moves to other nodes",
        JournalState::Healing(Healing::Silent) => "a spare takes the place of a node that is down",
        JournalState::Healing(Healing::Unknown) => "the state of a node is unknown",
        JournalState::CannotHeal => "no spare is left for a node that is down",
        JournalState::Unavailable => "too many nodes are down",
        JournalState::NoAnswer => return "unknown: no node of it answered".to_owned(),
    };
    format!("{}: {why}", word(state).to_uppercase())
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

fn worst(states: impl Iterator<Item = JournalState>) -> JournalState {
    let worst = states.max_by_key(|state| rank(*state));
    worst.unwrap_or(JournalState::Healthy)
}

/// The state of the cell: the one of its worst journal. A journal that no list
/// names can be in any state.
fn overall(report: &Report) -> JournalState {
    let states = report.journals.iter().map(|line| line.state);
    let not_listed = report.count.is_none().then_some(JournalState::Unknown);
    worst(states.chain(not_listed))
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

fn number(value: Option<impl ToString>) -> String {
    value.map_or_else(|| "unknown".to_owned(), |value| value.to_string())
}

/// How many records `fact` has.
fn held(fact: &JournalFact) -> Option<u64> {
    fact.records.map(|(first, next)| next - first)
}

/// How many records the journals of the tenants have.
fn records(facts: &Facts) -> Option<u64> {
    let journals = facts.tenants.as_ref()?.values();
    let of_tenant = |journals: &Option<BTreeMap<_, JournalFact>>| {
        journals.as_ref()?.values().map(held).sum::<Option<u64>>()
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
    // One cell, and no cell has a name: an address of it stands for it.
    let name = if let Controller::At(socket) = report.controller {
        Some(socket)
    } else {
        let mut asked = report.asked.iter();
        asked
            .find(|(_, answered)| **answered)
            .map(|(node, _)| *node)
    };
    let name = number(name);
    let up = up(report);
    let issues = if issues(report).is_empty() && state == JournalState::Healthy {
        Vec::new()
    } else {
        vec![format!(
            "The cell at {name} has issues: parosctl status cell"
        )]
    };
    let details = vec![
        word(state).to_owned(),
        up.map_or_else(
            || "nodes unknown".to_owned(),
            |(up, of)| format!("{up} of {of} nodes up"),
        ),
        can_lose(report.tolerance),
    ];
    let page = Page::new("universe", report.is_available(), &issues)
        .section(
            "Universe",
            [
                ("Cells", "1".to_owned()),
                ("Nodes", number(up.map(|(_, of)| of))),
                ("Tenants", number(report.tenants)),
                ("Journals", number(report.count)),
                ("Fault tolerance", nodes(report.tolerance)),
            ],
        )
        .details("Cell details", Some(vec![(format!("at {name}"), details)]));
    let json = json!({
        "available": report.is_available(),
        "cells": [{
            "address": name,
            "available": report.is_available(),
            "state": word(state),
            "nodes": up.map(|up| up.1),
            "nodes_up": up.map(|up| up.0),
            "tenants": report.tenants,
            "journals": report.count,
            "can_lose_nodes": report.tolerance,
        }],
    });
    Answer {
        text: page.end(),
        json,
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
fn node_word(state: MachineState) -> &'static str {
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

/// What `status cell` prints. `records` are the records of the tenants.
#[must_use]
pub fn cell(report: &Report, records: Option<u64>) -> Answer {
    if !report.answers() {
        return no_answer(report);
    }
    let state = overall(report);
    let issues = issues(report);
    let shown = shown(report);
    let details = shown.iter().map(|line| {
        let journals = line.journals.map(|(members, spares)| members + spares);
        let journals = journals.map(|n| count(n, "journal", "journals"));
        let mut facts = vec![
            node_state(line.state).to_owned(),
            journals.unwrap_or_else(|| "journals unknown".to_owned()),
        ];
        if line.controller {
            facts.push("controller".to_owned());
        }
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
        let of_cell = report.journals.len() - count;
        format!("{count}, and {of_cell} of the cell")
    });
    let page = Page::new("cell", report.is_available(), &issues)
        .section("Configuration", configuration())
        .section(
            "Cell",
            [
                ("Nodes", cell_nodes(report)),
                ("Controller", controller),
                ("Fault tolerance", nodes(report.tolerance)),
            ],
        )
        .section(
            "Data",
            [
                ("Journal health", health(state)),
                ("Tenants", number(report.tenants)),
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
            "journals": line.journals.map(|(members, spares)| members + spares),
        })
    });
    let each: Vec<Json> = each.collect();
    let journals = report.journals.iter().map(|line| {
        json!({
            "journal": line.name,
            "state": word(line.state),
            "can_lose_nodes": line.tolerance,
            "spares": line.spares,
        })
    });
    let json = json!({
        "available": report.is_available(),
        "state": word(state),
        "can_lose_nodes": report.tolerance,
        "controller": match report.controller {
            Controller::At(node) => Some(node.to_string()),
            _ => None,
        },
        "tenants": report.tenants,
        "records": records,
        "nodes": report.machines.as_ref().map(|_| each),
        "journals": journals.collect::<Vec<_>>(),
        "every_journal_is_known": report.count.is_some(),
        "issues": issues,
    });
    Answer {
        text: page.end(),
        json,
    }
}

/// The shape of a new journal.
fn configuration() -> Vec<(&'static str, String)> {
    let members = Shape::CELL.members();
    let acceptors = match Shape::CELL.quorum {
        QuorumSystem::Majority => members.to_string(),
        QuorumSystem::Grid { rows, cols } => format!("{members} (grid {rows} x {cols})"),
    };
    let replicas = Shape::CELL.counts();
    let replicas = replicas.filter(|(role, _)| *role == IndexRole::Replica);
    let replicas: u32 = replicas.map(|(_, count)| count).sum();
    vec![
        ("Acceptors per journal", acceptors),
        ("Replicas per journal", replicas.to_string()),
        ("Spares per journal", format!("up to {}", Shape::SPARES)),
    ]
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

/// What is wrong in the cell, one line for each issue.
fn issues(report: &Report) -> Vec<String> {
    let mut issues = Vec::new();
    for line in shown(report) {
        let node = line.socket;
        issues.extend(match line.state {
            MachineState::Silent => Some(down(node)),
            MachineState::New => Some(format!("Node {node} is new. The cell did not take it yet.")),
            MachineState::Unknown => Some(format!("Nobody could say if node {node} is up.")),
            MachineState::Lost => Some(format!("Node {node} lost its disk.")),
            MachineState::Answers => None,
        });
    }
    if report.machines.is_none() {
        issues.push("Nobody could list the nodes of the cell.".to_owned());
        let silent = report.asked.iter().filter(|(_, answered)| !**answered);
        issues.extend(silent.map(|(node, _)| format!("Node {node} did not answer.")));
    }
    if report.count.is_none() {
        issues.push("Nobody could list all the journals of the cell.".to_owned());
    }
    issues.extend(sick(report));
    match report.controller {
        Controller::At(_) => {}
        Controller::Silent(_) => issues.push(
            "The controller is down. Another node takes its place, and a create waits.".to_owned(),
        ),
        Controller::None => {
            issues.push("The cell has no controller now. A create waits.".to_owned());
        }
        Controller::Unknown => {
            issues.push("Nobody could say which node is the controller.".to_owned());
        }
    }
    let machines = report.machines.as_deref().unwrap_or_default();
    let of = |state| machines.iter().filter(|line| line.state == state).count();
    let (up, needed) = (of(MachineState::Answers), Shape::CELL.least_machines());
    // A node whose state is unknown can be up.
    if report.machines.is_some() && up + of(MachineState::Unknown) < needed {
        let up = count(up, "node is up", "nodes are up");
        issues.push(format!(
            "A create waits: {up}, and a new journal needs {needed}."
        ));
    }
    // Nobody passes over a silent replica or a silent unbatcher: the client
    // waits for its own re-send.
    let slow = |line: &&JournalLine| {
        let waits = [IndexRole::Replica, IndexRole::Unbatcher];
        line.state != JournalState::Unavailable && waits.iter().any(|role| line.down.contains(role))
    };
    if let slow @ 1.. = report.journals.iter().filter(slow).count() {
        let who = count(slow, "journal", "journals");
        issues.push(format!(
            "Some writes are slow: a replica or an unbatcher of {who} is down."
        ));
    }
    issues.extend(no_spare_left(report));
    issues
}

fn down(node: SocketAddr) -> String {
    format!("Node {node} is DOWN. Start it again.")
}

/// One line for each state but the healthy one, the worst first, with the
/// first journals in it.
fn sick(report: &Report) -> Vec<String> {
    const NAMED: usize = 3;
    let mut states: BTreeMap<u8, Vec<&JournalLine>> = BTreeMap::new();
    for line in &report.journals {
        if line.state != JournalState::Healthy {
            states.entry(rank(line.state)).or_default().push(line);
        }
    }
    let line = |lines: &Vec<&JournalLine>| {
        let names = lines.iter().take(NAMED).map(|line| line.name.as_str());
        let names: Vec<&str> = names.collect();
        let more = match lines.len().saturating_sub(NAMED) {
            0 => String::new(),
            more => format!(" and {more} more"),
        };
        let who = count(lines.len(), "journal is", "journals are");
        let state = word(lines[0].state);
        format!("{who} {state}: {}{more}.", names.join(", "))
    };
    states.values().rev().map(line).collect()
}

/// The issue of the journals that cannot replace one more node.
fn no_spare_left(report: &Report) -> Option<String> {
    // A spare on a node that is away comes back with it. Without the list of
    // the nodes, nobody knows whether one is.
    let machines = report.machines.as_ref()?;
    let holds_a_spare = |line: &MachineLine| {
        matches!(line.state, MachineState::Silent | MachineState::Unknown)
            && line.journals.is_none_or(|(_, spares)| spares > 0)
    };
    let bare = report.journals.iter();
    let bare = bare.filter(|line| line.spares == Some(0)).count();
    if bare == 0 || machines.iter().any(holds_a_spare) {
        return None;
    }
    let who = count(bare, "journal has", "journals have");
    Some(format!(
        "{who} no spare left: the next node that loses its disk must join again before they heal."
    ))
}

fn node(node: SocketAddr, facts: &Facts, report: &Report) -> Result<(Answer, bool), CommandError> {
    let machines = report.machines.as_ref();
    machines.ok_or(CommandError::Unknown("which nodes the cell has"))?;
    let shown = shown(report);
    let line = shown.into_iter().find(|line| line.socket == node);
    let line = line.ok_or(CommandError::NoNode(node))?;
    let mut held = Vec::new();
    let mut unknown = Vec::new();
    for (name, fact) in facts.named() {
        let Some(roles) = roles(facts, fact) else {
            unknown.push(name);
            continue;
        };
        let here = roles.into_iter().filter(|role| role.on == node);
        let here: Vec<String> = here
            .map(|role| {
                let spare = if role.spare { "spare " } else { "" };
                format!("{spare}{}", role.title)
            })
            .collect();
        if !here.is_empty() {
            held.push((name, here));
        }
    }
    let sentence = match line.state {
        MachineState::Answers => format!("The node {node} is up."),
        MachineState::Silent => down(node),
        MachineState::New => format!("The node {node} is new: the cell did not take it yet."),
        MachineState::Lost => format!("The node {node} lost its disk."),
        MachineState::Unknown => format!("Nobody could say if the node {node} is up."),
    };
    let issues = if unknown.is_empty() {
        Vec::new()
    } else {
        vec![format!(
            "Nobody could say its roles in: {}.",
            unknown.join(", ")
        )]
    };
    let controller = if line.controller { "yes" } else { "no" };
    let page = Page::says(&sentence, &issues)
        .section(
            "Node",
            [
                ("Address", node.to_string()),
                ("State", node_state(line.state).to_owned()),
                ("Controls the cell", controller.to_owned()),
                ("Journals", held.len().to_string()),
            ],
        )
        .details("Role details", Some(held.clone()));
    let json = json!({
        "node": node.to_string(),
        "state": node_word(line.state),
        "controller": line.controller,
        "journals": held.iter().map(|(name, roles)| json!({
            "journal": name,
            "roles": roles,
        })).collect::<Vec<_>>(),
        "unknown_journals": unknown,
    });
    let text = page.end();
    Ok((Answer { text, json }, line.state == MachineState::Answers))
}

fn tenant(tenant: &str, facts: &Facts, report: &Report) -> (Answer, bool) {
    let start = format!("{tenant}/");
    let facts = facts.named().into_iter();
    let facts: BTreeMap<String, &JournalFact> =
        facts.filter(|(name, _)| name.starts_with(&start)).collect();
    let lines = report.journals.iter();
    let lines = lines.filter(|line| facts.contains_key(&line.name)).cloned();
    // The same report, of this tenant alone.
    let of = Report {
        journals: lines.collect(),
        ..report.clone()
    };
    let lines = &of.journals;
    let state = worst(lines.iter().map(|line| line.state));
    let every: Option<Vec<usize>> = lines.iter().map(|line| line.tolerance).collect();
    let tolerance = every.map(|every| every.into_iter().min());
    let tolerance = match tolerance {
        // No journal is there to lose.
        Some(None) => "no journals".to_owned(),
        Some(tolerance) => nodes(tolerance),
        None => nodes(None),
    };
    let details = lines.iter().map(|line| {
        let records = number(held(facts[&line.name]));
        let of = vec![
            word(line.state).to_owned(),
            format!("{records} records"),
            can_lose(line.tolerance),
        ];
        (line.name.clone(), of)
    });
    let available = lines.iter().all(|line| line.state.works());
    let records = facts.values().map(|fact| held(fact)).sum::<Option<u64>>();
    let page = Page::new(&format!("tenant {tenant}"), available, &sick(&of))
        .section(
            "Tenant",
            [
                ("Journal health", health(state)),
                ("Journals", lines.len().to_string()),
                ("Records", number(records)),
                ("Fault tolerance", tolerance),
            ],
        )
        .details("Journal details", Some(details.collect()));
    let json = json!({
        "tenant": tenant,
        "available": available,
        "state": word(state),
        "records": records,
        "journals": lines.iter().map(|line| json!({
            "journal": line.name,
            "state": word(line.state),
            "records": held(facts[&line.name]),
            "can_lose_nodes": line.tolerance,
        })).collect::<Vec<_>>(),
    });
    let text = page.end();
    (Answer { text, json }, available)
}

/// One task of a journal, on its node.
struct Role {
    title: &'static str,
    on: SocketAddr,
    spare: bool,
    state: MachineState,
    /// The row of the grid, from 1.
    row: Option<usize>,
}

/// The tasks that the journal has now, or `None` when nobody said them.
fn roles(facts: &Facts, fact: &JournalFact) -> Option<Vec<Role>> {
    let description = fact.description.as_ref()?;
    let seats = facts.seats(fact)?;
    let booking = description.booking();
    let role = |role, on: MachineId, spare| {
        let socket = description.machines()[&on];
        Role {
            title: role,
            on: socket,
            spare,
            state: facts.machine(on, socket),
            row: None,
        }
    };
    let of = |name, seat: &Seat| {
        let mut role = role(name, seat.on, false);
        if seat.lost {
            role.state = MachineState::Lost;
        }
        role
    };
    let mut roles = Vec::new();
    for (n, seat) in seats.nodes.values().enumerate() {
        let mut acceptor = of("acceptor", seat);
        if let QuorumSystem::Grid { cols, .. } = booking.shape.quorum {
            acceptor.row = Some(n / cols + 1);
        }
        roles.push(acceptor);
    }
    let spares = seats.spare_nodes.iter();
    roles.extend(spares.map(|on| role("acceptor", *on, true)));
    roles.extend(
        seats
            .matchmakers
            .values()
            .map(|seat| of("matchmaker", seat)),
    );
    let spares = seats.spare_matchmakers.iter();
    roles.extend(spares.map(|on| role("matchmaker", *on, true)));
    for (name, seats) in &seats.index {
        roles.extend(seats.iter().map(|seat| of(title(*name), seat)));
    }
    let controllers = booking.controllers.values();
    roles.extend(controllers.map(|on| role("controller", *on, false)));
    Some(roles)
}

fn journal(
    path: &JournalPath,
    facts: &Facts,
    report: &Report,
) -> Result<(Answer, bool), CommandError> {
    let tenants = facts.tenants.as_ref();
    let tenants = tenants.ok_or(CommandError::Unknown("which tenants the cell has"))?;
    let journals = tenants.get(&path.tenant);
    let journals = journals.ok_or_else(|| CommandError::NoTenant(path.tenant.clone()))?;
    let journals = journals.as_ref();
    let journals = journals.ok_or(CommandError::Unknown("which journals the tenant has"))?;
    let fact = journals.get(&path.journal);
    let fact = fact.ok_or_else(|| CommandError::NoJournal {
        path: path.clone(),
        near: None,
    })?;
    let name = path.to_string();
    let line = report.journals.iter().find(|line| line.name == name);
    let line = line.ok_or(CommandError::Unknown("the state of the journal"))?;
    let records = match fact.records {
        Some((first, next)) if first < next => {
            format!("{} (positions {first} to {})", next - first, next - 1)
        }
        _ => number(held(fact)),
    };
    let roles = roles(facts, fact);
    let away = roles
        .iter()
        .flatten()
        .filter(|role| role.state != MachineState::Answers);
    let mut away: Vec<SocketAddr> = away.map(|role| role.on).collect();
    away.sort_unstable();
    away.dedup();
    let mut issues: Vec<String> = away
        .into_iter()
        .map(|node| format!("Node {node} is not up: parosctl status node {node}"))
        .collect();
    if roles.is_none() {
        issues.push("Nobody could say which nodes have its roles.".to_owned());
    }
    if issues.is_empty() && line.state != JournalState::Healthy {
        issues.push(health(line.state));
    }
    let page = Page::new(&format!("journal {path}"), line.state.works(), &issues).section(
        "Journal",
        [
            ("Health", health(line.state)),
            ("Records", records),
            ("Fault tolerance", nodes(line.tolerance)),
            ("Spares left", number(line.spares)),
        ],
    );
    let page = match &roles {
        Some(roles) => page.section("Roles", role_lines(roles)),
        None => page,
    };
    let object = |role: &Role| -> Json {
        json!({
            "role": role.title,
            "node": role.on.to_string(),
            "spare": role.spare,
            "state": node_word(role.state),
            "grid_row": role.row,
        })
    };
    let json = json!({
        "journal": name,
        "available": line.state.works(),
        "state": word(line.state),
        "can_lose_nodes": line.tolerance,
        "spares": line.spares,
        "first_position": fact.records.map(|records| records.0),
        "next_position": fact.records.map(|records| records.1),
        "roles": roles.map(|roles| roles.iter().map(object).collect::<Vec<_>>()),
    });
    let text = page.end();
    Ok((Answer { text, json }, line.state.works()))
}

/// One line for each role, one for each row of the grid, and one for the
/// spares of a role.
fn role_lines(roles: &[Role]) -> Vec<(String, String)> {
    let mut lines: Vec<(String, String)> = Vec::new();
    for role in roles {
        let title = match (role.spare, role.row) {
            (true, _) => format!("Spare {}s", role.title),
            (false, Some(row)) => format!("{}s, grid row {row}", capital(role.title)),
            (false, None) => format!("{}s", capital(role.title)),
        };
        let state = match role.state {
            MachineState::Answers => String::new(),
            state => format!(" ({})", node_state(state)),
        };
        let node = format!("{}{state}", role.on);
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

/// The name of one task of `role`.
fn title(role: IndexRole) -> &'static str {
    match role {
        IndexRole::Replica => "replica",
        IndexRole::ProxyLeader => "proxy leader",
        IndexRole::Batcher => "batcher",
        IndexRole::Unbatcher => "unbatcher",
    }
}
