//! What `status` prints for each [`Level`], from the [`Facts`]. It is pure.
//!
//! A line of a table names the thing that it is about in its first column, and
//! the JSON has the same facts. A fact that nobody could say is `unknown` in
//! the text and `null` in the JSON.

use std::collections::BTreeMap;
use std::net::SocketAddr;

use paros_client::MachineId;
use paros_consensus::membership::QuorumSystem;
use serde_json::{Value as Json, json};

use super::{
    Controller, Facts, Healing, JournalFact, JournalLine, JournalState, MachineLine, MachineState,
    NEW, Report, Seat, report, title,
};
use crate::{Answer, CommandError, JournalPath, Level, table};

/// The answer for `level`, and whether what it asks about is available.
///
/// # Errors
///
/// [`CommandError`], when the cell has no such thing, or nobody could say.
pub fn view(level: &Level, facts: &Facts) -> Result<(Answer, bool), CommandError> {
    let report = report(facts);
    if !report.answers() {
        let text: String = (report.asked.keys())
            .map(|node| format!("  {node}\n"))
            .collect();
        let text = format!("Cell: unavailable, no node answered. These were asked:\n{text}");
        let nodes: Vec<String> = report.asked.keys().map(ToString::to_string).collect();
        let json = json!({"available": false, "state": "no_answer", "asked": nodes});
        return Ok((Answer { text, json }, false));
    }
    match level {
        Level::Universe => Ok(universe(&report)),
        Level::Cell => Ok(cell(&report)),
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

/// What a state means for a person, or nothing when all is well.
fn meaning(state: JournalState) -> Option<&'static str> {
    Some(match state {
        JournalState::Healthy => return None,
        JournalState::Short => "it answers, a role with no spare is down, and some writes are slow",
        JournalState::Healing(Healing::Moving) => "it answers, and it moves to other nodes",
        JournalState::Healing(Healing::Silent) => {
            "it answers, and a spare takes the place of a node that is down"
        }
        JournalState::Healing(Healing::Unknown) => {
            "it answers, and the state of one of its nodes is unknown"
        }
        JournalState::CannotHeal => "it answers, and no spare is left for a node that is down",
        JournalState::Unavailable => "too many of its nodes are down",
        JournalState::NoAnswer => "no node of it answered",
        JournalState::Unknown => "nobody could say",
    })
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

fn worst<'a>(lines: impl Iterator<Item = &'a JournalLine>) -> JournalState {
    let states = lines.map(|line| line.state);
    states
        .max_by_key(|state| rank(*state))
        .unwrap_or(JournalState::Healthy)
}

fn nodes(count: Option<usize>) -> String {
    match count {
        None => "unknown".to_owned(),
        Some(1) => "1 node".to_owned(),
        Some(count) => format!("{count} nodes"),
    }
}

fn number(value: Option<impl ToString>) -> String {
    value.map_or_else(|| "unknown".to_owned(), |value| value.to_string())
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

fn universe(report: &Report) -> (Answer, bool) {
    let available = report.is_available();
    let state = worst(report.journals.iter());
    // One cell, and no cell has a name: an address of it stands for it.
    let name = match report.controller {
        Controller::At(socket) | Controller::Silent(socket) => Some(socket),
        Controller::None | Controller::Unknown => report.asked.keys().next().copied(),
    };
    let name = number(name);
    let up = up(report);
    let count = up.map(|(up, of)| format!("{up} of {of} up"));
    let row = vec![
        format!("(at {name})"),
        word(state).to_owned(),
        number(count),
        number(report.tenants),
        number(report.count),
        nodes(report.tolerance),
    ];
    let titles = ["CELL", "STATE", "NODES", "TENANTS", "JOURNALS", "CAN LOSE"];
    let head = if available { "available" } else { "degraded" };
    let text = format!(
        "Universe: {head}, 1 cell\n\n{}",
        table(&titles, [row].into_iter())
    );
    let json = json!({
        "available": available,
        "cells": [{
            "address": name,
            "available": available,
            "state": word(state),
            "nodes": up.map(|up| up.1),
            "nodes_up": up.map(|up| up.0),
            "tenants": report.tenants,
            "journals": report.count,
            "can_lose_nodes": report.tolerance,
        }],
    });
    (Answer { text, json }, available)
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

fn cell(report: &Report) -> (Answer, bool) {
    let available = report.is_available();
    let state = worst(report.journals.iter());
    let head = if available { "available" } else { "degraded" };
    let mut text = format!(
        "Cell: {head}, {}, can lose {}\n\n",
        word(state),
        nodes(report.tolerance)
    );
    let shown = shown(report);
    let rows = shown.iter().map(|line| {
        let mut notes = Vec::new();
        if line.controller {
            notes.push("controller of the cell");
        }
        if line.state == MachineState::New {
            notes.push(NEW);
        }
        vec![
            line.socket.to_string(),
            node_state(line.state).to_owned(),
            number(line.journals.map(|(members, spares)| members + spares)),
            notes.join(", "),
        ]
    });
    if report.machines.is_some() {
        text.push_str(&table(&["NODE", "STATE", "JOURNALS", "NOTE"], rows));
    } else {
        text.push_str("Nodes: unknown\n");
    }
    let mut states: BTreeMap<u8, (&str, usize)> = BTreeMap::new();
    for line in &report.journals {
        let state = states.entry(rank(line.state));
        state.or_insert((word(line.state), 0)).1 += 1;
    }
    let states: Vec<String> = (states.values())
        .map(|(state, count)| format!("{count} {state}"))
        .collect();
    let of = match report.count {
        Some(count) => format!(
            " ({count} of tenants, {} of the cell)",
            report.journals.len() - count
        ),
        None => " (the list is unknown)".to_owned(),
    };
    text.push_str(&format!("\nJournals: {}{of}\n", states.join(", ")));
    match report.controller {
        Controller::At(_) => {}
        Controller::Silent(node) => text.push_str(&format!(
            "Controller: {node} is down, another node takes its place. A create waits.\n"
        )),
        Controller::None => text.push_str("Controller: none. A create waits.\n"),
        Controller::Unknown => text.push_str("Controller: unknown\n"),
    }
    for line in shown {
        if line.state == MachineState::Silent {
            text.push_str(&format!("Next: start node {} again\n", line.socket));
        }
    }
    let machines = self::shown(report);
    let json = json!({
        "available": available,
        "state": word(state),
        "can_lose_nodes": report.tolerance,
        "controller": match report.controller {
            Controller::At(node) => Some(node.to_string()),
            _ => None,
        },
        "nodes": report.machines.as_ref().map(|_| machines.iter().map(|line| json!({
            "node": line.socket.to_string(),
            "state": node_state(line.state).to_lowercase(),
            "journals": line.journals.map(|(members, spares)| members + spares),
        })).collect::<Vec<_>>()),
        "journals": report.journals.iter().map(|line| json!({
            "journal": line.name,
            "state": word(line.state),
            "can_lose_nodes": line.tolerance,
        })).collect::<Vec<_>>(),
    });
    (Answer { text, json }, available)
}

/// Each journal with its name, those of the cell first.
fn named(facts: &Facts) -> Vec<(String, &JournalFact)> {
    let mut named = vec![
        ("(cell)/control".to_owned(), &facts.control),
        ("(cell)/election".to_owned(), &facts.election),
    ];
    for (tenant, journals) in facts.tenants.iter().flatten() {
        for (name, fact) in journals.iter().flatten() {
            named.push((format!("{tenant}/{name}"), fact));
        }
    }
    named
}

fn node(node: SocketAddr, facts: &Facts, report: &Report) -> Result<(Answer, bool), CommandError> {
    let machines = report.machines.as_ref();
    machines.ok_or(CommandError::Unknown("which nodes the cell has"))?;
    let shown = shown(report);
    let line = shown.into_iter().find(|line| line.socket == node);
    let line = line.ok_or(CommandError::NoNode(node))?;
    let mut held = Vec::new();
    let mut unknown = Vec::new();
    for (name, fact) in named(facts) {
        let Some(roles) = roles(facts, fact) else {
            unknown.push(name);
            continue;
        };
        let here = roles.into_iter().filter(|role| role.on == node);
        let here: Vec<String> = here
            .map(|role| {
                let spare = if role.spare { "spare " } else { "" };
                format!("{spare}{}", role.role)
            })
            .collect();
        if !here.is_empty() {
            held.push((name, here));
        }
    }
    let state = node_state(line.state);
    let controller = if line.controller {
        ", controller of the cell"
    } else {
        ""
    };
    let rows = held
        .iter()
        .map(|(name, roles)| vec![name.clone(), roles.join(", ")]);
    let mut text = format!("Node {node}: {state}{controller}\n\n");
    text.push_str(&table(&["JOURNAL", "ROLES ON THIS NODE"], rows));
    if !unknown.is_empty() {
        text.push_str(&format!("\nUnknown for: {}\n", unknown.join(", ")));
    }
    if line.state == MachineState::Silent {
        text.push_str(&format!("\nNext: start node {node} again\n"));
    }
    let json = json!({
        "node": node.to_string(),
        "state": state.to_lowercase(),
        "controller": line.controller,
        "journals": held.iter().map(|(name, roles)| json!({
            "journal": name,
            "roles": roles,
        })).collect::<Vec<_>>(),
        "unknown_journals": unknown,
    });
    Ok((Answer { text, json }, line.state == MachineState::Answers))
}

fn tenant(tenant: &str, facts: &Facts, report: &Report) -> (Answer, bool) {
    let start = format!("{tenant}/");
    let facts = named(facts).into_iter();
    let facts: BTreeMap<String, &JournalFact> =
        facts.filter(|(name, _)| name.starts_with(&start)).collect();
    let lines = report.journals.iter();
    let lines: Vec<_> = lines
        .filter(|line| facts.contains_key(&line.name))
        .collect();
    let state = worst(lines.iter().copied());
    let rows = lines.iter().map(|line| {
        vec![
            line.name.clone(),
            word(line.state).to_owned(),
            number(facts[&line.name].records.map(|(first, next)| next - first)),
            nodes(line.tolerance),
        ]
    });
    let available = lines.iter().all(|line| line.state.works());
    let text = if lines.is_empty() {
        format!("Tenant {tenant}: no journals\n")
    } else {
        let titles = ["JOURNAL", "STATE", "RECORDS", "CAN LOSE"];
        format!(
            "Tenant {tenant}: {}\n\n{}",
            word(state),
            table(&titles, rows)
        )
    };
    let json = json!({
        "tenant": tenant,
        "available": available,
        "state": word(state),
        "journals": lines.iter().map(|line| json!({
            "journal": line.name,
            "state": word(line.state),
            "records": facts[&line.name].records.map(|(first, next)| next - first),
            "can_lose_nodes": line.tolerance,
        })).collect::<Vec<_>>(),
    });
    (Answer { text, json }, available)
}

/// One task of a journal, on its node.
struct Role {
    role: &'static str,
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
            role,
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
    let mut text = format!(
        "Journal {path}: {}, can lose {}\n",
        word(line.state),
        nodes(line.tolerance)
    );
    if let Some(meaning) = meaning(line.state) {
        text.push_str(&format!("This means: {meaning}\n"));
    }
    text.push_str(&match fact.records {
        None => "Records: unknown\n".to_owned(),
        Some((first, next)) if first == next => "Records: 0\n".to_owned(),
        Some((first, next)) => format!(
            "Records: {} (positions {first} to {})\n",
            next - first,
            next - 1
        ),
    });
    let roles = roles(facts, fact);
    if let Some(roles) = &roles {
        text.push('\n');
        text.push_str(&role_table(roles));
    }
    let object = |role: &Role| -> Json {
        json!({
            "role": role.role,
            "node": role.on.to_string(),
            "spare": role.spare,
            "state": node_state(role.state).to_lowercase(),
            "grid_row": role.row,
        })
    };
    let json = json!({
        "journal": name,
        "available": line.state.works(),
        "state": word(line.state),
        "can_lose_nodes": line.tolerance,
        "first_position": fact.records.map(|records| records.0),
        "next_position": fact.records.map(|records| records.1),
        "roles": roles.map(|roles| roles.iter().map(object).collect::<Vec<_>>()),
    });
    Ok((Answer { text, json }, line.state.works()))
}

/// One line for each role, one for each row of the grid, and one for the
/// spares of a role.
fn role_table(roles: &[Role]) -> String {
    let mut lines: Vec<(String, Vec<String>)> = Vec::new();
    for role in roles {
        let title = match (role.spare, role.row) {
            (true, _) => format!("spare {}", role.role),
            (false, Some(row)) => format!("{} (grid row {row})", role.role),
            (false, None) => role.role.to_owned(),
        };
        let state = match role.state {
            MachineState::Answers => String::new(),
            state => format!(" ({})", node_state(state)),
        };
        let node = format!("{}{state}", role.on);
        match lines.last_mut() {
            Some((last, nodes)) if *last == title => nodes.push(node),
            _ => lines.push((title, vec![node])),
        }
    }
    let rows = lines
        .into_iter()
        .map(|(title, nodes)| vec![title, nodes.join(", ")]);
    table(&["ROLE", "NODES"], rows)
}
