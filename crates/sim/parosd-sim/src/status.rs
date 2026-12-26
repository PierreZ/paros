//! The judge of `parosctl status`: what it prints is true.
//!
//! **While the faults run**, the cell changes during the calls of a `status`,
//! so the judge holds only what no moment of the calls can excuse. A machine
//! that was down for all of them never shows as one that answers. Neither does
//! a machine that lost its disk before them, whose address a new machine has,
//! unless the cell knows the new one. No journal with a member, a replica, a proxy
//! leader, a batcher or an unbatcher on such a machine is healthy.
//!
//! A `status` never takes longer than [`LONGEST`].
//!
//! **In the quiet tail**, `status` must come to the truth: each machine that
//! runs answers, the others do not, the controller is the machine that has the
//! turn, and every journal is there, in its true state, with its members in force. The
//! judge compares the whole [`Report`] with the one that the harness makes
//! ([`truth`]): also the spares, the fault tolerance, and the members and the
//! spares of each machine.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use moonpool_sim::{LocalTimeProvider, RandomProvider, SimContext, SimProviders};
use paros_client::{Client, MachineId};
use paros_control::cell::{Booking, Cell, IndexRole, Machine, Plan, Shape};
use paros_protocol::{Health, MachineHealth};
use parosctl::status::{
    Asked, Controller, ControllerFact, FACTS, Facts, JournalFact, JournalLine, JournalState,
    LONGEST, MachineLine, MachineState, Report, gather, print_details, report,
};

use crate::numbers::{NO_SPARE, NO_SPARE_MATCHMAKER};
use crate::planted::Break;
use crate::record::{Presence, Record};

/// A person who runs `parosctl status` again and again.
pub(crate) struct Looker {
    ctx: SimContext,
    record: Record,
    planted: Option<Break>,
    /// The planted [`Break::StatusForgetsRoles`] keeps the state of the journal
    /// and forgets only which roles are down. No journal is then falsely
    /// healthy, so only the comparison with the truth can see it.
    names_only: bool,
    /// The first controller that a planted break saw.
    first: Mutex<Option<ControllerFact>>,
    /// The first answer of the journal of the election that it saw.
    election: Mutex<Option<JournalFact>>,
}

impl Looker {
    pub(crate) fn new(ctx: &SimContext, planted: Option<Break>) -> Self {
        Self {
            ctx: ctx.clone(),
            record: Record::of(ctx),
            planted,
            names_only: planted == Some(Break::StatusForgetsRoles) && ctx.random().random_bool(0.5),
            first: Mutex::default(),
            election: Mutex::default(),
        }
    }

    /// One `status`, judged as one that runs with the faults.
    pub(crate) async fn look(&self, client: &Client<SimProviders>) -> Report {
        let before = self.record.presence();
        let began = self.ctx.time().timer();
        let facts_for = match self.planted {
            Some(Break::StatusHasNoLimit) => Duration::from_secs(3_600),
            _ => FACTS,
        };
        let mut facts = gather(client, facts_for).await;
        let took = self.ctx.time().timer().saturating_sub(began);
        if took > LONGEST {
            let why = format!("status: it took {took:?}, and {LONGEST:?} is the limit");
            self.record.red(why);
        }
        self.change(&mut facts);
        let mut said = report(&facts);
        if self.planted == Some(Break::StatusForgetsRoles) {
            for line in &mut said.journals {
                line.down.clear();
                if line.state == JournalState::Short && !self.names_only {
                    line.state = JournalState::Healthy;
                    line.tolerance = Some(Shape::CELL.tolerates());
                }
            }
            said.tolerance = said.journals.iter().filter_map(|line| line.tolerance).min();
        }
        self.record.count("status");
        let tenants = facts.tenants.iter().flat_map(BTreeMap::values).flatten();
        let journals = tenants.flat_map(BTreeMap::values);
        let mut journals = journals.chain([&facts.control, &facts.election]);
        // The quiet tail has its own counts, so that it does not stand for a
        // look while the faults run. A look between two waves, or before the
        // machines can restart, stands for none.
        let (faults, over) = (self.record.has_faults(), self.record.is_over());
        let count = |what, tail| match (faults, over) {
            (true, _) => self.record.count(what),
            (false, true) => self.record.count(tail),
            (false, false) => {}
        };
        if journals.any(|fact| fact.members.as_ref().is_some_and(|now| now.moving)) {
            count("status in a move", "status in a move after the faults");
        }
        if said.controller == Controller::None {
            count(
                "status with no controller",
                "status with no controller after the faults",
            );
        }
        let healing = |line: &JournalLine| matches!(line.state, JournalState::Healing(_));
        if said.journals.iter().any(healing) {
            count(
                "status of a healing journal",
                "status of a healing journal after the faults",
            );
        }
        let short = |line: &JournalLine| !line.down.is_empty();
        if said.journals.iter().any(short) {
            count(
                "status of a journal short of a role",
                "status of a journal short of a role after the faults",
            );
        }
        let cannot = |line: &JournalLine| line.state == JournalState::CannotHeal;
        if said.journals.iter().any(cannot) {
            count(
                "status of a journal that cannot heal",
                "status of a journal that cannot heal after the faults",
            );
        }
        let mut machines = said.machines.iter().flatten();
        if machines.any(|line| line.state == MachineState::New) {
            self.record
                .count("status showed a machine that did not register");
        }
        if !said.asked.values().any(|answered| *answered) {
            self.record.count("status with no answer");
        }
        let after = self.record.presence();
        let cell = self.record.reigns().cell();
        for why in lies(&said, &before, &after, cell.as_ref()) {
            let text = print_details(&said);
            self.record.red(format!("status: {why}, in:\n{text}"));
        }
        said
    }

    /// Changes the answer to `health` as a wrong controller would give it.
    pub(crate) fn change_health(&self, machines: &mut [MachineHealth]) {
        if self.planted == Some(Break::HealthHidesTask) {
            for machine in machines {
                machine.tasks.pop();
            }
        }
    }

    /// Changes `facts` as a wrong `gather` would fill them.
    fn change(&self, facts: &mut Facts) {
        let machines = facts.machines.iter().flatten();
        let ids: BTreeMap<SocketAddr, MachineId> = machines
            .filter(|(_, machine)| machine.in_service)
            .map(|(id, machine)| (machine.socket, *id))
            .collect();
        match self.planted {
            Some(Break::StatusTrustsSilence) => {
                for (socket, asked) in &mut facts.asked {
                    if let Some(id) = ids.get(socket)
                        && *asked == Asked::Silent
                    {
                        *asked = Asked::Is(*id);
                    }
                }
                let health = facts.controller.iter_mut();
                for health in health.flat_map(|controller| controller.health.values_mut()) {
                    *health = Health::Answers;
                }
            }
            Some(Break::StatusTrustsAddress) => {
                for (socket, asked) in &mut facts.asked {
                    if let (Some(id), Asked::Is(_)) = (ids.get(socket), *asked) {
                        *asked = Asked::Is(*id);
                    }
                }
            }
            Some(Break::StatusKeepsController) => {
                let mut first = self.first.lock().unwrap_or_else(PoisonError::into_inner);
                if first.is_none() {
                    first.clone_from(&facts.controller);
                }
                facts.controller.clone_from(&first);
            }
            Some(Break::StatusForgetsLostTasks) => {
                if let Some(controller) = &mut facts.controller {
                    controller.lost.clear();
                }
            }
            Some(Break::StatusKeepsMembers) => {
                let mut first = self.election.lock().unwrap_or_else(PoisonError::into_inner);
                if facts.election.members.is_some() {
                    facts.election = first.get_or_insert(facts.election.clone()).clone();
                }
            }
            _ => {}
        }
    }
}

/// What `said` cannot excuse, when the machines were as `before` at its start
/// and as `after` at its end. `cell` is the newest state of the cell.
fn lies(
    said: &Report,
    before: &BTreeMap<String, Presence>,
    after: &BTreeMap<String, Presence>,
    cell: Option<&Cell>,
) -> Vec<String> {
    let gone = |socket: &SocketAddr| {
        let ip = socket.ip().to_string();
        let (then, now) = (before.get(&ip)?, after.get(&ip)?);
        if then.starts != now.starts {
            return None;
        }
        if !then.up {
            return Some("was down");
        }
        let id = then.id?;
        let known = cell.is_none_or(|cell| cell.machines().contains_key(&id));
        (!known).then_some("was a new machine")
    };
    let mut lies = Vec::new();
    for line in said.machines.iter().flatten() {
        if line.state == MachineState::Answers
            && let Some(why) = gone(&line.socket)
        {
            lies.push(format!("{} answers, and it {why}", line.socket));
        }
    }
    for line in &said.journals {
        let members = line.members.iter().flatten();
        for (member, why) in members.filter_map(|member| Some((member, gone(member)?))) {
            // Both say that every member answers.
            if matches!(line.state, JournalState::Healthy | JournalState::Short) {
                lies.push(format!(
                    "{} has whole members, and {member} {why}",
                    line.name
                ));
            }
        }
        // A `Healthy` journal has every task with an index too.
        let booking = cell.and_then(|cell| Some((cell, booked(cell, &line.name)?)));
        if let Some((cell, booking)) = booking
            && line.state == JournalState::Healthy
        {
            for (seat, on) in &booking.places {
                let machine = on.last().and_then(|id| cell.machines().get(id));
                if let Some(why) = machine.and_then(|machine| gone(&machine.socket)) {
                    lies.push(format!(
                        "{} is healthy, and the machine of its {:?} {why}",
                        line.name, seat.role
                    ));
                }
            }
        }
    }
    lies
}

/// The booking of the journal that `status` calls `name`.
fn booked<'a>(cell: &'a Cell, name: &str) -> Option<&'a Booking> {
    match name {
        "(cell)/control" => Some(cell.control()),
        "(cell)/election" => Some(cell.election()),
        _ => {
            let mut of = cell.tenants().iter().flat_map(|(tenant, one)| {
                let journals = one.journals.iter();
                journals.map(move |(journal, entry)| (format!("{tenant}/{journal}"), entry))
            });
            of.find_map(|(one, entry)| (one == name).then_some(&entry.booking))
        }
    }
}

/// The members of one journal in force, and its spares, as the harness sees
/// them. A machine is there one time for each task.
pub(crate) struct InForce {
    /// The name of the journal, with the one of its tenant.
    pub(crate) name: String,
    /// The machines of its nodes in force.
    pub(crate) nodes: Vec<MachineId>,
    /// The machines of its matchmakers in force.
    pub(crate) matchmakers: Vec<MachineId>,
    /// The machines of its other nodes.
    pub(crate) spare_nodes: Vec<MachineId>,
    /// The machines of its other matchmakers.
    pub(crate) spare_matchmakers: Vec<MachineId>,
    /// The machines whose node of this journal lost its store.
    pub(crate) lost_nodes: BTreeSet<MachineId>,
    /// The machines whose matchmaker of this journal lost its store.
    pub(crate) lost_matchmakers: BTreeSet<MachineId>,
    /// The machine of each task with an index, now, and whether the task lost
    /// its store.
    pub(crate) index: Vec<(IndexRole, MachineId, bool)>,
    /// The machines of its controllers.
    pub(crate) controllers: Vec<MachineId>,
}

impl InForce {
    /// How many members in force are down for good: no spare answers from its store.
    fn short(
        members: &[MachineId],
        spares: &[MachineId],
        lost: &BTreeSet<MachineId>,
        states: &BTreeMap<MachineId, MachineState>,
    ) -> usize {
        let runs =
            |id: &&MachineId| states.get(id) == Some(&MachineState::Answers) && !lost.contains(id);
        if spares.iter().any(|id| runs(&id)) {
            return 0;
        }
        members.len() - members.iter().filter(runs).count()
    }

    /// How many nodes in force no spare can replace.
    fn short_nodes(&self, states: &BTreeMap<MachineId, MachineState>) -> usize {
        Self::short(&self.nodes, &self.spare_nodes, &self.lost_nodes, states)
    }

    /// What a controller of the journal waits for, as the numbers call it.
    pub(crate) fn wait(&self, states: &BTreeMap<MachineId, MachineState>) -> Option<&'static str> {
        let (now, spares) = (&self.matchmakers, &self.spare_matchmakers);
        if self.short_nodes(states) > 0 {
            Some(NO_SPARE)
        } else if Self::short(now, spares, &self.lost_matchmakers, states) > 0 {
            Some(NO_SPARE_MATCHMAKER)
        } else {
            None
        }
    }
}

/// The report of the cell of `plan` that is `cell`, whose machines are in `states` and
/// whose `journals` are healthy, short of a node that no spare can replace, or
/// short of a task with an index:
/// the two of the cell, then the ones of the tenants. `controller` has the turn.
pub(crate) fn truth(
    plan: Option<&Plan>,
    cell: &Cell,
    states: &BTreeMap<MachineId, MachineState>,
    journals: &[InForce],
    controller: Option<SocketAddr>,
) -> Report {
    let state = |id: &MachineId| states.get(id).copied().unwrap_or(MachineState::Lost);
    let line = |(id, machine): (&MachineId, &Machine)| {
        let holds = |one: &&InForce| one.nodes.contains(id) || one.matchmakers.contains(id);
        let waits = |one: &&InForce| {
            // `status` counts a spare until a machine that answers says that its
            // store is gone (`MachineLine::journals`).
            let whole = |lost: &BTreeSet<MachineId>| {
                state(id) != MachineState::Answers || !lost.contains(id)
            };
            let node = one.spare_nodes.contains(id) && whole(&one.lost_nodes);
            let matchmaker = one.spare_matchmakers.contains(id) && whole(&one.lost_matchmakers);
            !holds(one) && (node || matchmaker)
        };
        // A machine that lost its disk holds nothing.
        let journals = match state(id) {
            MachineState::Lost => &[],
            _ => journals,
        };
        MachineLine {
            socket: machine.socket,
            state: state(id),
            journals: Some((
                journals.iter().filter(holds).count(),
                journals.iter().filter(waits).count(),
            )),
            controller: machine.in_service && controller == Some(machine.socket),
        }
    };
    let mut machines: Vec<MachineLine> = cell.machines().iter().map(line).collect();
    machines.sort_by_key(|line| (line.socket, line.state == MachineState::Lost));
    let runs = |id: &MachineId, lost: &BTreeSet<MachineId>| {
        state(id) == MachineState::Answers && !lost.contains(id)
    };
    let ready = |spares: &[MachineId], lost: &BTreeSet<MachineId>| {
        spares.iter().filter(|id| runs(id, lost)).count()
    };
    // Every member of a healthy journal answers. A journal never heals from a
    // member that is down when no spare node answers from its store, and it
    // tolerates one loss less.
    let line = |one: &InForce| {
        let at = one.nodes.iter().map(|id| cell.machines()[id].socket);
        let mut members: Vec<SocketAddr> = at.collect();
        members.sort_unstable();
        let spares = ready(&one.spare_nodes, &one.lost_nodes);
        let short = one.short_nodes(states);
        let (mut index_down, mut left) = (BTreeSet::new(), BTreeMap::new());
        for (role, on, lost) in &one.index {
            let up = !lost && state(on) == MachineState::Answers;
            *left.entry(*role).or_insert(0_usize) += usize::from(up);
            if !up {
                index_down.insert(*role);
            }
        }
        // Three tasks of each role: a move needs two replicas, and one task of
        // each other role is enough.
        let spare_tasks = left.iter().map(|(role, left)| match role {
            IndexRole::Replica => left.saturating_sub(2),
            IndexRole::ProxyLeader | IndexRole::Batcher | IndexRole::Unbatcher => {
                left.saturating_sub(1)
            }
        });
        let spare_tasks = spare_tasks.min();
        let ends_moves = left.get(&IndexRole::Replica).is_none_or(|left| *left >= 2);
        let tolerance = Shape::CELL.tolerates().checked_sub(short);
        JournalLine {
            name: one.name.clone(),
            state: if short > 0 || !ends_moves {
                JournalState::CannotHeal
            } else if index_down.is_empty() {
                JournalState::Healthy
            } else {
                JournalState::Short
            },
            members: Some(members),
            down: index_down,
            spares: Some(spares.min(ready(&one.spare_matchmakers, &one.lost_matchmakers))),
            tolerance: tolerance.map(|nodes| spare_tasks.map_or(nodes, |tasks| nodes.min(tasks))),
        }
    };
    let lines: Vec<JournalLine> = journals.iter().map(line).collect();
    Report {
        cell: plan.map(Plan::cell),
        universe: plan.map(Plan::universe),
        others: BTreeMap::new(),
        // A new machine answers too, at the address of the one that it replaces.
        asked: (states.iter())
            .map(|(id, state)| (cell.machines()[id].socket, *state != MachineState::Silent))
            .collect(),
        machines: Some(machines),
        controller: controller.map_or(Controller::None, Controller::At),
        tenants: Some(cell.tenants().len()),
        // The two journals of the cell are in no count.
        count: Some(lines.len() - 2),
        tolerance: lines.iter().filter_map(|line| line.tolerance).min(),
        spares: lines.iter().filter_map(|line| line.spares).min(),
        journals: lines,
    }
}

/// What `said` says wrong of a cell that is as `truth`. `None` when it is the
/// whole truth, and the cell has a controller.
pub(crate) fn untrue(said: &Report, truth: &Report) -> Option<String> {
    let available = parosctl::status::print(said).contains("The cell is available.");
    let is_true = said == truth && matches!(said.controller, Controller::At(_)) && available;
    let print = print_details;
    (!is_true).then(|| format!("the truth is\n{}\nin:\n{}", print(truth), print(said)))
}
