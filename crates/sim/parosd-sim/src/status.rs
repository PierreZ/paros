//! The judge of `parosctl status`: what it prints is true.
//!
//! **While the faults run**, the cell changes during the calls of a `status`,
//! so the judge holds only what no moment of the calls can excuse. A machine
//! that was down for all of them never shows as one that answers. Neither does
//! a machine that lost its disk before them, whose address a new machine has,
//! unless the cell knows the new one. No journal with such a member is healthy.
//!
//! A `status` never takes longer than [`LONGEST`].
//!
//! **In the quiet tail**, `status` must come to the truth: each machine that
//! runs answers, the others do not, the controller is the machine that has the
//! turn, and every journal is there, healthy, with its members in force.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use moonpool_sim::{LocalTimeProvider, SimContext, SimProviders};
use paros_client::{Client, MachineId};
use paros_control::cell::Cell;
use paros_protocol::Health;
use parosctl::status::{
    Asked, Controller, ControllerFact, FACTS, Facts, JournalFact, JournalLine, JournalState,
    LONGEST, MachineState, Report, gather, print_details, report,
};

use crate::planted::Break;
use crate::record::{Presence, Record};

/// A person who runs `parosctl status` again and again.
pub(crate) struct Looker {
    ctx: SimContext,
    record: Record,
    planted: Option<Break>,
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
        let said = report(&facts);
        self.record.count("status");
        let tenants = facts.tenants.iter().flat_map(BTreeMap::values).flatten();
        let journals = tenants.flat_map(BTreeMap::values);
        let mut journals = journals.chain([&facts.control, &facts.election]);
        if journals.any(|fact| fact.members.as_ref().is_some_and(|now| now.moving)) {
            self.record.count("status in a move");
        }
        if said.controller == Controller::None {
            self.record.count("status with no controller");
        }
        let healing = |line: &JournalLine| matches!(line.state, JournalState::Healing(_));
        if said.journals.iter().any(healing) {
            self.record.count("status of a healing journal");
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
            if line.state == JournalState::Healthy {
                lies.push(format!("{} is healthy, and {member} {why}", line.name));
            }
        }
    }
    lies
}

/// The cell as the harness sees it.
#[derive(Debug)]
pub(crate) struct Truth {
    /// The state of each machine in service, by its address.
    pub(crate) machines: BTreeMap<SocketAddr, MachineState>,
    /// The nodes in force of each journal, by its name with its tenant.
    pub(crate) journals: BTreeMap<String, BTreeSet<SocketAddr>>,
    /// The number of tenants.
    pub(crate) tenants: usize,
    /// The ip of the machine that has the turn.
    pub(crate) controller: Option<String>,
}

/// What `said` says wrong of a cell that is as `truth`. `None` when it is the
/// whole truth.
pub(crate) fn untrue(said: &Report, truth: &Truth) -> Option<String> {
    let machines = said.machines.iter().flatten();
    let seen: BTreeMap<SocketAddr, MachineState> = machines
        .filter(|line| line.state != MachineState::Lost)
        .map(|line| (line.socket, line.state))
        .collect();
    let available = parosctl::status::print(said).contains("The cell is available.");
    let healthy = |line: &JournalLine| line.state == JournalState::Healthy;
    let members = |line: &JournalLine| {
        let members = line.members.iter().flatten().copied().collect();
        (line.name.clone(), members)
    };
    let journals: BTreeMap<String, BTreeSet<SocketAddr>> =
        said.journals.iter().map(members).collect();
    // A machine that is not registered can have the turn.
    let controller = match said.controller {
        Controller::At(at) => Some(at.ip().to_string()),
        Controller::Silent(_) | Controller::None | Controller::Unknown => None,
    };
    let is_true = seen == truth.machines
        && said.journals.iter().all(healthy)
        && journals == truth.journals
        && said.tenants == Some(truth.tenants)
        // The two journals of the cell are in no count.
        && said.count == Some(truth.journals.len() - 2)
        && controller.is_some()
        && controller == truth.controller
        && available;
    (!is_true).then(|| format!("the truth is {truth:?}, in:\n{}", print_details(said)))
}
