//! The judge of `parosctl status`: what it prints is true.
//!
//! **While the faults run**, the cell changes during the calls of a `status`,
//! so the judge holds only what no moment of the calls can excuse. A machine
//! that was down for all of them never shows as one that answers. Neither does
//! a machine that lost its disk before them, whose address a new machine has,
//! unless the cell knows the new one. No journal with such a member is healthy.
//!
//! **In the quiet tail**, `status` must come to the truth: each machine that
//! runs answers, the others do not, and each journal is healthy.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::{Mutex, PoisonError};

use moonpool_sim::{SimContext, SimProviders};
use paros_client::{Client, MachineId};
use paros_control::cell::Cell;
use paros_protocol::Health;
use parosctl::status::{
    Asked, Controller, ControllerFact, Facts, JournalLine, JournalState, MachineState, Report,
    gather, print_details, report,
};

use crate::planted::Break;
use crate::record::{Presence, Record};

/// A person who runs `parosctl status` again and again.
pub(crate) struct Looker {
    record: Record,
    planted: Option<Break>,
    /// The first controller that a planted break saw.
    first: Mutex<Option<ControllerFact>>,
}

impl Looker {
    pub(crate) fn new(ctx: &SimContext, planted: Option<Break>) -> Self {
        Self {
            record: Record::of(ctx),
            planted,
            first: Mutex::default(),
        }
    }

    /// One `status`, judged as one that runs with the faults.
    pub(crate) async fn look(&self, client: &Client<SimProviders>) -> Report {
        let before = self.record.presence();
        let mut facts = gather(client).await;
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

/// What `said` says wrong of a cell whose machines have the states `truth`, by
/// the address of each machine in service. `None` when it is the whole truth.
pub(crate) fn untrue(said: &Report, truth: &BTreeMap<SocketAddr, MachineState>) -> Option<String> {
    let machines = said.machines.iter().flatten();
    let seen: BTreeMap<SocketAddr, MachineState> = machines
        .filter(|line| line.state != MachineState::Lost)
        .map(|line| (line.socket, line.state))
        .collect();
    let available = parosctl::status::print(said).contains("The cell is available.");
    let healthy = |line: &JournalLine| line.state == JournalState::Healthy;
    // A machine that is not registered can have the turn.
    let runs = |at| {
        truth
            .get(at)
            .is_some_and(|state| *state != MachineState::Silent)
    };
    let is_true = seen == *truth
        && said.journals.iter().all(healthy)
        && matches!(said.controller, Controller::At(at) if runs(&at))
        && available;
    (!is_true).then(|| format!("the truth is {truth:?}, in:\n{}", print_details(said)))
}
