//! The judge of `parosctl <thing> status`: what it prints is true.
//!
//! **While the faults run**, the cell changes during the calls of a `status`,
//! so the judge holds only what no moment of the calls can excuse. A machine
//! that was down for all of them never shows as one that answers. Neither does
//! a machine that lost its disk before them, whose address a new machine has,
//! unless the cell knows the new one. No journal with a member, a replica, a proxy
//! leader, a batcher or an unbatcher on such a machine is healthy, and one that is
//! short of a role names it.
//!
//! The records of a journal hold each write that had its answer before the calls. In
//! the quiet tail, its positions are between those that a read gives before the
//! calls and after them, and it says who writes: one program that claimed the
//! journal, or everyone ([`miscounted`]).
//!
//! It never says another id than the one of the cell, and of its universe. In a run
//! with two cells the person names the machines of both, and `status` says of a machine
//! of the other one that it is there, with the id of that cell ([`Looker::apart`]).
//!
//! A `status` never takes longer than [`LONGEST`].
//!
//! **In the quiet tail**, `status` must come to the truth: each machine that
//! runs answers, the others do not, the controller is the machine that has the
//! turn, and every journal is there, in its true state, with its members in force. The
//! judge compares the whole [`Report`] with the one that the harness makes
//! ([`truth`]): also the spares, the fault tolerance, each task of a journal with
//! its machine, and the members and the spares of each machine. Then `namespace status`
//! and `tenant status` show their own journals, all of them and no other
//! ([`Looker::parts`]). `journal status` says what each controller of the journal
//! waits for: the reason, the member that is down or lost its store, and a time
//! that grows as the clock does ([`Looker::waits`]).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::net::SocketAddr;
use std::ops::RangeInclusive;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use futures::future;
use moonpool_sim::{ClockError, LocalTimeProvider, RandomProvider, SimContext, SimProviders};
use paros_client::{CellId, Client, MachineId, NamespacePath};
use paros_consensus::journal::JournalId;
use paros_consensus::membership::QuorumSystem;
use paros_control::cell::{Booking, Cell, IndexRole, Load, Machine, Owner, Plan, Shape};
use paros_journal::task::Kind;
use paros_protocol::{Health, MachineHealth};
use parosctl::Level;
use parosctl::status::{
    Asked, Controller, ControllerFact, Duty, Facts, Healing, JournalFact, JournalLine,
    JournalState, LONGEST, MachineLine, MachineState, Report, RoleLine, cell, gather, gather_level,
    report, view,
};
use serde_json::{Value as Json, json};

use crate::load;
use crate::neighbour;
use crate::planted::Break;
use crate::record::{Presence, Record};

/// A `journal status` of a journal whose controllers wait was true.
pub(crate) const OF_A_STUCK_JOURNAL: &str = "status of a journal whose repair waits";

/// The time between two `journal status` of a journal that waits.
const BETWEEN: Duration = Duration::from_secs(3);

/// By how many whole seconds the wait of a controller grows between two `status` that are
/// [`BETWEEN`] apart and take `took` in all. A machine counts the wait with `now()` of its
/// clock, which has no drift, and its two readings come over the network: the first one
/// before the time between the two `status`, and the second one after it. Each of the two
/// times is rounded down to a second, so they can show one part of a second more or less.
fn grows_by(clock: ClockError, took: Duration) -> RangeInclusive<u64> {
    let clock = ClockError {
        max_drift: Duration::ZERO,
        ..clock
    };
    let least = clock.measured(BETWEEN).start().as_secs();
    let most = *clock.measured(took).end();
    least..=most.as_secs() + u64::from(most.subsec_nanos() > 0)
}

/// A person who runs `parosctl cell status` again and again.
pub(crate) struct Looker {
    ctx: SimContext,
    record: Record,
    planted: Option<Break>,
    /// Whether the planted break takes its second way. [`Break::StatusForgetsRoles`]
    /// then keeps the state of the journal and forgets only which roles are down.
    /// [`Break::StatusMiscountsRecords`] forgets the records, and else it counts one
    /// too many. [`Break::StatusMistakesTheCell`] says a wrong id of the cell, and else
    /// it says the id of the cell for a machine of the other one.
    /// [`Break::StatusMistakesTheWait`] names another member, and else it says that no
    /// controller waits.
    second_way: bool,
    /// The first controller that a planted break saw.
    first: Mutex<Option<ControllerFact>>,
    /// The first load of each machine that it saw.
    loads: Mutex<BTreeMap<MachineId, Load>>,
    /// The first answer of the journal of the election that it saw.
    election: Mutex<Option<JournalFact>>,
    /// The first positions of each journal that it saw.
    records: Mutex<BTreeMap<JournalId, (u64, u64)>>,
}

impl Looker {
    pub(crate) fn new(ctx: &SimContext, planted: Option<Break>) -> Self {
        let has_two_ways = matches!(
            planted,
            Some(
                Break::StatusForgetsRoles
                    | Break::StatusMiscountsRecords
                    | Break::StatusMistakesTheCell
                    | Break::StatusMistakesTheWait
            )
        );
        Self {
            ctx: ctx.clone(),
            record: Record::of(ctx),
            planted,
            second_way: has_two_ways && ctx.random().random_bool(0.5),
            first: Mutex::default(),
            loads: Mutex::default(),
            election: Mutex::default(),
            records: Mutex::default(),
        }
    }

    /// The levels `namespace` and `tenant` of `status` in the quiet tail: why one of them
    /// does not say the same of its journals as `truth`.
    ///
    /// It looks at any namespace of `cell`, at a namespace whose tenant holds a journal in
    /// another namespace, because only there a mix of the two shows, and at a tenant that
    /// holds a journal, because only there one can miss.
    pub(crate) async fn parts(
        &self,
        client: &Client<SimProviders>,
        cell: &Cell,
        truth: &Report,
    ) -> Option<String> {
        let owners = [Owner::Paros, Owner::Person].into_iter();
        let tenants = owners.flat_map(|owner| cell.tenants_of(owner).map(move |one| (owner, one)));
        let all: Vec<_> = tenants
            .flat_map(|(owner, (tenant, one))| {
                one.namespaces.iter().map(move |(namespace, one)| {
                    let path = NamespacePath {
                        tenant: tenant.clone(),
                        namespace: namespace.clone(),
                    };
                    (owner, path, one.pinned)
                })
            })
            .collect();
        let journals_of = |part: &dyn fmt::Display| {
            let start = format!("{part}/");
            let lines = truth.journals.iter();
            lines.filter(|line| line.name.starts_with(&start)).count()
        };
        let beside = all.iter();
        let beside = beside.filter(|(_, path, _)| journals_of(&path.tenant) > journals_of(path));
        let of_persons = all
            .iter()
            .filter(|(owner, path, _)| *owner == Owner::Person && journals_of(&path.tenant) > 0);
        let level = |path: &NamespacePath| Level::Namespace {
            namespace: path.clone(),
        };
        let of = |(owner, path, pinned): &(Owner, NamespacePath, bool), seen| {
            (level(path), *owner, Some(*pinned), seen)
        };
        let looks = [
            self.one_of(all.iter())
                .map(|one| of(one, "status of a namespace")),
            self.one_of(beside)
                .map(|one| of(one, "status of a namespace beside a journal of its tenant")),
            self.one_of(of_persons).map(|(owner, path, _)| {
                let tenant = path.tenant.clone();
                (Level::Tenant { tenant }, *owner, None, "status of a tenant")
            }),
        ];
        // Side by side: with a machine down, each one waits for it.
        let looks = looks.into_iter().flatten();
        let looks = looks.map(|(level, owner, pinned, seen)| async move {
            let why = self.part(client, &level, owner, pinned, truth).await;
            if why.is_none() {
                self.record.count(seen);
            }
            why
        });
        future::join_all(looks).await.into_iter().flatten().next()
    }

    /// `journal status` in the quiet tail: why it does not say what the controllers of
    /// a journal of `journals`, all of `cell`, wait for. The machines are in `states`.
    ///
    /// It looks at any journal, and at one that waits, because only there a wait can
    /// miss.
    pub(crate) async fn waits(
        &self,
        client: &Client<SimProviders>,
        cell: &Cell,
        journals: &[InForce],
        states: &BTreeMap<MachineId, MachineState>,
    ) -> Option<String> {
        let waiting = journals.iter().filter(|one| one.wait(states).is_some());
        let (any, stuck) = (self.one_of(journals.iter()), self.one_of(waiting));
        let any = async {
            if let Some(any) = any {
                self.waits_of(client, cell, any, states).await?;
                self.record.count("status of a journal");
            }
            Ok(())
        };
        let stuck = async {
            if let Some(stuck) = stuck {
                self.wait_goes_on(client, cell, stuck, states).await?;
                self.record.count(OF_A_STUCK_JOURNAL);
            }
            Ok(())
        };
        let (any, stuck) = future::join(any, stuck).await;
        any.and(stuck).err()
    }

    /// Two `status` of `journal`, which waits: its time grows as the clock does.
    async fn wait_goes_on(
        &self,
        client: &Client<SimProviders>,
        cell: &Cell,
        journal: &InForce,
        states: &BTreeMap<MachineId, MachineState>,
    ) -> Result<(), String> {
        let time = self.ctx.time();
        let began = time.now();
        let first = self.waits_of(client, cell, journal, states).await?;
        if time.sleep(BETWEEN).await.is_err() {
            return Err("the run ended".to_owned());
        }
        let second = self.waits_of(client, cell, journal, states).await?;
        let clock = self.ctx.clock_error().expect("the simulation runs");
        let took = time.now().saturating_sub(began);
        let more = grows_by(clock, took);
        let grows = first.iter().zip(&second).all(|(first, second)| {
            let grown = second.checked_sub(*first);
            grown.is_some_and(|grown| more.contains(&grown))
        });
        if first.len() == second.len() && grows {
            return Ok(());
        }
        Err(format!(
            "the wait of {}: its controllers wait since {first:?} s, and {} to {} s later since {second:?} s",
            journal.name,
            more.start(),
            more.end()
        ))
    }

    /// One `status` of `journal`: the seconds that each controller gives, or why it does
    /// not say what each of them waits for.
    async fn waits_of(
        &self,
        client: &Client<SimProviders>,
        cell: &Cell,
        journal: &InForce,
        states: &BTreeMap<MachineId, MachineState>,
    ) -> Result<Vec<u64>, String> {
        let name = &journal.name;
        let level = Level::Journal {
            journal: name.parse().expect("the name of a journal"),
        };
        let mut facts = self
            .timed(name, gather_level(client, &level, LONGEST))
            .await;
        if self.planted == Some(Break::StatusMistakesTheWait) {
            self.mistake_the_wait(&mut facts);
        }
        if self.planted == Some(Break::StatusForgetsTheTime) {
            for fact in journals_mut(&mut facts) {
                let decided = fact.decided.values_mut();
                decided.for_each(|decided| decided.lasts = Duration::ZERO);
            }
        }
        let answer = match view(&level, &facts) {
            Ok((answer, _)) => answer,
            Err(error) => return Err(format!("{name}: {error}")),
        };
        let runs_for = |at: &SocketAddr| self.record.runs_for(&at.ip().to_string());
        let why = journal.false_wait(cell, states, &answer.json, runs_for);
        let issue = answer.text.contains("\nThe repair waits ");
        let why = why.or_else(|| {
            let is_true = issue == journal.wait(states).is_some();
            (!is_true).then(|| format!("a line says that the repair waits: {issue}"))
        });
        if let Some(why) = why {
            return Err(format!("the wait of {name}: {why}, in:\n{}", answer.text));
        }
        let controllers = answer.json["controllers"].as_array().into_iter().flatten();
        Ok(controllers
            .filter_map(|one| one["seconds"].as_u64())
            .collect())
    }

    /// Changes what the controllers in `facts` said, as a wrong machine would.
    fn mistake_the_wait(&self, facts: &mut Facts) {
        for fact in journals_mut(facts) {
            let Some(description) = &fact.description else {
                continue;
            };
            let booking = description.booking();
            for decided in fact.decided.values_mut().filter(|one| one.kind.waits()) {
                if self.second_way {
                    let other = |named| booking.nodes.all().find(|(id, _)| *id != named);
                    for id in &mut decided.nodes {
                        *id = other(*id).expect("a second node").0;
                    }
                    let other = |named| booking.matchmakers.all().find(|(id, _)| *id != named);
                    for id in &mut decided.matchmakers {
                        *id = other(*id).expect("a second matchmaker").0;
                    }
                } else {
                    decided.kind = Kind::Steady;
                }
            }
        }
    }

    /// The facts of a `status` of `name`, which must not take longer than [`LONGEST`].
    async fn timed(&self, name: &str, facts: impl Future<Output = Facts>) -> Facts {
        let began = self.ctx.time().timer();
        let facts = facts.await;
        let took = self.ctx.time().timer().saturating_sub(began);
        if took > LONGEST {
            let why = format!("status: {name} took {took:?}, and {LONGEST:?} is the limit");
            self.record.red(why);
        }
        facts
    }

    /// One of `all`, at random, or `None` when there is none.
    fn one_of<T>(&self, all: impl Iterator<Item = T>) -> Option<T> {
        let mut all: Vec<T> = all.collect();
        let at = (!all.is_empty()).then(|| self.ctx.random().random_range(0..all.len()))?;
        Some(all.swap_remove(at))
    }

    /// One `status` of `level`, a tenant or a namespace: why it does not say the same of
    /// its journals as `truth`. It does not judge the number of records, which can grow
    /// since `truth`.
    async fn part(
        &self,
        client: &Client<SimProviders>,
        level: &Level,
        owner: Owner,
        pinned: Option<bool>,
        truth: &Report,
    ) -> Option<String> {
        let (name, tenant) = match level {
            Level::Namespace { namespace } => (namespace.to_string(), &namespace.tenant),
            Level::Tenant { tenant } => (tenant.to_string(), tenant),
            _ => unreachable!("a tenant or a namespace"),
        };
        let shown = match self.planted {
            Some(Break::StatusMixesNamespaces) => &Level::Tenant {
                tenant: tenant.clone(),
            },
            _ => level,
        };
        let facts = self
            .timed(&name, gather_level(client, shown, LONGEST))
            .await;
        let mut answer = match view(shown, &facts) {
            Ok((answer, _)) => answer,
            Err(error) => return Some(format!("{name}: {error}")),
        };
        if shown != level {
            answer.json["pinned"] = pinned.into();
        }
        let start = format!("{name}/");
        let lines = truth.journals.iter();
        let lines: Vec<_> = lines.filter(|line| line.name.starts_with(&start)).collect();
        let journals = lines
            .iter()
            .map(|line| (line.name.as_str(), line.state.word(), line.tolerance));
        let said = answer.json["journals"].as_array().into_iter().flatten();
        let said = said.map(|one| {
            let word = |key: &str| one[key].as_str().unwrap_or_default();
            let tolerance = one["can_lose_nodes"].as_u64();
            let tolerance = tolerance.and_then(|lose| usize::try_from(lose).ok());
            (word("journal"), word("state"), tolerance)
        });
        let is_true = said.eq(journals)
            && answer.json["pinned"].as_bool() == pinned
            && answer.json["used_by_paros"] == (owner == Owner::Paros)
            && answer.json["available"] == lines.iter().all(|line| line.state.works());
        (!is_true).then(|| {
            let kind = pinned.map_or("tenant", |_| "namespace");
            format!(
                "{kind} {name}: the truth is\n{lines:#?}\nin:\n{}",
                answer.text
            )
        })
    }

    /// One `status`, judged as one that runs with the faults, and the positions
    /// that it gives.
    pub(crate) async fn look(&self, client: &Client<SimProviders>) -> (Report, Positions) {
        let before = self.record.presence();
        let theirs = self.theirs();
        let written = self.record.written();
        let was_over = self.record.is_over();
        let asked = self.ctx.time().now();
        let facts_for = match self.planted {
            Some(Break::StatusHasNoLimit) => Duration::from_secs(3_600),
            _ => LONGEST,
        };
        let mut facts = self.timed("it", gather(client, facts_for)).await;
        self.change(&mut facts);
        let mut said = report(&facts);
        if self.planted == Some(Break::StatusKeepsLostSpares) {
            keep_lost_spares(&facts, &mut said);
        }
        if self.planted == Some(Break::StatusForgetsRoles) {
            for line in &mut said.journals {
                line.down.clear();
                if line.state == JournalState::Short && !self.second_way {
                    line.state = JournalState::Healthy;
                    line.tolerance = Some(Shape::CELL.tolerates());
                }
            }
            said.tolerance = said.journals.iter().filter_map(|line| line.tolerance).min();
        }
        self.apart(&mut said, &theirs);
        self.record.count("status");
        for (id, Seen { first, next, .. }) in journals(&facts).filter_map(positions) {
            let last = written.get(&id).copied().flatten();
            if let Some(at) = last.filter(|at| *at >= next) {
                self.record.red(format!(
                    "status: {id:?} has {} records, and a write at {at} had its answer",
                    next - first
                ));
            }
        }
        let mut journals = journals(&facts);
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
        if !said.asked.values().any(|asked| !asked.is_silent()) {
            self.record.count("status with no answer");
        }
        let machines = said.machines.as_deref().unwrap_or_default();
        load::judge_status(&self.ctx, &self.record, machines, was_over.then_some(asked));
        let after = self.record.presence();
        let cell = self.record.reigns().cell();
        for why in lies(&said, &before, &after, cell.as_ref()) {
            let text = text(&said);
            self.record.red(format!("status: {why}, in:\n{text}"));
        }
        (said, self::journals(&facts).filter_map(positions).collect())
    }

    /// The machines of the other cell that are in it now, each with its presence.
    fn theirs(&self) -> BTreeMap<SocketAddr, Presence> {
        let Some(record) = neighbour::other_record(&self.ctx) else {
            return BTreeMap::new();
        };
        let cell = record.reigns().cell();
        let is_in = |presence: &Presence| {
            let known = cell.as_ref().zip(presence.id);
            presence.up && known.is_some_and(|(cell, id)| cell.machines().contains_key(&id))
        };
        let presence = record.presence();
        let theirs = neighbour::others(&self.ctx).into_iter();
        let theirs = theirs.filter_map(|at| Some((at, *presence.get(&at.ip().to_string())?)));
        theirs.filter(|(_, one)| is_in(one)).collect()
    }

    /// Judges the ids that `said` gives, and takes the machines of the other cell out of
    /// it: what is left must be true of the own cell. A machine that was in the other
    /// cell from `before` the `status` until now, and that `said` does not name, stays
    /// in [`Report::asked`]. The faults can excuse that, and in the quiet tail it is not
    /// the truth.
    fn apart(&self, said: &mut Report, before: &BTreeMap<SocketAddr, Presence>) {
        let red = |why: String| self.record.red(format!("status: {why}"));
        let plan = self.record.plan();
        if let Some(plan) = &plan {
            let cell = said.cell.filter(|cell| *cell != plan.cell());
            if let Some(cell) = cell {
                red(format!(
                    "it says the cell {cell}, and it is {}",
                    plan.cell()
                ));
            }
            let universe = said.universe.filter(|one| *one != plan.universe());
            if let Some(universe) = universe {
                let is = plan.universe();
                red(format!("it says the universe {universe}, and it is {is}"));
            }
        }
        let theirs = neighbour::others(&self.ctx);
        let known = neighbour::other_record(&self.ctx).and_then(|record| record.plan());
        let known = known.map(|plan| plan.cell());
        let own = plan.map(|plan| plan.cell());
        let others = std::mem::take(&mut said.others);
        for (at, cell) in &others {
            // The other program can still wait for the end of its `cell init`.
            let is_wrong = Some(*cell) == own || known.is_some_and(|known| known != *cell);
            if !theirs.contains(at) || is_wrong {
                let known = known.map_or_else(|| "no other one".to_owned(), |id| id.to_string());
                red(format!(
                    "it says that {at} is in the cell {cell}, not in {known}"
                ));
            }
            self.record.count(neighbour::STATUS_AMONG_BOTH);
        }
        let now = self.theirs();
        for at in theirs {
            // A machine that lost its disk is in no cell until it has a plan again.
            let was_in = before
                .get(&at)
                .is_some_and(|then| now.get(&at) == Some(then));
            if was_in && said.asked.get(&at).is_some_and(|asked| !asked.is_silent()) {
                red(format!("it says that {at} of the other cell is its own"));
            }
            if !was_in || others.contains_key(&at) {
                said.asked.remove(&at);
            }
        }
    }

    /// Changes the answer to `health` as a wrong controller would give it.
    pub(crate) fn change_health(&self, machines: &mut [MachineHealth]) {
        if self.planted == Some(Break::HealthHidesTask) {
            for machine in machines {
                machine.tasks.pop();
            }
        }
    }

    /// Changes the loads of `controller` as a wrong `gather` would fill them.
    fn change_loads(&self, controller: &mut ControllerFact) {
        match self.planted {
            Some(Break::StatusHidesTheLoad) => controller.load.clear(),
            Some(Break::StatusKeepsTheLoad) => {
                let mut first = self.loads.lock().unwrap_or_else(PoisonError::into_inner);
                for (id, load) in &mut controller.load {
                    if load.disk_busy.is_some() {
                        load.clone_from(first.entry(*id).or_insert(load.clone()));
                    }
                }
            }
            _ => {}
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
                        && matches!(asked, Asked::Silent | Asked::Late)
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
                facts.heard.values_mut().for_each(BTreeSet::clear);
            }
            Some(Break::StatusKeepsMembers) => {
                let mut first = self.election.lock().unwrap_or_else(PoisonError::into_inner);
                if facts.election.members.is_some() {
                    facts.election = first.get_or_insert(facts.election.clone()).clone();
                }
            }
            Some(Break::StatusForgetsAnotherCell) => {
                let mut asked = facts.asked.values_mut();
                if let Some(other) = asked.find(|asked| matches!(asked, Asked::OtherCell(_))) {
                    *other = Asked::Silent;
                }
            }
            Some(Break::StatusMistakesTheCell) => {
                if self.second_way {
                    facts.cell = facts.cell.map(|cell| CellId(!cell.0));
                } else {
                    let own = self.record.plan().map(|plan| plan.cell());
                    for asked in facts.asked.values_mut() {
                        if let (Asked::OtherCell(cell), Some(own)) = (asked, own) {
                            *cell = own;
                        }
                    }
                }
            }
            Some(Break::StatusMistakesTheWriter) => {
                let tenants = facts.tenants.iter_mut().flat_map(BTreeMap::values_mut);
                for fact in tenants.flatten().flat_map(BTreeMap::values_mut) {
                    fact.claimed = fact.claimed.map(|claimed| !claimed);
                }
            }
            Some(Break::StatusMiscountsRecords) => {
                let tenants = facts.tenants.iter_mut().flat_map(BTreeMap::values_mut);
                for fact in tenants.flatten().flat_map(BTreeMap::values_mut) {
                    let more = fact.records.map(|(first, next)| (first, next + 1));
                    fact.records = more.filter(|_| !self.second_way);
                }
            }
            Some(Break::StatusKeepsRecords) => {
                let mut first = self.records.lock().unwrap_or_else(PoisonError::into_inner);
                let tenants = facts.tenants.iter_mut().flat_map(BTreeMap::values_mut);
                for fact in tenants.flatten().flat_map(BTreeMap::values_mut) {
                    if let Some((id, now)) = positions(fact) {
                        let first = first.entry(id).or_insert((now.first, now.next));
                        fact.records = Some(*first);
                    }
                }
            }
            _ => facts
                .controller
                .iter_mut()
                .for_each(|one| self.change_loads(one)),
        }
    }
}

/// What a read of a journal says of it.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Seen {
    pub(crate) first: u64,
    pub(crate) next: u64,
    /// Whether one program claimed it.
    pub(crate) claimed: bool,
}

/// What each journal that answered says of itself.
pub(crate) type Positions = BTreeMap<JournalId, Seen>;

/// What `said` says wrong of the positions of the journals. They were `before`
/// when the `status` started, and `after` when it was over, and they only grow. A
/// client can claim a journal and release it between the two: then `status` can name
/// a writer that neither shows, and the caller looks again.
pub(crate) fn miscounted(
    said: &Positions,
    before: &Positions,
    after: &Positions,
) -> Option<String> {
    after.iter().find_map(|(id, after)| {
        let Some(said) = said.get(id) else {
            return Some(format!("status said no records of {id:?}"));
        };
        let before = *before.get(id)?;
        let grows = |a: Seen, b: Seen| a.first <= b.first && a.next <= b.next;
        if before.claimed == after.claimed && said.claimed != after.claimed {
            return Some(format!(
                "status said the wrong writer: {said:?} of {id:?}, and it is {after:?}"
            ));
        }
        let is_true = grows(before, *said) && grows(*said, *after);
        (!is_true).then(|| {
            format!("status said the positions {said:?} of {id:?}, from {before:?} to {after:?}")
        })
    })
}

/// Every journal of `facts`.
fn journals(facts: &Facts) -> impl Iterator<Item = &JournalFact> {
    let tenants = facts.tenants.iter().flat_map(BTreeMap::values).flatten();
    let journals = tenants.flat_map(BTreeMap::values);
    journals.chain([&facts.control, &facts.election])
}

/// As [`journals`], to change them.
fn journals_mut(facts: &mut Facts) -> impl Iterator<Item = &mut JournalFact> {
    let tenants = facts.tenants.iter_mut().flat_map(BTreeMap::values_mut);
    let journals = tenants.flatten().flat_map(BTreeMap::values_mut);
    journals.chain([&mut facts.control, &mut facts.election])
}

/// The id of the journal of `fact`, with what it says of itself.
fn positions(fact: &JournalFact) -> Option<(JournalId, Seen)> {
    let (first, next) = fact.records?;
    let claimed = fact.claimed?;
    let seen = Seen {
        first,
        next,
        claimed,
    };
    Some((fact.description.as_ref()?.booking().journal, seen))
}

/// The planted [`Break::StatusKeepsLostSpares`].
fn keep_lost_spares(facts: &Facts, said: &mut Report) {
    let machines = facts.machines.iter().flatten();
    let gone: BTreeMap<MachineId, SocketAddr> = machines
        .filter(|(_, machine)| !machine.in_service)
        .map(|(id, machine)| (*id, machine.socket))
        .collect();
    let of_cell = [&facts.control, &facts.election];
    for (line, fact) in said.journals.iter_mut().zip(of_cell) {
        let (Some(roles), Some(description)) = (&mut line.roles, &fact.description) else {
            continue;
        };
        for (_, on) in description.booking().nodes.all() {
            if let Some(socket) = gone.get(&on)
                && !roles.iter().any(|role| role.on == on)
            {
                roles.push(RoleLine {
                    duty: Duty::Acceptor,
                    spare: true,
                    on,
                    socket: *socket,
                    state: MachineState::Lost,
                    lost: false,
                    row: None,
                    log: None,
                });
            }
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
        // A `Short` journal names each role that is down. The tasks are the ones that
        // `status` shows, because it can read a booking that is not the newest.
        if line.state == JournalState::Short {
            for task in line.roles.iter().flatten() {
                if let Duty::Index(role) = task.duty
                    && !line.down.contains(&role)
                    && let Some(why) = gone(&task.socket)
                {
                    lies.push(format!(
                        "{} does not say that its {role:?} is down, and its machine {why}",
                        line.name
                    ));
                }
            }
        }
    }
    lies
}

/// The journals of `cell`, each with its whole name: the ones of paros first, as
/// `status` gives them.
pub(crate) fn named(cell: &Cell) -> impl Iterator<Item = (String, &Booking)> {
    let tenants = [Owner::Paros, Owner::Person].into_iter();
    let tenants = tenants.flat_map(|owner| cell.tenants_of(owner));
    tenants.flat_map(|(tenant, one)| {
        one.journals().map(move |(namespace, journal, entry)| {
            (format!("{tenant}/{namespace}/{journal}"), &entry.booking)
        })
    })
}

/// The booking of the journal that `status` calls `name`.
fn booked<'a>(cell: &'a Cell, name: &str) -> Option<&'a Booking> {
    named(cell).find_map(|(one, booking)| (one == name).then_some(booking))
}

/// The members of one journal in force, and its spares, as the harness sees
/// them. A machine is there one time for each task.
pub(crate) struct InForce {
    /// The whole name of the journal.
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
    /// The machine of each controller.
    pub(crate) controllers: Vec<MachineId>,
    /// The machine of the node that leads, when one leads.
    pub(crate) leader: Option<MachineId>,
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

    /// What a controller of the journal waits for.
    pub(crate) fn wait(&self, states: &BTreeMap<MachineId, MachineState>) -> Option<Kind> {
        let (now, spares) = (&self.matchmakers, &self.spare_matchmakers);
        if self.short_nodes(states) > 0 {
            Some(Kind::NoSpare)
        } else if Self::short(now, spares, &self.lost_matchmakers, states) > 0 {
            Some(Kind::NoSpareMatchmaker)
        } else {
            None
        }
    }

    /// Why `said`, the JSON of a `status` of the journal, does not say what each of its
    /// controllers in `cell` decides. A controller waits for the first of the members
    /// that no spare can replace, and else it has nothing to do. `runs_for` gives how long the
    /// parosd of a machine runs, on the clock of that machine: no wait there is longer.
    pub(crate) fn false_wait(
        &self,
        cell: &Cell,
        states: &BTreeMap<MachineId, MachineState>,
        said: &Json,
        runs_for: impl Fn(&SocketAddr) -> Option<Duration>,
    ) -> Option<String> {
        let socket = |on: &MachineId| cell.machines()[on].socket;
        let out = |members: &[MachineId], lost: &BTreeSet<MachineId>| -> Vec<Json> {
            let out = members
                .iter()
                .filter(|on| states.get(on) != Some(&MachineState::Answers) || lost.contains(on));
            out.map(|on| json!([socket(on).to_string()])).collect()
        };
        let wait = self.wait(states);
        let none = || vec![json!([])];
        let (acceptors, matchmakers) = match wait {
            Some(Kind::NoSpare) => (out(&self.nodes, &self.lost_nodes), none()),
            Some(_) => (none(), out(&self.matchmakers, &self.lost_matchmakers)),
            None => (none(), none()),
        };
        // The controller of a machine that lost its disk is gone.
        let controllers = self.controllers.iter();
        let controllers = controllers.filter(|on| cell.machines()[*on].in_service);
        let mut there: Vec<_> = controllers.map(|on| (socket(on), on)).collect();
        there.sort_unstable();
        let said = said["controllers"].as_array().map_or_default(Vec::as_slice);
        if said.len() != there.len() {
            return Some(format!("it has the controllers {there:?}"));
        }
        said.iter().zip(there).find_map(|(said, (at, on))| {
            let answers = states.get(on) == Some(&MachineState::Answers);
            let is_true = if answers {
                let seconds = said["seconds"].as_u64().map(Duration::from_secs);
                said["state"] == "up"
                    && said["decision"] == wait.unwrap_or(Kind::Steady).name()
                    && said["waits"] == wait.is_some()
                    && acceptors.contains(&said["acceptors"])
                    && matchmakers.contains(&said["matchmakers"])
                    && seconds.zip(runs_for(&at)).is_some_and(|(lasts, runs)| lasts <= runs)
            } else {
                said["state"] == "down" && said["decision"].is_null()
            };
            (!is_true || said["node"] != at.to_string()).then(|| {
                format!("{at} answers: {answers}, it decides {wait:?} about {acceptors:?} or {matchmakers:?}, and status said {said}")
            })
        })
    }

    /// Each task, as `status` must show it. A spare without its store and a
    /// spare or a controller on a machine that is gone are no tasks.
    fn roles(&self, cell: &Cell, state: &dyn Fn(&MachineId) -> MachineState) -> Vec<RoleLine> {
        let QuorumSystem::Grid { cols, .. } = Shape::CELL.quorum else {
            panic!("the journals of a cell have a grid");
        };
        let task = |duty, spare, on: &MachineId, lost: bool| RoleLine {
            duty,
            spare,
            on: *on,
            socket: cell.machines()[on].socket,
            state: state(on),
            lost: lost && state(on) == MachineState::Answers,
            row: None,
            log: None,
        };
        let there = |role: &RoleLine| !role.lost && role.state != MachineState::Lost;
        let mut roles = Vec::new();
        for (n, on) in self.nodes.iter().enumerate() {
            let mut acceptor = task(Duty::Acceptor, false, on, self.lost_nodes.contains(on));
            acceptor.row = Some(n / cols + 1);
            roles.push(acceptor);
        }
        let spares = self.spare_nodes.iter();
        let spares = spares.map(|on| task(Duty::Acceptor, true, on, self.lost_nodes.contains(on)));
        roles.extend(spares.filter(there));
        let lost = |on| self.lost_matchmakers.contains(on);
        let matchmakers = self.matchmakers.iter();
        roles.extend(matchmakers.map(|on| task(Duty::Matchmaker, false, on, lost(on))));
        let spares = self.spare_matchmakers.iter();
        let spares = spares.map(|on| task(Duty::Matchmaker, true, on, lost(on)));
        roles.extend(spares.filter(there));
        let index = self.index.iter();
        roles.extend(index.map(|(role, on, lost)| task(Duty::Index(*role), false, on, *lost)));
        let controllers = self.controllers.iter();
        let controllers = controllers.map(|on| task(Duty::Controller, false, on, false));
        roles.extend(controllers.filter(there));
        roles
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
            id: *id,
            socket: machine.socket,
            state: state(id),
            heard: match state(id) {
                MachineState::Answers => Some(true),
                MachineState::Silent => Some(false),
                _ => None,
            },
            journals: Some((
                journals.iter().filter(holds).count(),
                journals.iter().filter(waits).count(),
            )),
            controller: machine.in_service && controller == Some(machine.socket),
            // The judge of the load says if it is the truth (`load.rs`).
            load: None,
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
            state: if short > 0 {
                JournalState::CannotHeal
            } else if !ends_moves {
                JournalState::Healing(Healing::Replicas)
            } else if index_down.is_empty() {
                JournalState::Healthy
            } else {
                JournalState::Short
            },
            members: Some(members),
            down: index_down,
            spares: Some(spares.min(ready(&one.spare_matchmakers, &one.lost_matchmakers))),
            tolerance: tolerance.map(|nodes| spare_tasks.map_or(nodes, |tasks| nodes.min(tasks))),
            roles: Some(one.roles(cell, &state)),
        }
    };
    let lines: Vec<JournalLine> = journals.iter().map(line).collect();
    Report {
        cell: plan.map(Plan::cell),
        universe: plan.map(Plan::universe),
        others: BTreeMap::new(),
        // A new machine answers too, at the address of the one that it replaces.
        asked: (states.iter())
            .map(|(id, state)| (cell.machines()[id].socket, coarse(*state != SILENT)))
            .collect(),
        late: false,
        machines: Some(machines),
        controller: controller.map_or(Controller::None, Controller::At),
        tenants: Some(cell.tenants_of(Owner::Person).count()),
        // The two journals of the cell are in no count.
        count: Some(lines.len() - 2),
        tolerance: lines.iter().filter_map(|line| line.tolerance).min(),
        spares: lines.iter().filter_map(|line| line.spares).min(),
        journals: lines,
    }
}

const SILENT: MachineState = MachineState::Silent;

/// What answers at an address, for the comparison with the truth: the lines of the
/// machines say who it is, and why nobody answers is no part of the truth.
fn coarse(answers: bool) -> Asked {
    if answers {
        Asked::Answers
    } else {
        Asked::Silent
    }
}

/// What `said` says wrong of a cell that is as `truth`. `None` when it is the
/// whole truth, and the cell has a controller.
pub(crate) fn untrue(said: &Report, truth: &Report) -> Option<String> {
    let answer = cell(said, None);
    let available =
        answer.text.starts_with("The cell is available") && answer.json["available"] == true;
    let mut said = said.clone();
    for asked in said.asked.values_mut() {
        *asked = coarse(!asked.is_silent());
    }
    let said = &said;
    let is_true = said == truth && matches!(said.controller, Controller::At(_)) && available;
    (!is_true).then(|| format!("the truth is\n{}\nin:\n{}", text(truth), text(said)))
}

/// What a person sees of `report`, and each fact of it.
fn text(report: &Report) -> String {
    format!("{}\n{report:#?}", cell(report, None).text)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_wait_grows_as_the_clock_of_its_machine() {
        let took = |millis| Duration::from_millis(millis);
        let exact = ClockError::default();
        assert_eq!(grows_by(exact, took(3_000)), 3..=3);
        assert_eq!(grows_by(exact, took(3_400)), 3..=4);
        // The wait runs on `now()`, so a drift alone changes nothing.
        let drifts = ClockError {
            max_drift: Duration::from_millis(149),
            ..exact
        };
        assert_eq!(grows_by(drifts, took(3_000)), 3..=3);
        // The largest error that a seed of moonpool draws: 2.85 s, and 3.99 s or 4.01 s.
        let largest = ClockError {
            max_rate_error_ppm: 50_000,
            ..drifts
        };
        assert_eq!(grows_by(largest, took(3_800)), 2..=4);
        assert_eq!(grows_by(largest, took(3_820)), 2..=5);
    }
}
