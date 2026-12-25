//! What `parosctl status` says of a cell: the rules and the text.
//!
//! ```text
//! Facts -> report() -> Report -> print() or print_details() -> String
//! ```
//!
//! [`gather()`] makes the calls, and nothing else here makes one. [`Facts`]
//! holds the answer of each call, with `None` for a call that got no answer. A
//! fact that is not known stays unknown up to the text: it never becomes a good
//! value.
//!
//! - **A machine** answers when the controller says so and it did not leave
//!   a call of the tool with no answer. With no controller, the call of the
//!   tool alone decides, and the answer must give the id of the machine: one
//!   that lost its disk comes back at the same address as a new machine.
//! - **A journal** is judged from its members in force, the nodes and the
//!   matchmakers, and from its tasks with an index: the replicas, the proxy
//!   leaders, the batchers and the unbatchers, each on its machine. A node or a
//!   matchmaker that lost its store never answers again, also when its machine
//!   does: it is no spare. A task with an index has no spare: it comes back with
//!   its machine, or with the new machine at the address, which takes its seat.
//!   Before that seat it counts as down, also when the new machine runs it
//!   already, because no call says so. A replica that starts again from an empty store counts as whole while it
//!   catches up, because no call tells it apart.
//! - **The fault tolerance** is the one of the weakest journal, the two
//!   journals of the cell included: the machines that can stop with no
//!   journal that stops, or that can end no move ([`IndexRole::needs`]). It is
//!   the smallest number over the roles.
//!   While a journal moves, the configuration before the move is still in force
//!   and [`Members`] does not name it, so the fault tolerance is unknown. A
//!   journal that is unavailable has none left, in a move too.

pub mod gather;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::net::SocketAddr;

use paros_client::{CellId, Description, JournalName, MachineId, TenantName, UniverseId};
use paros_consensus::membership::{AcceptorConfig, QuorumSystem};
use paros_control::cell::{IndexRole, Shape, Task};
use paros_journal::config::Role;
use paros_journal::wire::Members;
use paros_protocol::Health;

pub use gather::{FACTS, LONGEST, gather, who};

/// What the calls answered.
#[derive(Clone, Debug)]
pub struct Facts {
    /// The cell that answered.
    pub cell: Option<CellId>,
    /// The universe of the cell.
    pub universe: Option<UniverseId>,
    /// Each address that the tool asked, and what answered there.
    pub asked: BTreeMap<SocketAddr, Asked>,
    /// Every machine of the cell, or `None` when no machine gave them.
    pub machines: Option<BTreeMap<MachineId, MachineFact>>,
    /// The controller, or `None` when no machine answered as one.
    pub controller: Option<ControllerFact>,
    /// With no [`Facts::controller`]: what the machines say of it.
    pub named: Controller,
    /// The control journal.
    pub control: JournalFact,
    /// The journal of the election.
    pub election: JournalFact,
    /// The tenants, each with its journals. `None` is a list that no machine
    /// gave.
    pub tenants: Option<BTreeMap<TenantName, Option<BTreeMap<JournalName, JournalFact>>>>,
}

/// What answered the tool at an address.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Asked {
    /// Nothing.
    Silent,
    /// A machine that did not say its id.
    Answers,
    /// This machine.
    Is(MachineId),
    /// A machine of another cell.
    OtherCell(CellId),
}

impl Asked {
    /// Whether no machine of this cell answered.
    fn is_silent(self) -> bool {
        matches!(self, Self::Silent | Self::OtherCell(_))
    }
}

/// One machine, as the cell holds it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MachineFact {
    /// Its address.
    pub socket: SocketAddr,
    /// `false` once it lost its disk and another machine took its address.
    pub in_service: bool,
}

/// The controller, and what it knows.
#[derive(Clone, Debug)]
pub struct ControllerFact {
    /// Its address.
    pub socket: SocketAddr,
    /// The health of the machines in service.
    pub health: BTreeMap<MachineId, Health>,
    /// The tasks whose store is gone, by [`Task::name`].
    pub lost: BTreeSet<String>,
}

/// What the calls answered for one journal.
#[derive(Clone, Debug, Default)]
pub struct JournalFact {
    /// Its machines, or `None` when no call said them.
    pub description: Option<Description>,
    /// Its members in force, or `None` when no node said them.
    pub members: Option<Members>,
    /// It got one call for each of its nodes, and no leader answered. While
    /// this is `false` and a fact is absent, nobody knows whether the journal
    /// answers: no call said its machines, or the time of the command was over.
    pub silent: bool,
}

/// The state of a machine.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MachineState {
    /// It answers.
    Answers,
    /// It does not answer.
    Silent,
    /// It lost its disk: another machine has its address.
    Lost,
    /// Another machine answers at its address, and the cell does not hold
    /// that one yet. So this one lost its disk, and never answers again.
    New,
    /// Nobody could say.
    Unknown,
}

/// The state of a journal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JournalState {
    /// Every member in force and every task with an index answers, and no move
    /// runs.
    Healthy,
    /// It works, its members are whole, and a task with an index is down
    /// ([`JournalLine::down`]). It is whole again when its machine comes
    /// back, or a new machine at the address takes the seat.
    Short,
    /// It works, and it is not whole.
    Healing(Healing),
    /// It works, and it cannot replace a member: no spare is left for one that
    /// does not answer, or too few replicas answer to end a move. It heals when
    /// the machine of one of them comes back, with its store or as a new
    /// machine with an empty disk.
    CannotHeal,
    /// Too many members, or all the tasks of another role, are on machines
    /// that do not answer.
    Unavailable,
    /// No leader of the journal answered.
    NoAnswer,
    /// The journal answered, and the state of its machines is not known well
    /// enough to judge it. Or the tool did not make all the calls to it.
    Unknown,
}

/// Why a journal is not whole.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Healing {
    /// A member does not answer, or its machine says that it lost its store.
    Silent,
    /// The state of a machine is unknown.
    Unknown,
    /// Every member answers, and a move runs.
    Moving,
}

/// One machine of a [`Report`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MachineLine {
    /// Its address.
    pub socket: SocketAddr,
    /// Its state.
    pub state: MachineState,
    /// The journals where it holds a member in force, and those where it
    /// holds a spare and no member. `None` when one journal is not known. A
    /// machine that lost its disk holds nothing. Only
    /// a machine that answers says that a spare lost its store: until then, the
    /// spare counts here.
    pub journals: Option<(usize, usize)>,
    /// Whether it is the controller.
    pub controller: bool,
}

/// One journal of a [`Report`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JournalLine {
    /// Its name with the one of its tenant. The tenant of the two journals
    /// of the cell is `(cell)`.
    pub name: String,
    /// Its state.
    pub state: JournalState,
    /// The addresses of its nodes in force.
    pub members: Option<Vec<SocketAddr>>,
    /// The roles with an index that have a task on a machine that does not
    /// answer.
    pub down: BTreeSet<IndexRole>,
    /// The spares that answer and have their store: the smaller number of the
    /// nodes and of the matchmakers. A spare that left the journal for good
    /// still counts, because no call tells it apart.
    pub spares: Option<usize>,
    /// The machines that can stop, whichever they are, while the journal keeps
    /// a quorum of its members and [`IndexRole::needs`] tasks of each other
    /// role. It counts no spare. `None` while the journal moves (see the
    /// module), and zero for a journal that is unavailable.
    pub tolerance: Option<usize>,
}

/// Who controls the cell.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Controller {
    /// The machine at this address.
    At(SocketAddr),
    /// The machine at this address, as another one says. It gave no answer.
    Silent(SocketAddr),
    /// Machines answered, and none of them names a controller.
    None,
    /// No machine said.
    Unknown,
}

/// The state of a cell.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Report {
    /// The cell, or `None` when no machine said it.
    pub cell: Option<CellId>,
    /// The universe of the cell.
    pub universe: Option<UniverseId>,
    /// Each address that the tool asked, and whether a machine of the cell
    /// answered.
    pub asked: BTreeMap<SocketAddr, bool>,
    /// The addresses where a machine of another cell answered.
    pub others: BTreeMap<SocketAddr, CellId>,
    /// Every machine, in the order of the addresses. A machine that lost its
    /// disk comes after the one that took its address.
    pub machines: Option<Vec<MachineLine>>,
    /// The controller.
    pub controller: Controller,
    /// The number of tenants.
    pub tenants: Option<usize>,
    /// The number of journals of the tenants.
    pub count: Option<usize>,
    /// Each journal that is known: the two of the cell, then those of the
    /// tenants. It is every journal when [`Report::count`] is known.
    pub journals: Vec<JournalLine>,
    /// The smallest [`JournalLine::tolerance`].
    pub tolerance: Option<usize>,
    /// The smallest [`JournalLine::spares`].
    pub spares: Option<usize>,
}

impl Report {
    /// Whether every journal of the cell answers, as far as the calls say. A
    /// fact that is not known is no answer.
    #[must_use]
    pub fn is_available(&self) -> bool {
        self.answers()
            && self.count.is_some()
            && self.journals.iter().all(|line| line.state.works())
    }

    /// Whether a machine answered.
    fn answers(&self) -> bool {
        self.asked.values().any(|answered| *answered)
    }
}

impl JournalState {
    /// Whether the journal is known to answer.
    fn works(self) -> bool {
        match self {
            Self::Healthy | Self::Short | Self::Healing(_) | Self::CannotHeal => true,
            Self::Unavailable | Self::NoAnswer | Self::Unknown => false,
        }
    }
}

/// The state of the cell that `facts` show.
#[must_use]
pub fn report(facts: &Facts) -> Report {
    let mut named = vec![
        ("(cell)/control".to_owned(), &facts.control),
        ("(cell)/election".to_owned(), &facts.election),
    ];
    let mut count = facts.tenants.as_ref().map(|_| 0);
    for (tenant, journals) in facts.tenants.iter().flatten() {
        count = count.zip(journals.as_ref()).map(|(n, of)| n + of.len());
        for (name, fact) in journals.iter().flatten() {
            named.push((format!("{tenant}/{name}"), fact));
        }
    }
    let seats: Vec<Option<Seats>> = named.iter().map(|(_, fact)| facts.seats(fact)).collect();
    let journals: Vec<JournalLine> = named
        .into_iter()
        .zip(&seats)
        .map(|((name, fact), seats)| facts.journal(name, fact, seats.as_ref()))
        .collect();
    // One journal that is not known makes each number of the cell unknown.
    let known = count.and_then(|_| seats.into_iter().collect::<Option<Vec<Seats>>>());
    let smallest = |of: fn(&JournalLine) -> Option<usize>| {
        let every: Option<Vec<usize>> = journals.iter().map(of).collect();
        count.and(every)?.into_iter().min()
    };
    let at = facts.controller.as_ref().map(|one| one.socket);
    let controller = at.map_or(facts.named, Controller::At);
    let other = |(socket, asked): (&SocketAddr, &Asked)| match asked {
        Asked::OtherCell(cell) => Some((*socket, *cell)),
        Asked::Silent | Asked::Answers | Asked::Is(_) => None,
    };
    Report {
        cell: facts.cell,
        universe: facts.universe,
        asked: (facts.asked.iter())
            .map(|(socket, asked)| (*socket, !asked.is_silent()))
            .collect(),
        others: facts.asked.iter().filter_map(other).collect(),
        machines: facts.machine_lines(known.as_deref()),
        controller,
        tenants: facts.tenants.as_ref().map(BTreeMap::len),
        count,
        tolerance: smallest(|line| line.tolerance),
        spares: smallest(|line| line.spares),
        journals,
    }
}

/// The machine of one task.
#[derive(Clone, Copy)]
struct Seat {
    on: MachineId,
    /// The machine answers, and says that the store of the task is gone.
    lost: bool,
}

/// The machine of each task of a journal. An id is there once for each task,
/// so a machine can be there two times.
struct Seats {
    /// The nodes in force.
    nodes: BTreeMap<u64, Seat>,
    /// The matchmakers in force.
    matchmakers: BTreeMap<u64, Seat>,
    /// The nodes that can replace one.
    spare_nodes: Vec<MachineId>,
    /// The matchmakers that can replace one.
    spare_matchmakers: Vec<MachineId>,
    /// The tasks of each role with an index.
    index: BTreeMap<IndexRole, Vec<Seat>>,
}

impl Seats {
    /// `None` when a call got no answer, or when the journal names a node or
    /// a matchmaker that its description does not hold. `lost` says whether
    /// the store of a role on a machine is gone.
    fn of(fact: &JournalFact, lost: impl Fn(Role, MachineId) -> bool) -> Option<Self> {
        let (booking, now) = (fact.description.as_ref()?.booking(), fact.members.as_ref()?);
        let placed = |role, on| Seat {
            on,
            lost: lost(role, on),
        };
        let nodes = booking.nodes.all();
        let nodes: BTreeMap<_, _> = nodes
            .map(|(id, on)| (id, placed(Role::Node(id), on)))
            .collect();
        let matchmakers = booking.matchmakers.all();
        let matchmakers: BTreeMap<_, _> = matchmakers
            .map(|(id, on)| (id, placed(Role::Matchmaker(id), on)))
            .collect();
        let mut index: BTreeMap<IndexRole, Vec<Seat>> = BTreeMap::new();
        for (seat, on) in &booking.places {
            // Each machine replaced the one before it.
            let on = *on.last()?;
            let of_role = index.entry(seat.role).or_default();
            of_role.push(placed(seat.task(), on));
        }
        let set = now.matchmakers.members();
        let spare_nodes = now.pool.iter().filter(|id| !now.members.contains(id));
        let spare_matchmakers = matchmakers.iter().filter(|(id, _)| !set.contains(id));
        Some(Self {
            spare_nodes: with_store(
                spare_nodes
                    .map(|id| nodes.get(id).copied())
                    .collect::<Option<Vec<_>>>()?,
            ),
            spare_matchmakers: with_store(spare_matchmakers.map(|(_, seat)| *seat).collect()),
            nodes: (now.members.iter())
                .map(|id| Some((id.0, *nodes.get(id)?)))
                .collect::<Option<_>>()?,
            matchmakers: (set.iter())
                .map(|id| Some((id.0, *matchmakers.get(id)?)))
                .collect::<Option<_>>()?,
            index,
        })
    }

    fn members(&self) -> impl Iterator<Item = Seat> + '_ {
        self.nodes
            .values()
            .chain(self.matchmakers.values())
            .copied()
    }

    /// The roles with an index that have a task outside `up`.
    fn down(&self, up: impl Fn(MachineId) -> bool) -> BTreeSet<IndexRole> {
        let down = |seats: &[Seat]| seats.iter().any(|seat| seat.lost || !up(seat.on));
        let roles = self.index.iter().filter(|(_, seats)| down(seats));
        roles.map(|(role, _)| *role).collect()
    }

    /// How many tasks with an index are outside `up`.
    fn count_down(&self, up: impl Fn(MachineId) -> bool) -> usize {
        let every = self.index.values().flatten();
        every.filter(|seat| seat.lost || !up(seat.on)).count()
    }

    /// Whether too few replicas are in `up` to end a move.
    fn ends_no_move(&self, up: impl Fn(MachineId) -> bool) -> bool {
        let replicas = self.index.get(&IndexRole::Replica);
        replicas.is_some_and(|seats| {
            let up = seats.iter().filter(|seat| !seat.lost && up(seat.on));
            up.count() < IndexRole::Replica.needs(seats.len())
        })
    }

    /// The smallest [`margin`] over the roles.
    fn margin(&self, quorum: QuorumSystem, up: &dyn Fn(MachineId) -> bool) -> Option<usize> {
        let mut least = margin(&self.nodes, quorum, up)?;
        least = least.min(margin(&self.matchmakers, QuorumSystem::Majority, up)?);
        for (role, seats) in &self.index {
            let left = seats.iter().filter(|seat| !seat.lost && up(seat.on));
            let left = left.count();
            if left == 0 {
                return None;
            }
            least = least.min(left.saturating_sub(role.needs(seats.len())));
        }
        Some(least)
    }

    /// Whether a role has fewer spares in `up` than members outside it: one of
    /// these members has nothing to take its place.
    fn cannot_heal(&self, up: impl Fn(MachineId) -> bool) -> bool {
        let short = |members: &BTreeMap<u64, Seat>, spares: &[MachineId]| {
            let down = members.values().filter(|seat| seat.lost || !up(seat.on));
            let down = down.count();
            down > spares.iter().filter(|on| up(**on)).count()
        };
        short(&self.nodes, &self.spare_nodes) || short(&self.matchmakers, &self.spare_matchmakers)
    }

    fn spares(&self) -> impl Iterator<Item = MachineId> + '_ {
        let every = self.spare_nodes.iter().chain(&self.spare_matchmakers);
        every.copied()
    }
}

/// The machines of the `spares` that have their store.
fn with_store(spares: Vec<Seat>) -> Vec<MachineId> {
    let whole = spares.into_iter().filter(|seat| !seat.lost);
    whole.map(|seat| seat.on).collect()
}

/// How many of the members in `up` can stop, whichever they are, while the
/// others are a quorum of `members` for both phases. `None` when `up` is no
/// such quorum.
fn margin(
    members: &BTreeMap<u64, Seat>,
    quorum: QuorumSystem,
    up: impl Fn(MachineId) -> bool,
) -> Option<usize> {
    let config = AcceptorConfig::try_new(members.keys().copied().collect(), quorum).ok()?;
    let up = members.iter().filter(|(_, seat)| !seat.lost && up(seat.on));
    worst(&config, &up.map(|(id, _)| *id).collect())
}

/// [`margin`] over each order in which the members of `up` can stop.
fn worst(config: &AcceptorConfig<u64>, up: &BTreeSet<u64>) -> Option<usize> {
    if !config.has_phase1_quorum(up) || !config.has_phase2_quorum(up) {
        return None;
    }
    let without = |one: &u64| {
        let mut left = up.clone();
        left.remove(one);
        worst(config, &left).map_or(0, |more| more + 1)
    };
    up.iter().map(without).min()
}

impl Facts {
    /// The state of the machine `id` at `socket`.
    fn machine(&self, id: MachineId, socket: SocketAddr) -> MachineState {
        let known = self.machines.as_ref().and_then(|all| all.get(&id));
        if known.is_some_and(|machine| !machine.in_service) {
            return MachineState::Lost;
        }
        let health = (self.controller.as_ref()).map(|controller| controller.health.get(&id));
        let is_silent = self
            .asked
            .get(&socket)
            .is_some_and(|asked| asked.is_silent());
        match (health, self.asked.get(&socket)) {
            // The controller knows the other one, so the list of the machines
            // is an old one.
            (Some(_), Some(Asked::Is(other))) if *other != id && self.controller_knows(*other) => {
                MachineState::Unknown
            }
            (_, Some(Asked::Is(other))) if *other != id => MachineState::New,
            (Some(Some(Health::Silent)), _) => MachineState::Silent,
            (None, _) if is_silent => MachineState::Silent,
            (None, Some(Asked::Is(_))) if known.is_some() => MachineState::Answers,
            // The controller sees the death of a machine a little later.
            (Some(Some(Health::Answers)), _) if !is_silent => MachineState::Answers,
            _ => MachineState::Unknown,
        }
    }

    /// The tasks of the journal of `fact`. `None` as [`Seats::of`] gives it.
    fn seats(&self, fact: &JournalFact) -> Option<Seats> {
        let description = fact.description.as_ref()?;
        let (booking, sockets) = (description.booking(), description.machines());
        Seats::of(fact, |role, on| {
            let task = Task {
                tenant: booking.tenant,
                journal: booking.journal,
                role,
            };
            let lost = self.controller.as_ref().map(|one| &one.lost);
            self.machine(on, sockets[&on]) == MachineState::Answers
                && lost.is_some_and(|lost| lost.contains(&task.name()))
        })
    }

    fn controller_knows(&self, id: MachineId) -> bool {
        let controller = self.controller.as_ref();
        controller.is_some_and(|controller| controller.health.contains_key(&id))
    }

    fn machine_lines(&self, seats: Option<&[Seats]>) -> Option<Vec<MachineLine>> {
        let line = |(id, machine): (&MachineId, &MachineFact)| {
            let state = self.machine(*id, machine.socket);
            let holds = |seats: &Seats| seats.members().any(|seat| seat.on == *id);
            let waits = |seats: &Seats| !holds(seats) && seats.spares().any(|on| on == *id);
            let count = |all: &[Seats]| {
                if state == MachineState::Lost {
                    return (0, 0);
                }
                let members = all.iter().filter(|seats| holds(seats)).count();
                (members, all.iter().filter(|seats| waits(seats)).count())
            };
            let at = self.controller.as_ref().map(|one| one.socket);
            MachineLine {
                socket: machine.socket,
                state,
                journals: seats.map(count),
                controller: machine.in_service && at == Some(machine.socket),
            }
        };
        let mut lines: Vec<MachineLine> = self.machines.as_ref()?.iter().map(line).collect();
        lines.sort_by_key(|line| (line.socket, line.state == MachineState::Lost));
        Some(lines)
    }

    fn journal(&self, name: String, fact: &JournalFact, seats: Option<&Seats>) -> JournalLine {
        let mut line = JournalLine {
            name,
            state: JournalState::Unknown,
            members: None,
            down: BTreeSet::new(),
            spares: None,
            tolerance: None,
        };
        let (Some(description), Some(now)) = (&fact.description, &fact.members) else {
            if fact.silent {
                line.state = JournalState::NoAnswer;
            }
            return line;
        };
        let Some(seats) = seats else {
            return line;
        };
        let sockets = description.machines();
        let state = |on: MachineId| self.machine(on, sockets[&on]);
        let answers = |on: MachineId| state(on) == MachineState::Answers;
        let may_answer = |on: MachineId| answers(on) || state(on) == MachineState::Unknown;

        let mut members: Vec<_> = seats.nodes.values().map(|seat| sockets[&seat.on]).collect();
        members.sort_unstable();
        line.members = Some(members);
        line.down = seats.down(may_answer);
        let quorum = description.booking().shape.quorum;
        if seats.margin(quorum, &may_answer).is_none() {
            line.state = JournalState::Unavailable;
            line.tolerance = Some(0);
        } else {
            let Some(margin) = seats.margin(quorum, &answers) else {
                return line;
            };
            line.tolerance = (!now.moving).then_some(margin);
            let no_spare = !now.moving && seats.cannot_heal(may_answer);
            line.state = if no_spare || seats.ends_no_move(may_answer) {
                JournalState::CannotHeal
            } else if !seats
                .members()
                .all(|seat| !seat.lost && may_answer(seat.on))
            {
                JournalState::Healing(Healing::Silent)
            } else if !seats.members().all(|seat| answers(seat.on))
                || seats.count_down(answers) != seats.count_down(may_answer)
            {
                JournalState::Healing(Healing::Unknown)
            } else if now.moving {
                JournalState::Healing(Healing::Moving)
            } else if !line.down.is_empty() {
                JournalState::Short
            } else {
                JournalState::Healthy
            };
        }
        let spares = [&seats.spare_nodes, &seats.spare_matchmakers];
        let ready = spares.map(|role| role.iter().filter(|on| answers(**on)).count());
        line.spares = ready.into_iter().min();
        line
    }
}

/// The text of [`MachineState::New`].
pub(crate) const NEW: &str = "new machine, not registered";

/// What `parosctl status` prints.
#[must_use]
pub fn print(report: &Report) -> String {
    if !report.answers() {
        return no_machine_answered(report);
    }
    let mut text = summary(report);
    text.push('\n');
    text.push_str(&last_sentences(report));
    text
}

/// What `parosctl status details` prints: [`print()`], with one line for each
/// machine and one for each journal.
#[must_use]
pub fn print_details(report: &Report) -> String {
    if !report.answers() {
        return no_machine_answered(report);
    }
    let mut text = summary(report);
    text.push_str("\nMachines:\n");
    match &report.machines {
        Some(machines) => {
            // A person needs no line for each disk that was ever lost, when
            // another machine has the address.
            let replaced = |line: &MachineLine| {
                let at = machines.iter().filter(|other| other.socket == line.socket);
                line.state == MachineState::Lost && at.count() > 1
            };
            let shown = machines.iter().filter(|line| !replaced(line));
            text.push_str(&table(shown.map(machine_row)));
        }
        None => text.push_str("  unknown\n"),
    }
    text.push_str("\nJournals:\n");
    text.push_str(&table(report.journals.iter().map(journal_row)));
    if report.count.is_none() {
        text.push_str("  the list of the journals is unknown\n");
    }
    text.push('\n');
    text.push_str(&last_sentences(report));
    text
}

/// The whole text when no machine answered: nothing else is known.
fn no_machine_answered(report: &Report) -> String {
    let others = in_other_cells(report);
    let silent = report.asked.keys();
    let silent = silent.filter(|socket| !report.others.contains_key(socket));
    let silent: Vec<String> = silent.map(ToString::to_string).collect();
    let cell = match report.cell {
        Some(cell) => format!("The cell {cell}"),
        None => "The cell".to_owned(),
    };
    let mut text = format!("{cell} is unavailable. ");
    if silent.is_empty() {
        text.push_str("None of its machines was asked.");
    } else {
        write!(text, "No machine answered:\n{}", list(&silent)).expect("a String takes every text");
    }
    if !others.is_empty() {
        if silent.is_empty() {
            text.push('\n');
        }
        text.push_str(&others);
    }
    text
}

/// The lines for the machines of other cells that the tool asked, or nothing.
fn in_other_cells(report: &Report) -> String {
    if report.others.is_empty() {
        return String::new();
    }
    let others = report.others.iter();
    let lines: Vec<String> = others
        .map(|(socket, cell)| format!("{socket} is in the cell {cell}"))
        .collect();
    let who = count(lines.len(), "address is", "addresses are");
    format!("{who} in another cell:\n{}", list(&lines))
}

/// Lines with two spaces before each one.
fn list(lines: &[String]) -> String {
    let lines = lines.iter().map(|line| format!("  {line}\n"));
    lines.collect()
}

/// The members of a new journal, and the grid that they are on.
fn members_per_journal() -> String {
    let members = Shape::CELL.members();
    match Shape::CELL.quorum {
        QuorumSystem::Majority => members.to_string(),
        QuorumSystem::Grid { rows, cols } => format!("{members} (grid {rows} x {cols})"),
    }
}

fn summary(report: &Report) -> String {
    let controller = match report.controller {
        Controller::At(socket) => socket.to_string(),
        Controller::Silent(socket) => format!("{socket} (does not answer)"),
        Controller::None => "none".to_owned(),
        Controller::Unknown => "unknown".to_owned(),
    };
    let tolerance = report.tolerance.map(|n| count(n, "machine", "machines"));
    // The other lines and sentences count the two journals of the cell too.
    let journals =
        (report.count).map(|n| format!("{n}, and {} of the cell", report.journals.len() - n));
    let sections = [
        (
            "Configuration",
            vec![
                ("Members per journal", members_per_journal()),
                ("Spares per journal", format!("up to {}", Shape::SPARES)),
            ],
        ),
        (
            "Cell",
            vec![
                ("Id", or_unknown(report.cell)),
                ("Universe", or_unknown(report.universe)),
                ("Machines", machines(report)),
                ("Controller", controller),
                ("Fault tolerance", or_unknown(tolerance)),
            ],
        ),
        (
            "Journals",
            vec![
                ("Tenants", or_unknown(report.tenants)),
                ("Count", or_unknown(journals)),
                ("Health", health(report)),
                ("Fewest spares left", or_unknown(report.spares)),
            ],
        ),
    ];
    let mut text = String::new();
    for (n, (title, lines)) in sections.into_iter().enumerate() {
        let gap = if n == 0 { "" } else { "\n" };
        writeln!(text, "{gap}{title}:").expect("a String takes every text");
        for (name, value) in lines {
            writeln!(text, "  {name:<22} - {value}").expect("a String takes every text");
        }
    }
    text
}

/// The machines in service, with those that do not answer.
fn machines(report: &Report) -> String {
    let Some(machines) = &report.machines else {
        return "unknown".to_owned();
    };
    let of = |state| machines.iter().filter(|line| line.state == state).count();
    let mut notes = Vec::new();
    if let silent @ 1.. = of(MachineState::Silent) {
        notes.push(count(silent, "does not answer", "do not answer"));
    }
    if let unknown @ 1.. = of(MachineState::Unknown) {
        notes.push(format!("{unknown} unknown"));
    }
    if let new @ 1.. = of(MachineState::New) {
        notes.push(format!("{new} not registered"));
    }
    let in_service = machines.len() - of(MachineState::Lost);
    if notes.is_empty() {
        in_service.to_string()
    } else {
        format!("{in_service} ({})", notes.join(", "))
    }
}

/// The state of the worst journal, and how many journals share it.
fn health(report: &Report) -> String {
    let of = |state| {
        report
            .journals
            .iter()
            .filter(|line| line.state == state)
            .count()
    };
    let unavailable = of(JournalState::Unavailable);
    let silent_too = of(JournalState::NoAnswer);
    let unknown = of(JournalState::Unknown);
    let stuck = of(JournalState::CannotHeal);
    let short = of(JournalState::Short);
    let [silent, unsure, moving] = [Healing::Silent, Healing::Unknown, Healing::Moving]
        .map(|why| of(JournalState::Healing(why)));
    if unavailable + silent_too > 0 {
        // The same number as in the last sentences.
        let state = if unavailable > 0 {
            "Unavailable"
        } else {
            "Unknown"
        };
        let who = count(
            unavailable + silent_too,
            "journal does not",
            "journals do not",
        );
        format!("{state} ({who} answer)")
    } else if unknown > 0 {
        let who = count(unknown, "journal", "journals");
        format!("Unknown (the state of {who})")
    } else if report.count.is_none() {
        "Unknown".to_owned()
    } else if stuck > 0 {
        let who = count(
            stuck,
            "journal cannot change its",
            "journals cannot change their",
        );
        format!("Cannot heal ({who} members)")
    } else if silent > 0 {
        let who = count(silent, "journal has", "journals have");
        format!("Healing ({who} a member that is down)")
    } else if unsure > 0 {
        let who = count(unsure, "journal has", "journals have");
        format!("Healing ({who} a machine whose state is unknown)")
    } else if moving > 0 {
        let who = count(moving, "journal changes its", "journals change their");
        format!("Healing ({who} members)")
    } else if short > 0 {
        let who = count(short, "journal has", "journals have");
        format!("Short ({who} a task that is down, and no spare for it)")
    } else {
        "Healthy".to_owned()
    }
}

/// Whether the cell works, then what a person must look at.
fn last_sentences(report: &Report) -> String {
    let of = |state| {
        report
            .journals
            .iter()
            .filter(|line| line.state == state)
            .count()
    };
    let mut wrong = Vec::new();
    if let silent @ 1.. = of(JournalState::Unavailable) + of(JournalState::NoAnswer) {
        wrong.push(count(
            silent,
            "journal does not answer",
            "journals do not answer",
        ));
    }
    if let unknown @ 1.. = of(JournalState::Unknown) {
        let who = count(unknown, "journal", "journals");
        wrong.push(format!("the state of {who} is unknown"));
    }
    if report.count.is_none() {
        wrong.push("the list of its journals is unknown".to_owned());
    }
    let mut text = if report.is_available() {
        "The cell is available.".to_owned()
    } else {
        format!("The cell is degraded: {}.", wrong.join(", and "))
    };
    if report.controller == Controller::None {
        text.push_str(" The cell has no controller: ");
        text.push_str(if wrong.is_empty() {
            "the journals answer, and a create does not."
        } else {
            "a create does not answer."
        });
    }
    let too_few = report.machines.as_ref().and_then(|machines| {
        let of = |state| machines.iter().filter(|line| line.state == state).count();
        let (up, needed) = (of(MachineState::Answers), Shape::CELL.least_machines());
        // A machine whose state is unknown can be up.
        (up + of(MachineState::Unknown) < needed).then_some((up, needed))
    });
    if let Some((up, needed)) = too_few {
        let up = count(up, "machine answers", "machines answer");
        write!(
            text,
            " A create waits: {up}, and a new journal needs {needed}."
        )
        .expect("a String takes every text");
    } else if let Controller::Silent(_) = report.controller {
        text.push_str(" The controller does not answer: a create can wait.");
    }
    // Nobody passes over a silent replica or a silent unbatcher: the client
    // waits for its own re-send.
    let slow = |line: &&JournalLine| {
        let waits = [IndexRole::Replica, IndexRole::Unbatcher];
        line.state != JournalState::Unavailable && waits.iter().any(|role| line.down.contains(role))
    };
    if let slow @ 1.. = report.journals.iter().filter(slow).count() {
        let who = count(slow, "journal has", "journals have");
        write!(
            text,
            " {who} a replica or an unbatcher that is down: some writes are slow."
        )
        .expect("a String takes every text");
    }
    let silent = |socket: &SocketAddr| format!("{socket} does not answer");
    let attention: Vec<String> = if let Some(machines) = &report.machines {
        let wrong = machines.iter().filter_map(|line| match line.state {
            MachineState::Silent => Some(silent(&line.socket)),
            MachineState::New => Some(format!("{} is a {NEW}", line.socket)),
            MachineState::Unknown => Some(format!("it is not known if {} answers", line.socket)),
            MachineState::Answers | MachineState::Lost => None,
        });
        wrong.collect()
    } else {
        text.push_str(" The list of its machines is unknown.");
        let asked = report.asked.iter();
        let asked = asked.filter(|(at, answered)| !**answered && !report.others.contains_key(at));
        asked.map(|(socket, _)| silent(socket)).collect()
    };
    if !attention.is_empty() {
        let who = count(attention.len(), "machine needs", "machines need");
        write!(text, " {who} attention:").expect("a String takes every text");
    }
    text.push('\n');
    text.push_str(&list(&attention));
    text.push_str(&no_spare_left(report));
    text.push_str(&in_other_cells(report));
    text
}

/// The line for the journals that cannot replace one more machine, or nothing.
fn no_spare_left(report: &Report) -> String {
    // A spare on a machine that is away comes back with it. Without the list of
    // the machines, nobody knows whether one is.
    let Some(machines) = &report.machines else {
        return String::new();
    };
    let holds_a_spare = |line: &MachineLine| {
        matches!(line.state, MachineState::Silent | MachineState::Unknown)
            && line.journals.is_none_or(|(_, spares)| spares > 0)
    };
    let bare: Vec<_> = report
        .journals
        .iter()
        .filter(|line| line.spares == Some(0))
        .collect();
    if bare.is_empty() || machines.iter().any(holds_a_spare) {
        return String::new();
    }
    let who = count(bare.len(), "journal has", "journals have");
    let cell = bare.iter().any(|line| line.name.starts_with("(cell)/"));
    let cell = if cell {
        " (those of the cell count)"
    } else {
        ""
    };
    format!(
        "{who} no spare left{cell}: the next machine that loses its disk must join again before they heal.\n"
    )
}

fn machine_row(line: &MachineLine) -> Vec<String> {
    let state = match line.state {
        MachineState::Answers => "answers",
        MachineState::Silent => "does not answer",
        MachineState::Lost => "lost its disk",
        MachineState::New => NEW,
        MachineState::Unknown => "unknown",
    };
    let mut row = vec![line.socket.to_string(), state.to_owned()];
    // A machine that lost its disk counts in no number, also when the new one
    // at its address is not registered.
    if !matches!(line.state, MachineState::Lost | MachineState::New) {
        match line.journals {
            Some((members, spares)) => {
                row.push(count(members, "member", "members"));
                row.push(count(spares, "spare", "spares"));
            }
            None => row.extend(["members unknown".to_owned(), "spares unknown".to_owned()]),
        }
    }
    if line.controller {
        row.push("controller".to_owned());
    }
    row
}

fn journal_row(line: &JournalLine) -> Vec<String> {
    let state = match line.state {
        JournalState::Healthy => "healthy",
        JournalState::Short => "short",
        JournalState::Healing(_) => "healing",
        JournalState::CannotHeal => "cannot heal",
        JournalState::Unavailable => "unavailable",
        JournalState::NoAnswer | JournalState::Unknown => "unknown",
    };
    let members = line.members.as_ref().map(|members| {
        let members: Vec<String> = members.iter().map(ToString::to_string).collect();
        members.join(", ")
    });
    let mut row = vec![
        line.name.clone(),
        state.to_owned(),
        format!("members {}", or_unknown(members)),
        format!("spares {}", or_unknown(line.spares)),
    ];
    if !line.down.is_empty() {
        let down: Vec<&str> = line.down.iter().map(|role| title(*role)).collect();
        row.push(format!("down: {}", down.join(", ")));
    }
    row
}

/// The name of one task of `role`, as `show` gives it too.
pub(crate) fn title(role: IndexRole) -> &'static str {
    match role {
        IndexRole::Replica => "replica",
        IndexRole::ProxyLeader => "proxy leader",
        IndexRole::Batcher => "batcher",
        IndexRole::Unbatcher => "unbatcher",
    }
}

/// Rows in columns, with two spaces before each row.
fn table(rows: impl Iterator<Item = Vec<String>>) -> String {
    let rows: Vec<Vec<String>> = rows.collect();
    let mut widths: Vec<usize> = Vec::new();
    for row in &rows {
        widths.resize(widths.len().max(row.len()), 0);
        for (width, cell) in widths.iter_mut().zip(row) {
            *width = (*width).max(cell.len());
        }
    }
    let mut text = String::new();
    for row in &rows {
        let cells = row.iter().zip(&widths);
        let line: Vec<String> = cells
            .map(|(cell, width)| format!("{cell:<width$}"))
            .collect();
        writeln!(text, "  {}", line.join("   ").trim_end()).expect("a String takes every text");
    }
    text
}

fn count(n: usize, one: &str, many: &str) -> String {
    format!("{n} {}", if n == 1 { one } else { many })
}

fn or_unknown(value: Option<impl ToString>) -> String {
    value.map_or_else(|| "unknown".to_owned(), |value| value.to_string())
}
