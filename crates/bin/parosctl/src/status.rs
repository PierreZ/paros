//! What `parosctl <thing> status` says of a cell: the rules, and the text and the JSON
//! of each level.
//!
//! ```text
//! Facts -> report() -> Report -> view() or cell() -> Answer
//! ```
//!
//! [`gather()`] makes the calls, and nothing else here makes one. [`Facts`]
//! holds the answer of each call, with `None` for a call that got no answer. A
//! fact that is not known stays unknown up to the text: it never becomes a good
//! value.
//!
//! - **A machine** answers when the controller says so and it did not leave
//!   a call of the tool with no answer. When the controller says that it is silent
//!   and it still answers the tool after that, it answers, and the text says that the
//!   controller does not hear it ([`Facts::heard`]). With no controller, the call of the
//!   tool alone decides, and the answer must give the id of the machine: one
//!   that lost its disk comes back at the same address as a new machine.
//! - **A journal** is judged from its members in force, the nodes and the
//!   matchmakers, and from its tasks with an index: the replicas, the proxy
//!   leaders, the batchers and the unbatchers, each on its machine. A node or a
//!   matchmaker that lost its store never answers again, also when its machine
//!   does: it is no spare. A task with an index has no spare: it comes back with
//!   its machine, or with the new machine at the address, which takes its seat.
//!   Before that seat it counts as down, also when the new machine runs it
//!   already, because no call says so. A replica that starts from an empty store counts
//!   as whole while it catches up. The page of its journal says how much of the log it
//!   holds ([`RoleLine::log`]).
//! - **The fault tolerance** is the one of the weakest journal, the two
//!   journals of the cell included: the machines that can stop with no
//!   journal that stops, or that can end no move ([`IndexRole::needs`]). It is
//!   the smallest number over the roles.
//!   While a journal moves, the configuration before the move is still in force
//!   and [`Members`] does not name it, so the fault tolerance is unknown. A
//!   journal that is unavailable has none left, in a move too.

pub mod gather;
mod issue;
mod layout;
mod load;
mod views;
mod waits;

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;

use paros_client::{
    CellId, Description, JournalName, MachineId, NamespacePath, TenantName, UniverseId,
};
use paros_consensus::membership::{AcceptorConfig, QuorumSystem};
use paros_control::cell::{Decided, IndexRole, Load, Task};
use paros_journal::config::Role;
use paros_journal::wire::Members;
use paros_protocol::Health;

use crate::JournalPath;

pub(crate) use gather::{About, MAP_PART, gather_about, time_for};
pub use gather::{LONGEST, gather, gather_level};
pub use issue::{IssueName, Subject};
pub(crate) use views::in_other_cell;
pub use views::{cell, view};

/// What the calls answered.
#[derive(Clone, Debug, Default)]
pub struct Facts {
    /// The cell that answered.
    pub cell: Option<CellId>,
    /// The universe of the cell.
    pub universe: Option<UniverseId>,
    /// The tool had less than its usual time ([`LONGEST`]).
    pub is_short: bool,
    /// Each address that the tool asked, and what answered there.
    pub asked: BTreeMap<SocketAddr, Asked>,
    /// Every machine of the cell, or `None` when no machine gave them.
    pub machines: Option<BTreeMap<MachineId, MachineFact>>,
    /// The controller, or `None` when no machine answered as one.
    pub controller: Option<ControllerFact>,
    /// With no [`Facts::controller`]: what the machines say of it.
    pub named: Controller,
    /// The machines that answered the tool after [`Facts::controller`] called them
    /// silent. Each one has the tasks whose store is gone, by its own word: what the
    /// controller knows of them is old.
    pub heard: BTreeMap<MachineId, BTreeSet<String>>,
    /// The control journal.
    pub control: JournalFact,
    /// The journal of the election.
    pub election: JournalFact,
    /// The tenants of the persons, each with its journals. `None` is a list that no
    /// machine gave.
    pub tenants: Option<BTreeMap<TenantName, Option<BTreeMap<JournalPath, JournalFact>>>>,
    /// The namespace that [`Level::Namespace`](crate::Level::Namespace) asks about.
    pub namespace: NamespaceFact,
}

/// What the calls answered for one namespace.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum NamespaceFact {
    /// Nobody was asked, or nobody could say.
    #[default]
    Unknown,
    /// The cell has no such tenant.
    NoTenant,
    /// The tenant has no such namespace.
    Missing,
    /// It is there.
    There {
        /// It holds the state of its cell, so it never moves.
        pinned: bool,
    },
}

/// The note on a tenant or a namespace that paros uses itself, or that stays in its
/// cell.
pub(crate) fn note(is_own: bool, pinned: bool) -> String {
    let notes = [(is_own, "used by paros"), (pinned, "stays in its cell")];
    let notes = notes.iter().filter(|(is, _)| *is).map(|(_, note)| *note);
    notes.collect::<Vec<_>>().join(", ")
}

/// What answered the tool at an address.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Asked {
    /// Nobody: the machine is dead.
    Silent,
    /// Nothing yet.
    Late,
    /// A machine that has no cell yet.
    Answers,
    /// This machine.
    Is(MachineId),
    /// A machine of another cell.
    OtherCell(CellId),
}

impl Asked {
    /// Whether no machine of this cell answered.
    #[must_use]
    pub fn is_silent(self) -> bool {
        matches!(self, Self::Silent | Self::Late | Self::OtherCell(_))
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
    /// How busy each machine was when it last answered the controller. One that
    /// never did is not there.
    pub load: BTreeMap<MachineId, Load>,
}

/// What the calls answered for one journal.
#[derive(Clone, Debug, Default)]
pub struct JournalFact {
    /// Its machines, or `None` when no call said them.
    pub description: Option<Description>,
    /// Its members in force, or `None` when no node said them.
    pub members: Option<Members>,
    /// Each of its nodes was asked, with the time to answer, and no leader answered.
    /// While this is `false` and a fact is absent, nobody knows whether the journal
    /// answers: no call said its machines, or the command had too little time.
    pub silent: bool,
    /// Its first position and its next one, or `None` when no node said them.
    pub records: Option<(u64, u64)>,
    /// Whether one program claimed it, or `None` when no node said so.
    pub claimed: Option<bool>,
    /// What each of its controllers decided last, by the machine. One that did not
    /// say it is not there.
    pub decided: BTreeMap<MachineId, Decided>,
    /// The first slot that each replica does not hold on its disk, by the index of the
    /// replica. One that did not say it is not there.
    pub copied: BTreeMap<u32, u64>,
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
    /// back, or another one gets the task.
    Short,
    /// It works, and it is not whole.
    Healing(Healing),
    /// It works, and it cannot replace a member: no spare is left for one that
    /// does not answer. It heals when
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
    /// Too few replicas answer to end a move. The cell gives them other machines.
    Replicas,
}

/// One machine of a [`Report`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MachineLine {
    /// Its id. Two machines can have one address: the one that lost its disk,
    /// and the one that took its place.
    pub id: MachineId,
    /// Its address.
    pub socket: SocketAddr,
    /// Its state.
    pub state: MachineState,
    /// Whether the controller hears it, or `None` when nobody could say.
    pub heard: Option<bool>,
    /// The journals where it holds a member in force, and those where it
    /// holds a spare and no member. `None` when one journal is not known. A
    /// machine that lost its disk holds nothing. Only
    /// a machine that answers says that a spare lost its store: until then, the
    /// spare counts here.
    pub journals: Option<(usize, usize)>,
    /// Whether it is the controller.
    pub controller: bool,
    /// How busy it was when it last answered the controller, or `None` when no
    /// controller says it. It is old when the controller does not hear the
    /// machine.
    pub load: Option<Load>,
}

impl MachineLine {
    /// Whether it answered the tool, and the controller got no answer from it: the
    /// network between these two has a problem, or the controller is slow.
    fn is_unheard(&self) -> bool {
        self.state == MachineState::Answers && self.heard == Some(false)
    }
}

/// One journal of a [`Report`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JournalLine {
    /// Its whole name, `tenant/namespace/journal`.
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
    /// Its tasks and their machines, or `None` when nobody said them.
    pub roles: Option<Vec<RoleLine>>,
}

/// What a task of a journal does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Duty {
    /// It holds the records.
    Acceptor,
    /// It holds the members of the journal.
    Matchmaker,
    /// It has a role with an index.
    Index(IndexRole),
    /// It moves the journal.
    Controller,
}

/// One task of a journal, on its machine. A spare or a controller on a machine
/// that lost its disk is no task: nothing brings it back, and nothing takes its
/// place.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RoleLine {
    /// What it does.
    pub duty: Duty,
    /// It waits to take the place of one in force.
    pub spare: bool,
    /// Its machine.
    pub on: MachineId,
    /// The address of the machine.
    pub socket: SocketAddr,
    /// The state of the machine.
    pub state: MachineState,
    /// The machine answers, and says that the store of the task is gone.
    pub lost: bool,
    /// The row of the grid of an acceptor in force, from 1.
    pub row: Option<usize>,
    /// How much of the log a replica durably holds, in percent of the slots that the
    /// replica with the most of them holds. `None` when it did not say it, or when no
    /// other replica did.
    pub log: Option<u64>,
}

/// Who controls the cell.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Controller {
    /// The machine at this address.
    At(SocketAddr),
    /// The machine at this address, as another one says. It is dead.
    Silent(SocketAddr),
    /// Machines answered, and none of them names a controller.
    None,
    /// No machine said.
    #[default]
    Unknown,
}

/// The state of a cell.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Report {
    /// The cell, or `None` when no machine said it. When nothing of the cell
    /// answered, it is the one that the person asked for.
    pub cell: Option<CellId>,
    /// The universe of the cell.
    pub universe: Option<UniverseId>,
    /// Each address that the tool asked, and what answered there.
    pub asked: BTreeMap<SocketAddr, Asked>,
    /// The addresses where a machine of another cell answered.
    pub others: BTreeMap<SocketAddr, CellId>,
    /// Whether an address had a time too short to say that no machine is there.
    pub late: bool,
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
        self.asked.values().any(|asked| !asked.is_silent())
    }
}

impl JournalState {
    /// The word for it, in the JSON and in most of the text.
    #[must_use]
    pub fn word(self) -> &'static str {
        match self {
            Self::Healthy => "healthy",
            Self::Short => "short",
            Self::Healing(_) => "healing",
            Self::CannotHeal => "stuck",
            Self::Unavailable => "unavailable",
            Self::NoAnswer => "no_answer",
            Self::Unknown => "unknown",
        }
    }

    /// Whether the journal is known to answer.
    #[must_use]
    pub fn works(self) -> bool {
        match self {
            Self::Healthy | Self::Short | Self::Healing(_) | Self::CannotHeal => true,
            Self::Unavailable | Self::NoAnswer | Self::Unknown => false,
        }
    }
}

/// The state of the cell that `facts` show.
#[must_use]
pub fn report(facts: &Facts) -> Report {
    let named = facts.named();
    let mut count = facts.tenants.as_ref().map(|_| 0);
    for journals in facts.tenants.iter().flat_map(BTreeMap::values) {
        count = count.zip(journals.as_ref()).map(|(n, of)| n + of.len());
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
        Asked::Silent | Asked::Late | Asked::Answers | Asked::Is(_) => None,
    };
    Report {
        cell: facts.cell,
        universe: facts.universe,
        asked: facts.asked.clone(),
        others: facts.asked.iter().filter_map(other).collect(),
        late: facts.is_short && facts.asked.values().any(|asked| *asked == Asked::Late),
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
    /// The other nodes that the cell booked. One whose seat another machine has now is
    /// here only while its machine answers: nobody waits for it.
    spare_nodes: Vec<MachineId>,
    /// The other matchmakers that the cell booked, by the same rule.
    spare_matchmakers: Vec<MachineId>,
    /// The tasks of each role with an index.
    index: BTreeMap<IndexRole, Vec<Seat>>,
}

impl Seats {
    /// `None` when a call got no answer, or when the journal names a node or
    /// a matchmaker that its description does not hold. `lost` says whether
    /// the store of a role on a machine is gone, and `answers` whether a machine
    /// answers.
    fn of(
        fact: &JournalFact,
        lost: impl Fn(Role, MachineId) -> bool,
        answers: impl Fn(MachineId) -> bool,
    ) -> Option<Self> {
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
        // The leader never forgets a node that the cell withdrew. A newer id shows that
        // the booking is an old one.
        if !now.pool.iter().all(|id| booking.nodes.gave(*id)) {
            return None;
        }
        // The pool can miss a node that the cell booked, until the leader learns of
        // it. The node is a spare already, and its machine can be down.
        let waits = |role, seat: &Seat| !booking.was_left(role) || answers(seat.on);
        let spare_nodes = nodes
            .iter()
            .filter(|(id, seat)| !now.members.contains(id) && waits(Role::Node(**id), seat));
        let spare_matchmakers = matchmakers
            .iter()
            .filter(|(id, seat)| !set.contains(id) && waits(Role::Matchmaker(**id), seat));
        Some(Self {
            spare_nodes: with_store(spare_nodes.map(|(_, seat)| *seat).collect()),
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

/// A task on the machine `on` that has its store, or needs none.
fn whole(on: MachineId) -> Seat {
    Seat { on, lost: false }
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
    /// Each journal with its name, those of the cell first.
    fn named(&self) -> Vec<(String, &JournalFact)> {
        let mut named = self.own().to_vec();
        for journals in self.tenants.iter().flat_map(BTreeMap::values) {
            for (path, fact) in journals.iter().flatten() {
                named.push((path.to_string(), fact));
            }
        }
        named
    }

    /// The two journals of the cell itself, in a namespace of the tenant of paros. No
    /// call of a tenant gives them, because they answer also with no control journal.
    fn own(&self) -> [(String, &JournalFact); 2] {
        let of = self.cell.map_or_else(
            || format!("{}/cell-unknown", TenantName::paros()),
            |cell| NamespacePath::of_cell(cell).to_string(),
        );
        let own = [
            (JournalName::control(), &self.control),
            (JournalName::election(), &self.election),
        ];
        own.map(|(name, fact)| (format!("{of}/{name}"), fact))
    }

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
            (Some(Some(Health::Silent)), _) if self.heard.contains_key(&id) => {
                MachineState::Answers
            }
            (Some(Some(Health::Silent)), _) => MachineState::Silent,
            (None, Some(Asked::Late)) => MachineState::Unknown,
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
        let answers = |on| self.machine(on, sockets[&on]) == MachineState::Answers;
        let lost = |role, on| {
            let task = Task {
                tenant: booking.tenant,
                journal: booking.journal,
                role,
            };
            // A lost store never comes back, so the older word stays true.
            let mut lost = (self.controller.iter().map(|one| &one.lost)).chain(self.heard.get(&on));
            answers(on) && lost.any(|lost| lost.contains(&task.name()))
        };
        Seats::of(fact, lost, answers)
    }

    /// Whether the controller hears the machine `id`.
    fn is_heard(&self, id: MachineId) -> Option<bool> {
        match self.controller.as_ref()?.health.get(&id)? {
            Health::Answers => Some(true),
            Health::Silent => Some(false),
            Health::Unknown => None,
        }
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
                id: *id,
                socket: machine.socket,
                state,
                heard: self.is_heard(*id).filter(|_| state != MachineState::Lost),
                journals: seats.map(count),
                controller: machine.in_service && at == Some(machine.socket),
                // The machine at the address is another one, so nothing here is its load.
                load: (self.controller.as_ref())
                    .filter(|_| state != MachineState::New)
                    .and_then(|one| one.load.get(id).cloned()),
            }
        };
        let mut lines: Vec<MachineLine> = self.machines.as_ref()?.iter().map(line).collect();
        lines.sort_by_key(|line| (line.socket, line.state == MachineState::Lost));
        Some(lines)
    }

    /// Each task of `seats`, those in force before the spares of their role.
    fn roles(
        &self,
        description: &Description,
        seats: &Seats,
        copied: &BTreeMap<u32, u64>,
    ) -> Vec<RoleLine> {
        let line = |duty, seat: Seat, spare| {
            let socket = description.machines()[&seat.on];
            RoleLine {
                duty,
                spare,
                on: seat.on,
                socket,
                state: self.machine(seat.on, socket),
                lost: seat.lost,
                row: None,
                log: None,
            }
        };
        // Such a machine never comes back, and nobody waits for it.
        let stays =
            |on: MachineId| line(Duty::Controller, whole(on), false).state != MachineState::Lost;
        let spares = |duty, on: &[MachineId]| {
            let on = on.iter().filter(|on| stays(**on));
            on.map(|on| line(duty, whole(*on), true))
                .collect::<Vec<_>>()
        };
        let booking = description.booking();
        let mut roles = Vec::new();
        for (n, seat) in seats.nodes.values().enumerate() {
            let mut acceptor = line(Duty::Acceptor, *seat, false);
            if let QuorumSystem::Grid { cols, .. } = booking.shape.quorum {
                acceptor.row = Some(n / cols + 1);
            }
            roles.push(acceptor);
        }
        roles.extend(spares(Duty::Acceptor, &seats.spare_nodes));
        let matchmakers = seats.matchmakers.values();
        roles.extend(matchmakers.map(|seat| line(Duty::Matchmaker, *seat, false)));
        roles.extend(spares(Duty::Matchmaker, &seats.spare_matchmakers));
        let most = copied.values().max().filter(|_| copied.len() > 1);
        for (role, seats) in &seats.index {
            let log = |index| {
                let holds = copied.get(&index).filter(|_| *role == IndexRole::Replica)?;
                Some((holds * 100).checked_div(*most?).unwrap_or(100))
            };
            let tasks = (0..).zip(seats).map(|(index, seat)| RoleLine {
                log: log(index),
                ..line(Duty::Index(*role), *seat, false)
            });
            roles.extend(tasks);
        }
        let controllers = booking.controllers.values().filter(|on| stays(**on));
        roles.extend(controllers.map(|on| line(Duty::Controller, whole(*on), false)));
        roles
    }

    fn journal(&self, name: String, fact: &JournalFact, seats: Option<&Seats>) -> JournalLine {
        let mut line = JournalLine {
            name,
            state: JournalState::Unknown,
            members: None,
            down: BTreeSet::new(),
            spares: None,
            tolerance: None,
            roles: None,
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
        line.roles = Some(self.roles(description, seats, &fact.copied));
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
            line.state = if no_spare {
                JournalState::CannotHeal
            } else if seats.ends_no_move(may_answer) {
                JournalState::Healing(Healing::Replicas)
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
