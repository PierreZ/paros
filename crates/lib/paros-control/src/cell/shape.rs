//! The shape of a journal: its quorum system, and how many tasks of each
//! role it has.
//!
//! Every booking carries its own shape, so a cell can give another one to
//! its next journals, and a journal that exists keeps the one of its birth.
//!
//! The tasks are of two kinds:
//!
//! - A node, a matchmaker and a controller has an **id** that is never used
//!   again. The machine that replaces a lost one runs a new task with a new id.
//! - A task of an [`IndexRole`] has an **index** for the life of the
//!   journal ([`IndexSeat`]). The machine that replaces a lost one runs the
//!   same task.

use paros_consensus::membership::QuorumSystem;
use paros_journal::config::Role;

/// A role whose tasks have an index in place of an id.
///
/// The order is the one of the tags in the bytes: 1 for a replica, 2 for a
/// proxy leader, 3 for a batcher and 4 for an unbatcher.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum IndexRole {
    /// A replica (§3.3). It holds the chosen records on its disk, and no
    /// promise and no vote: a new store catches up from the others.
    Replica,
    /// A proxy leader (§3.1).
    ProxyLeader,
    /// A batcher (§4.1).
    Batcher,
    /// An unbatcher (§4.2).
    Unbatcher,
}

impl IndexRole {
    /// Every role with an index, in their order.
    pub const ALL: [Self; 4] = [
        Self::Replica,
        Self::ProxyLeader,
        Self::Batcher,
        Self::Unbatcher,
    ];

    /// The role with this `name` ([`IndexRole::name`]).
    #[must_use]
    pub fn of_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|role| role.name() == name)
    }

    /// The name of the role in its journal
    /// ([`Role::name`](paros_journal::config::Role::name)).
    #[must_use]
    pub fn name(self) -> &'static str {
        let first = IndexSeat {
            role: self,
            index: 0,
        };
        first.task().name()
    }

    /// How many of the `count` tasks of the role a journal needs to do all its
    /// work: a majority of the replicas, because a move ends when that many hold
    /// the log, and one task of each other role.
    #[must_use]
    pub fn needs(self, count: usize) -> usize {
        match self {
            Self::Replica => count / 2 + 1,
            Self::ProxyLeader | Self::Batcher | Self::Unbatcher => 1,
        }
    }

    pub(super) fn tag(self) -> u8 {
        match self {
            Self::Replica => 1,
            Self::ProxyLeader => 2,
            Self::Batcher => 3,
            Self::Unbatcher => 4,
        }
    }

    /// Whether a task of the role keeps nothing on disk. Only such a task can
    /// run on a machine that has no seat for it ([`Start::Inherited`]).
    ///
    /// [`Start::Inherited`]: super::Start::Inherited
    #[must_use]
    pub fn keeps_nothing(self) -> bool {
        match self {
            Self::ProxyLeader | Self::Batcher | Self::Unbatcher => true,
            Self::Replica => false,
        }
    }

    pub(super) fn from_tag(tag: u8) -> Option<Self> {
        Self::ALL.into_iter().find(|role| role.tag() == tag)
    }
}

/// One task of an [`IndexRole`] in its journal.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct IndexSeat {
    /// The role.
    pub role: IndexRole,
    /// The index, from zero.
    pub index: u32,
}

impl IndexSeat {
    /// The task with an index that the journal names `role`. `None` for a role
    /// that has an id.
    #[must_use]
    pub fn of(role: Role) -> Option<Self> {
        let (role, index) = match role {
            Role::Replica(index) => (IndexRole::Replica, index),
            Role::ProxyLeader(index) => (IndexRole::ProxyLeader, index),
            Role::Batcher(index) => (IndexRole::Batcher, index),
            Role::Unbatcher(index) => (IndexRole::Unbatcher, index),
            Role::Node(_) | Role::Matchmaker(_) | Role::Controller(_) => return None,
        };
        let index = u32::try_from(index).ok()?;
        Some(Self { role, index })
    }

    /// The role as the journal names it.
    ///
    /// # Panics
    ///
    /// When a `u32` does not fit a `usize`: paros runs on no such machine.
    #[must_use]
    pub fn task(self) -> Role {
        let index = usize::try_from(self.index).expect("a u32 fits a usize");
        match self.role {
            IndexRole::Replica => Role::Replica(index),
            IndexRole::ProxyLeader => Role::ProxyLeader(index),
            IndexRole::Batcher => Role::Batcher(index),
            IndexRole::Unbatcher => Role::Unbatcher(index),
        }
    }
}

/// The quorum system of a journal and the count of each of its roles.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Shape {
    /// The quorum system of the nodes. With a grid, member `i` of the
    /// sorted members is at row `i / cols` and column `i % cols`.
    pub quorum: QuorumSystem,
    /// The tasks of each role of [`IndexRole::ALL`].
    counts: [u32; IndexRole::ALL.len()],
}

impl Shape {
    /// The shape of every new journal of a cell, the two of the cell itself
    /// included.
    pub const CELL: Self = Self::new(QuorumSystem::Grid { rows: 2, cols: 2 })
        .with(IndexRole::Replica, Self::REPLICAS)
        .with(IndexRole::ProxyLeader, Self::STATELESS)
        .with(IndexRole::Batcher, Self::STATELESS)
        .with(IndexRole::Unbatcher, Self::STATELESS);

    /// The replicas: `2f + 1` for one lost machine (Matchmaker Paxos §4.5). The
    /// nodes drop their votes on a record once `f + 1` replicas hold it.
    const REPLICAS: u32 = 3;

    /// The tasks of each role that keeps nothing on disk. One is enough to
    /// work, so three of them live through two losses at the same time, as the
    /// nodes of a journal with two spares do. After a loss, another machine takes
    /// the place of the lost one.
    const STATELESS: u32 = 3;

    /// The matchmakers that are members of the first set.
    pub const MATCHMAKERS: usize = 3;

    /// The most spares of a journal at its birth, for the nodes and for the
    /// matchmakers.
    pub const SPARES: usize = 2;

    /// The most matchmakers that a configuration names for the whole life of a
    /// journal: the first members, also the lost ones, and one on each address.
    pub const MOST_MATCHMAKERS: usize = 2 * Self::MATCHMAKERS + Self::SPARES;

    /// The controllers of a journal at its birth.
    pub const CONTROLLERS: usize = 3;

    /// The members of a journal on a majority.
    const MAJORITY_MEMBERS: usize = 3;

    /// A journal on `quorum`, with no task of an [`IndexRole`].
    #[must_use]
    pub const fn new(quorum: QuorumSystem) -> Self {
        Self {
            quorum,
            counts: [0; IndexRole::ALL.len()],
        }
    }

    /// The same shape, with `count` tasks of `role`.
    #[must_use]
    pub const fn with(mut self, role: IndexRole, count: u32) -> Self {
        // `IndexRole::ALL` has the roles in the order of their declaration.
        self.counts[role as usize] = count;
        self
    }

    /// The nodes that are members of the first configuration.
    #[must_use]
    pub fn members(&self) -> usize {
        match self.quorum {
            QuorumSystem::Majority => Self::MAJORITY_MEMBERS,
            QuorumSystem::Grid { rows, cols } => rows.saturating_mul(cols),
        }
    }

    /// The machines that must answer before the cell books a journal of this
    /// shape: each member needs a machine of its own.
    #[must_use]
    pub fn least_machines(&self) -> usize {
        self.members().max(Self::MATCHMAKERS)
    }

    /// The most machines that carry a journal of this shape at its birth.
    #[must_use]
    pub fn most_machines(&self) -> usize {
        self.members().saturating_add(Self::SPARES)
    }

    /// The most nodes that a configuration names for the whole life of a journal
    /// of this shape: the first members, also the lost ones, and one on each
    /// address.
    #[must_use]
    pub fn most_nodes(&self) -> usize {
        self.members().saturating_add(self.most_machines())
    }

    /// How many machines the journal can lose at the same time, whichever
    /// they are, and still work. A machine has one task of each role at most, so
    /// it is the smallest number over the roles.
    #[must_use]
    pub fn tolerates(&self) -> usize {
        let nodes = self.quorum.tolerated_failures(self.members());
        let matchmakers = QuorumSystem::Majority.tolerated_failures(Self::MATCHMAKERS);
        let with_index = self.counts().map(|(role, count)| {
            let count = usize::try_from(count).unwrap_or(usize::MAX);
            count - role.needs(count)
        });
        with_index.fold(nodes.min(matchmakers), usize::min)
    }

    /// Each role with an index that the journal has, with its count.
    pub fn counts(&self) -> impl Iterator<Item = (IndexRole, u32)> + '_ {
        let counts = IndexRole::ALL.into_iter().zip(self.counts);
        counts.filter(|(_, count)| *count > 0)
    }

    /// Every task with an index, in order.
    pub fn index_seats(&self) -> impl Iterator<Item = IndexSeat> + '_ {
        self.counts()
            .flat_map(|(role, count)| (0..count).map(move |index| IndexSeat { role, index }))
    }

    /// Whether a journal can have this shape: it survives one lost machine,
    /// and no role with an index has more tasks than the journal has members, so
    /// each task of it finds its own machine.
    #[must_use]
    pub fn valid(&self) -> bool {
        self.members() >= Self::MATCHMAKERS
            && self.tolerates() > 0
            && self
                .counts()
                .all(|(_, count)| usize::try_from(count).is_ok_and(|count| count <= self.members()))
    }
}
