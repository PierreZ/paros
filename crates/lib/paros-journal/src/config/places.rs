//! The places of the tasks of a journal that have an index: where each
//! batcher, unbatcher, proxy leader and replica runs now (#2286 (replace dead
//! roles)).
//!
//! Such a task has no vote, so another machine can take its place
//! under the same index: no acceptor moves, and no ballot changes. The
//! machines that had the place are counted: the count is the **generation**
//! of the place ([`Place::generation`]), and the highest generation wins. A
//! task that knows an old place loses time (its packet goes to a task that
//! does not answer, and is sent again), never safety.
//!
//! A node or a matchmaker votes, so it has one place for ever. The list also holds
//! those that the program named after the tasks started ([`JournalConfig::add_task`](super::JournalConfig::add_task)),
//! and the nodes and the matchmakers that the program wants out
//! ([`JournalConfig::leave_node`](super::JournalConfig::leave_node),
//! [`JournalConfig::leave_matchmaker`](super::JournalConfig::leave_matchmaker)).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use paros_consensus::NodeId;
use paros_consensus::membership::MatchmakerId;

use super::{Address, Role};

/// Where a task with an index runs.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Place {
    /// How many machines had this place, this one included: 1 for the place
    /// that the journal starts with ([`Place::first`]).
    pub generation: u64,
    /// The address of the task there.
    pub address: Address,
}

impl Place {
    /// The first place of a task, at `address`.
    #[must_use]
    pub fn first(address: Address) -> Self {
        Self {
            generation: 1,
            address,
        }
    }
}

/// The places that a program learned while its tasks run, by role. A clone
/// is the same list: a program that gives one
/// [`JournalConfig`](super::JournalConfig) to all its tasks and handles of a
/// journal tells them all of a new place with one call
/// ([`JournalConfig::move_task`](super::JournalConfig::move_task)). Two
/// configurations that a program builds apart share nothing.
#[derive(Clone, Debug, Default)]
pub struct Places(Arc<Mutex<Known>>);

/// What a program told of the tasks of a journal.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Known {
    at: BTreeMap<Role, Place>,
    /// The nodes that the program wants out.
    leaving: BTreeSet<NodeId>,
    /// The matchmakers that the program wants out.
    matchmakers_leaving: BTreeSet<MatchmakerId>,
}

impl Places {
    fn lock(&self) -> MutexGuard<'_, Known> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The learned place of `role`, if any.
    pub(super) fn get(&self, role: Role) -> Option<Place> {
        self.lock().at.get(&role).cloned()
    }

    /// Every node and every matchmaker of the list, with its address.
    pub(super) fn voters(&self) -> Vec<(Role, Address)> {
        let all = self.lock();
        let voters = all.at.iter().filter(|(role, _)| !role.moves());
        voters
            .map(|(role, place)| (*role, place.address.clone()))
            .collect()
    }

    /// Keeps `address` for `role`, when the list has no place for it.
    pub(super) fn add(&self, role: Role, address: Address) {
        let mut all = self.lock();
        all.at.entry(role).or_insert_with(|| Place::first(address));
    }

    /// Keeps `place` for `role`.
    pub(super) fn set(&self, role: Role, place: Place) {
        self.lock().at.insert(role, place);
    }

    /// The nodes that the program wants out.
    pub(super) fn leaving(&self) -> BTreeSet<NodeId> {
        self.lock().leaving.clone()
    }

    /// The program wants `node` out, for ever.
    pub(super) fn leave(&self, node: NodeId) {
        self.lock().leaving.insert(node);
    }

    /// The matchmakers that the program wants out.
    pub(super) fn matchmakers_leaving(&self) -> BTreeSet<MatchmakerId> {
        self.lock().matchmakers_leaving.clone()
    }

    /// The program wants the matchmaker `matchmaker` out, for ever.
    pub(super) fn leave_matchmaker(&self, matchmaker: MatchmakerId) {
        self.lock().matchmakers_leaving.insert(matchmaker);
    }
}

impl PartialEq for Places {
    fn eq(&self, other: &Self) -> bool {
        // One lock at a time: the two can be the same list.
        let mine = self.lock().clone();
        mine == *other.lock()
    }
}

impl Eq for Places {}

#[cfg(test)]
mod tests {
    use paros_consensus::journal::JournalId;
    use paros_consensus::membership::MatchmakerId;

    use super::*;
    use crate::config::JournalConfig;

    fn journal() -> JournalConfig {
        let nodes = [1, 2, 3].map(|n| (NodeId(n), Address(format!("node-{n}"))));
        let matchmakers = [0, 1, 2].map(|m| (MatchmakerId(m), Address(format!("mm-{m}"))));
        JournalConfig::new(JournalId(1), nodes, matchmakers)
            .with_batchers(["batcher-0", "batcher-1"].map(Address::from), [])
            .with_replicas(["replica-0", "replica-1"].map(Address::from))
    }

    fn place(generation: u64, address: &str) -> Place {
        let address = Address::from(address);
        Place {
            generation,
            address,
        }
    }

    #[test]
    fn a_node_that_joins_later_keeps_its_first_address() {
        let config = journal();
        let shared = config.clone();
        let node = Role::Node(NodeId(9));
        config.add_task(Role::Batcher(0), Address::from("elsewhere"));
        assert_eq!(shared.voters(), []);
        config.add_task(node, Address::from("node-9"));
        config.add_task(node, Address::from("elsewhere"));
        assert_eq!(shared.voters(), [(node, Address::from("node-9"))]);
        assert_eq!(shared.place(Role::Batcher(0)), Some(place(1, "batcher-0")));
    }

    #[test]
    fn every_clone_knows_a_node_that_leaves() {
        let config = journal();
        let shared = config.clone();
        assert!(shared.leaving().is_empty());
        config.leave_node(NodeId(2));
        config.leave_node(NodeId(2));
        assert_eq!(shared.leaving(), [NodeId(2)].into());
        assert_eq!(shared.voters(), [], "it keeps its place");
    }

    #[test]
    fn the_highest_generation_wins_in_every_clone() {
        let config = journal();
        let (role, other) = (Role::Batcher(1), Role::Batcher(0));
        let task = config.clone();
        assert_eq!(task.place(role), Some(place(1, "batcher-1")));

        assert!(config.move_task(role, place(3, "third")));
        // The second machine is told late, the third one twice.
        assert!(!config.move_task(role, place(2, "second")));
        assert!(!config.move_task(role, place(3, "another third")));
        assert_eq!(task.place(role), Some(place(3, "third")));
        assert_eq!(task.place(other), Some(place(1, "batcher-0")));
        // The program that starts a task gives it its first address.
        assert_eq!(config.address(role), Some(&Address::from("batcher-1")));

        // A configuration that is built apart learns nothing.
        assert_eq!(journal().place(role), Some(place(1, "batcher-1")));
        assert_ne!(journal(), config);
        assert_eq!(task, config);
    }

    #[test]
    fn only_a_task_with_an_index_of_the_journal_moves() {
        let config = journal();
        for role in [
            Role::Batcher(2),
            Role::Unbatcher(0),
            Role::ProxyLeader(0),
            Role::Replica(2),
            Role::Node(NodeId(1)),
        ] {
            assert!(!config.move_task(role, place(2, "new")), "{role:?}");
        }
        assert_eq!(config, journal());
        // The place of a role that has another way to move is its address.
        assert_eq!(
            config.place(Role::Node(NodeId(1))),
            Some(place(1, "node-1"))
        );
        assert_eq!(config.place(Role::Unbatcher(0)), None);
    }
}
