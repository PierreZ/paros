//! The builders the unit tests share (#730 (paros-consensus rework)): a fresh
//! [`MemStorage`] for a node of a plain cluster, a snapshot of a live
//! node's disk.

use crate::contract::config::Config;
use crate::contract::mem_storage::MemStorage;
use crate::membership::QuorumSystem;
use crate::node::ColocatedNode;
use crate::types::NodeId;

impl MemStorage {
    /// A fresh store for node `id` of a plain Multi-Paxos cluster over
    /// `members`, under a majority quorum.
    pub(crate) fn for_node(id: u64, members: &[u64]) -> Self {
        Self::new(Config {
            peers: members.iter().copied().map(NodeId).collect(),
            quorum_system: QuorumSystem::Majority,
            nodes: Vec::new(),
            matchmakers: Vec::new(),
            matchmaker_pool: Vec::new(),
            proxy_count: 0,
            ..Config::new(NodeId(id), crate::journal::JournalId::UNSET)
        })
    }

    /// Snapshot a live node's durable state (scalars + accepted log + compaction
    /// floor + faulty entries) into a fresh storage, the way a real driver's
    /// persisted disk would look, for building the "restart from durable
    /// storage" path in tests. A slot is readable, faulty or absent, never
    /// two of them: the faulty entries travel, or a reboot would read a
    /// faulty slot as absent (the fatal mutation of CTRL §5.1.1).
    pub(crate) fn from_node(n: &ColocatedNode) -> Self {
        let faulty: Vec<_> = n
            .acceptor()
            .faulty()
            .iter()
            .map(|(s, b)| (*s, *b))
            .collect();
        assert!(
            faulty
                .iter()
                .all(|(slot, _)| n.acceptor().record(*slot).is_none()),
            "a faulty slot holds no readable record"
        );
        Self {
            hard_state: n.hard_state(),
            accepted: n.acceptor().records().clone(),
            config: n.config().clone(),
            first_slot: n.acceptor().first_slot(),
            faulty,
            learned: n.learned().records().clone(),
            learned_first: n.learned().floor(),
            learned_faulty: n.learned().faulty().iter().copied().collect(),
            sealed: n.replica().journal_base(),
            registration_fence: n.registration_fence(),
            phase2_opened: n.phase2_opened(),
            retire_mark: n.retire_mark(),
            stored_config: n.stored_config().cloned(),
            recent_bytes: u64::MAX,
        }
    }
}

/// The slot value of one anonymous write: a batch of one request of no
/// client.
pub(crate) fn write_command(entry: crate::journal::Entry) -> crate::journal::Command {
    crate::journal::Command::single(crate::journal::Request::anonymous(
        crate::journal::Op::Write(entry),
    ))
}

/// The slot value of one anonymous control command.
pub(crate) fn control_command(control: crate::journal::Control) -> crate::journal::Command {
    crate::journal::Command::single(crate::journal::Request::anonymous(
        crate::journal::Op::Control(control),
    ))
}

/// The write of a slot value of one anonymous write, if it is one.
pub(crate) fn only_write(command: &crate::journal::Command) -> Option<&crate::journal::Entry> {
    match command.requests() {
        [request] => request.write(),
        _ => None,
    }
}

impl ColocatedNode {
    /// Propose one anonymous write.
    pub(crate) fn propose_entry(
        &mut self,
        entry: crate::journal::Entry,
    ) -> crate::node::ProposeResult {
        self.propose(vec![crate::journal::Request::anonymous(
            crate::journal::Op::Write(entry),
        )])
    }

    /// Propose one anonymous control command.
    pub(crate) fn propose_anonymous_control(
        &mut self,
        control: crate::journal::Control,
    ) -> crate::node::ProposeResult {
        self.propose(vec![crate::journal::Request::anonymous(
            crate::journal::Op::Control(control),
        )])
    }
}

/// A batch of one anonymous write.
pub(crate) fn one(entry: crate::journal::Entry) -> Vec<crate::journal::Request> {
    vec![crate::journal::Request::anonymous(
        crate::journal::Op::Write(entry),
    )]
}

impl crate::replica::Replica {
    /// The one outcome of a folded slot of one request.
    pub(crate) fn only_outcome_at(
        &self,
        slot: crate::types::Slot,
    ) -> Option<crate::journal::Outcome> {
        self.outcomes_at(slot).map(|mut outcomes| {
            assert_eq!(outcomes.len(), 1, "a slot of one request");
            outcomes.remove(0)
        })
    }
}
