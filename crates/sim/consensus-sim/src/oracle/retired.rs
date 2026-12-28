//! The judge of a refused move: a node refuses a configuration for a
//! retired node ([`ReconfigureRefusal::Retired`]) only while the
//! matchmakers of the set it believes hold nodes of that configuration
//! retired and leave no quorum.
//!
//! A matchmaker keeps such a record while its set is in force, and a
//! handover drops the record of a check that did not complete (M2 of
//! `docs/design/paper-departures.md`). So the oracle keeps the records of
//! each generation apart. It counts the majority itself and reads only what
//! the driver saw: the retired nodes that each matchmaker reports beside its
//! answers, and the refusals of the nodes.
//!
//! [`ReconfigureRefusal::Retired`]: paros_consensus::node::ReconfigureRefusal::Retired

use std::collections::{BTreeMap, BTreeSet};

use paros_consensus::NodeId;
use paros_consensus::membership::{MatchmakerGeneration, MatchmakerId, MatchmakerSet};

/// The oracle's message.
pub const REFUSED_BY_A_QUORUM: &str =
    "a node refuses a configuration as retired only when its matchmakers do";

/// The retired nodes that the matchmakers held, by generation.
#[derive(Debug, Default)]
pub struct Retired {
    held: BTreeMap<(MatchmakerGeneration, MatchmakerId), BTreeSet<NodeId>>,
}

impl Retired {
    /// Matchmaker `id`, active in `generation`, holds `nodes` retired.
    pub fn holds(
        &mut self,
        generation: MatchmakerGeneration,
        id: MatchmakerId,
        nodes: impl IntoIterator<Item = NodeId>,
    ) {
        self.held.entry((generation, id)).or_default().extend(nodes);
    }

    /// A node that believes `set` refused `members` for a retired node.
    ///
    /// # Panics
    ///
    /// With [`REFUSED_BY_A_QUORUM`], when a majority of `set` held no node
    /// of `members` retired in that generation.
    pub fn refused(&self, node: NodeId, set: &MatchmakerSet, members: &[NodeId]) {
        let open = set
            .members()
            .iter()
            .filter(|id| {
                self.held
                    .get(&(set.generation, **id))
                    .is_none_or(|held| members.iter().all(|member| !held.contains(member)))
            })
            .count();
        assert!(
            2 * open <= set.members().len(),
            "{REFUSED_BY_A_QUORUM}: node {} refuses {members:?}, and {open} of the {} \
             matchmakers of generation {} hold no node of it retired",
            node.0,
            set.members().len(),
            set.generation.0
        );
    }
}
