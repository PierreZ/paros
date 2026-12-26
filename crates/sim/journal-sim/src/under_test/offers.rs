//! The judge of the nodes that a journal controller moves the journal onto
//! (departure M12).
//!
//! A move counts the store of a node that it adds as a good copy. So the
//! controller may name such a node only on a report of a whole store that the
//! node made as a spare, outside its configuration. The report of a member
//! does not count: it covers damage that struck before the node left, and a
//! node that left and did not hear it yet still reports as a member.
//!
//! This judge sits on the network of one run of a controller. It keeps the
//! newest report of each node that the run took, in the order of the asks, and
//! compares each move that leaves with them. A node that took its report back
//! (it knows of damage, its store is lost, or it says that it is a member) joins nothing.

use std::collections::BTreeMap;
use std::sync::{Mutex, PoisonError};

use moonpool_sim::assert_always;
use paros_consensus::{Ballot, NodeId};
use paros_journal::wire::{ClientCall, Feedback, Packet};

/// What one run of a controller heard.
#[derive(Debug, Default)]
struct Heard {
    /// The first and the last ask that the run sent: the answer to an ask of
    /// an earlier run does not count.
    asks: Option<(u64, u64)>,
    /// The ask that the newest report of each node answers, and whether the
    /// node said in it, as a spare, that its store is whole.
    newest: BTreeMap<NodeId, (u64, bool)>,
    /// The members of each configuration that a report names.
    configurations: BTreeMap<Ballot, Vec<NodeId>>,
}

impl Heard {
    /// The run sent the ask `ask`.
    fn asks(&mut self, ask: u64) {
        let first = self.asks.map_or(ask, |(first, _)| first);
        self.asks = Some((first, ask));
    }

    /// Did this run send the ask `ask`?
    fn sent(&self, ask: u64) -> bool {
        self.asks
            .is_some_and(|(first, last)| (first..=last).contains(&ask))
    }

    /// Node `id` said in its answer to the ask `ask`, or did not say, that it is
    /// a `spare` with a whole store.
    fn says(&mut self, ask: u64, id: NodeId, spare: bool) {
        let newest = self.newest.entry(id).or_insert((ask, spare));
        if ask >= newest.0 {
            *newest = (ask, spare);
        }
    }

    /// The store of node `id` is lost: its answer to the ask `ask`.
    fn loses(&mut self, ask: u64, id: NodeId) {
        if self.sent(ask) {
            self.says(ask, id, false);
        }
    }

    /// Node `id` answered the ask `ask`: it believes the configuration
    /// `members`, bound to `since`, and says whether its store is `whole`.
    fn reports(
        &mut self,
        ask: u64,
        id: NodeId,
        (since, members): (Ballot, &[NodeId]),
        whole: bool,
    ) {
        if !self.sent(ask) {
            return;
        }
        self.configurations.insert(since, members.to_vec());
        self.says(ask, id, whole && !members.contains(&id));
    }

    /// The nodes that a move onto `members` adds to the configuration bound to
    /// `since`, and whose newest report is not the one of a spare with a whole
    /// store.
    fn unproven(&self, since: Ballot, members: &[NodeId]) -> Vec<NodeId> {
        let replaced = self.configurations.get(&since);
        let stays = |id: &NodeId| replaced.is_some_and(|members| members.contains(id));
        let proven = |id: &NodeId| self.newest.get(id).is_some_and(|(_, spare)| *spare);
        let added = members.iter().filter(|id| !stays(id));
        added.filter(|id| !proven(id)).copied().collect()
    }
}

/// The judge of the moves of one run of a controller.
#[derive(Debug, Default)]
pub struct Offers(Mutex<Heard>);

impl Offers {
    fn heard(&self) -> std::sync::MutexGuard<'_, Heard> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The controller received `packet`.
    pub fn received(&self, packet: &Packet) {
        let Packet::Feedback { ask, feedback } = packet else {
            return;
        };
        match feedback {
            Feedback::Node { node, whole } => {
                let believed = (node.since, node.acceptors.members());
                self.heard().reports(*ask, node.id, believed, *whole);
            }
            Feedback::Lost(node) => self.heard().loses(*ask, *node),
            _ => {}
        }
    }

    /// The controller sends `packet`.
    ///
    /// # Panics
    ///
    /// When it moves the journal onto a node that did not say, as a spare, that
    /// its store is whole.
    pub fn sends(&self, packet: &Packet) {
        let mut heard = self.heard();
        match packet {
            Packet::AskFeedback { ask, .. } => heard.asks(*ask),
            Packet::Call {
                call: ClientCall::Reconfigure { since, members, .. },
                ..
            } => {
                let unproven = heard.unproven(*since, members);
                assert_always!(
                    unproven.is_empty(),
                    "a journal controller moves the journal only onto a node that said, as a spare, that its store is whole",
                    {
                        "nodes" => format!("{unproven:?}"),
                        "move" => format!("{members:?}"),
                        "since" => format!("{since:?}")
                    }
                );
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A configuration: what it is bound to, and its members.
    type Believed = (Ballot, [u64; 3]);

    /// The configuration in force, and one that node 4 was in before.
    const NOW: Believed = (ballot(2), [1, 2, 3]);
    const OLD: Believed = (ballot(1), [1, 2, 4]);

    const fn ballot(round: u64) -> Ballot {
        Ballot {
            round,
            node: NodeId(1),
            step: 0,
        }
    }

    /// The nodes that turn a move from the configuration in force onto nodes
    /// 1, 2 and 4 red, for a run that sent the asks 10 to 20 and took the
    /// reports `said` of node 4: the ask, what it believes, and whether its
    /// store is whole.
    fn red(said: &[(u64, Believed, bool)]) -> Vec<NodeId> {
        let mut heard = Heard::default();
        for ask in 10..=20 {
            heard.asks(ask);
        }
        for (id, (ask, (since, members), whole)) in
            std::iter::once((1, &(10, NOW, false))).chain(said.iter().map(|said| (4, said)))
        {
            heard.reports(*ask, NodeId(id), (*since, &members.map(NodeId)), *whole);
        }
        heard.unproven(NOW.0, &[1, 2, 4].map(NodeId))
    }

    #[test]
    fn a_spare_with_a_whole_store_joins() {
        assert_eq!(red(&[(10, NOW, true)]), []);
        assert_eq!(red(&[(10, OLD, true), (11, NOW, true)]), []);
        // A late answer changes nothing.
        assert_eq!(red(&[(12, NOW, true), (11, OLD, true)]), []);
    }

    #[test]
    fn any_other_node_turns_the_move_red() {
        let four = [NodeId(4)];
        assert_eq!(red(&[]), four, "it said nothing");
        assert_eq!(red(&[(10, OLD, true)]), four, "a member");
        assert_eq!(red(&[(10, NOW, false)]), four, "not whole");
        assert_eq!(red(&[(9, NOW, true)]), four, "an ask of an earlier run");
        let back = [(10, NOW, true), (11, NOW, false)];
        assert_eq!(red(&back), four, "it took its report back");
        let joined = [(10, NOW, true), (11, OLD, true)];
        assert_eq!(red(&joined), four, "a member since");
    }

    #[test]
    fn a_node_that_lost_its_store_turns_the_move_red() {
        let mut heard = Heard::default();
        heard.asks(10);
        heard.asks(11);
        let believed = (NOW.0, &NOW.1.map(NodeId)[..]);
        heard.reports(10, NodeId(4), believed, true);
        let target = [1, 2, 4].map(NodeId);
        assert_eq!(heard.unproven(NOW.0, &target), []);
        heard.loses(11, NodeId(4));
        assert_eq!(heard.unproven(NOW.0, &target), [NodeId(4)]);
    }
}
