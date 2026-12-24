//! What a node does with the matchmaker set (Matchmaker Paxos §5). A node
//! never runs a handover: a journal controller is the one owner of the set
//! (#1766 (matchmaker failure: one owner), rule 3), and runs each one
//! itself (`crate::task::run_controller`). A node only:
//!
//! - waits when a garbage-collection answer says that the set is stopped
//!   with no successor ([`GcStep::Frozen`]): the controller sees the
//!   stopped set in the feedback of the matchmakers, and finishes it;
//! - learns the set in force when a controller tells it
//!   ([`ClientCall::Publish`]): a steady leader meets no refusal that names
//!   a later set (#1762 (a leader never learns the set another node
//!   finished)), and with no leader the members of an old set may know no
//!   later one;
//! - admits to the core's matchmaker pool each member of a later set that
//!   an answer names (a `Publish`, a frozen generation's successor, the
//!   generation in force, a GC answer's newer set) whose address it learned:
//!   a matchmaker that joined under a new id is in no `JournalConfig`. The
//!   feedback that a node with no leader asks a matchmaker for names the set
//!   that it serves and the successor, and their members are admitted too.
//!
//! [`ClientCall::Publish`]: crate::wire::ClientCall::Publish

use paros_consensus::WriteOp;
use paros_consensus::collector::GcStep;
use paros_consensus::matchmaker::{FromMatchmaker, MatchOutcome, MatchRefusal, MatchReply};
use paros_consensus::membership::MatchmakerSet;
use paros_consensus::node::MatchmakerStep;

use super::Node;
use crate::ports::{Clock, Network, Storage};
use crate::wire::ClientAnswer;

impl<S, N, C> Node<'_, S, N, C>
where
    S: Storage<Write = WriteOp>,
    N: Network,
    C: Clock,
{
    /// Steps one answer of a matchmaker into the core.
    pub(super) fn take_matchmaker_answer(&mut self, reply: FromMatchmaker) {
        // The registrations of a match answer name the nodes of the prior
        // configurations, which the campaign's Phase 1 addresses. A refusal
        // can carry the newest registration that names no node retired
        // there: the core campaigns with that configuration only once each
        // member is in its pool.
        // Every answer that names a later matchmaker set (a frozen
        // generation's successor, the generation in force, a GC answer's
        // newer set) admits its members first: a member that joined under
        // a new id is in no `JournalConfig`, and the core ignores a set
        // that names a matchmaker outside its pool.
        if let Some(set) = later_set(&reply) {
            self.admit_later_set(&set);
        }
        if let FromMatchmaker::Match(MatchReply { outcome, .. }) = &reply {
            match outcome {
                MatchOutcome::Registered { history, .. } => {
                    for registration in history.values() {
                        self.learn_addresses(&registration.config);
                    }
                }
                MatchOutcome::Refused(
                    MatchRefusal::Released {
                        newest: Some((_, config)),
                        ..
                    }
                    | MatchRefusal::Retired {
                        newest: Some((_, config)),
                        ..
                    },
                ) => {
                    self.learn_addresses(config);
                }
                MatchOutcome::Refused(_) | MatchOutcome::Probed { .. } => {}
            }
        }
        match self.core.step_matchmaker(reply) {
            // A node meets a set that a handover stopped and did not
            // finish: it finishes nothing; the controller does.
            MatchmakerStep::Gc(GcStep::Frozen { .. }) => {
                probe!(
                    reachable,
                    "paros-journal: handover: a frozen gc answer waits"
                );
            }
            // A node sends no handover request, so a handover answer is a
            // late copy: nothing to fold.
            MatchmakerStep::Handover(_) | MatchmakerStep::Match(_) | MatchmakerStep::Gc(_) => {}
        }
    }

    /// A controller tells this node that `set` was chosen
    /// ([`crate::wire::ClientCall::Publish`]). The node learns it when it
    /// is later than the set it believes; the answer is the generation that
    /// the node believes after the call.
    pub(super) fn learn(&mut self, set: &MatchmakerSet) -> ClientAnswer {
        self.admit_later_set(set);
        if self.core.learn_matchmakers(set) {
            probe!(
                reachable,
                "paros-journal: handover: a node learns the set it is told"
            );
        }
        let believed = self
            .core
            .matchmaker_set()
            .map_or(set.generation, |believed| believed.generation);
        ClientAnswer::HandingOver(believed)
    }

    /// Learns where the members of `set` are, and admits each one whose
    /// address it knows to the matchmaker pool of the core: a matchmaker
    /// that joined under a new id is in no `JournalConfig` (#1869 (pool
    /// refills)), and the core ignores a set that names a matchmaker
    /// outside its pool.
    pub(super) fn admit_matchmakers(&mut self, set: &MatchmakerSet) -> bool {
        self.book.learn_matchmakers(set);
        let known: Vec<_> = set
            .members()
            .iter()
            .copied()
            .filter(|id| self.book.matchmaker(*id).is_some())
            .collect();
        self.core.extend_matchmaker_pool(&known)
    }

    /// Admits the members of a later set that a controller or an answer
    /// names ([`Node::admit_matchmakers`]).
    fn admit_later_set(&mut self, set: &MatchmakerSet) {
        if self.admit_matchmakers(set) {
            probe!(
                reachable,
                "paros-journal: a node admits a matchmaker that joined later"
            );
        }
    }
}

/// The later matchmaker set that `reply` names, if any: the successor of a
/// frozen generation, the generation in force that refused an older one, or
/// the newer set of a GC answer.
fn later_set(reply: &FromMatchmaker) -> Option<MatchmakerSet> {
    match reply {
        FromMatchmaker::Match(MatchReply {
            outcome:
                MatchOutcome::Refused(
                    MatchRefusal::Stopped {
                        successor: Some(set),
                    }
                    | MatchRefusal::Generation { current: set },
                ),
            ..
        }) => Some(set.clone()),
        FromMatchmaker::Gc(ack) => ack.newer.clone(),
        FromMatchmaker::Match(_) | FromMatchmaker::Reconfigure(_) => None,
    }
}
