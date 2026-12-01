//! **The `Roll`** (`docs/architecture/04-7-segments.md` §4.7): a driver call
//! that cuts the log into a new segment.
//!
//! [`ColocatedNode::roll`] proposes a [`Roll`] to the tail segment
//! plus one. The judgement is the apply path's (R2, R3): the `Roll` takes
//! effect only when the fold of the chosen prefix finds it valid, so a
//! proposal that guessed the tail wrong changes nothing and costs one slot.
//! The leader takes the tail from what it knows of the log (R4c): its own
//! fold, the chosen slots above that fold, the `Roll`s of its open rounds,
//! and the values its recovery (after Phase 1, or inherited by a handoff)
//! still holds to propose again. It never takes it from the chain at the
//! matchmakers, which is behind the log.
//!
//! A roll needs matchmakers (D5): on a plain deployment it is refused, so a
//! plain log never decides a `Roll` and stays in its first segment (R10,
//! R11). There is no pause (R4a, dropped on 2026-11-25): the leader pipelines
//! across a `Roll` like across any other command.
//!
//! **The cut of a move** (M2 of §4.7.5). On a deployment whose configuration
//! names the machines that keep the first segment
//! ([`crate::contract::Config::segment_replicas`]), a segment is the range of
//! slots that one set of machines wrote, and the `Roll` that opens a segment
//! names that set. A leader whose configuration has other members than the
//! machines that keep the tail segment proposes that `Roll` itself
//! (`ColocatedNode::cut_for_new_set`): when it wins, after the rounds of
//! its recovery, or at the first beat after that. The cut is the first new
//! command of the round: until the tail that the leader knows is the segment
//! of its set, the leader admits no new command
//! (`ColocatedNode::holds_for_cut`). While the repair probe owns a slot, the
//! leader can know less than the log: it does not cut and admits nothing,
//! and it cuts at the first beat after the probe closed. A reconfiguration
//! is a round change, so the leader of the round that a reconfiguration
//! opened is the one that cuts. No `Roll` of the move by a leader of an older
//! round is chosen (`roll_old` of `specs/tla/segment-move/` is the
//! control): a quorum of its set promised the round of the move. A caller
//! names no replicas there ([`RollRefusal::NamesReplicas`]).

use std::collections::BTreeMap;

use super::{ColocatedNode, Delegation, NodeRole, ProposeResult};
use crate::journal::{Command, ReplicaSet, Roll, SegmentId};
use crate::proposer::Recovery;
use crate::types::{NodeId, Slot};

/// The answer to [`ColocatedNode::roll`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RollResult {
    /// This node is not the leader: ask the hinted node (`None` when the
    /// leader is unknown).
    NotLeader(Option<NodeId>),
    /// The `Roll` to `next` is admitted at `slot`. It takes effect when the
    /// fold of the chosen prefix reaches the slot and finds it valid (the
    /// slot's outcome is `Rolled` or `RollIgnored`).
    Accepted {
        /// The slot of the `Roll`.
        slot: Slot,
        /// The segment the `Roll` opens.
        next: SegmentId,
    },
    /// The roll was refused before anything was proposed.
    Refused(RollRefusal),
}

/// Why [`ColocatedNode::roll`] proposed nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RollRefusal {
    /// The deployment has no matchmakers (D5): a roll needs the matchmakers
    /// that will hold the chain of segments.
    NoMatchmakers,
    /// The roll names replicas on a deployment where a segment is kept by
    /// the set of machines that wrote it
    /// ([`crate::contract::Config::segment_replicas`] is set): there the
    /// leader of a new set names them
    /// (the cut of a move, M2 of §4.7.5), and a roll of the caller keeps
    /// the set (`None`).
    NamesReplicas,
}

impl ColocatedNode {
    /// Cut the log: propose a `Roll` to the tail segment plus one, with the
    /// replicas of the next segment (`None` keeps the replicas of the segment
    /// it ends, D4).
    ///
    /// A plain deployment refuses ([`RollRefusal::NoMatchmakers`]), and so
    /// does a node that is not the leader. Nothing waits on the `Roll`: the
    /// leader goes on proposing above it (no pause).
    ///
    /// ```
    /// use paros_consensus::contract::MemStorage;
    /// use paros_consensus::journal::JournalIdentifier;
    /// use paros_consensus::node::{RollRefusal, RollResult};
    /// use paros_consensus::{ColocatedNode, Config, Limits, NodeId};
    ///
    /// // Plain Multi-Paxos: no matchmakers, so no segment but the first.
    /// let config = Config::new(NodeId(1), JournalIdentifier::UNSET).with_peers([NodeId(1)]);
    /// let mut node = ColocatedNode::new(&MemStorage::new(config), Limits::DEFAULT);
    /// node.campaign();
    /// assert!(node.is_leader());
    /// assert_eq!(node.roll(None), RollResult::Refused(RollRefusal::NoMatchmakers));
    /// ```
    ///
    /// # Panics
    ///
    /// If an internal invariant is broken (a programmer error, never an
    /// operating condition).
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "debug", skip_all, fields(node = self.config.id.0)))]
    pub fn roll(&mut self, replicas: Option<ReplicaSet>) -> RollResult {
        self.assert_landed();
        if !self.config.has_matchmakers() {
            return RollResult::Refused(RollRefusal::NoMatchmakers);
        }
        if replicas.is_some() && self.config.segment_replicas.is_some() {
            return RollResult::Refused(RollRefusal::NamesReplicas);
        }
        let next = self.tail_segment().successor();
        let tail = self.replica.journal().segment.id;
        assert!(next > tail, "a roll names a segment past the folded tail");
        let result =
            self.propose_command_at(Command::Roll(Roll { next, replicas }), Delegation::Auto);
        let answer = match result {
            ProposeResult::NotLeader(hint) => RollResult::NotLeader(hint),
            ProposeResult::Accepted(slot) => {
                assert!(self.role == NodeRole::Leader, "only a leader admits a Roll");
                // A correct leader allocates past every slot it knows chosen:
                // one chosen at a lower ballot was in its Phase-1 report (or
                // below a handoff's frontier), and one chosen at a higher
                // ballot raised its promise, so it admits nothing. So no
                // known `Roll` lies above the new one.
                assert!(
                    self.tail_segment() == next,
                    "an admitted Roll is the tail a later roll builds on"
                );
                RollResult::Accepted { slot, next }
            }
        };
        self.assert_invariants();
        answer
    }

    /// The tail segment as this node knows the log (R4c):
    /// [`ColocatedNode::known_tail`] without the machines that keep it.
    pub(super) fn tail_segment(&self) -> SegmentId {
        self.known_tail().0
    }

    /// The tail segment as this node knows the log (R4c), and the machines
    /// that keep it: the fold of its chosen prefix, then each later `Roll`
    /// it knows, in slot order, when it names the tail plus one
    /// ([`SegmentId::after`]). It knows a `Roll` chosen, in an open round,
    /// or still pending in its recovery (a bounded recovery opens its rounds
    /// a page at a time; [`Recovery::pending`] leaves out the slots the
    /// repair probe owns). A guess that is wrong costs a `Roll` the fold
    /// ignores, never safety.
    ///
    /// The machines are those the last such `Roll` that names a set named
    /// (D4), and before any, those of the first segment
    /// ([`crate::contract::Config::segment_replicas`]): `None` when neither
    /// names one.
    fn known_tail(&self) -> (SegmentId, Option<ReplicaSet>) {
        let journal = self.replica.journal();
        let folded = journal.segment.id;
        let after = self.replica.folded();
        let chosen = self.replica.chosen().range(after..).filter_map(|slot| {
            self.replica
                .chosen_at(&self.acceptor, *slot)
                .map(|c| (*slot, c))
        });
        let open = self
            .proposer
            .rounds()
            .iter()
            .filter(|(slot, _)| **slot >= after)
            .map(|(slot, round)| (*slot, round.command()));
        let recovered = self
            .proposer
            .recovery()
            .into_iter()
            .flat_map(Recovery::pending)
            .filter(|(slot, _)| **slot >= after)
            .map(|(slot, command)| (*slot, command));
        // A chosen value wins over an open round at the same slot, and an
        // open round over a recovered value it has not proposed yet.
        let mut later: BTreeMap<Slot, &Command> = recovered.collect();
        later.extend(open);
        later.extend(chosen);
        let known = later.len();
        let mut tail = folded;
        let mut keepers = journal
            .replicas
            .as_ref()
            .or(self.config.segment_replicas.as_ref());
        for command in later.into_values() {
            if let Command::Roll(roll) = command {
                let next = tail.after(roll);
                if next != tail && roll.replicas.is_some() {
                    keepers = roll.replicas.as_ref();
                }
                tail = next;
            }
        }
        assert!(
            tail >= folded,
            "the known tail is at or past the folded one"
        );
        assert!(
            usize::try_from(tail.0 - folded.0).is_ok_and(|rolls| rolls <= known),
            "each step of the known tail is one Roll the node knows above its fold"
        );
        (tail, keepers.cloned())
    }

    /// Whether this leader holds every new command for the cut of a move
    /// (M2 of §4.7.5: the cut is the first new command of the round). True
    /// on a deployment that names the machines of its first segment, while
    /// the repair probe owns a slot (the leader can know less than the log)
    /// or while the tail that the leader knows is the segment of another
    /// set. Always false on the plain arm.
    ///
    /// The caller is a leader that no higher ballot passed.
    pub(super) fn holds_for_cut(&self) -> bool {
        assert!(
            self.role == NodeRole::Leader,
            "only a leader holds a command for its cut"
        );
        if self.config.segment_replicas.is_none() {
            return false;
        }
        if self.proposer.probe().is_some() {
            return true;
        }
        let (_, keepers) = self.known_tail();
        keepers.is_none_or(|k| k.members() != self.belief.config().members())
    }

    /// **The cut of a move** (M2 of §4.7.5): on a leader whose configuration
    /// has other members than the machines that keep the tail segment,
    /// propose the `Roll` that opens the next segment for its members. A
    /// no-op on a node that is not the leader, on a leadership that a higher
    /// ballot passed, and on a deployment that names no machines for its
    /// first segment (the plain arm: only a call of [`ColocatedNode::roll`]
    /// cuts there; a deployment that names them has matchmakers,
    /// [`crate::contract::Config::assert_valid`]).
    ///
    /// The tail is the one this node knows ([`ColocatedNode::known_tail`]),
    /// so a `Roll` of the move that is chosen, open or still in the recovery
    /// is not proposed twice. While the repair probe owns a slot the node
    /// can know less than the log holds, so it cuts nothing: the first beat
    /// after the probe closed judges the tail.
    pub(super) fn cut_for_new_set(&mut self) {
        if self.role != NodeRole::Leader
            || self.ballot < self.acceptor.promised()
            || self.config.segment_replicas.is_none()
        {
            return;
        }
        if self.proposer.probe().is_some() {
            return;
        }
        let members = self.belief.config().members();
        let (tail, keepers) = self.known_tail();
        let keepers =
            keepers.expect("a deployment that names the first set knows the set of its tail");
        if keepers.members() == members {
            return;
        }
        probe!(reachable, "move: the leader of a new set cuts the log");
        let next = tail.successor();
        let set = ReplicaSet::new(members.iter().copied());
        let frontier = self.proposer.next_slot();
        let result = self.open_proposal(
            None,
            Delegation::Auto,
            Command::Roll(Roll {
                next,
                replicas: Some(set),
            }),
        );
        // The cut is ordered after every `Roll` that the known tail read:
        // those are chosen slots, open rounds and recovered values, all
        // below the allocator frontier.
        assert!(
            result == ProposeResult::Accepted(frontier),
            "a leader that no ballot passed admits its cut at the allocator frontier"
        );
        let (tail, keepers) = self.known_tail();
        assert!(
            tail == next,
            "the cut opens the next segment of the known tail"
        );
        assert!(
            keepers.is_some_and(|k| k.members() == self.belief.config().members()),
            "after its cut, the tail that a leader knows is the segment of its set"
        );
    }
}
