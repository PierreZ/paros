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
//! its recovery and before any new command, and at each beat while the tail
//! as it knows the log is still the segment of another set. The cut of the
//! win is the first new command of the round. When the repair probe owns a
//! slot at the win, or when a handoff named a leader whose chosen prefix is
//! behind, the leader can know less than the log, the fold can ignore that
//! cut, and the cut of a later beat lies above the commands that the round
//! admitted in between. Those commands are in the segment of the old set,
//! as the slots in flight at a move are (`specs/tla/segment-cut/`: a leader
//! of the new set that cuts at any slot, more than once). A reconfiguration
//! is a round change, so the leader of the round that a reconfiguration
//! opened is the one that cuts. A leader of an older set cuts nothing that
//! counts (`specs/tla/segment-order/`; `no_rule` is the control): the
//! `Roll` of a move carries its round, the fold ignores one from a round
//! below the round that named the machines of the tail
//! ([`Roll::opens`], D13 of §4.7.2), and a leader whose ballot is below
//! that round proposes none. A caller names no replicas there
//! ([`RollRefusal::NamesReplicas`]).

use std::cmp::Ordering;
use std::collections::BTreeMap;

use super::{ColocatedNode, Delegation, NodeRole, ProposeResult};
use crate::journal::{Command, Keepers, ReplicaSet, Roll, SegmentId};
use crate::proposer::Recovery;
use crate::types::{Ballot, NodeId, Slot};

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
    /// does a node that is not the leader. A leader that knows that a round
    /// above its ballot named the machines of the tail answers `NotLeader`
    /// to a roll that names machines (D13 of §4.7.2). Nothing waits on the `Roll`: the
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
        let (known, _, named_at) = self.known_tail();
        // A round above this node's ballot named the machines of the tail
        // (D13): a newer leader is in force, and the fold would ignore a
        // `Roll` that names machines from this round. A jump can teach it
        // with no move of the promise, so the role alone does not say it.
        if self.role == NodeRole::Leader && replicas.is_some() && named_at > self.ballot {
            return RollResult::NotLeader(None);
        }
        let next = known.successor();
        let tail = self.replica.journal().segment.id;
        assert!(next > tail, "a roll names a segment past the folded tail");
        // The round of a leader that no ballot passed names the machines.
        let replicas = replicas.map(|set| Keepers {
            set,
            round: self.ballot,
        });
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
    fn known_tail(&self) -> (SegmentId, Option<ReplicaSet>, Ballot) {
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
        let mut named_at = journal.named_at;
        for command in later.into_values() {
            if let Command::Roll(roll) = command
                && roll.opens(tail, named_at)
            {
                tail = roll.next;
                if let Some(named) = &roll.replicas {
                    keepers = Some(&named.set);
                    named_at = named.round;
                }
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
        (tail, keepers.cloned(), named_at)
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
    /// is not proposed twice. It can know less than the log holds (a slot
    /// that the repair probe owns): the fold then ignores this `Roll`, and
    /// the next beat judges the tail again.
    pub(super) fn cut_for_new_set(&mut self) {
        if self.role != NodeRole::Leader
            || self.ballot < self.acceptor.promised()
            || self.config.segment_replicas.is_none()
        {
            return;
        }
        let members = self.belief.config().members();
        let (tail, keepers, named_at) = self.known_tail();
        let keepers =
            keepers.expect("a deployment that names the first set knows the set of its tail");
        if keepers.members() == members {
            return;
        }
        // The order of the sets is the order of the rounds (D13): a round
        // above this one named the machines of the tail, so this leader is
        // of an older set and its `Roll` would open nothing. A round has one
        // configuration, so the machines that this round named are its
        // members, and the check above returned.
        match named_at.cmp(&self.ballot) {
            Ordering::Greater => return,
            Ordering::Equal => unreachable!("the machines that a round named are its members"),
            Ordering::Less => {}
        }
        probe!(reachable, "move: the leader of a new set cuts the log");
        let next = tail.successor();
        let set = ReplicaSet::new(members.iter().copied());
        // The cut names the segment after the known tail, so it must lie
        // above every `Roll` that the known tail read. The open rounds and
        // the recovered values are below the allocator frontier; so is each
        // chosen slot that this leader knows, since no higher ballot passed
        // it.
        assert!(
            self.replica
                .chosen()
                .last()
                .is_none_or(|top| *top < self.proposer.next_slot()),
            "the cut takes a slot above every chosen slot that its leader knows"
        );
        let _ = self.open_proposal(
            None,
            Delegation::Auto,
            Command::Roll(Roll {
                next,
                replicas: Some(Keepers {
                    set,
                    round: self.ballot,
                }),
            }),
        );
        let (tail, keepers, named_at) = self.known_tail();
        assert!(
            tail == next,
            "the cut opens the next segment of the known tail"
        );
        assert!(
            keepers.is_some_and(|k| k.members() == self.belief.config().members()),
            "after its cut, the tail that a leader knows is the segment of its set"
        );
        assert!(
            named_at == self.ballot,
            "the round of the cut is the round that names the machines of the tail"
        );
    }
}
