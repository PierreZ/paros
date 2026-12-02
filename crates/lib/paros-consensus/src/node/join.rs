//! **The join of a new member** (M3 of §4.7.5 of
//! `docs/architecture/04-7-segments.md`, D14 of §4.7.2). On a deployment
//! whose configuration names the machines that keep the first segment
//! ([`crate::contract::Config::segment_replicas`]), a member of a new set
//! of machines never receives the segment that the set before it keeps. It
//! takes its floor at the first slot of its own segment, one past the cut
//! that named it.
//!
//! The request is the catch-up request of a node that lags
//! ([`Message::CatchUpRequest`]). A machine that kept the segment before,
//! and whose fold applied the cut that named the asker, does not send the
//! slots below the cut. It answers [`Message::SegmentStart`]: the first
//! slot of the new segment, the journal state there, and the machines that
//! kept the segment before (`ColocatedNode::segment_start_for`). Each such
//! machine folds the same chosen log, so the answers agree.
//!
//! The new member asks each machine that kept the segment before, and
//! counts the answers that agree. On a plain majority of those machines it
//! takes its floor as a trim-point jump does (`ColocatedNode::jump_to`,
//! [`crate::WriteOp::TrimmedTo`]) and catches up from there. The answers
//! can be late: a machine can lose its disk or retire after it answered
//! (`specs/tla/segment-join/`; `told_one` is the control that joins on one
//! answer). A grid counts as a plain majority too (Open in §4.7.5).
//!
//! A machine that has not applied the cut answers with the slots, as
//! before, so a move whose leader stops before the cut still ends. A
//! machine that stays in the next set is not named anew, so it gets no such
//! answer and joins nothing. A machine that must keep a record below the
//! start refuses the join (`ColocatedNode::keeps_below`): it left a set
//! and comes back, or it holds a record of an older round at a slot that
//! its fold has not reached, such as a vote for a slot that it never
//! learned chosen. It asks for the slots ([`Message::CatchUpKept`]).
//!
//! The floor of a join is not a release: the machines of an older set keep
//! the records below it. So a node does not answer [`Message::TrimmedTo`]
//! for a floor that its fold has not released
//! (`ColocatedNode::floor_released`); the asker gets its answer from the
//! machines that keep the segment. The fold of a member that joined reads
//! no record below its floor: a retry there is
//! [`crate::journal::state::Outcome::Moved`] on every node (D15).

use std::collections::BTreeSet;

use super::{ColocatedNode, Message};
use crate::journal::ReplicaSet;
use crate::journal::state::JournalState;
use crate::membership::{AcceptorConfig, QuorumSystem};
use crate::types::{Ballot, NodeId, Slot};

/// The answers that a new member counts toward its join: the answer that
/// they agree on, and the machines that gave it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Join {
    /// The first slot of the segment of the new member.
    start: Slot,
    /// The journal state at `start`.
    state: JournalState,
    /// The machines that kept the segment before.
    keepers: ReplicaSet,
    /// The machines of `keepers` that gave this answer.
    answered: BTreeSet<NodeId>,
}

impl ColocatedNode {
    /// What this node answers to `asker`, which asks for the slots from
    /// `from_slot`, in place of those slots: the first slot of the segment
    /// of `asker`, the journal state there and the machines that kept the
    /// segment before. `None` when it answers with the slots or with its
    /// trim point, as a deployment with no move always does.
    ///
    /// It answers so for the first cut at or above `from_slot` that its
    /// fold applied and that names `asker` where the set before did not,
    /// and only when this node is of the set before: it keeps the segment
    /// that the cut ended, so it holds each slot of it from its floor.
    pub(super) fn segment_start_for(
        &self,
        asker: NodeId,
        from_slot: Slot,
    ) -> Option<(Slot, JournalState, ReplicaSet)> {
        let first = self.config.segment_replicas.as_ref()?;
        let me = self.config.id;
        let from = from_slot.max(self.acceptor.first_slot());
        if from >= self.replica.folded() {
            return None;
        }
        // No round named machines between `from` and the head of the fold:
        // no cut of a move lies there, and the scan below finds nothing.
        if self.replica.journal_at(from).named_at == self.replica.journal().named_at {
            return None;
        }
        for (slot, _, tail) in self.replica.rolls_from(from) {
            let before = self.replica.journal_at(slot);
            let after = self.replica.journal_at(tail.start);
            let keepers = before.replicas.as_ref().unwrap_or(first);
            let named = after.replicas.as_ref().unwrap_or(first);
            if !named.members().contains(&asker) || keepers.members().contains(&asker) {
                continue;
            }
            if !keepers.members().contains(&me) {
                return None;
            }
            assert!(
                tail.start.0 == slot.0 + 1,
                "a segment starts one slot past its cut"
            );
            assert!(
                tail.start > from_slot,
                "the segment of a new member starts above the slot that it asked from"
            );
            assert!(
                after.segment == tail,
                "the journal state of the answer is the state at the first slot of the segment"
            );
            return Some((tail.start, after, keepers.clone()));
        }
        None
    }

    /// Whether the fold of this node released each record below its floor:
    /// each one lies below the first position of the journal. True of a
    /// floor that a `Truncate` set. False of the floor of a join, until a
    /// `Truncate` releases the older segments, and of a trim-point jump
    /// whose `Truncate` this fold has not reached.
    pub(super) fn floor_released(&self) -> bool {
        self.replica.journal_base().next_seq <= self.replica.journal().first_seq
    }

    /// Whether a floor at `start` would drop a record that this node must
    /// keep. `named_at` is the round that named the machines of the segment
    /// that starts at `start`.
    ///
    /// The records that count are those below `start` from a round before
    /// `named_at`. A record of `named_at` or of a later round is a slot in
    /// flight of the move, and each machine that answered holds it: its
    /// fold applied the cut above it. The node must keep such an older
    /// record in two cases:
    ///
    /// - Its fold has not reached the slot of the record. The node does
    ///   not know which set kept that slot, and the record can be a vote
    ///   that a choice rests on (a vote for a slot that it never learned
    ///   chosen is such a record).
    /// - A set that names the node keeps a segment that starts below
    ///   `start`: the first set, the set of the base of its fold, or the
    ///   set of a cut that its fold applied.
    ///
    /// Any other older record is a copy of a slot that another set keeps.
    pub(super) fn keeps_below(&self, start: Slot, named_at: Ballot) -> bool {
        let me = self.config.id;
        let folded = self.replica.folded();
        let older: Vec<Slot> = self
            .acceptor
            .records()
            .range(..start)
            .map(|(slot, (ballot, _))| (*slot, *ballot))
            .chain(
                self.acceptor
                    .faulty()
                    .range(..start)
                    .map(|(slot, ballot)| (*slot, *ballot)),
            )
            .filter(|(_, ballot)| *ballot < named_at)
            .map(|(slot, _)| slot)
            .collect();
        if older.is_empty() {
            return false;
        }
        if older.iter().any(|slot| *slot >= folded) {
            return true;
        }
        let names = |state: &JournalState| {
            state
                .replicas
                .as_ref()
                .or(self.config.segment_replicas.as_ref())
                .is_some_and(|set| set.members().contains(&me))
        };
        let floor = self.acceptor.first_slot();
        names(&self.replica.journal_base())
            || self
                .replica
                .rolls_from(floor)
                .into_iter()
                .any(|(_, _, tail)| {
                    tail.start < start && names(&self.replica.journal_at(tail.start))
                })
    }

    /// Step a message of the join: the start of a segment, or the request
    /// of a machine that refused a join.
    ///
    /// # Panics
    ///
    /// If `msg` is no message of the join.
    pub(super) fn step_join(&mut self, msg: Message) {
        match msg {
            Message::SegmentStart {
                from,
                start,
                state,
                keepers,
            } => self.on_segment_start(from, start, state, keepers),
            Message::CatchUpKept { from, from_slot } => self.on_catchup_kept(from, from_slot),
            other => unreachable!("{} is no message of the join", other.kind()),
        }
    }

    /// Count the answer of `from` toward the join of this node at `start`,
    /// and join on a plain majority of `keepers`.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(node = self.config.id.0, from = from.0, start = start.0)))]
    fn on_segment_start(
        &mut self,
        from: NodeId,
        start: Slot,
        state: JournalState,
        keepers: ReplicaSet,
    ) {
        let me = self.config.id;
        // Wire hygiene: only a deployment with the move takes the answer,
        // only from a pooled peer that names itself among the keepers, and
        // never for a set that this node is of.
        if self.config.segment_replicas.is_none()
            || !self.in_pool(from)
            || !keepers.members().contains(&from)
            || keepers.members().contains(&me)
            || state.segment.start != start
            || start.0 == 0
        {
            return;
        }
        // The node already holds or passed the start of its segment.
        if start <= self.catch_up_need() {
            if self.join.as_ref().is_some_and(|join| join.start <= start) {
                self.join = None;
            }
            return;
        }
        if self.keeps_below(start, state.named_at) {
            probe!(
                reachable,
                "join: a machine that keeps an older record refuses the join"
            );
            // It takes the slots below the cut from the machine that
            // answered: no machine else is sure to hold them.
            let from_slot = self.catch_up_need();
            self.send(
                from,
                Message::CatchUpKept {
                    from: me,
                    from_slot,
                },
            );
            return;
        }
        // As a trim point, the answer is taken only for an open request of
        // this node that asked below it. A machine also sends it unasked,
        // when it pushes a prefix to a node whose beat is behind; such a
        // node asks, and takes the answer.
        if self.open_catch_up().is_none_or(|asked| asked >= start) {
            let request = self.catch_up_request(self.catch_up_need());
            self.send(from, request);
            return;
        }
        let Ok(old) = AcceptorConfig::try_new(keepers.members().to_vec(), QuorumSystem::Majority)
        else {
            return;
        };
        let same = self.join.as_ref().is_some_and(|join| {
            join.start == start && join.state == state && join.keepers == keepers
        });
        let mut join = match self.join.take() {
            Some(join) if same => *join,
            _ => Join {
                start,
                state,
                keepers,
                answered: BTreeSet::new(),
            },
        };
        let counted = !join.answered.insert(from);
        if old.has_phase2_quorum(&join.answered) {
            probe!(
                reachable,
                "join: a new member takes its floor one slot past the cut"
            );
            assert!(
                join.start > self.acceptor.first_slot(),
                "a join moves the floor up"
            );
            assert!(
                join.answered
                    .iter()
                    .all(|a| join.keepers.members().contains(a)),
                "a join counts only the machines that kept the segment before"
            );
            self.jump_to(join.start, join.state);
            assert!(self.join.is_none(), "a jump ends the join");
            // The walk after the jump can apply a retained `Truncate` and
            // compact above the start.
            assert!(
                self.acceptor.first_slot() >= start,
                "a member that joined has its floor at or above the start of its segment"
            );
            return;
        }
        // The first answer, or one more answer of a machine already
        // counted (an answer to a later pull of this node): ask the
        // machines that have not answered.
        if !same || counted {
            let need = self.catch_up_need();
            let missing: Vec<NodeId> = join
                .keepers
                .members()
                .iter()
                .copied()
                .filter(|k| !join.answered.contains(k))
                .collect();
            for keeper in missing {
                let request = self.catch_up_request(need);
                self.send(keeper, request);
            }
        }
        assert!(
            join.start > self.acceptor.first_slot(),
            "an open join lies above the floor"
        );
        self.join = Some(Box::new(join));
    }
}
