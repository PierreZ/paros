//! The node's **recovery by a new round** (the `Recover` of frankenpaxos's
//! Compartmentalized MultiPaxos): a log that stalls asks the leader for a
//! fresh ballot, and the leader never re-sends an `Accept`.
//!
//! A log **stalls** when its first unchosen slot stays put while the node
//! knows a chosen slot above it (a hole), or, on the leader, while one of
//! its rounds is still open. After one election timeout at the same slot,
//! a follower sends `Recover` to the leader it follows, and the leader (on
//! its own stall, or on a `Recover` at or above its own first unchosen
//! slot) opens a campaign at a fresh ballot with the configuration it
//! leads. A slot that the leader's repair probe holds (CTRL Case 3) is the
//! exception: the probe decides it, or the repair timeout resigns the
//! leadership, and a new round would drop the probe and its clock. The new
//! ballot's Phase 1 reports every vote at the stalled slot, and its gap
//! fill proposes a `Noop` where nothing was voted, so the hole closes
//! whatever Phase-2 message was lost or whichever acceptor died.
//! A slot below the leader's first unchosen slot is chosen already: the
//! learner pulls it from a peer on the leader's beat (`node/replication.rs`)
//! and the leader ignores the `Recover`.
//!
//! `301b57d:specs/tla/grid-recover/` checks that these two rules end every slot
//! with up to f acceptors and one proxy down, and its control
//! `live_nopeer` that a learner that never pulls from a peer does not. The
//! rule on a `Recover` below the watermark only saves a round: no control
//! turns it off alone (D2 of `docs/design/paper-departures.md`).

use super::{Ballot, ColocatedNode, Message, NodeRole, Slot};
use crate::matchmaker::RegistrationKind;

/// The stall a node watches: the first unchosen slot it saw stalled and the
/// ticks it stayed there. Volatile.
///
/// The count starts again when the node wins or loses a leadership: a new
/// leader proposes the slot in its own rounds, and those get a full timeout.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct RecoverClock {
    at: Option<Slot>,
    /// The round that the node led when it counted, `None` when it did not
    /// lead. A move of a leader keeps the round.
    led: Option<u64>,
    ticks: u64,
    /// The ticks of the whole stall: an act does not end it.
    stalled: u64,
}

impl RecoverClock {
    /// One more tick stalled at `at`, on a node that leads the round `led`,
    /// if any; returns the ticks stalled there. A stall at another slot or
    /// in another leadership starts the count again.
    fn advance(&mut self, at: Slot, led: Option<u64>) -> u64 {
        if self.at != Some(at) || self.led != led {
            *self = Self {
                at: Some(at),
                led,
                ticks: 0,
                stalled: 0,
            };
        }
        self.stalled = self.stalled.saturating_add(1);
        self.ticks = self.ticks.saturating_add(1);
        self.ticks
    }

    /// The log moved or does not stall: nothing to watch.
    fn clear(&mut self) {
        *self = Self::default();
    }

    /// The stall at the watched slot was acted on: wait a full timeout
    /// again before the next act.
    fn restart(&mut self) {
        self.ticks = 0;
    }
}

impl ColocatedNode {
    /// Whether this node's log stalls: a hole under a chosen slot, or, on
    /// the leader, a round still open.
    fn log_stalls(&self) -> bool {
        self.replica.chosen_gap().is_some()
            || (self.role == NodeRole::Leader && !self.proposer.rounds().by_slot().is_empty())
    }

    /// How many ticks the first unchosen slot of this node has stalled, zero
    /// while the log moves or holds nothing open. A driver that asks whether
    /// a leader works reads it: a leader whose log stalls does not.
    #[must_use]
    pub fn log_stalled_for(&self) -> u64 {
        self.recover.stalled
    }

    /// Per-tick recover clock. A node without an election clock never
    /// recovers by itself: a test that elects by hand drives it.
    pub(super) fn tick_recover(&mut self) {
        if self.election_timeout == 0 || !self.log_stalls() {
            self.recover.clear();
            return;
        }
        let at = self.first_unchosen();
        let led = (self.role == NodeRole::Leader).then_some(self.ballot.round);
        if self.recover.advance(at, led) < self.election_timeout {
            return;
        }
        self.recover.restart();
        if at < self.acceptor.first_slot() {
            // Below the acceptor floor no round can recover the slot: every
            // acceptor may have dropped its votes there, and `f + 1`
            // replicas hold it. The log pulls it from every peer and every
            // replica of the tier (`301b57d:specs/tla/replica-watermark/`,
            // `CatchUp` below the point, `Recover` above it).
            probe!(
                reachable,
                "recover: a log stalled below the acceptor floor pulls from every replica"
            );
            let request = self.catch_up_request(self.catch_up_need());
            self.broadcast(request);
            return;
        }
        match self.role {
            NodeRole::Leader if self.probe_holds(at) => {
                // The leader's own stall at a slot its repair probe holds:
                // the probe decides it, or the repair timeout resigns the
                // leadership (CTRL). A new round would drop the probe and
                // its clock, so the timeout would never fire.
                probe!(
                    reachable,
                    "recover: a leader stalled at a slot its repair probe holds waits for the probe"
                );
            }
            NodeRole::Leader => self.recover_by_new_round(),
            NodeRole::Follower => {
                let Some(leader) = self.leader.filter(|leader| *leader != self.config.id) else {
                    // No leader to ask: the election clock heals it.
                    return;
                };
                probe!(
                    reachable,
                    "recover: a learner whose log stalled asks its leader for a new round"
                );
                self.counters.recovers_sent = self.counters.recovers_sent.saturating_add(1);
                let recover = Message::Recover {
                    from: self.config.id,
                    ballot: self.ballot,
                    slot: at,
                };
                self.send(leader, recover);
            }
            // A campaign is a new round already.
            NodeRole::Candidate => {}
        }
    }

    /// Whether this leadership's repair probe holds `slot` blocked (Case 3).
    fn probe_holds(&self, slot: Slot) -> bool {
        self.proposer
            .probe()
            .is_some_and(|probe| probe.blocked().contains(&slot))
    }

    /// A learner's `Recover`: a new round when this node leads at `ballot`,
    /// does not know `slot` chosen and its repair probe does not hold it.
    /// Anything else is stale, served by the learner's pull, or waits for
    /// the probe.
    pub(super) fn on_recover(&mut self, ballot: Ballot, slot: Slot) {
        if self.role != NodeRole::Leader || ballot != self.ballot {
            probe!(
                reachable,
                "recover: a Recover that names no leadership of this node is ignored"
            );
            return;
        }
        if slot < self.first_unchosen().max(self.acceptor.first_slot()) {
            // The slot is chosen here, or below the acceptor floor: the
            // learner pulls it from a peer on the next beat, whose `commit`
            // names it, or from every replica once its log stalls below
            // its own floor.
            probe!(
                reachable,
                "recover: the leader ignores a Recover below its first unchosen slot"
            );
            return;
        }
        if self.probe_holds(slot) {
            // The repair probe of this leadership holds the slot (Case 3):
            // it keeps asking the members that did not answer, and it
            // decides the slot, or the repair timeout ends the leadership. A
            // new round would discard the probe, and a quorum that answers
            // the next campaign before the straggler blocks the slot again.
            probe!(
                reachable,
                "recover: a Recover at a slot that the repair probe holds waits for the probe"
            );
            return;
        }
        self.recover_by_new_round();
    }

    /// Open a campaign at a fresh ballot with the configuration this leader
    /// leads. A leader that its own reconfiguration removed resigns
    /// instead: a node campaigns only as a member, and the next leader's
    /// Phase 1 recovers the slot.
    fn recover_by_new_round(&mut self) {
        assert!(
            self.role == NodeRole::Leader,
            "only a leader opens a recovery round"
        );
        self.counters.recover_rounds = self.counters.recover_rounds.saturating_add(1);
        if !self.is_acceptor() {
            probe!(
                reachable,
                "recover: a leader outside its configuration resigns on a stalled log"
            );
            self.become_follower(None);
            return;
        }
        if self.next_campaign_round().is_none() {
            // The round space is exhausted: no fresh ballot exists.
            return;
        }
        probe!(reachable, "recover: a stalled log opens a new round");
        let previous = self.ballot;
        // The driver draws the next timeout, as after each campaign: a
        // driver that waits longer after each lost campaign does so here
        // too. With the old timeout, a round that needs a little more time
        // than that would start over for ever.
        self.needs_election_timeout = true;
        self.open_campaign(RegistrationKind::Belief, self.belief.config().clone());
        // A configuration whose own promise is a Phase-1 quorum (one
        // acceptor) wins the campaign in the same call: the node leads
        // again at once, and its recovery opens rounds at the new ballot.
        assert!(
            matches!(self.role, NodeRole::Candidate | NodeRole::Leader),
            "a recovery round reopens the campaign or wins it at once"
        );
        assert!(
            self.ballot > previous,
            "a recovery round campaigns strictly above the leadership it replaces"
        );
        assert!(
            self.proposer.rounds().all_at(self.ballot),
            "a recovery round abandons the old ballot's rounds"
        );
    }
}
