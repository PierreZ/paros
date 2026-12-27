//! The node's **learner wiring**: how a chosen value — decided by this
//! node's own tally, by a peer's `Commit`, by a proxy leader's `Commit`
//! (#142) or by a catch-up replay — reaches the replica's learned log, the
//! [`Replica`](crate::replica::Replica) (the contiguous prefix; a learn
//! writes no vote), and how
//! the prefix walk's consequences (a decided truncation, the reads waiting
//! on the apply condition) are applied. The
//! Phase-2 half — opening a round, fanning it out, folding the votes and
//! deciding — is `node/phase2.rs`.

use super::{Ballot, ColocatedNode, Command, NextCampaign, NodeRole, Party, Slot};
use crate::replica::{Answers, ChosenLog};

impl ColocatedNode {
    /// Learner: a command was chosen elsewhere — by another leader's tally,
    /// or by the proxy leader this node delegated the slot's round to
    /// (#142). Record it; advance the prefix; and close the round this node
    /// still holds open at that `(slot, ballot)`, which is how a delegated
    /// round ends (the proxy folded the votes, this is its verdict) and how
    /// a round taken back from a proxy that decided it after all is retired
    /// without a second decision.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(node = self.config.id.0, round = ballot.round, slot = slot.0)))]
    pub(super) fn on_commit(&mut self, from: Party, ballot: Ballot, slot: Slot, command: &Command) {
        // Wire hygiene: a learn writes the learned log and ends every
        // campaign and leadership below the decision's ballot
        // (`mark_chosen`), so a `Commit` from outside the pool and the
        // proxy namespace could teach a wrong value or end every later
        // campaign. Only a pooled node or a proxy of the deployment teaches
        // a decision, as only a pooled node's `Nack` moves a ballot.
        if !self.is_party_addressable(from) {
            return;
        }
        if ballot >= self.ballot {
            self.election_elapsed = 0;
            self.next_campaign = NextCampaign::OnTimeout;
        }
        self.mark_chosen(slot, command, ballot);
        // `mark_chosen` closed the round open at the slot, if any
        // (`close_chosen_round`); below the floor, the compaction that
        // raised it dropped the round.
        // A learned slot is chosen here, or compacted away as chosen.
        if slot >= self.learned.floor() {
            assert!(
                self.replica.is_chosen(slot),
                "a committed slot is learned chosen"
            );
        }
        assert!(
            !self.proposer.rounds().is_open_at(slot, ballot),
            "a committed round is closed"
        );
    }

    /// Record `(slot, entry)` as chosen: persist the learned record, hand
    /// the fact to the replica, and advance the contiguous chosen prefix.
    /// Idempotent.
    ///
    /// **Chosen is not applied.** Two of the three callers hand this
    /// non-contiguous slots — `on_commit` takes whatever the network delivers,
    /// and `try_decide` fires the moment a slot's accept quorum completes while
    /// the leader streams later slots concurrently, so slot 6 routinely decides
    /// before slot 5. Nothing here records a command as *applied*: that is the
    /// replica's contiguous walk ([`ColocatedNode::advance_chosen_index`]).
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(node = self.config.id.0, slot = slot.0, round = ballot.round)))]
    pub(super) fn mark_chosen(&mut self, slot: Slot, command: &Command, ballot: Ballot) {
        // A slot below our floor was chosen and then truncated; do not relearn it
        // (that would re-insert a record below the floor via `record_accepted`).
        if slot < self.learned.floor() {
            return;
        }
        let window = self.replica.window();
        if slot < window && !self.learned.faulty().contains(&slot) {
            // Learned and only on disk: no round is open there (the
            // window stays at or below the acceptor floor). The slot still
            // ends a campaign below its ballot and drives the walk, as every
            // known slot does.
            assert!(
                !self.proposer.rounds().by_slot().contains_key(&slot),
                "a slot below the window keeps no open round"
            );
            self.end_below(ballot);
            self.advance_chosen_index();
            return;
        }
        if let Some(known) = self.replica.chosen_at(&self.learned, slot) {
            // Agreement, locally: a slot is chosen once. Relearning it (a
            // duplicated `Commit`, a catch-up replay) must bring the same value back; a different one is the
            // two-values-for-one-slot violation, caught where it lands. The
            // trust rule (decision 30): a correct peer teaches only a value
            // that a quorum chose, and Paxos chooses one value per slot, so a
            // pooled peer cannot send another.
            assert!(
                known == command,
                "a slot already chosen here is relearned with the same value"
            );
            // Known value, nothing to relearn — but still re-drive the walk: a
            // trim-point jump (or a boot) can leave `chosen_index` *below* a
            // slot already present in `chosen`, and a catch-up replay of that
            // slot is then the only message this node keeps receiving. Skipping
            // the walk here wedged that node in a forever catch-up loop.
            self.end_below(ballot);
            self.close_chosen_round(slot, ballot, command);
            self.advance_chosen_index();
            return;
        }
        // A decision at the ballot of this node's own open round must be the
        // round's command: one proposer per ballot (P2b).
        if let Some(round) = self.proposer.rounds().by_slot().get(&slot)
            && round.ballot() == ballot
        {
            assert!(
                round.command() == command,
                "a decision at the open round's ballot carries the round's command"
            );
        }
        // P2c at this node's own vote: every ballot at or above the
        // choosing one proposes the chosen command, so a vote this node
        // cast at or above `ballot` carries it. A vote below it may carry
        // another command (a round no quorum chose).
        assert!(
            self.acceptor
                .record(slot)
                .is_none_or(|(voted, held)| *voted < ballot || held == command),
            "a vote at or above the choosing ballot carries the chosen command"
        );
        // A learn writes no vote (Compartmentalized Paxos §3.3: acceptors
        // only vote, a replica learns). Below the acceptor floor `f + 1`
        // learners hold the slot, and the matchmaker GC fence counts the
        // acceptor floors of a Phase-2 quorum of `C_b` (`node/gc.rs`).
        self.end_below(ballot);
        assert!(
            self.role != NodeRole::Candidate || self.acceptor.promised() == self.ballot,
            "a learned slot leaves a live campaign's promise at its ballot"
        );
        assert!(
            self.matchmaking.is_none() || self.acceptor.promised() == self.ballot,
            "a learned slot leaves a moving leader's promise at its ballot"
        );
        // The replica learns: the record goes to its learned log, a relaxed
        // write apart from the votes.
        self.learned
            .learn(window, slot, ballot, command, &mut self.pending_writes);
        self.replica.learn(&self.learned, slot, command);
        self.close_chosen_round(slot, ballot, command);
        assert!(
            self.learned.record(slot).map(|(_, c)| c) == Some(command),
            "a learned slot holds the chosen command in the learned log"
        );
        self.advance_chosen_index();
    }

    /// End the campaign, the move or the leadership of this node when it runs
    /// below `choosing`, the ballot of a chosen slot. A Phase-1 quorum
    /// promised that higher ballot, so the work of this node is over, as a
    /// higher `Prepare` ends it in `on_prepare`. A learn writes no vote and
    /// raises no promise, so a leader that went on would allocate inside the
    /// chosen prefix (`301b57d:specs/tla/node/`, `LeaderFrontier`). A slot
    /// that the replica knows already ends it too: the repair probe reads
    /// votes, so a leader can hold a round at such a slot, and a `Commit` can
    /// overtake the `Prepare` of the ballot that it names.
    fn end_below(&mut self, choosing: Ballot) {
        let active = self.role != NodeRole::Follower || self.matchmaking.is_some();
        if active && choosing > self.ballot {
            probe!(
                reachable,
                "learn: a slot chosen above a campaign's ballot closes it"
            );
            self.become_follower(None);
        }
    }

    /// End the campaign, the move or the leadership of this node when it is
    /// about to jump to `point`, past its chosen prefix and past the acceptor
    /// floor. A trim point names no ballot, so a ballot above this node's may
    /// have chosen the slots that it skips, and a leader's floor point covers
    /// only slots chosen at or below its ballot
    /// ([`ColocatedNode::floor_point`]). At or below the acceptor floor, a
    /// floor point covers the slots already. The next campaign of this node
    /// registers above every ballot that chose one of them. On plain
    /// Multi-Paxos no configuration retires, so a leader jumps and leads on.
    ///
    /// The node then campaigns after `SOON_TICKS` with no leader
    /// (`NextCampaign::Soon`), not after its election window: its followers may
    /// still believe in it, and wait their whole timeout. A live leader at a
    /// later ballot, if one exists, beats within that time, and its beat
    /// stops the clock of this node as it does for any follower.
    pub(super) fn end_past_floor(&mut self, point: Slot) {
        let active = self.role != NodeRole::Follower || self.matchmaking.is_some();
        if active
            && self.config.has_matchmakers()
            && point > self.first_unchosen()
            && point > self.acceptor.first_slot()
        {
            probe!(
                reachable,
                "catch-up: a jump past the acceptor floor closes a campaign"
            );
            self.become_follower(None);
            self.next_campaign = NextCampaign::Soon;
        }
    }

    /// Close the round this node holds open at `slot`, which is known chosen,
    /// whatever the round's ballot. A round at the choosing ballot ends here
    /// as its decision; a round at a higher ballot proposes the chosen
    /// command again (P2c) and has nothing left to decide. Left open, such a
    /// round waits for the votes of its column, and a member whose acceptor
    /// floor passed the slot never answers: the leadership would hold the round for
    /// good. No round below the choosing ballot is open: a learn above a
    /// leader's ballot ends the leadership, and its rounds, first.
    fn close_chosen_round(&mut self, slot: Slot, choosing: Ballot, command: &Command) {
        assert!(
            self.replica.is_chosen(slot),
            "only a slot known chosen closes its round"
        );
        if let Some(round) = self.proposer.rounds().by_slot().get(&slot) {
            probe!(
                sometimes,
                round.ballot() != choosing,
                "learn: a slot chosen at another ballot closes the open round"
            );
            assert!(
                round.ballot() >= choosing,
                "an open round runs at or above the choosing ballot"
            );
            // P2c: every ballot above the choosing one proposes the chosen
            // command at this slot. Two commands here are a detected safety
            // violation.
            assert!(
                round.command() == command,
                "a round at or above the choosing ballot carries the chosen command"
            );
            self.proposer.rounds_mut().close(slot);
        }
        assert!(
            !self.proposer.rounds().by_slot().contains_key(&slot),
            "a slot known chosen keeps no open round"
        );
    }

    /// Answer the clients of the slots the walk applied past `walked` (an
    /// index into the batch's applied entries), Compartmentalized Paxos
    /// §3.3: on a deployment with no replica tier, the leader's own
    /// replica answers; with a replica tier, the replica `slot %
    /// replica_count` does ([`crate::ReplicaNode`]), and a node answers
    /// nobody. A deposed leader that still answers, or a new one that does
    /// not yet, costs a duplicate or a re-send: the client table makes
    /// either safe.
    fn answer_clients(&mut self, walked: usize) {
        if self.role != NodeRole::Leader || self.belief.config().replica_count() > 0 {
            return;
        }
        let unbatchers = self.config.unbatcher_count;
        let before = self.pending_results.len();
        for committed in &self.replica.committed()[walked..] {
            if let Some(batch) = self
                .unbatcher_turn
                .batch(committed, Answers::Every, unbatchers)
            {
                self.pending_results.push(batch);
            }
        }
        probe!(
            sometimes,
            self.pending_results.len() > before,
            "reply: a leader's colocated replica answers clients"
        );
    }

    /// Walk the contiguous chosen prefix forward
    /// ([`crate::replica::Replica::advance`]), then apply what the walk
    /// decided: the truncation a `Truncate` control command ordered (lazily,
    /// *after* the walk so the mutation cannot disturb the iteration, its
    /// [`WriteOp::Truncate`](crate::WriteOp::Truncate) ordered after the
    /// `SetChosenIndex` writes) and the quorum reads waiting for the prefix to
    /// cover their index. A fold stopped at a hole holds the walk
    /// ([`crate::replica::Replica::advance`]).
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(node = self.config.id.0)))]
    pub(super) fn advance_chosen_index(&mut self) {
        let chosen = self.replica.chosen_index();
        let walked = self.replica.committed().len();
        // A faulty record inside the chosen prefix is a hole in the journal
        // fold: the replica holds the walk until it heals (catch-up pulled
        // by `tick_repair`, a trim-point jump, or this node's own election).
        let truncate_up_to = self
            .replica
            .advance(&self.learned, &mut self.pending_writes);
        self.answer_clients(walked);
        if let Some(up_to) = truncate_up_to {
            self.compact(up_to);
        }
        self.replica.assert_compacted(&self.learned);
        self.serve_held_reads();
        // The walk only advances the prefix, and never past what it holds.
        assert!(
            self.replica.chosen_index() >= chosen,
            "the chosen prefix never retreats"
        );
        assert!(
            self.learned.floor() <= self.first_unchosen(),
            "a walk's compaction never outruns the chosen prefix"
        );
    }
}
