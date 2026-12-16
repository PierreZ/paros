//! The node's **learner wiring**: how a chosen value — decided by this
//! node's own tally, by a peer's `Commit`, by a proxy leader's `Commit`
//! (#142) or by a catch-up replay — reaches the
//! [`Acceptor`](crate::acceptor::Acceptor) (its authoritative record) and
//! the [`Replica`](crate::replica::Replica) (the contiguous prefix), and how
//! the prefix walk's consequences (a decided truncation, the reads waiting
//! on the apply condition) are applied. The
//! Phase-2 half — opening a round, fanning it out, folding the votes and
//! deciding — is `node/phase2.rs`.

use super::{Ballot, ColocatedNode, Command, NodeRole, Party, Slot};
use crate::acceptor::Acceptor;
use crate::replica::ChosenLog;

/// The node's chosen log is its acceptor's records: every record of a slot
/// known chosen carries the chosen command (`Acceptor::learn_chosen` writes
/// it before the replica learns the slot, and the P2c chain keeps it), so
/// the node holds one copy of each retained command (#1101 (one copy of
/// the retained log)). The deployment wires the two roles; neither reads
/// the other.
impl ChosenLog for Acceptor<Command> {
    fn record(&self, slot: Slot) -> Option<(Ballot, &Command)> {
        let record = Acceptor::record(self, slot).map(|(ballot, command)| (*ballot, command));
        assert!(
            record.is_none() || slot >= self.first_slot(),
            "the chosen log holds no record below its floor"
        );
        record
    }
}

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
        // Wire hygiene: a learn raises the durable promise to the choosing
        // ballot (`mark_chosen`), so a `Commit` from outside the pool and the
        // proxy namespace could pin the promise at any ballot and end every
        // later campaign. Only a pooled node or a proxy of the deployment
        // teaches a decision, as only a pooled node's `Nack` moves a ballot.
        if !self.is_party_addressable(from) {
            return;
        }
        if ballot >= self.ballot {
            self.election_elapsed = 0;
        }
        self.mark_chosen(slot, command, ballot);
        // `mark_chosen` closed the round open at the slot, if any
        // (`close_chosen_round`); below the floor, the compaction that
        // raised it dropped the round.
        // A learned slot is chosen here, or compacted away as chosen.
        if slot >= self.acceptor.first_slot() {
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

    /// Record `(slot, entry)` as chosen: persist the authoritative record,
    /// hand the fact to the replica, resolve a probe blocked on it, and
    /// advance the contiguous chosen prefix. Idempotent.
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
        if slot < self.acceptor.first_slot() {
            return;
        }
        if let Some(known) = self.replica.chosen_at(&self.acceptor, slot) {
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
        // The acceptor owns the record rule (`Acceptor::learn_chosen`): the
        // promise rises first, a held record of the chosen command at or
        // above the choosing ballot stays, and a faulty entry is repaired at
        // its own ballot when that is higher. A crash between the promise and
        // the record must never leave a record above the promise: the boot
        // re-asserts "the durable promise dominates every accepted record".
        self.acceptor
            .learn_chosen(slot, ballot, command, &mut self.pending_writes);
        // A live campaign's promise sits at its ballot
        // (`assert_invariants`), and so does a moving leader's: a move is
        // the campaign of the next step of its ballot. A node that learns a
        // slot chosen above its ballot can no longer promise that ballot or
        // its next step, so its campaign or its leadership is over, as a
        // higher `Prepare` ends it in `on_prepare`.
        let campaigning = self.role == NodeRole::Candidate || self.matchmaking.is_some();
        if campaigning && self.acceptor.promised() != self.ballot {
            probe!(
                reachable,
                "learn: a slot chosen above a campaign's ballot closes it"
            );
            self.become_follower(None);
        }
        assert!(
            self.role != NodeRole::Candidate || self.acceptor.promised() == self.ballot,
            "a learned slot leaves a live campaign's promise at its ballot"
        );
        assert!(
            self.matchmaking.is_none() || self.acceptor.promised() == self.ballot,
            "a learned slot leaves a moving leader's promise at its ballot"
        );
        self.replica.learn(&self.acceptor, slot, command);
        self.close_chosen_round(slot, ballot, command);
        // A decision at a probe-blocked slot resolves it (Case 1 arriving
        // through the commit path rather than a straggler's Promise).
        self.proposer.probe_resolved_elsewhere(slot);
        assert!(
            self.proposer
                .probe()
                .is_none_or(|p| !p.blocked().contains(&slot)),
            "a slot learned chosen leaves the repair probe"
        );
        // The chosen/accepted coupling: a chosen slot always holds its
        // authoritative accepted record, at the same command (`serve_catchup`
        // and election recovery both read one map and trust the other).
        // Checked before the walk below, which may compact this very slot away.
        assert!(
            self.acceptor.record(slot).is_some(),
            "a chosen slot holds its authoritative accepted record"
        );
        assert!(
            self.acceptor.record(slot).map(|(_, c)| c) == Some(command),
            "a chosen slot's accepted record carries the chosen command"
        );
        self.advance_chosen_index();
    }

    /// Close the round this node holds open at `slot`, which is known chosen,
    /// whatever the round's ballot. A round at the choosing ballot ends here
    /// as its decision; a round at a higher ballot proposes the chosen
    /// command again (P2c) and has nothing left to decide. Left open, such a
    /// round waits for the votes of its column, and a member that compacted
    /// the slot away never answers: the leadership would hold the round for
    /// good. A round below the choosing ballot belongs to a leadership that
    /// a higher ballot passed: its command may differ, and it can never be
    /// chosen at this slot, so closing it loses nothing.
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
            // P2c: every ballot above the choosing one proposes the chosen
            // command at this slot. Two commands here are a detected safety
            // violation.
            assert!(
                round.ballot() < choosing || round.command() == command,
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
            if let Some(batch) = self.unbatcher_turn.batch(committed, unbatchers) {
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
            .advance(&self.acceptor, &mut self.pending_writes);
        self.answer_clients(walked);
        if let Some(up_to) = truncate_up_to {
            self.compact(up_to);
        }
        self.replica.assert_compacted(&self.acceptor);
        self.serve_quorum_reads();
        // The walk only advances the prefix, and never past what it holds.
        assert!(
            self.replica.chosen_index() >= chosen,
            "the chosen prefix never retreats"
        );
        assert!(
            self.acceptor.first_slot() <= self.first_unchosen(),
            "a walk's compaction never outruns the chosen prefix"
        );
    }
}
