//! The wiring of the **held tally** (R7 of
//! `docs/architecture/04-7-segments.md` §4.7) between the replicas'
//! [`Message::SegmentHeld`](crate::Message::SegmentHeld) reports, the fold
//! (which gives each sealed segment its end and its replicas,
//! `note_folded_rolls`) and the publisher (which says when the end is in the
//! chain). The count itself is [`HeldTally`](crate::collector::HeldTally).
//!
//! A leader proposes a [`Hold`] for each segment its tally marks, in order,
//! so that the held segments of the log are a prefix (D9: the held floor is a
//! decided command, judged at apply by [`crate::journal::JournalState`]).
//!
//! The fold does not see a heal of a sealed segment (R8): the leader reads
//! the heals from the chain on each beat ([`ColocatedNode::read_heals`],
//! the rule `beat` of `specs/tla/heal-learn/`), so a leader that did not run
//! the `Decree`, or that won after it, learns the healed set too, and its
//! tally judges the segment again over it (`specs/tla/held-reseat/`).
//!
//! Segments exist only with matchmakers (R10, D5): a deployment without them
//! ignores every report, and its tally stays empty.

use super::{ColocatedNode, Delegation, NodeRole, ProposeResult};
use crate::collector::SealedSegment;
use crate::contract::message::Message;
use crate::journal::SetVersion;
use crate::journal::{Command, Hold, SegmentId};
use crate::matchmaker::{HealReply, HealRequest};
use crate::membership::MatchmakerId;
use crate::publisher::Publisher;
use crate::types::{NodeId, Slot};

impl ColocatedNode {
    /// Route a `SegmentHeld` report of [`ColocatedNode::step`] to
    /// [`ColocatedNode::on_held_report`].
    pub(super) fn on_segment_held(&mut self, held: &Message) {
        let &Message::SegmentHeld {
            from,
            segment,
            end,
            version,
        } = held
        else {
            unreachable!("the step routes only a SegmentHeld here");
        };
        assert!(
            held.sender() == crate::contract::message::Party::Node(from),
            "a held report names its sender"
        );
        self.on_held_report(from, segment, end, version);
    }

    /// Fold the report of the replica `from` that it holds `segment` up to
    /// `end`, stamped with the `version` of the set that it knows, and judge
    /// the segment. A report on a plain deployment, or of a
    /// segment whose `Roll` this node has not folded, changes nothing (wire
    /// input, never asserted).
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(node = self.config.id.0, from = from.0, segment = segment.0)))]
    fn on_held_report(&mut self, from: NodeId, segment: SegmentId, end: Slot, version: SetVersion) {
        let Some(held) = self.held.as_mut() else {
            assert!(
                !self.config.has_matchmakers(),
                "a matchmaker deployment keeps a held tally"
            );
            return;
        };
        let counted = held.report(from, segment, end, version);
        assert!(
            !counted || held.sealed(segment).is_some(),
            "a counted report names a noted segment"
        );
        if counted {
            self.judge_held(segment);
        }
        self.propose_holds();
    }

    /// Mark `segment` `Held` when its reports and the chain allow it: the
    /// end is in the chain once this node's publish of it completed. `F` is
    /// the `f` of the configuration that this node believes in force when it
    /// judges (D8).
    pub(super) fn judge_held(&mut self, segment: SegmentId) {
        let published = self
            .publisher
            .as_ref()
            .is_some_and(|p| Publisher::is_published(p, segment));
        let config = self.belief.config();
        let first_seq = self.replica.journal().first_seq;
        let Some(held) = self.held.as_mut() else {
            return;
        };
        if held.judge(segment, config, published, first_seq) {
            assert!(published, "a held segment's end is in the chain");
            assert!(held.is_held(segment), "a judged segment is marked held");
        }
    }

    /// Judge each noted segment that the fold's `first_seq` released, after
    /// a walk: a `Truncate` can release a segment whose end the chain
    /// already holds, and no report or publish comes after it. Then propose
    /// the `Hold`s that the tally allows, released or not: a leader whose
    /// tally marked a segment before it won proposes its `Hold` here, with
    /// no report or publish to wait for.
    pub(super) fn judge_released(&mut self) {
        let first_seq = self.replica.journal().first_seq;
        let Some(held) = self.held.as_ref() else {
            return;
        };
        assert!(
            self.config.has_matchmakers(),
            "only a matchmaker deployment keeps a held tally"
        );
        let released: Vec<SegmentId> = held.released(first_seq).collect();
        for segment in released {
            self.judge_held(segment);
            // The released rule: a released segment needs no report, only
            // its end in the chain.
            let published = self
                .publisher
                .as_ref()
                .is_some_and(|p| Publisher::is_published(p, segment));
            assert!(
                !published || self.held.as_ref().is_some_and(|h| h.is_held(segment)),
                "a released segment whose end is in the chain is held"
            );
        }
        self.propose_holds();
    }

    /// The held prefix as this node knows the log: the fold's, then each
    /// later `Hold` it knows ([`ColocatedNode::known_past_fold`]), in slot
    /// order, when it names the segment right after the prefix (the rule of
    /// the fold). `None` while no segment is held.
    pub(super) fn known_held(&self) -> Option<SegmentId> {
        let folded = self.replica.journal().held.map(|hold| hold.segment);
        let mut prefix = folded;
        for command in self.known_past_fold().into_values() {
            if let Command::Hold(hold) = command
                && hold.segment == prefix.map_or(SegmentId::FIRST, SegmentId::successor)
            {
                prefix = Some(hold.segment);
            }
        }
        assert!(
            prefix >= folded,
            "the known held prefix is at or past the folded one"
        );
        prefix
    }

    /// Propose a `Hold` for each segment past the known held prefix that the
    /// tally marked `Held`, in order, until one is not: the fold accepts a
    /// `Hold` only for the segment right after the prefix. A node that is
    /// not the leader proposes nothing, and a new leader proposes the
    /// segments its own tally marks again from the reports.
    pub(super) fn propose_holds(&mut self) {
        if self.role != NodeRole::Leader {
            return;
        }
        let Some(tally) = self.held.as_ref() else {
            return;
        };
        let mut next = self
            .known_held()
            .map_or(SegmentId::FIRST, SegmentId::successor);
        let mut holds = Vec::new();
        while tally.is_held(next) {
            let sealed = tally.sealed(next).expect("a held segment is noted");
            holds.push(Hold {
                segment: next,
                end: sealed.end,
                next_seq: sealed.next_seq,
            });
            next = next.successor();
        }
        for hold in holds {
            assert!(
                hold.end.0 > hold.segment.0,
                "a held segment ends past the Roll of each segment before it"
            );
            if let ProposeResult::NotLeader(_) =
                self.propose_command_at(Command::Hold(hold), Delegation::Auto)
            {
                return;
            }
            assert!(
                self.known_held() == Some(hold.segment),
                "an admitted Hold extends the known held prefix"
            );
        }
    }

    /// Queue a read of the heals in the chain toward every matchmaker of the
    /// believed set (R8): the leader learns each heal of a sealed segment
    /// from the chain, which its fold does not show. A no-op on a node that
    /// does not lead, on a tally with no segment that a heal can change, and
    /// on a plain deployment.
    ///
    /// **The driver is expected to call this on each beat** (the rule
    /// `beat` of `specs/tla/heal-learn/`: a read only at an election misses
    /// a heal decided after it, the control `election`), and **skipping a
    /// call is always safe**: a tally that has not learned a heal counts the
    /// set before it, whose members still hold the segment, and releases no
    /// replica that the heal removed.
    ///
    /// # Panics
    ///
    /// If an internal invariant is broken.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(node = self.config.id.0)))]
    pub fn read_heals(&mut self) {
        self.assert_landed();
        if self.role != NodeRole::Leader {
            return;
        }
        let Some(tally) = self.held.as_ref() else {
            return;
        };
        if !tally.reads_heals() {
            return;
        }
        let set = self.deployment_matchmakers();
        assert!(
            self.publisher
                .as_ref()
                .is_none_or(|p| p.generation() == set.generation),
            "a read asks the set that the publisher counts"
        );
        let requests: Vec<(MatchmakerId, HealRequest)> = set
            .members()
            .iter()
            .map(|m| {
                let request = HealRequest::Read {
                    from: self.config.id,
                    generation: set.generation,
                    segment: tally.read_from(*m),
                };
                (*m, request)
            })
            .collect();
        assert!(!requests.is_empty(), "a matchmaker set has a member");
        let queued = self.chain_outbox.heal_reads.len();
        self.chain_outbox.heal_reads.extend(requests);
        assert!(
            self.chain_outbox.heal_reads.len() > queued,
            "a read of the heals queues a request"
        );
        self.assert_invariants();
    }

    /// Fold one matchmaker's answer to a read of the heals: learn each heal
    /// of a noted segment, in order, and judge each segment whose set it
    /// changed again, then propose the `Hold`s that the tally allows. A
    /// refusal that names a later set teaches it (the next read asks the new
    /// set), as a refused publish does. Any other heal reply, or an answer
    /// from a matchmaker outside the believed set, changes nothing (wire
    /// input, never asserted). Returns the segments whose set in force
    /// moved.
    ///
    /// # Panics
    ///
    /// If an internal invariant is broken.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip_all, fields(node = self.config.id.0, matchmaker = reply.matchmaker().0)))]
    pub fn on_heal_reply(&mut self, reply: &HealReply) -> Vec<SegmentId> {
        self.assert_landed();
        if !self
            .matchmakers
            .as_ref()
            .is_some_and(|set| set.contains(reply.matchmaker()))
        {
            return Vec::new();
        }
        if let HealReply::Refused {
            newer: Some(newer), ..
        } = reply
        {
            // `learn_matchmakers` takes only a set later than the believed
            // one: it alone decides.
            if self.learn_matchmakers(newer) {
                assert!(
                    self.deployment_matchmakers().generation == newer.generation,
                    "a taught set is believed"
                );
            }
            self.assert_invariants();
            return Vec::new();
        }
        let HealReply::Heals {
            matchmaker,
            segment: asked,
            heals,
            next,
            ..
        } = reply
        else {
            return Vec::new();
        };
        let Some(tally) = self.held.as_mut() else {
            return Vec::new();
        };
        let _ = tally.note_read(*matchmaker, *asked, *next);
        let mut moved = Vec::new();
        for (segment, chosen) in heals {
            if tally.learn_heals(*segment, chosen) {
                moved.push(*segment);
            }
        }
        assert!(
            moved.iter().all(|k| tally.version(*k) > 0),
            "a moved set is a heal's"
        );
        assert!(
            moved.windows(2).all(|w| w[0] < w[1]),
            "each segment moves once for one answer"
        );
        probe!(
            sometimes,
            !moved.is_empty(),
            "node: a leader's held tally learns a heal"
        );
        for segment in &moved {
            self.judge_held(*segment);
        }
        self.propose_holds();
        self.assert_invariants();
        moved
    }

    /// The version of the set at which this node's tally last marked
    /// `segment` `Held`: 0 over the set of the fold, `k` over the set of heal
    /// `k`, which this node learned from the chain. `None` while the segment
    /// is not held. Volatile, as [`ColocatedNode::held_segments`].
    ///
    /// A replica that heal `k` removed may drop its copy only once the
    /// segment is held at the version in force that **the chain** gives,
    /// never at the version that this tally knows (`Released` of
    /// `specs/tla/held-reseat/` and its control `heal_lag`): a tally learns
    /// a heal some time after it is chosen, so its mark can still name the
    /// set before the heal. The mark is never past the chain: the tally
    /// learns only chosen heals.
    ///
    /// # Panics
    ///
    /// If a plain deployment holds a segment: a programmer error.
    #[must_use]
    pub fn held_at(&self, segment: SegmentId) -> Option<SetVersion> {
        let at = self.held.as_ref().and_then(|tally| tally.held_at(segment));
        assert!(
            at.is_none() || self.config.has_matchmakers(),
            "only a matchmaker deployment holds a segment"
        );
        assert!(
            at.is_none_or(|v| self.held.as_ref().is_some_and(|t| v <= t.version(segment))),
            "a segment is held at a version its tally knew"
        );
        at
    }

    pub(crate) fn queued_heal_reads(&self) -> &[(MatchmakerId, HealRequest)] {
        if !self.chain_outbox.heal_reads.is_empty() {
            assert!(
                self.config.has_matchmakers(),
                "only a matchmaker deployment reads the heals"
            );
        }
        assert!(
            self.chain_outbox
                .heal_reads
                .iter()
                .all(|(_, r)| r.from() == self.config.id && matches!(r, HealRequest::Read { .. })),
            "a node sends only reads of the heals, in its own name"
        );
        &self.chain_outbox.heal_reads
    }

    /// The segments this node's tally marked `Held` (R7): more than `F`
    /// of the replicas that the fold names hold the whole segment, and its
    /// end is in the chain. Empty on a deployment without matchmakers.
    /// Volatile: a restart forgets it, and the replicas report again.
    ///
    /// # Panics
    ///
    /// If the tally and the deployment disagree on matchmakers: a
    /// programmer error.
    pub fn held_segments(&self) -> impl Iterator<Item = SegmentId> + '_ {
        assert!(
            self.held.is_some() == self.config.has_matchmakers(),
            "a matchmaker deployment, and it alone, keeps a held tally"
        );
        assert!(
            self.held.is_some() == self.publisher.is_some(),
            "the held tally lives beside the publisher"
        );
        self.held.iter().flat_map(|held| held.held())
    }

    /// What this node's fold said of the sealed `segment`: its slots, its
    /// next position and the set that the fold gives at its `Roll`, which
    /// the first heal of the segment changes ([`HealOrder::sealed`]). `None`
    /// until the walk applied its `Roll`, and on a deployment without
    /// matchmakers. Volatile, as [`ColocatedNode::held_segments`]: a
    /// restart notes it again when the walk applies the `Roll` again.
    ///
    /// [`HealOrder::sealed`]: crate::matchmaker::HealOrder::sealed
    ///
    /// # Panics
    ///
    /// If a plain deployment notes a segment: a programmer error.
    #[must_use]
    pub fn sealed_segment(&self, segment: SegmentId) -> Option<&SealedSegment> {
        let sealed = self.held.as_ref().and_then(|tally| tally.sealed(segment));
        assert!(
            sealed.is_none() || self.config.has_matchmakers(),
            "only a matchmaker deployment notes a sealed segment"
        );
        assert!(
            sealed.is_none_or(|s| s.start < s.end),
            "a sealed segment holds its `Roll`"
        );
        sealed
    }
}
