//! **The heals of a sealed segment** at a matchmaker (R8 of §4.7,
//! [`crate::journal::heal`]): the acceptor half of the decree of each heal,
//! the publish of the chosen heals into the chain, and the read of them.
//!
//! Heal `k` of a segment is one single decree over the matchmaker set in
//! force. A matchmaker keeps one [`DecreeRecord`](super::DecreeRecord) for
//! each (segment, heal), and steps the shared acceptor over it
//! (`matchmaker/vote.rs`), as it does for the successor decree. Only an active
//! member of the generation that a request addresses promises, votes or takes
//! a publish (`generation_refusal`): a frozen member votes no more once its
//! report left (the control `heal_frozen` of `specs/tla/heal-chain/`). A
//! publish merges the heals that a node saw chosen into the record of the
//! segment in the chain; every writer of a heal writes its one chosen value,
//! so the merge agrees (`ChainTrue`). The handover carries the decree records
//! and the chain (`close_stop` and the activation). A read
//! ([`HealRequest::Read`]) returns a page of the chosen heals of the chain
//! and writes nothing; it is fenced by generation as every other arm, so a
//! reader learns a later set from the refusal, as a publisher does.

use std::collections::BTreeMap;

use super::vote::Vote;
use super::{DecreeRecord, HealReply, HealRequest, HealVotes, Matchmaker};
use crate::journal::chain::{Chain, SegmentRecord, merge_chain};
use crate::journal::{Heal, HealNumber, SegmentId};
use crate::membership::MatchmakerGeneration;
use crate::types::{Ballot, Slot};

impl Matchmaker {
    /// The decree records of the heals, by segment and heal number.
    #[must_use]
    ///
    /// # Panics
    ///
    /// If a record holds a vote above its promise, or an empty segment
    /// entry: a programmer error (each step writes a record only when it
    /// changed it, and never a vote above its promise).
    pub fn heal_votes(&self) -> &HealVotes {
        let heals = &self.hard_state.journal.heals;
        // Paired with the step and the merge that write each record.
        assert!(
            heals.values().all(|records| !records.is_empty()),
            "a segment entry of the heal records holds a record"
        );
        assert!(
            heals
                .values()
                .flat_map(BTreeMap::values)
                .all(|record| record
                    .vote
                    .as_ref()
                    .is_none_or(|(b, _)| *b <= record.promised)),
            "a heal vote never outranks its promise"
        );
        heals
    }

    /// Answer one heal message. The answer goes to the heal bucket of the
    /// next [`Matchmaker::ready`], after the write it rests on is durable.
    ///
    /// # Panics
    ///
    /// If a publish disagrees with the chain held here (two values of one
    /// heal, or two ends of one segment: a detected safety violation, R5 and
    /// R8), or processing exposes a broken internal invariant.
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "debug", skip_all, fields(matchmaker = self.config.id.0, from = request.from().0, segment = request.segment().0)))]
    pub fn step_heal(&mut self, request: HealRequest) {
        self.assert_invariants();
        let replies = self.pending_heal_replies.len();
        let generation = request.generation();
        let segment = request.segment();
        let writes = self.pending_writes.len();
        let reply = if self.generation_refusal(generation).is_some() {
            HealReply::Refused {
                matchmaker: self.config.id,
                generation,
                segment,
                newer: self.newer_set(generation),
            }
        } else {
            match request {
                HealRequest::Prepare { heal, ballot, .. } => {
                    self.heal_vote(generation, segment, heal, ballot, |record| {
                        record.prepare(ballot)
                    })
                }
                HealRequest::Accept {
                    heal,
                    ballot,
                    value,
                    ..
                } => self.heal_vote(generation, segment, heal, ballot, |record| {
                    record.accept(ballot, value)
                }),
                HealRequest::Publish {
                    start, end, heals, ..
                } => self.publish_heals(generation, segment, start, end, heals),
                HealRequest::Read { .. } => self.read_heals(generation, segment),
            }
        };
        assert!(
            reply.matchmaker() == self.config.id,
            "a heal reply names its matchmaker"
        );
        if matches!(reply, HealReply::Refused { .. }) {
            assert!(
                self.pending_writes.len() == writes,
                "a refused heal request writes nothing"
            );
        }
        if matches!(reply, HealReply::Heals { .. }) {
            assert!(
                self.pending_writes.len() == writes,
                "a read of the heals writes nothing"
            );
        }
        assert!(
            self.pending_writes.len() <= writes + 1,
            "a heal request stages one write at most"
        );
        assert!(
            reply.generation() == generation,
            "a heal reply names the generation of its request"
        );
        self.pending_heal_replies.push(reply);
        assert!(
            self.pending_heal_replies.len() == replies + 1,
            "every heal request is answered once"
        );
        self.assert_invariants();
    }

    /// One step of the decree of heal `heal` of `segment`, over a copy of its
    /// record: the record and its write land only when the step changed it,
    /// so memory never holds a record that the disk lacks.
    fn heal_vote(
        &mut self,
        generation: MatchmakerGeneration,
        segment: SegmentId,
        heal: HealNumber,
        ballot: Ballot,
        step: impl FnOnce(&mut DecreeRecord<Heal>) -> (Vote<Heal>, bool),
    ) -> HealReply {
        let held = self
            .hard_state
            .journal
            .heals
            .get(&segment)
            .and_then(|heals| heals.get(&heal))
            .cloned()
            .unwrap_or_default();
        let mut record = held.clone();
        let (answer, changed) = step(&mut record);
        assert!(
            changed == (record != held),
            "a decree step reports a change exactly when it made one"
        );
        let writes = self.pending_writes.len();
        if changed {
            self.hard_state
                .journal
                .heals
                .entry(segment)
                .or_default()
                .insert(heal, record.clone());
            self.stage_scalars();
        }
        assert!(
            self.pending_writes.len() == writes + usize::from(changed),
            "a heal step stages one write exactly when it changed the record"
        );
        // Each answer is the record's own state: a promise lands on its
        // ballot, a vote at it, and a Nack names a higher promise.
        match &answer {
            Vote::Promised { vote } => {
                assert!(
                    record.promised == ballot,
                    "a heal promise lands on its ballot"
                );
                assert!(
                    *vote == record.vote,
                    "a heal promise reports the vote it holds"
                );
            }
            Vote::Accepted => assert!(
                record.vote.as_ref().is_some_and(|(b, _)| *b == ballot),
                "a heal vote is recorded at its ballot"
            ),
            Vote::Nacked { promised } => {
                assert!(*promised > ballot, "a heal Nack names a higher promise");
                assert!(
                    *promised == held.promised,
                    "a heal Nack names the promise held"
                );
            }
        }
        let matchmaker = self.config.id;
        match answer {
            Vote::Promised { vote } => HealReply::Promised {
                matchmaker,
                generation,
                segment,
                heal,
                ballot,
                vote,
            },
            Vote::Accepted => HealReply::Accepted {
                matchmaker,
                generation,
                segment,
                heal,
                ballot,
            },
            Vote::Nacked { promised } => HealReply::Nacked {
                matchmaker,
                generation,
                segment,
                heal,
                ballot,
                promised,
            },
        }
    }

    /// The chosen heals that the chain holds, for each segment from
    /// `segment` on that has any, at most [`Limits::registry_page`] of
    /// them, and the first segment of the next page when the page is cut
    /// short. Reads only.
    ///
    /// [`Limits::registry_page`]: crate::contract::Limits::registry_page
    fn read_heals(&self, generation: MatchmakerGeneration, segment: SegmentId) -> HealReply {
        let page = self.limits.registry_page;
        assert!(page > 0, "a registry page holds a record");
        let mut healed = self
            .hard_state
            .journal
            .segments
            .range(segment..)
            .filter(|(_, record)| !record.heals.is_empty());
        let heals: BTreeMap<SegmentId, BTreeMap<HealNumber, Heal>> = healed
            .by_ref()
            .take(page)
            .map(|(id, record)| (*id, record.heals.clone()))
            .collect();
        let next = healed.next().map(|(id, _)| *id);
        assert!(heals.len() <= page, "a read answers one page at most");
        assert!(
            heals.values().all(|chosen| !chosen.is_empty()),
            "a page holds only segments that have heals"
        );
        assert!(
            next.is_none() || heals.len() == page,
            "only a full page is cut short"
        );
        assert!(
            heals
                .keys()
                .all(|id| *id >= segment && next.is_none_or(|n| *id < n)),
            "a page holds the segments from the asked one, before the next page"
        );
        HealReply::Heals {
            matchmaker: self.config.id,
            generation,
            segment,
            heals,
            next,
        }
    }

    /// Merge the chosen heals of `segment` (sealed over `start..end`) into
    /// the chain, and stage the write when the chain grew.
    fn publish_heals(
        &mut self,
        generation: MatchmakerGeneration,
        segment: SegmentId,
        start: Slot,
        end: Slot,
        heals: BTreeMap<HealNumber, Heal>,
    ) -> HealReply {
        let published = heals.clone();
        let record = SegmentRecord {
            start,
            opening: None,
            end: Some(end),
            heals,
        };
        let from: Chain = [(segment, record)].into_iter().collect();
        let held = &self.hard_state.journal.segments;
        let mut merged = held.clone();
        merge_chain(&mut merged, &from);
        if merged != *held {
            probe!(reachable, "matchmaker: a publish of a heal grows the chain");
            self.hard_state.journal.segments = merged;
            self.stage_scalars();
        }
        let record = self
            .hard_state
            .journal
            .segments
            .get(&segment)
            .expect("a published segment is in the chain");
        assert!(
            published
                .iter()
                .all(|(number, heal)| record.heals.get(number) == Some(heal)),
            "the chain holds every heal the publish wrote"
        );
        assert!(
            record.start == start,
            "the chain holds the start of a published segment"
        );
        assert!(
            record.end == Some(end),
            "the chain holds the end of a published segment"
        );
        HealReply::Published {
            matchmaker: self.config.id,
            generation,
            segment,
            last: record.heals.last_key_value().map(|(number, _)| *number),
        }
    }
}
