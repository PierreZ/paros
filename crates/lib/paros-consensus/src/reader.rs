//! **The reader** (Compartmentalized Paxos §3.4, §3.6, §4.1): the client
//! side of a read. It is a sans-IO role like a [`crate::batcher::Batcher`]:
//! a driver beside the clients holds one, hands it the reads they ask,
//! routes to it the `PreReadAck`s and `ReadRefused`s that name it,
//! and sends what [`Reader::take_messages`] returns.
//!
//! A **linearizable** read ([`Reader::read`]) goes through two steps:
//!
//! 1. A `PreRead` to one row of the configuration of the reader's
//!    [`ReadBasis`]: the row answers with its vote watermarks, and the
//!    reader takes the maximum, raised to the basis's fence
//!    ([`crate::quorum_read::QuorumReads`]).
//! 2. A `Read` to a replica at that index (`ReadAt::Linearizable`): the
//!    replica holds the read until it executed the index, then surfaces it
//!    ([`crate::quorum_read::ReadState`]), and its driver answers the
//!    client. The reader forgets the read once the `Read` left.
//!
//! **Read batching** (§4.1): the reads queued for one replica and one row
//! share one round of `PreRead`s, and one `Read` carries all their tokens.
//! A lane flushes when it holds `flush_reads` reads, and at each tick.
//!
//! **The basis.** A reader with no basis asks the replica for one
//! (`ReadAt::Basis`). An answer whose fence is above the basis is a refusal:
//! the round goes on with the other acceptors of its row, and the reader asks
//! the replica for its basis, since a newer leadership may be in force. When
//! the refusals leave no quorum in the row, the round ends and its reads queue
//! again. They read on the newest basis that the reader has by its next tick,
//! the same one too: an acceptor may have promised a campaign that never won.
//! A promise never moves back, so such an acceptor refuses every round on the
//! basis: the reader keeps it, and a read that named no row goes to a row of
//! the grid that the refusals do not stop. A round that expires with no
//! quorum of answers asks the replica for its basis too: the members of an
//! old basis may be gone for good.
//!
//! **A silent acceptor.** A row is whole only with every member, so one that is
//! down stops each round on its row. The reader notes an acceptor that left a
//! round with no answer for `READ_SILENT_TICKS`, and a read that names no row
//! goes to a row with no such acceptor, while there is one. The round that
//! waits stays open. Once a tick the reader also asks the silent
//! acceptors that a new round leaves out: any answer ends the note, and excuses
//! the acceptor for each round opened before it. No round counts the answer of an
//! acceptor outside its row. Any row is a read quorum (§3.4), so the note only
//! chooses among right answers.
//!
//! A replica whose basis is newer than
//! a read's refuses it and names its basis
//! ([`crate::Message::ReadRefused`]): the reader learns the basis and
//! queues the reads again. Any won basis is safe to read on, old or new
//! (`crate::quorum_read`, *One configuration at a time*): the refusal is
//! how a reader catches up, not a safety rule.
//!
//! A **sequential** read ([`Reader::read_at_least`]) asks a replica for at
//! least the highest index its client saw, and an **eventual** read for
//! nothing (§3.6). Neither asks an acceptor.
//!
//! A read that does not complete expires after the window of the reader,
//! silently: the driver owns the client's timeout. The window is
//! `READ_TTL_TICKS` of the reader's ticks, or longer when the calls of the driver
//! last longer ([`Reader::with_window`]): an acceptor on a slow disk answers late,
//! and its answer is as good as an early one, because it named its watermark
//! after the read began. A task that works on a read, and cannot answer it yet, says
//! so: the window then starts again ([`Reader::renew`]). A round with no quorum of answers asks the replica for
//! its basis after `READ_TTL_TICKS`, whatever the window is.

use std::collections::{BTreeMap, BTreeSet};

use crate::contract::limits::{READ_BATCH, READ_SILENT_TICKS, READ_TTL_TICKS};
use crate::contract::message::{Message, ReadAt};
use crate::membership::{Avoided, ReaderId};
use crate::quorum_read::{PreReadFold, QuorumReads, ReadBasis, ReadOpen};
use crate::types::{Ballot, NodeId, Slot};

/// A lane of the reader: the replica the reads go to, and the row the
/// caller named (`None`: the default row of each round).
type Lane = (NodeId, Option<usize>);

/// A linearizable read that waits for its round of `PreRead`s.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Queued {
    ctx: u64,
    lane: Lane,
    created_tick: u64,
}

/// A round of `PreRead`s in flight: its lane and the reads it carries.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Round {
    lane: Lane,
    ctxs: Vec<u64>,
}

/// The reader's counters, for a driver's metrics.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReaderCounters {
    /// Rounds of `PreRead`s sent.
    pub rounds: u64,
    /// Rounds that the answers above the basis ended.
    pub superseded: u64,
    /// Reads of this reader that a replica refused on an older basis.
    pub refused: u64,
    /// Reads that expired before their `Read` left.
    pub expired: u64,
}

/// The client side of a read: see the module doc.
#[derive(Clone, Debug)]
pub struct Reader {
    /// The reader the answers come back to.
    me: ReaderId,
    /// A lane flushes once it holds this many reads. At least 1.
    flush_reads: usize,
    /// The ticks after which a read expires. At least `READ_TTL_TICKS`.
    window: u64,
    /// The basis the reader reads on.
    basis: Option<ReadBasis<NodeId>>,
    /// The acceptors whose rows a read goes past: the ones that named a ballot
    /// above the basis, which refuse every later round on it, and the ones
    /// that left a round with no answer for `READ_SILENT_TICKS`, and gave none
    /// since.
    avoided: Avoided<NodeId>,
    /// The tick of the last answer of each acceptor of the basis that gave
    /// one.
    answered: BTreeMap<NodeId, u64>,
    /// Whether the silent acceptors got a question since the last tick.
    probed: bool,
    /// The linearizable reads that wait for a round, in arrival order.
    queued: Vec<Queued>,
    /// Each linearizable read that is not past its window, with the row
    /// its caller named and the tick from which its window runs: a read that a round
    /// supersedes or a replica refuses queues again with both.
    born: BTreeMap<u64, (Option<usize>, u64)>,
    /// The rounds in flight.
    tally: QuorumReads<NodeId>,
    rounds: BTreeMap<u64, Round>,
    next_round: u64,
    /// The replicas asked for their basis since the last tick.
    asked: BTreeSet<NodeId>,
    tick_count: u64,
    outbox: Vec<(NodeId, Message)>,
    counters: ReaderCounters,
}

impl Reader {
    /// A reader named `me` (the answers of acceptors and replicas come
    /// back to it). Each round of `PreRead`s carries up to
    /// `flush_reads` reads.
    ///
    /// # Panics
    ///
    /// If `flush_reads` is 0 or above `READ_BATCH`.
    #[must_use]
    pub fn new(me: ReaderId, flush_reads: usize) -> Self {
        assert!(flush_reads >= 1, "a read batch holds at least one read");
        assert!(flush_reads <= READ_BATCH, "a read batch fits one Read");
        Self {
            me,
            flush_reads,
            window: READ_TTL_TICKS,
            basis: None,
            avoided: Avoided::default(),
            answered: BTreeMap::new(),
            probed: false,
            queued: Vec::new(),
            born: BTreeMap::new(),
            tally: QuorumReads::new(),
            rounds: BTreeMap::new(),
            next_round: 0,
            asked: BTreeSet::new(),
            tick_count: 0,
            outbox: Vec::new(),
            counters: ReaderCounters::default(),
        }
    }

    /// The reader, with a window of `ticks` ticks: how long a call of the driver
    /// waits for its read.
    ///
    /// # Panics
    ///
    /// If `ticks` is below `READ_TTL_TICKS`.
    #[must_use]
    pub fn with_window(mut self, ticks: u64) -> Self {
        assert!(ticks >= READ_TTL_TICKS, "a read lasts one window at least");
        self.window = ticks;
        self
    }

    /// The reader's name.
    #[must_use]
    pub fn id(&self) -> ReaderId {
        self.me
    }

    /// The basis the reader reads on.
    #[must_use]
    pub fn basis(&self) -> Option<&ReadBasis<NodeId>> {
        self.basis.as_ref()
    }

    /// The counters.
    #[must_use]
    pub fn counters(&self) -> ReaderCounters {
        self.counters
    }

    /// The rounds of `PreRead`s in flight.
    #[must_use]
    pub fn rounds(&self) -> &QuorumReads<NodeId> {
        &self.tally
    }

    /// The reads of the round `round`, when it is in flight.
    #[must_use]
    pub fn round_reads(&self, round: u64) -> Option<&[u64]> {
        self.rounds.get(&round).map(|r| r.ctxs.as_slice())
    }

    /// The reads that wait for a round, and so for a basis when the reader has
    /// none.
    pub fn waiting_reads(&self) -> impl Iterator<Item = u64> {
        self.queued.iter().map(|q| q.ctx)
    }

    /// The driver heard that a task works on the reads `ctxs`: the window of
    /// each one that is not past it, and of its round, starts again. Without
    /// this, the reader drops a read whose call still waits, and no later answer
    /// or refusal brings it back.
    pub fn renew(&mut self, ctxs: &[u64]) {
        let now = self.tick_count;
        for ctx in ctxs {
            if let Some((_, tick)) = self.born.get_mut(ctx) {
                *tick = now;
            }
        }
        for q in self.queued.iter_mut().filter(|q| ctxs.contains(&q.ctx)) {
            q.created_tick = now;
        }
        for (round, held) in &self.rounds {
            if held.ctxs.iter().any(|ctx| ctxs.contains(ctx)) {
                self.tally.renew(*round, now);
            }
        }
    }

    /// Whether the reader holds the read `ctx`: queued, or in a round.
    #[must_use]
    pub fn is_open(&self, ctx: u64) -> bool {
        self.queued.iter().any(|q| q.ctx == ctx)
            || self.rounds.values().any(|r| r.ctxs.contains(&ctx))
    }

    /// Learn a basis from outside (a beat the driver heard, a replica's
    /// basis): kept when its ballot is above the reader's, or when the
    /// reader has none. A basis never moves back.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error.
    pub fn learn_basis(&mut self, basis: ReadBasis<NodeId>) {
        if self.basis.as_ref().is_some_and(|b| b.since >= basis.since) {
            return;
        }
        let since = basis.since;
        self.basis = Some(basis);
        self.avoided.refused.clear();
        // A node that is down stays down in the next leadership.
        let members = self.basis.as_ref().map(ReadBasis::config);
        let member = |id: &NodeId| members.is_some_and(|config| config.contains(*id));
        self.avoided.silent.retain(member);
        self.answered.retain(|id, _| member(id));
        assert!(
            self.basis.as_ref().is_some_and(|b| b.since == since),
            "a newer basis replaces the older"
        );
    }

    /// A **linearizable** read at the token `ctx`, served by the replica
    /// `replica` (a `ReplicaNode`, or a node through its own replica). The
    /// round asks the row `row` (`None`: the default of the round's token;
    /// any row of a grid is a Phase-1 quorum, so the choice is the
    /// driver's rare-but-valid decision).
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error.
    pub fn read(&mut self, ctx: u64, replica: NodeId, row: Option<usize>) -> ReadOpen {
        if self.is_open(ctx) {
            return ReadOpen::TokenInUse;
        }
        let lane = (replica, row);
        self.born.insert(ctx, (row, self.tick_count));
        self.queued.push(Queued {
            ctx,
            lane,
            created_tick: self.tick_count,
        });
        if self.queued.iter().filter(|q| q.lane == lane).count() >= self.flush_reads {
            self.flush_lane(lane);
        } else if self.basis.is_none() {
            self.ask_basis(replica);
        }
        assert!(self.is_open(ctx), "an opened read is open");
        ReadOpen::Opened
    }

    /// A **sequential** read at `ctx` (§3.6): the replica serves it once it
    /// executed `index`, the highest index the client wrote or read. `None`
    /// is an **eventual** read: the replica serves it at once. No acceptor
    /// is asked, and the reader keeps nothing.
    pub fn read_at_least(&mut self, ctx: u64, replica: NodeId, index: Option<Slot>) {
        self.outbox.push((
            replica,
            Message::Read {
                reply_to: self.me,
                ctxs: vec![ctx],
                at: ReadAt::AtLeast(index),
            },
        ));
    }

    /// Fold a message addressed to the reader: a `PreReadAck` of one of its
    /// rounds, or a `ReadRefused` of a replica. Any other message is not a
    /// reader's and is ignored.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error.
    pub fn step(&mut self, message: Message) {
        match message {
            Message::PreReadAck {
                from,
                ctx,
                watermark,
                config_since,
            } => self.on_pre_read_ack(from, ctx, watermark, config_since),
            Message::ReadRefused {
                from,
                ctxs,
                config,
                since,
                fence,
            } => {
                probe!(
                    sometimes,
                    self.basis.as_ref().is_some_and(|b| b.since < since),
                    "reader: a replica's refusal teaches a newer basis"
                );
                let moved = self.basis.as_ref().is_none_or(|b| b.since < since);
                let refused = !ctxs.is_empty();
                self.learn_basis(ReadBasis::new(config, since, fence));
                // A refused read queues again on its own row and its own
                // window; one past its window stays dropped. A late refusal
                // of a token the driver reused queues the new read once
                // more: the replica then serves it twice, which is harmless.
                for ctx in ctxs {
                    let Some(&(row, created_tick)) = self.born.get(&ctx) else {
                        continue;
                    };
                    self.counters.refused += 1;
                    if !self.is_open(ctx) {
                        self.queued.push(Queued {
                            ctx,
                            lane: (from, row),
                            created_tick,
                        });
                    }
                }
                // The answer to an ask of the basis that names no newer one
                // leaves each lane to fill.
                if moved || refused {
                    self.flush_ready();
                }
            }
            _ => {}
        }
        self.assert_invariants();
    }

    /// Advance the reader's clock by one tick: expire what outlived the
    /// read window, flush every lane, and ask a basis again while reads
    /// wait for one.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error.
    pub fn tick(&mut self) {
        self.tick_count += 1;
        self.asked.clear();
        self.probed = false;
        let now = self.tick_count;
        self.note_silent(now);
        let before = self.queued.len();
        self.queued
            .retain(|q| now.saturating_sub(q.created_tick) <= self.window);
        let mut expired = (before - self.queued.len()) as u64;
        self.born
            .retain(|_, (_, created_tick)| now.saturating_sub(*created_tick) <= self.window);
        // No quorum of the basis answered in time. Its members may be gone for
        // good, and then no answer ever names a newer configuration: the
        // replica is asked for one. The basis stays meanwhile, since a won
        // basis is always safe to read on.
        for round in self.tally.overdue(now, READ_TTL_TICKS + 1) {
            let lane = self.rounds.get(&round).expect("a round has reads").lane;
            self.ask_basis(lane.0);
        }
        // A round expires with its oldest read; a younger read in it queues
        // again on its own window.
        for round in self.tally.expire(now, self.window) {
            let Round { lane, ctxs } = self.rounds.remove(&round).expect("a tally round has reads");
            for ctx in ctxs {
                if let Some(&(_, created_tick)) = self.born.get(&ctx) {
                    self.queued.push(Queued {
                        ctx,
                        lane,
                        created_tick,
                    });
                } else {
                    expired += 1;
                }
            }
        }
        probe!(
            sometimes,
            expired > 0,
            "reader: a read outlives its window at the reader"
        );
        self.counters.expired += expired;
        self.flush_ready();
        self.assert_invariants();
    }

    /// Note the acceptors of the basis that left a round with no answer.
    fn note_silent(&mut self, now: u64) {
        let Some(basis) = &self.basis else {
            return;
        };
        let silent = self
            .tally
            .unanswered(now, READ_SILENT_TICKS, &self.answered);
        let silent = silent.into_iter();
        let silent = silent.filter(|id| basis.config().contains(*id));
        self.avoided.silent.extend(silent);
        probe!(
            sometimes,
            !self.avoided.silent.is_empty(),
            "reader: an acceptor left a round of pre-reads with no answer"
        );
    }

    /// The messages to send, each with its addressee, in order.
    pub fn take_messages(&mut self) -> Vec<(NodeId, Message)> {
        std::mem::take(&mut self.outbox)
    }

    /// Ask `replica` for its basis, at most once a tick.
    fn ask_basis(&mut self, replica: NodeId) {
        if self.asked.insert(replica) {
            self.outbox.push((
                replica,
                Message::Read {
                    reply_to: self.me,
                    ctxs: Vec::new(),
                    at: ReadAt::Basis,
                },
            ));
        }
    }

    /// Flush every lane that holds a read.
    fn flush_ready(&mut self) {
        let lanes: BTreeSet<Lane> = self.queued.iter().map(|q| q.lane).collect();
        for lane in lanes {
            self.flush_lane(lane);
        }
    }

    /// Open one round of `PreRead`s for the reads queued in `lane`, or ask
    /// the lane's replica for a basis when the reader has none to read on.
    fn flush_lane(&mut self, lane: Lane) {
        let Some(basis) = self.basis.clone() else {
            self.ask_basis(lane.0);
            return;
        };
        let limit = self.flush_reads;
        let mut ctxs: Vec<u64> = Vec::new();
        let mut oldest = self.tick_count;
        self.queued.retain(|q| {
            let take = q.lane == lane && ctxs.len() < limit;
            if take {
                ctxs.push(q.ctx);
                oldest = oldest.min(q.created_tick);
            }
            !take
        });
        if ctxs.is_empty() {
            return;
        }
        probe!(
            sometimes,
            ctxs.len() > 1,
            "reader: one round of pre-reads carries several reads"
        );
        let round = self.next_round;
        self.next_round += 1;
        let addressees = self
            .tally
            .open(round, lane.1, basis, &self.avoided, oldest, self.tick_count)
            .expect("a round token is used once");
        let mut asked = addressees;
        if !self.probed {
            let left_out = self.avoided.silent.iter().filter(|id| !asked.contains(id));
            let left_out: Vec<NodeId> = left_out.copied().collect();
            self.probed = !left_out.is_empty();
            asked.extend(left_out);
        }
        for to in asked {
            self.outbox.push((
                to,
                Message::PreRead {
                    reply_to: self.me,
                    ctx: round,
                },
            ));
        }
        assert!(ctxs.len() <= READ_BATCH, "a round fits one Read");
        self.rounds.insert(round, Round { lane, ctxs });
        self.counters.rounds += 1;
        // The reads left in the lane go in the next round.
        if self.queued.iter().any(|q| q.lane == lane) {
            self.flush_lane(lane);
        }
    }

    fn on_pre_read_ack(
        &mut self,
        from: NodeId,
        round: u64,
        watermark: Option<Slot>,
        fence: Option<Ballot>,
    ) {
        if let Some(basis) = &self.basis
            && basis.config().contains(from)
        {
            self.avoided.silent.remove(&from);
            self.answered.insert(from, self.tick_count);
            if fence > Some(basis.since) {
                self.avoided.refused.insert(from);
                if let Some(Round { lane, .. }) = self.rounds.get(&round) {
                    self.ask_basis(lane.0);
                }
            }
        }
        let fold = self.tally.fold(round, from, watermark, fence);
        match fold {
            PreReadFold::Ignored => {}
            PreReadFold::Refused => {
                let lane = self.rounds.get(&round).expect("a round has reads").lane;
                self.ask_basis(lane.0);
            }
            PreReadFold::Superseded => {
                probe!(
                    reachable,
                    "reader: an answer above the basis ends a round of pre-reads"
                );
                self.counters.superseded += 1;
                let Round { lane, ctxs } = self.rounds.remove(&round).expect("a round has reads");
                // Each read queues again on its own window; one past its
                // window stays dropped.
                for ctx in ctxs {
                    if let Some(&(_, created_tick)) = self.born.get(&ctx) {
                        self.queued.push(Queued {
                            ctx,
                            lane,
                            created_tick,
                        });
                    }
                }
                self.ask_basis(lane.0);
            }
            PreReadFold::Counted => {
                for whole in self.tally.take_whole() {
                    let Round { lane, ctxs } =
                        self.rounds.remove(&whole.ctx).expect("a round has reads");
                    self.outbox.push((
                        lane.0,
                        Message::Read {
                            reply_to: self.me,
                            ctxs,
                            at: ReadAt::Linearizable {
                                index: whole.index,
                                since: whole.since,
                            },
                        },
                    ));
                }
            }
        }
    }

    /// The reader's own invariants: a read is in one place at most, and
    /// every round of the tally has its reads.
    fn assert_invariants(&self) {
        assert!(
            self.tally
                .pending()
                .iter()
                .all(|r| self.rounds.contains_key(&r.ctx())),
            "every round of the tally has its reads"
        );
        assert!(
            self.rounds.len() == self.tally.pending().len(),
            "every round with reads is in the tally"
        );
        let mut seen = BTreeSet::new();
        let all = self
            .queued
            .iter()
            .map(|q| q.ctx)
            .chain(self.rounds.values().flat_map(|r| r.ctxs.iter().copied()));
        for ctx in all {
            assert!(seen.insert(ctx), "a read is in one place at most");
        }
        assert!(
            self.queued.iter().all(|q| self.born.contains_key(&q.ctx)),
            "a queued read is inside its window"
        );
    }
}

#[cfg(test)]
mod tests;
