//! **Quorum reads** (#143, Compartmentalized Paxos §3.4, *Paxos Quorum
//! Reads*): a linearizable read that never touches the leader and never
//! reads a clock.
//!
//! The paper's read has two halves, and this module holds the part of each
//! that is not wiring:
//!
//! - **The reader** is a client ([`crate::reader::Reader`]). It asks a
//!   **Phase-1** quorum of acceptors (one row of a grid, the whole
//!   membership under a majority) for their *vote watermarks*
//!   (`crate::acceptor::Acceptor::vote_watermark`: the highest slot each has
//!   voted in), and takes the **maximum** `i`. [`QuorumReads`] is its tally:
//!   a [`QuorumRead`] folds the answers of one row and is whole on
//!   `AcceptorConfig::has_phase1_quorum_in`.
//! - **The replica** gets `Read<x, i>` and answers once it executed `i`
//!   ([`crate::replica::Replica::covers`]). [`HeldReads`] holds the reads a
//!   replica (a [`crate::ReplicaNode`], or a [`crate::ColocatedNode`] through
//!   its own replica) waits to serve, and surfaces each one as a
//!   [`ReadState`].
//!
//! # Safety, written down
//!
//! A write acked before the read began was chosen by a full Phase-2 quorum
//! `Q2` of the configuration in force at some slot `s`. The read's Phase-1
//! quorum `Q1` intersects `Q2` ([`crate::membership::QuorumSystem`]: under
//! a grid, a row meets every column in one acceptor), so some acceptor in
//! `Q1` voted `s` and its watermark is at least `s`; the maximum over `Q1`
//! is therefore at least `s`, and the replica serves only after it executed
//! `s`. Every write acked before the read is thus visible to it, which is
//! the read half of linearizability (§3.5's case analysis); the write half
//! is the leader's, unchanged. **No clock anywhere**: the paper's read
//! leases (§9) assume clock synchrony, and paros refuses exactly that.
//!
//! The liveness trade is the mirror image: a watermark raised by an accept
//! that never decided (a slot the leader started and abandoned) makes the
//! replica wait for the next leader's gap fill, and the read expires at the
//! client.
//!
//! # One configuration at a time, and which one (#260)
//!
//! The paper proves one static configuration. Under reconfiguration the
//! argument above holds only within **one configuration**: the row asked
//! and the column that chose the write must be of the same grid. A read is
//! therefore bound to a [`ReadBasis`]: a configuration with the ballot of a
//! leadership that **won** it and that leadership's fence. Everything an
//! earlier configuration chose sits at or below the fence (the Phase 1 that
//! won covered every configuration in `H_b`), and the reader asks the
//! replica for `max(watermark, fence)`.
//!
//! A basis may be old. A `PreReadAck` carries the answering acceptor's read
//! fence (its promise, or the ballot of the configuration it believes in
//! force when that is higher), and an answer whose fence is above the
//! basis is a refusal, never counted: a newer leadership may have chosen a
//! write whose column the row need not meet. A round is whole on a Phase-1
//! quorum of answers with no refusal among them, and it ends when the
//! refusals leave no such quorum in its row ([`PreReadFold::Superseded`]).
//! So one acceptor that promised a campaign that never won ends no read of
//! the others: its refusal counts as a lost answer.
//!
//! The catch needs each Phase-1 quorum of the read's row to hold an
//! acceptor that promised the successor.
//! Under a majority the read asks the whole membership, and two Phase-1
//! quorums meet. On a full-column grid two
//! rows never meet, so the election **seals** each row (decision 31,
//! #1209): a Phase 1 of ballot `b` takes, in each configuration of `H_b`
//! other than `C_b`, one promise in every row as well as its Phase-1 quorum
//! (`crate::membership::AcceptorConfig::has_phase1_seal`,
//! `crate::proposer::Election::covered`). Each row of an old grid then
//! holds an acceptor whose answer names `b`, and a row is whole only with
//! every member, so that answer ends the read.
//!
//! So a reader may read on **any** won basis, however old: the answers and
//! the seal stop a read whose basis a newer leadership passed. The replica's
//! refusal of a read on an older basis than its own
//! ([`crate::Message::ReadRefused`]) is the channel that hands the reader a
//! newer basis, not a safety rule. The model, in which one refusal ends the
//! round, is `301b57d:specs/tla/reads/` (client
//! readers: checks `client_stale`, `client_grid` of
//! `301b57d:specs/tla/read-replica/`; the control `client_no_fence` finds the stale
//! read without the answers' fence, and `grid_full` finds it without the
//! seal).
//!
//! # Sequential and eventual reads (§3.6)
//!
//! A sequentially consistent read asks a replica for at least the highest
//! index its client wrote or read (`ReadAt::AtLeast`); an eventually
//! consistent read asks for nothing (`ReadAt::AtLeast` of `None`). Neither
//! touches an acceptor.

use std::collections::{BTreeMap, BTreeSet};

use crate::membership::{AcceptorConfig, Avoided, QuorumSystem, ReaderId};
use crate::types::{Ballot, Slot};

/// The **read basis** (#260): the configuration a quorum read is judged
/// over, the ballot it is bound to, and the fence of the leadership that
/// put it in force — everything a Phase 1 of that ballot could have found
/// chosen under an earlier configuration sits at or below the fence.
///
/// On a matchmaker deployment a node's *belief* moves on a `Prepare`, a
/// campaign that may never finish, while an older configuration in `H_b`
/// still holds slots the new one's quorums never voted. A read judged over
/// such a belief misses them (the #260 witness: a slot chosen by `{0}` under
/// `q2 = 1`, a read served by `{2, 3}` of the campaign's majority). A basis
/// is therefore learned only from a leadership that **won** its ballot — its
/// own election, or its beat — and a read served under it covers
/// `max(watermark, fence)`: the fence for what earlier configurations
/// chose, the row's watermark for what this ballot chose. On plain
/// Multi-Paxos the basis is the static configuration with no fence.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadBasis<Id> {
    /// The configuration reads are judged over.
    pub(crate) config: AcceptorConfig<Id>,
    /// The ballot `config` is bound to: an answer naming a higher one is
    /// not counted.
    pub since: Ballot,
    /// The winning leadership's fence (`None`: nothing below it).
    pub fence: Option<Slot>,
}

impl<Id> ReadBasis<Id> {
    /// A basis: `config` bound to the won ballot `since`, with the fence of
    /// that leadership.
    #[must_use]
    pub fn new(config: AcceptorConfig<Id>, since: Ballot, fence: Option<Slot>) -> Self {
        Self {
            config,
            since,
            fence,
        }
    }

    /// The configuration reads are judged over.
    #[must_use]
    pub fn config(&self) -> &AcceptorConfig<Id> {
        &self.config
    }
}

/// What folding a [`crate::Message::PreReadAck`] did to a round.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PreReadFold {
    /// No round open at that token, or the sender already answered.
    Ignored,
    /// The answer was counted toward the round's row.
    Counted,
    /// The answer named a ballot above the round's basis: it is not counted,
    /// and the rest of the row can still answer whole.
    Refused,
    /// The answer named a ballot above the round's basis, and the rest of
    /// the row holds no quorum: the round is abandoned.
    Superseded,
}

/// What asking for a read did ([`crate::reader::Reader::read`]). The token
/// `ctx` is the driver's, and the reader expires a read on its own clock,
/// so a driver cannot always know that a token is still open: a token in
/// use is a result, never a panic.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadOpen {
    /// The read is open: a replica surfaces its [`ReadState`] once it
    /// executed the read index.
    Opened,
    /// A read is already open at this token: nothing changed. The driver
    /// waits for that read's answer or uses another token.
    TokenInUse,
}

/// One round of `PreRead`s in flight: the row it was addressed to, the
/// configuration it is judged over, and the watermarks folded so far.
#[derive(Clone, Debug)]
pub struct QuorumRead<Id> {
    /// The round's token, echoed by each answer.
    ctx: u64,
    /// The row this round was addressed to ([`AcceptorConfig::row_of`]);
    /// `None` when the quorum system names no row.
    row: Option<usize>,
    /// The configuration of the basis: snapshotted, as a round of Phase 2
    /// records its column, so a basis that moves under the round cannot
    /// change what quorum it needs.
    config: AcceptorConfig<Id>,
    /// The ballot of the basis; an answer naming a higher one is not
    /// counted.
    since: Ballot,
    /// The basis's fence ([`ReadBasis::fence`]): the read index is at
    /// least this.
    fence: Option<Slot>,
    /// The watermark each answering acceptor reported.
    watermarks: BTreeMap<Id, Option<Slot>>,
    /// The acceptors whose answer named a ballot above the basis. None of
    /// them is counted, whatever else it answers.
    refused: BTreeSet<Id>,
    /// The tick of its oldest read, for TTL garbage collection.
    created_tick: u64,
    /// The tick of its last sign of life ([`QuorumReads::renew`]), else of its
    /// oldest read. Its window runs from here.
    alive_tick: u64,
    /// The tick the round was opened on.
    opened_tick: u64,
}

impl<Id: Copy + Ord> QuorumRead<Id> {
    /// The round's token.
    #[must_use]
    pub fn ctx(&self) -> u64 {
        self.ctx
    }

    /// The row this round was addressed to (`None`: no row). It is a row of
    /// [`QuorumRead::config`]: `AcceptorConfig::read_row` chose it at open,
    /// and neither field changes after.
    #[must_use]
    pub fn row(&self) -> Option<usize> {
        self.row
    }

    /// The configuration the round is judged over.
    #[must_use]
    pub fn config(&self) -> &AcceptorConfig<Id> {
        &self.config
    }

    /// The ballot of the basis the round reads on.
    #[must_use]
    pub fn since(&self) -> Ballot {
        self.since
    }

    /// The fence of the basis the round reads on: the read index is at
    /// least this.
    #[must_use]
    pub fn fence(&self) -> Option<Slot> {
        self.fence
    }

    /// The acceptors that have answered, with the watermark each reported.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn watermarks(&self) -> &BTreeMap<Id, Option<Slot>> {
        // The row guard's read-back: every counted watermark is the row's.
        assert!(
            self.watermarks
                .keys()
                .all(|id| self.config.is_phase1_addressee(*id, self.row)),
            "every counted watermark comes from the read's row"
        );
        &self.watermarks
    }

    /// The acceptors whose answer named a ballot above the basis: none of
    /// them is counted.
    #[must_use]
    pub fn refused(&self) -> &BTreeSet<Id> {
        &self.refused
    }

    /// The maximum watermark over the answers so far.
    fn max_watermark(&self) -> Option<Slot> {
        let max = self.watermarks.values().copied().flatten().max();
        assert!(
            self.watermarks.values().all(|w| *w <= max),
            "the read index covers every watermark the row reported"
        );
        max
    }
}

/// A round whose row answered whole (`QuorumReads::take_whole`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WholeRound {
    /// The round's token.
    pub ctx: u64,
    /// The read index: the maximum of the row's watermarks and of the
    /// basis's fence.
    pub index: Option<Slot>,
    /// The ballot of the basis the round read on.
    pub since: Ballot,
}

/// The tally of a reader: every round of `PreRead`s it has open, in creation
/// order. Generic over the acceptor identity like every tally in the crate.
#[derive(Clone, Debug)]
pub struct QuorumReads<Id> {
    reads: Vec<QuorumRead<Id>>,
}

impl<Id> Default for QuorumReads<Id> {
    fn default() -> Self {
        Self { reads: Vec::new() }
    }
}

impl<Id: Copy + Ord> QuorumReads<Id> {
    /// No round open.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The open rounds, in creation order.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn pending(&self) -> &[QuorumRead<Id>] {
        // Every token is opened at most once.
        assert!(
            self.reads
                .iter()
                .enumerate()
                .all(|(i, r)| self.reads[..i].iter().all(|o| o.ctx != r.ctx)),
            "a read token is open at most once"
        );
        &self.reads
    }

    /// Whether no round is open.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.reads.is_empty()
    }

    /// Open a round at `ctx` over the basis's configuration. The round asks
    /// one row: the one the caller chose, or the default
    /// [`AcceptorConfig::row_of`] derives for `ctx` when the configuration
    /// lacks it, past the rows that the acceptors of `avoided` stop
    /// ([`AcceptorConfig::read_row`]); a grid with full columns reads one row,
    /// any other system the whole membership. `created_tick` is the tick of the
    /// oldest read of the round, and `opened_tick` is now. Returns the
    /// addressees the caller sends `PreRead` to.
    ///
    /// `None`, with nothing changed, when a round is already open at `ctx`.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    pub(crate) fn open(
        &mut self,
        ctx: u64,
        row: Option<usize>,
        basis: ReadBasis<Id>,
        avoided: &Avoided<Id>,
        created_tick: u64,
        opened_tick: u64,
    ) -> Option<Vec<Id>> {
        if self.is_open(ctx) {
            return None;
        }
        let ReadBasis {
            config,
            since,
            fence,
        } = basis;
        let row = config.read_row(ctx, row, avoided);
        assert!(
            row.is_some() == matches!(config.quorum_system(), QuorumSystem::Grid { .. }),
            "a read names a row exactly under a grid"
        );
        let addressees = config.phase1_addressees(row);
        let open = self.reads.len();
        self.reads.push(QuorumRead {
            ctx,
            row,
            config,
            since,
            fence,
            watermarks: BTreeMap::new(),
            refused: BTreeSet::new(),
            created_tick,
            alive_tick: created_tick,
            opened_tick,
        });
        assert!(
            self.reads.len() == open + 1,
            "opening adds exactly one round"
        );
        assert!(!addressees.is_empty(), "a round asks at least one acceptor");
        Some(addressees)
    }

    /// The acceptors that left a round with no answer for `ticks` ticks or
    /// more at `now`. An acceptor that answered some round at a tick
    /// (`answered`) is excused for each round opened up to that tick: one lost
    /// message is no silence.
    pub(crate) fn unanswered(
        &self,
        now: u64,
        ticks: u64,
        answered: &BTreeMap<Id, u64>,
    ) -> BTreeSet<Id> {
        let late = self.reads.iter();
        let late = late.filter(|read| now.saturating_sub(read.opened_tick) >= ticks);
        late.flat_map(|read| {
            let asked = read.config.phase1_addressees(read.row).into_iter();
            asked.filter(|id| {
                let excused = answered
                    .get(id)
                    .is_some_and(|tick| *tick >= read.opened_tick);
                !excused && !read.watermarks.contains_key(id) && !read.refused.contains(id)
            })
        })
        .collect()
    }

    /// The rounds that no quorum answered for `period` ticks at `now`, and for
    /// each `period` ticks after that: each one once. `now` is past the tick
    /// that opened each round.
    pub(crate) fn overdue(&self, now: u64, period: u64) -> Vec<u64> {
        let age = |read: &QuorumRead<Id>| now.saturating_sub(read.created_tick);
        let overdue = |read: &&QuorumRead<Id>| age(read) % period == 0;
        self.reads.iter().filter(overdue).map(|r| r.ctx).collect()
    }

    /// Whether a round is open at the token `ctx`.
    #[must_use]
    pub(crate) fn is_open(&self, ctx: u64) -> bool {
        self.reads.iter().any(|r| r.ctx == ctx)
    }

    /// Fold `from`'s watermark into the round at `ctx`. The row guard is
    /// the tally's own, as the Phase-2 column guard is
    /// ([`crate::proposer::Rounds::fold_accepted_in`]): an answer from
    /// outside the round's row ([`AcceptorConfig::is_phase1_addressee`]) is
    /// ignored before anything else, so it can neither be counted nor
    /// abandon the round. A sender already counted is ignored. `fence` is
    /// the read fence the answer named (the sender's promise or belief
    /// ballot, the higher one; `None` on a plain deployment): one above the
    /// round's basis is a refusal, since a newer leadership may have chosen a
    /// write whose column the row asked need not meet. The round stays open
    /// while the acceptors of the row that did not refuse hold a Phase-1
    /// quorum, and is abandoned when they do not. A refusal also takes back
    /// an answer that the sender gave before.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    pub(crate) fn fold(
        &mut self,
        ctx: u64,
        from: Id,
        watermark: Option<Slot>,
        fence: Option<Ballot>,
    ) -> PreReadFold {
        let Some(position) = self.reads.iter().position(|r| r.ctx == ctx) else {
            return PreReadFold::Ignored;
        };
        let read = &self.reads[position];
        if !read.config.is_phase1_addressee(from, read.row) {
            return PreReadFold::Ignored;
        }
        let above = fence.is_some_and(|fence| read.since < fence);
        let read = &mut self.reads[position];
        if above {
            read.refused.insert(from);
            read.watermarks.remove(&from);
            let rest: BTreeSet<Id> = read
                .config
                .phase1_addressees(read.row)
                .into_iter()
                .filter(|id| !read.refused.contains(id))
                .collect();
            if read.config.has_phase1_quorum_in(&rest, read.row) {
                return PreReadFold::Refused;
            }
            self.reads.remove(position);
            assert!(!self.is_open(ctx), "a superseded round is closed");
            return PreReadFold::Superseded;
        }
        if read.watermarks.contains_key(&from) || read.refused.contains(&from) {
            return PreReadFold::Ignored;
        }
        read.watermarks.insert(from, watermark);
        assert!(
            read.watermarks.get(&from) == Some(&watermark),
            "a counted watermark is the one reported"
        );
        PreReadFold::Counted
    }

    /// Take every round whose row is whole (a Phase-1 quorum of its
    /// configuration **in its row**), in creation order: each leaves the
    /// tally with its read index, the maximum watermark raised to its
    /// basis's fence.
    ///
    /// # Panics
    ///
    /// If a vote behind a whole row came from outside the round's row:
    /// [`QuorumReads::fold`]'s row guard refuses any other sender, restated
    /// here so the quorum predicate is never fed an id that is not one of
    /// the row's.
    pub(crate) fn take_whole(&mut self) -> Vec<WholeRound> {
        let mut whole = Vec::new();
        self.reads.retain(|read| {
            let answered: BTreeSet<Id> = read.watermarks.keys().copied().collect();
            if !read.config.has_phase1_quorum_in(&answered, read.row) {
                return true;
            }
            assert!(
                answered
                    .iter()
                    .all(|id| read.config.is_phase1_addressee(*id, read.row)),
                "every watermark behind a quorum read comes from the read's row"
            );
            assert!(
                read.refused.is_disjoint(&answered),
                "a refusal is never counted"
            );
            probe!(
                sometimes,
                !read.refused.is_empty(),
                "quorum read: a round is whole without an acceptor that refused it"
            );
            let max = read.max_watermark();
            // The basis's fence stands for every earlier configuration the
            // row cannot speak for (#260): the read waits on both.
            probe!(
                sometimes,
                read.fence > max,
                "quorum read: a read waits on its basis fence above the row's watermark"
            );
            let index = max.max(read.fence);
            assert!(index >= read.fence, "a read index covers its basis's fence");
            whole.push(WholeRound {
                ctx: read.ctx,
                index,
                since: read.since,
            });
            false
        });
        assert!(
            whole.iter().all(|w| !self.is_open(w.ctx)),
            "a whole round leaves the tally"
        );
        whole
    }

    /// An acceptor works on the round at the token `ctx`: its window starts again
    /// at `now`.
    pub(crate) fn renew(&mut self, ctx: u64, now: u64) {
        for read in self.reads.iter_mut().filter(|read| read.ctx == ctx) {
            read.alive_tick = now;
        }
    }

    /// Drop every round with no sign of life for `ttl` ticks at `now` (a row that
    /// never answered whole), and return their tokens. The round carries no
    /// durable obligation, and the driver owns the client reply.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    pub(crate) fn expire(&mut self, now: u64, ttl: u64) -> Vec<u64> {
        let mut gone = Vec::new();
        self.reads.retain(|r| {
            let keep = now.saturating_sub(r.alive_tick) <= ttl;
            if !keep {
                gone.push(r.ctx);
            }
            keep
        });
        assert!(
            self.reads
                .iter()
                .all(|r| now.saturating_sub(r.alive_tick) <= ttl && r.alive_tick <= now),
            "no round outlives its window, and none was opened in the future"
        );
        gone
    }
}

/// One read a replica holds until it executed the read index.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Held {
    read: ReadState,
    /// Tick the read arrived on, for TTL garbage collection.
    created_tick: u64,
    /// A linearizable read: its index may be an orphan vote that a leader
    /// fills. A sequential read asks for an index its client saw served.
    linearizable: bool,
}

/// The reads a replica holds (`Read<x, i>`, §3.4): each waits until the
/// replica executed its index, then surfaces once as a [`ReadState`]. A
/// read that the replica never reaches expires silently; the client asks
/// again.
#[derive(Clone, Debug, Default)]
pub struct HeldReads {
    held: Vec<Held>,
    /// The reads served and not yet taken by the driver.
    served: Vec<ReadState>,
}

impl HeldReads {
    /// No read held.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Hold the reads `ctxs` of `reader` at `index`. A read already held
    /// at the same reader, token and index is not held twice; the same
    /// token at another index is another read.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    pub(crate) fn hold(
        &mut self,
        reader: ReaderId,
        ctxs: &[u64],
        index: Option<Slot>,
        linearizable: bool,
        now: u64,
    ) {
        for &ctx in ctxs {
            if self
                .held
                .iter()
                .any(|h| h.read.reader == reader && h.read.ctx == ctx && h.read.index == index)
            {
                continue;
            }
            self.held.push(Held {
                read: ReadState { reader, ctx, index },
                created_tick: now,
                linearizable,
            });
        }
        assert!(
            ctxs.iter()
                .all(|ctx| self.held.iter().any(|h| h.read.reader == reader
                    && h.read.ctx == *ctx
                    && h.read.index == index)),
            "every read asked is held"
        );
    }

    /// Serve every held read whose index `covered` (the replica's answer,
    /// "executed at or past this index") lets through: it leaves the held
    /// reads and joins [`HeldReads::served`], in arrival order.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    pub(crate) fn serve(&mut self, covered: impl Fn(Option<Slot>) -> bool) {
        let before = self.held.len() + self.served.len();
        let served = &mut self.served;
        self.held.retain(|h| {
            if covered(h.read.index) {
                served.push(h.read);
                false
            } else {
                true
            }
        });
        assert!(
            self.held.len() + self.served.len() == before,
            "serving moves reads, it drops none"
        );
    }

    /// The reads held, in arrival order.
    #[must_use]
    pub fn pending(&self) -> Vec<ReadState> {
        self.held.iter().map(|h| h.read).collect()
    }

    /// The highest index a held linearizable read waits on.
    #[must_use]
    pub(crate) fn highest(&self) -> Option<Slot> {
        self.held
            .iter()
            .filter(|h| h.linearizable)
            .filter_map(|h| h.read.index)
            .max()
    }

    /// The reads served since the last [`HeldReads::clear_served`], in the
    /// order they were served: what a deployment's `Ready` surfaces.
    #[must_use]
    pub fn served(&self) -> &[ReadState] {
        &self.served
    }

    /// Forget the served reads: the driver took them with its batch.
    pub fn clear_served(&mut self) {
        self.served.clear();
    }

    /// Drop every held read older than `ttl` ticks at `now`.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    pub fn expire(&mut self, now: u64, ttl: u64) {
        let before = self.held.len();
        self.held
            .retain(|h| now.saturating_sub(h.created_tick) <= ttl);
        probe!(
            sometimes,
            self.held.len() < before,
            "quorum read: a replica drops a read that outlived its window"
        );
        assert!(
            self.held
                .iter()
                .all(|h| now.saturating_sub(h.created_tick) <= ttl),
            "no held read outlives its window"
        );
    }
}

/// A served read, surfaced via [`crate::Ready::read_states`] or
/// [`crate::replica_node::ReplicaReady::read_states`]: the replica executed
/// the read index by the time it surfaced. The driver answers the reader
/// from the replica's log ([`crate::ColocatedNode::read_log`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadState {
    /// The reader that asked.
    pub reader: ReaderId,
    /// The reader's correlation token.
    pub ctx: u64,
    /// The read index (`None` = empty prefix). The replica's chosen index
    /// is at or past it when it surfaces.
    pub index: Option<Slot>,
}

#[cfg(test)]
mod tests;
