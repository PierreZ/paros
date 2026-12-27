//! The **replica**: the chosen log, its application order, and the journal
//! state machine folded over it — and nothing else.
//!
//! A replica consumes one kind of fact — *slot `s` chose value `v`* — and
//! turns it into the contiguous applied prefix, never caring *why* a value
//! was chosen (an accept quorum this node counted, a `Commit` off the wire, a
//! catch-up replay). It owns:
//!
//! - the **chosen set** (the slots it knows chosen) and the durable
//!   **chosen index** (the commit index: every slot at or below it is chosen
//!   and applied in order);
//! - the contiguous **walk** (`Replica::advance`) that surfaces newly
//!   applied entries, bounded per batch;
//! - the **journal fold** (#204): the [`JournalState`] of the journal the log
//!   carries, judged at apply in slot order
//!   ([`crate::journal::state`]) — the state at the retention floor (the
//!   `base`, sealed durably when truncation drops the slots it was folded
//!   from and carried by a trim-point jump), the state at the fold's head,
//!   the [`Outcome`] of every retained slot (what a driver answers the call
//!   that proposed it from), and the **positions index** (where each
//!   accepted write's records sit) a read and a retry are answered from;
//! - the **journal read** (`Replica::read`): the records from a position
//!   up, served from the fold's head.
//!
//! "Applied" here names the walk and the fold, not an application: paros runs
//! no user application (#186, #204), one journal-control state machine per
//! journal, and a slot is applied the moment the walk moves the prefix over
//! it.
//!
//! **The fold is contiguous or it stops.** Every slot's outcome depends on
//! every slot before it, so the fold never steps over a slot it does not
//! hold: a faulty record inside the chosen prefix (a boot read it back
//! damaged, CTRL Stage 8) stops the fold there, and the walk is *held* until
//! the record heals (`Replica::learn`) or a trim-point jump carries the
//! state past it (`Replica::trim_to`). Walking past the hole used to
//! decide a #94 duplicate of the missing identity as its first application
//! (seed 16921589310752617664); with the journal fold it would judge every
//! later write against the wrong next position.
//!
//! **The learned log.** The replica holds no command. It reads the command
//! chosen at a slot through a port, [`ChosenLog`], that the deployment hands
//! it on each call: the learned log (`replica/learned.rs`) that a
//! `ReplicaNode` and the replica half of a `ColocatedNode` each keep
//! (Compartmentalized Paxos §3.3: a replica learns). A node also keeps the
//! acceptor's record of each learn (`node/learn.rs`), so it holds each
//! retained command two times.
//!
//! It knows nothing about ballots, promises, leadership, quorums or the
//! network. Durable changes are emitted as [`WriteOp`]s into the caller's
//! batch.
//!
//! Hard `assert!`s throughout (the crate's `AGENTS.md`, *Hard `assert!` only*).

pub(crate) mod catch_up;
pub(crate) mod learned;
pub(crate) mod report;
pub(crate) mod window;

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::contract::reply::{Reply, ResultBatch};
use crate::contract::write::WriteOp;
use crate::journal::state::{Executed, JournalState, JournalView, Outcome};
use crate::journal::{ClientId, Command, Entry, Request, Seq};
use crate::membership::UnbatcherId;
use crate::replica::catch_up::held_points::HeldPoints;
use crate::types::{Ballot, NodeId, Slot, Value};

use crate::contract::limits::APPLY_BATCH;

/// The port through which the [`Replica`] reads the command of a slot it
/// knows chosen (see the module doc): the store of records the deployment
/// keeps. A role must not read another role, so the replica sees this
/// trait, never the acceptor.
pub trait ChosenLog {
    /// The record this store holds at `slot`: the ballot it was accepted or
    /// learned at, and its command. At a slot the replica knows chosen, the
    /// command is the chosen one.
    fn record(&self, slot: Slot) -> Option<(Ballot, &Command)>;

    /// Whether a driver can read the record of `slot`, a retained slot below
    /// the window, from its disk. Not one that this store holds: a record
    /// learned again can be there before its write is durable. And not one that
    /// the store knows damaged.
    fn on_disk(&self, slot: Slot) -> bool {
        self.record(slot).is_none()
    }
}

impl ChosenLog for BTreeMap<Slot, (Ballot, Command)> {
    fn record(&self, slot: Slot) -> Option<(Ballot, &Command)> {
        self.get(&slot).map(|(ballot, command)| (*ballot, command))
    }
}

/// A log beside the records that a driver read from disk for one journal read.
pub(crate) struct WithRecalled<'a, L: ?Sized> {
    pub(crate) log: &'a L,
    pub(crate) recalled: &'a BTreeMap<Slot, (Ballot, Command)>,
}

impl<L: ChosenLog + ?Sized> ChosenLog for WithRecalled<'_, L> {
    fn record(&self, slot: Slot) -> Option<(Ballot, &Command)> {
        let held = self.log.record(slot);
        held.or_else(|| self.recalled.record(slot))
    }

    fn on_disk(&self, slot: Slot) -> bool {
        self.log.on_disk(slot) && self.recalled.on_disk(slot)
    }
}

/// The command `log` holds at `slot`, a slot the replica knows chosen.
///
/// # Panics
///
/// If `log` holds no record there: the deployment broke the coupling of a
/// chosen slot and its record.
fn chosen_command<L: ChosenLog + ?Sized>(log: &L, slot: Slot) -> (Ballot, &Command) {
    log.record(slot)
        .expect("a slot known chosen holds its record in the chosen log")
}

/// The answer to a journal read (`Replica::read`, #204).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LogRead {
    /// The read started below `first_seq`: those records are gone, and the
    /// view names where the journal now starts.
    Truncated(JournalView),
    /// A page of records.
    Page(LogPage),
    /// The read starts at a position the journal at this fold's head still
    /// counts (at or past its `first_seq`) but that lies below this replica's
    /// floor: the record is gone from here, not from the journal. Only a
    /// replica whose floor rose before its fold reached the truncation that
    /// let it rise answers this — one that jumped to a peer's trim point
    /// (`Replica::trim_to`) or rebooted onto a fold stopped at a hole —
    /// typically only until its fold catches up. The reader asks elsewhere: the
    /// driver answers it unserved, never `Truncated` (the journal still has
    /// the record) and never a page (this replica cannot produce it).
    NotHeld,
    /// The page needs a record below the window, which is only on disk. The
    /// driver reads these slots in order, one at least, and asks again with
    /// their records and those that it read before (`read_log_with`), until it
    /// gets the page. A page is never short because a record is on disk: a
    /// reader takes a short page for the end of the journal.
    OnDisk(Vec<Slot>),
}

/// One page of a journal read (`Replica::read`): the records at
/// `[from, from + records.len())`, in order, and the state they were served
/// from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogPage {
    /// The first record's position (the read's `from_seq`).
    pub(crate) from: Seq,
    /// The records, dense from `from`.
    pub records: Vec<Value>,
    /// The journal view at the fold's head the page was served from: its
    /// `next_seq` is the committed end, its leader uuid the current leader —
    /// how every tailer learns the leader changed, in-band.
    pub state: JournalView,
}

impl LogPage {
    /// Where the next read starts.
    #[must_use]
    ///
    /// # Panics
    ///
    /// If the page runs past the position space (a programmer error).
    pub fn next(&self) -> Seq {
        let len = self.records.len() as u64;
        assert!(
            self.from.0.checked_add(len).is_some(),
            "a page ends inside the position space"
        );
        let next = Seq(self.from.0 + len);
        assert!(next >= self.from, "a page never ends before it starts");
        next
    }
}

/// One slot that the apply walk moved over in a batch: what
/// [`crate::Ready::committed`] and [`ReplicaReady::committed`](crate::replica_node::ReplicaReady::committed)
/// give the driver. `outcomes` holds one verdict for each request of the
/// slot's batch, in batch order, and none for a `Noop`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Committed {
    /// The chosen slot.
    pub slot: Slot,
    /// The ballot of this process's record of the slot when the walk
    /// applied it.
    pub ballot: Ballot,
    /// The chosen command.
    pub command: Command,
    /// The verdict of the journal on each request of the command
    /// (`JournalState::apply`), in batch order: the answer to its client.
    pub outcomes: Vec<Outcome>,
}

/// The results of one applied slot (Compartmentalized Paxos §3.3): a
/// [`Reply`] for each request of a client that ran or repeated, in batch
/// order. A stale request gets none, and a request of no client is answered
/// by its proposer from the walk.
///
/// # Panics
///
/// If the slot's verdicts do not match its requests one for one: a
/// programmer error.
#[must_use]
pub fn replies_of(committed: &Committed) -> Vec<Reply> {
    replies(committed, Answers::Every)
}

/// The requests of an applied slot that one replica answers (frankenpaxos
/// `Replica.executeCommand`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Answers {
    /// Every request that did not come stale: the slot's replier.
    Every,
    /// Only the copies of a request that ran before ([`Outcome::Repeat`]):
    /// each other replica of the tier.
    Copies,
}

/// The replies to the requests of `committed` that `answers` names.
fn replies(committed: &Committed, answers: Answers) -> Vec<Reply> {
    let requests = committed.command.requests();
    assert!(
        requests.len() == committed.outcomes.len(),
        "each request of an applied slot has one verdict"
    );
    let replies: Vec<Reply> = requests
        .iter()
        .zip(&committed.outcomes)
        .filter(|(request, _)| request.client.is_set())
        .filter_map(|(request, outcome)| {
            let outcome = match outcome {
                Outcome::Stale => return None,
                Outcome::Repeat(first) => (**first).clone(),
                _ if answers == Answers::Copies => return None,
                outcome => outcome.clone(),
            };
            Some(Reply {
                client: request.client,
                id: request.id,
                reply_to: request.reply_to.clone(),
                slot: committed.slot,
                outcome,
            })
        })
        .collect();
    assert!(
        replies.len() <= requests.len(),
        "a slot answers each request at most once"
    );
    replies
}

/// A replica's turn over the unbatchers (§4.2): each result batch goes to
/// the next one. frankenpaxos picks one at random; a turn spreads the load
/// the same way with no RNG in the core.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct UnbatcherTurn {
    next: u64,
}

impl UnbatcherTurn {
    /// The result batch of `committed` for the requests that `answers`
    /// names, routed to the next of `unbatcher_count` unbatchers (none when
    /// the count is zero), or `None` when it answers nobody.
    pub(crate) fn batch(
        &mut self,
        committed: &Committed,
        answers: Answers,
        unbatcher_count: usize,
    ) -> Option<ResultBatch> {
        let replies = replies(committed, answers);
        if replies.is_empty() {
            return None;
        }
        let unbatcher = (unbatcher_count > 0).then(|| {
            let count = u64::try_from(unbatcher_count).expect("a count fits in u64");
            let id = UnbatcherId(self.next % count);
            self.next = self.next.wrapping_add(1);
            id
        });
        Some(ResultBatch {
            unbatcher,
            slot: committed.slot,
            replies,
        })
    }
}

/// One retained accepted write, a row of the positions index
/// ([`Replica::accepted`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Accepted {
    /// Its first record's position: the journal's next one before it.
    seq: Seq,
    /// The slot that decided it.
    slot: Slot,
    /// Its place in the slot's batch.
    place: usize,
}

/// The lowest position that a retry in `command` reads, where `before` is the
/// journal state before its slot. `None` when the slot holds no retry.
///
/// A write at or past the journal's position then (accepted, or refused
/// ahead) is held at its own slot or above, never below it. `before` has the
/// lowest first position of the batch, so a write that a `Truncate` earlier in
/// the batch ruled out still counts: a compaction only keeps more. A write
/// under the unset uuid is never compared with a retained record.
fn lowest_retry(command: &Command, before: &JournalState) -> Option<Seq> {
    let writes = command.requests().iter().filter_map(Request::write);
    writes
        .filter(|entry| entry.leader.is_set())
        .map(|entry| entry.seq)
        .filter(|seq| (before.first_seq..before.next_seq).contains(seq))
        .min()
}

/// The replica: chosen log, applied prefix, journal fold. See the module doc.
#[derive(Clone, Debug)]
pub struct Replica {
    /// Every slot this node knows chosen, contiguous or not. The commands
    /// are in the deployment's [`ChosenLog`].
    chosen: BTreeSet<Slot>,
    /// Highest contiguous chosen slot (the commit index), or `None` when
    /// nothing is chosen yet. Durable ([`WriteOp::SetChosenIndex`]).
    chosen_index: Option<Slot>,
    /// The walk released one bounded chunk and the next slot is already
    /// chosen: a deferred continuation the caller resumes after its batch.
    advance_pending: bool,
    /// The slot [`Replica::base`] was folded up to: the retention floor.
    floor: Slot,
    /// The journal state after every slot below `floor` — sealed durably
    /// with each truncation, carried by a trim-point jump.
    base: JournalState,
    /// The trim points at or below the floor that learners gather.
    held_points: HeldPoints,
    /// The first slot the fold has not applied: at or below the first
    /// unchosen slot, and below it only at a hole (a slot of the prefix whose
    /// value this node does not hold).
    folded: Slot,
    /// The journal state after every slot below `folded`.
    state: JournalState,
    /// The state after each retained slot that moved its leader, its term or
    /// its first position, with no client table ([`JournalState::scalars`]).
    /// A slot that only accepted writes has none: the next position at a slot
    /// comes from `accepted` ([`Replica::state_at`]). The table at a new floor
    /// comes from the base and the outcomes ([`Replica::base_at`]).
    history: BTreeMap<Slot, JournalState>,
    /// The outcomes of every retained folded slot that did more than accept
    /// each write of its batch: one for each request, in batch order. The other
    /// slots are in `accepted` ([`Replica::outcomes_at`]).
    outcomes: BTreeMap<Slot, Vec<Outcome>>,
    /// The positions index: every retained accepted write. It ascends by
    /// position, and by slot and place too. The writes are dense: each one ends
    /// where the next one starts, and the last one at the head's `next_seq`.
    /// It has one row for each write, so a row is small.
    accepted: VecDeque<Accepted>,
    /// The retained slots with a retry: a write under a uuid at a position
    /// that a slot below may hold, which the fold compares with the record
    /// there. Each has the lowest position that its retries read, so a
    /// compaction keeps those records ([`Replica::kept_from`]) and reads no
    /// command to find them.
    retries: BTreeMap<Slot, Seq>,
    /// The first slot whose record is in memory ([`Replica::window`]).
    window: Slot,
    /// The client table after every slot below the window, once the window is
    /// above the floor. At the floor it is the base's.
    aged: Option<BTreeMap<ClientId, Executed>>,
    /// The slots below the window that the fold waits for, with those it got
    /// already. Empty while the fold does not wait.
    fold_reads: BTreeSet<Slot>,
    /// The first slot at or above the fold that is not held chosen.
    held_to: Slot,
    /// The truncation that waits for records below the window.
    cut: Option<window::Cut>,
    /// A `Truncate` was folded since the last walk: the caller compacts to
    /// [`Replica::compaction_target`] after it.
    truncate_due: bool,
    /// The last walk handed a folded `Truncate` to the caller: the caller's
    /// compaction is judged by [`Replica::assert_compacted`] (#342).
    compaction_due: bool,
    /// Newly applied entries, in order,
    /// for the caller's `Ready` batch. The ballot is the one the caller's
    /// record of the slot held when the walk applied it. The ballot and the
    /// verdict ride with the slot because a `Truncate` folded later in the
    /// same walk may compact the slot — its record and its
    /// [`Replica::outcomes_at`] — before the caller reports it.
    committed: Vec<Committed>,
    /// The most slots one walk releases (#338): a node tunable in
    /// `1..=APPLY_BATCH`, the constant by default
    /// ([`Replica::set_apply_page`]).
    apply_page: usize,
}

impl Replica {
    /// Rebuild the replica from what a boot scan read back: the durable
    /// chosen index, the retention floor and the journal state sealed at it,
    /// and the retained accepted log (every record at or below the chosen
    /// index carries the chosen value — the P2c chain).
    ///
    /// The fold starts from the sealed state at the floor and replays the
    /// retained chosen records in slot order, stopping at the first one the
    /// scan could not read (a faulty record): a restarted node reaches
    /// exactly the state a node that never restarted holds. When the scan kept
    /// only the records from `window` on in memory, the fold waits for the
    /// older ones from the start ([`window`]). When the replay
    /// passes a truncation whose cut the crash lost, the first walk cuts the
    /// log.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub(crate) fn from_boot(
        chosen_index: Option<Slot>,
        floor: Slot,
        sealed: JournalState,
        log: &learned::LearnedLog,
        window: Slot,
    ) -> Self {
        // The boot scan read each slot below the window, and kept no value.
        let old = (floor.0..window.0).map(Slot);
        let old = old.filter(|slot| !log.faulty().contains(slot));
        let kept = log.records().keys().copied();
        let chosen: BTreeSet<Slot> = old
            .chain(kept.filter(|slot| chosen_index.is_some_and(|ci| *slot <= ci)))
            .collect();
        let mut replica = Self {
            chosen,
            chosen_index,
            advance_pending: false,
            floor,
            base: sealed.clone(),
            held_points: HeldPoints::default(),
            folded: floor,
            state: sealed,
            history: BTreeMap::new(),
            outcomes: BTreeMap::new(),
            retries: BTreeMap::new(),
            window,
            held_to: floor,
            aged: None,
            fold_reads: BTreeSet::new(),
            cut: None,
            accepted: VecDeque::new(),
            truncate_due: false,
            compaction_due: false,
            committed: Vec::new(),
            apply_page: APPLY_BATCH,
        };
        replica.extend_held();
        replica.refold(log);
        // A truncation that waited for old records did not land before the
        // restart: the next walk cuts the log.
        replica.compaction_due = std::mem::take(&mut replica.truncate_due)
            && replica
                .compaction_target(log)
                .is_some_and(|target| target >= floor);
        // The boot read-back of the walk's durable writes: everything the
        // chosen index covers is chosen, and the fold lands between the
        // sealed floor and the first unchosen slot.
        assert!(
            replica.chosen.last().copied() <= chosen_index,
            "a boot rebuild holds no chosen slot past the chosen index"
        );
        assert!(
            replica.folded >= floor,
            "a boot fold starts at the sealed floor"
        );
        assert!(
            replica.folded <= replica.first_unchosen(),
            "a boot fold never passes the chosen prefix"
        );
        assert!(
            replica.committed.is_empty(),
            "a boot rebuild surfaces nothing"
        );
        replica
    }

    /// The replica's own cross-field invariants against the retention floor
    /// `floor` (the caller's compaction floor, handed in as data).
    ///
    /// # Panics
    ///
    /// Panics when a replica invariant is broken: a programmer error, never
    /// an operating condition.
    pub(crate) fn assert_invariants(&self, floor: Slot) {
        // The apply page stays inside its tunable range (#338).
        assert!(self.apply_page > 0, "an apply page is never empty");
        assert!(
            self.apply_page <= APPLY_BATCH,
            "an apply page never exceeds its ceiling"
        );
        // A chosen first-unchosen slot is legal only as the explicit bounded
        // continuation left by the walk, or while the fold waits for an old
        // record — an iff, split into its two directions so a violation names
        // the side that broke.
        assert!(
            self.advance_pending
                || self.fold_waits()
                || !self.chosen.contains(&self.first_unchosen()),
            "a chosen first-unchosen slot has a deferred prefix continuation"
        );
        if self.advance_pending {
            assert!(
                !self.fold_waits() && self.chosen.contains(&self.first_unchosen()),
                "a deferred prefix continuation names a chosen first-unchosen slot"
            );
        }
        assert!(
            self.chosen.first().is_none_or(|s| *s >= floor),
            "no chosen record survives below the compaction floor"
        );
        assert!(
            self.floor == floor,
            "the journal fold's base sits at the compaction floor"
        );
        assert!(
            self.floor <= self.folded,
            "the journal fold lies at or above the floor"
        );
        assert!(
            self.folded <= self.first_unchosen(),
            "the journal fold lies at or below the first unchosen slot"
        );
        self.assert_window_invariants();
        assert!(
            self.folded == self.first_unchosen()
                || self.fold_waits()
                || !self.chosen.contains(&self.folded),
            "the journal fold stops only at a slot it does not hold"
        );
        assert!(
            self.outcomes.keys().next().is_none_or(|s| *s >= floor),
            "no folded outcome survives below the floor"
        );
        assert!(
            self.history.keys().next().is_none_or(|s| *s >= floor),
            "no folded state survives below the floor"
        );
        assert!(
            self.outcomes
                .keys()
                .next_back()
                .is_none_or(|s| *s < self.folded),
            "every folded outcome lies below the fold's head"
        );
        assert!(
            self.history
                .keys()
                .next_back()
                .is_none_or(|s| *s < self.folded),
            "every folded state lies below the fold's head"
        );
        self.base.assert_invariants();
        self.state.assert_invariants();
        assert!(
            self.base.next_seq <= self.state.next_seq,
            "the fold's head never lies behind its base: next_seq"
        );
        assert!(
            self.base.first_seq <= self.state.first_seq,
            "the fold's head never lies behind its base: first_seq"
        );
        assert!(
            self.base.term <= self.state.term,
            "the fold's head never lies behind its base: term"
        );
        // The positions index names only retained, folded, accepted writes.
        // It is monotone (asserted at each insert in `fold_one`): a later
        // position is folded at a later slot. So its first and last slots
        // bound every other one, and the check stays O(1) however long the
        // log grows (#619 (O(n) invariants)).
        assert!(
            self.accepted.front().is_none_or(|w| w.slot >= self.floor),
            "the positions index lies between the floor and the fold"
        );
        assert!(
            self.accepted.back().is_none_or(|w| w.slot < self.folded),
            "the positions index lies between the floor and the fold"
        );
        assert!(
            self.accepted
                .back()
                .is_none_or(|w| w.seq < self.state.next_seq),
            "every indexed write starts below the journal's next position"
        );
        // The writes are dense from the base on.
        assert!(
            self.accepted.front().map_or(self.state.next_seq, |w| w.seq) == self.base.next_seq,
            "the first indexed write starts where the base ends"
        );
    }

    // ---- reads --------------------------------------------------------------

    /// The durable chosen index (the commit index).
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn chosen_index(&self) -> Option<Slot> {
        // The chosen index covers everything the fold applied, and the floor
        // never outruns it.
        assert!(
            self.folded <= self.first_unchosen(),
            "the fold lies inside the chosen prefix"
        );
        assert!(
            self.floor <= self.first_unchosen(),
            "the floor lies inside the chosen prefix"
        );
        self.chosen_index
    }

    /// Whether the journal fold covers `index` — the replica's one answer to
    /// a quorum read (#143, Compartmentalized Paxos §3.4): a read at
    /// watermark `index` may be served once the replica has chosen *and
    /// folded* everything up to it. `None` is the empty watermark, covered by
    /// any prefix. The replica consumes "applied past `index`" and nothing
    /// else — it never sees the watermark tally that produced the index.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn covers(&self, index: Option<Slot>) -> bool {
        let covered = index.is_none_or(|i| i < self.folded);
        // A covered index is inside the chosen prefix: folded is chosen.
        if let Some(index) = index.filter(|_| covered) {
            assert!(
                self.chosen_index.is_some_and(|ci| index <= ci),
                "a covered index lies inside the chosen prefix"
            );
        }
        covered
    }

    /// First slot not in the contiguous chosen prefix.
    ///
    /// # Panics
    ///
    /// If the chosen index sits at the end of the slot space.
    #[must_use]
    pub fn first_unchosen(&self) -> Slot {
        match self.chosen_index {
            Some(s) => {
                assert!(
                    s.0 < u64::MAX,
                    "the chosen index never reaches the end of the slots"
                );
                Slot(s.0 + 1)
            }
            None => Slot(0),
        }
    }

    /// Every slot known chosen, contiguous or not.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn chosen(&self) -> &BTreeSet<Slot> {
        assert!(
            self.chosen.first().is_none_or(|s| *s >= self.floor),
            "no chosen value survives below the floor"
        );
        &self.chosen
    }

    /// Whether `slot` is known chosen here.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn is_chosen(&self, slot: Slot) -> bool {
        let chosen = self.chosen.contains(&slot);
        if chosen {
            assert!(slot >= self.floor, "a held chosen slot is retained");
        }
        chosen
    }

    /// The ballot and command of `slot` when it is known chosen: the learned
    /// record, at the ballot it was learned at.
    ///
    /// # Panics
    ///
    /// If `log` holds no record at a slot known chosen, or another assertion
    /// on its own invariants fails: a programmer error, never an operating
    /// condition.
    #[must_use]
    pub(crate) fn chosen_record_at<'a, L: ChosenLog + ?Sized>(
        &self,
        log: &'a L,
        slot: Slot,
    ) -> Option<(Ballot, &'a Command)> {
        if !self.chosen.contains(&slot) {
            return None;
        }
        assert!(slot >= self.floor, "a held chosen slot is retained");
        assert!(
            slot >= self.window || log.record(slot).is_some(),
            "a record below the window is recalled before it is read"
        );
        Some(chosen_command(log, slot))
    }

    /// The value chosen at `slot`, if known, read from the deployment's
    /// `log`.
    ///
    /// # Panics
    ///
    /// If `log` holds no record at a slot known chosen, or another assertion
    /// on its own invariants fails: a programmer error, never an operating
    /// condition.
    #[must_use]
    pub(crate) fn chosen_at<'a, L: ChosenLog + ?Sized>(
        &self,
        log: &'a L,
        slot: Slot,
    ) -> Option<&'a Command> {
        self.chosen_record_at(log, slot).map(|(_, command)| command)
    }

    /// The journal state at the fold's head.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn journal(&self) -> JournalState {
        assert!(
            self.state.next_seq >= self.base.next_seq,
            "the fold's head is past its base"
        );
        assert!(
            self.state.first_seq <= self.state.next_seq,
            "the head's positions are ordered"
        );
        self.state.clone()
    }

    /// What a client learns of the state at the fold's head: the view of
    /// [`Replica::journal`], with no copy of the client table.
    pub(crate) fn journal_view(&self) -> JournalView {
        self.state.view()
    }

    /// The journal state at the retention floor (sealed with the last
    /// truncation, or carried by the last trim-point jump).
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub(crate) fn journal_base(&self) -> JournalState {
        assert!(
            self.base.first_seq <= self.state.first_seq,
            "the base lies behind the head"
        );
        self.base.clone()
    }

    /// The trim point that this replica answers `learner` with, for a request
    /// from `from_slot` below the floor, and the journal state there: the
    /// point that the learner gathers already, or the floor.
    pub(crate) fn trim_point_for(&self, learner: NodeId, from_slot: Slot) -> (Slot, JournalState) {
        assert!(
            from_slot < self.floor,
            "a trim point answers a request below the floor"
        );
        match self.held_points.below_floor(learner, from_slot) {
            Some((point, state)) => (point, state.clone()),
            None => (self.floor, self.journal_base()),
        }
    }

    /// Hold the trim point `point` for `learner`, which gathers it in several
    /// answers and asked for the pages from `cursor`.
    pub(crate) fn hold_point(&mut self, learner: NodeId, point: Slot, cursor: Option<ClientId>) {
        self.held_points.hold(learner, point, cursor);
    }

    /// One tick of the deployment: a learner that does not advance loses the
    /// trim point that this replica holds for it.
    pub(crate) fn tick_held_points(&mut self) {
        self.held_points.tick();
    }

    /// The first slot the fold has not applied.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn folded(&self) -> Slot {
        assert!(self.folded >= self.floor, "the fold starts at the floor");
        assert!(
            self.folded <= self.first_unchosen(),
            "the fold lies inside the chosen prefix"
        );
        self.folded
    }

    /// The first slot below the first unchosen one whose value this node does
    /// not hold: a catch-up must bring it back before anything past it
    /// applies. The fold is stopped at it, or waits for an old record below it.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn fold_hole(&self) -> Option<Slot> {
        // A fold that waits for an old record holds its slot, and may hold
        // more slots before the hole.
        assert!(
            self.fold_waits()
                || self.held_to == self.folded
                || self.folded >= self.first_unchosen(),
            "a fold that does not wait stops at the hole"
        );
        let hole = (self.held_to < self.first_unchosen()).then_some(self.held_to);
        if let Some(hole) = hole {
            // The fold stops only at a slot of the prefix it does not hold.
            assert!(
                !self.chosen.contains(&hole),
                "a fold hole is a slot not held"
            );
            assert!(hole >= self.floor, "a fold hole lies at or above the floor");
            assert!(
                hole < self.first_unchosen(),
                "a fold hole lies below the first unchosen slot"
            );
        }
        hole
    }

    /// The outcomes of the folded slot `slot`, one for each request of its
    /// batch, if it is retained and was not a `Noop`.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn outcomes_at(&self, slot: Slot) -> Option<Vec<Outcome>> {
        let outcomes = self.outcomes.get(&slot).cloned().or_else(|| {
            // Each request of the slot's batch is an accepted write.
            let from = self.accepted.partition_point(|w| w.slot < slot);
            let writes = self.accepted.range(from..);
            let writes = writes.take_while(|w| w.slot == slot);
            let outcomes: Vec<Outcome> = writes
                .zip(from..)
                .map(|(write, at)| Outcome::Accepted {
                    seq: write.seq,
                    count: self.end_of(at).0 - write.seq.0,
                })
                .collect();
            (!outcomes.is_empty()).then_some(outcomes)
        });
        if outcomes.is_some() {
            assert!(slot < self.folded, "only a folded slot has an outcome");
            assert!(slot >= self.floor, "only a retained slot has an outcome");
        }
        outcomes
    }

    /// The position where the accepted write in row `at` of the index ends: the
    /// start of the next one, or the head's next position.
    fn end_of(&self, at: usize) -> Seq {
        let next = self.accepted.get(at + 1);
        next.map_or(self.state.next_seq, |write| write.seq)
    }

    /// The accepted write that holds the record at `position`, if a retained one
    /// does.
    fn write_holding(&self, position: Seq) -> Option<Accepted> {
        if position >= self.state.next_seq {
            return None;
        }
        let after = self.accepted.partition_point(|w| w.seq <= position);
        after.checked_sub(1).map(|at| self.accepted[at])
    }

    /// Newly applied entries this batch, in order, each with the ballot of
    /// its record when the walk applied it and the verdict the journal
    /// state machine gave it.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub(crate) fn committed(&self) -> &[Committed] {
        assert!(
            self.committed
                .windows(2)
                .all(|pair| pair[0].slot < pair[1].slot),
            "a batch's applied entries ascend by slot"
        );
        assert!(
            self.committed
                .last()
                .is_none_or(|c| c.slot < self.first_unchosen()),
            "an applied entry lies inside the chosen prefix"
        );
        &self.committed
    }

    /// Drop the batch's applied entries (the caller consumed them).
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    pub fn clear_committed(&mut self) {
        self.committed.clear();
        assert!(
            self.committed.is_empty(),
            "a consumed batch leaves nothing applied"
        );
    }

    /// The **chosen gap**, if this node holds one: `(hole, highest)` where
    /// `hole` is the first slot missing from the contiguous prefix and
    /// `highest` the highest slot above it already known chosen. `None` when
    /// the chosen set is contiguous.
    ///
    /// A read-only observability accessor: the core cannot trace, and the gap
    /// is invisible from outside because [`Ready::committed`](crate::Ready::committed)
    /// only ever surfaces the *contiguous* prefix. A gap is a normal transient
    /// (pipelining, a follower that missed one `Commit`); a gap that
    /// **survives quiescence** is the wedge this exists to make observable —
    /// the chosen index frozen at `hole - 1` cluster-wide while higher slots
    /// keep being chosen.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub fn chosen_gap(&self) -> Option<(Slot, Slot)> {
        let hole = self.first_unchosen();
        let highest = *self.chosen.range(hole..).next_back()?;
        assert!(
            highest >= hole,
            "a gap's highest chosen slot lies at or past its hole"
        );
        Some((hole, highest))
    }

    /// The write accepted with its first record at `seq`, if it is retained
    /// — what the journal state machine compares a retry against.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants, preconditions or postconditions
    /// fails: a programmer error, never an operating condition.
    #[must_use]
    pub(crate) fn accepted_at<'a, L: ChosenLog + ?Sized>(
        &self,
        log: &'a L,
        seq: Seq,
    ) -> Option<&'a Entry> {
        // Not `write_holding`: the fold asks this while it judges a request, and
        // then `state` is not there to read.
        let row = self.accepted.binary_search_by_key(&seq, |write| write.seq);
        let entry = row
            .ok()
            .map(|at| self.accepted[at])
            .and_then(|write| self.request_at(log, write.slot, write.place))
            .and_then(Request::write);
        // Read-back of the index `fold_one` writes: a write under a uuid
        // indexed at a position names it (a write under the unset uuid names
        // none, the journal assigns it).
        if let Some(entry) = entry.filter(|entry| entry.leader.is_set()) {
            assert!(entry.seq == seq, "an indexed write starts at its position");
        }
        entry
    }

    /// The request at place `at` of the batch chosen at `slot`, if known.
    fn request_at<'a, L: ChosenLog + ?Sized>(
        &self,
        log: &'a L,
        slot: Slot,
        at: usize,
    ) -> Option<&'a Request> {
        self.chosen_at(log, slot)
            .and_then(|command| command.requests().get(at))
    }

    /// The scalars of the journal state after every slot below `slot` (a
    /// retained slot at or past the floor, at or below the fold): the
    /// client table is empty ([`Replica::base_at`] gives it).
    fn state_at(&self, slot: Slot) -> JournalState {
        assert!(
            slot >= self.floor,
            "the journal state is asked at a retained slot"
        );
        assert!(
            slot <= self.folded,
            "the journal state is asked at a folded slot"
        );
        let moved = self.history.range(..slot).next_back();
        let mut state = moved.map_or_else(|| self.base.scalars(), |(_, state)| state.clone());
        // The first write at or above the slot starts where the ones below end.
        let at = self.accepted.partition_point(|w| w.slot < slot);
        let next = self.accepted.get(at);
        state.next_seq = next.map_or(self.state.next_seq, |write| write.seq);
        state.assert_invariants();
        state
    }

    /// The whole journal state after every slot below `slot`, the client
    /// table with it: the table of the base, then the row of each request
    /// that a slot from the floor up to `slot` ran. `log` still holds those
    /// slots, so a caller asks before it drops them.
    fn base_at<L: ChosenLog + ?Sized>(&self, log: &L, slot: Slot) -> JournalState {
        let mut state = self.state_at(slot);
        state.clients = self.clients_at(log, slot);
        // The other side of the pair: at the fold's head, the rebuilt state
        // is the one the fold holds.
        assert!(
            slot < self.folded || state == self.state,
            "the state rebuilt at the fold's head is the fold's state"
        );
        state
    }

    /// The highest slot a decided truncation lets this replica drop. `None`
    /// when nothing may go.
    ///
    /// A floor must keep every record a retained slot's verdict read, not
    /// only the journal's first retained one: a node that reboots (or jumps
    /// to a peer's trim point) refolds every slot from its floor, and a
    /// retry above it — a write at a position already inside the journal
    /// when it folded — is judged against the record at that position,
    /// which a `Truncate` above the retry may since have released. So the
    /// floor starts at the slot holding the current first record and walks
    /// down to the lowest slot holding a record some retained retry read,
    /// until that is a fixed point (or, when every record is truncated, it
    /// starts at the fold's head). Dropping only up to the current first
    /// record left such a retry nothing to compare against on the refold:
    /// `Refused` on the rebooted node where every other node had folded
    /// `Duplicate` (the audit's "every node judges a slot to the same
    /// outcome", witness seed 9212868850674249062 of the sweep that landed
    /// #204).
    ///
    /// # Panics
    ///
    /// If the positions index lost the write holding a retained record: a
    /// programmer error.
    #[must_use]
    pub(crate) fn compaction_target<L: ChosenLog + ?Sized>(&self, log: &L) -> Option<Slot> {
        let first = self.slot_holding(log, self.state.first_seq);
        let first = self.kept_from(log, first);
        assert!(
            first >= self.floor,
            "a compaction floor lies at or above the floor"
        );
        assert!(
            first <= self.folded,
            "a compaction floor lies at or below the fold"
        );
        first.0.checked_sub(1).map(Slot)
    }

    /// The highest slot at or below `up_to` that a decided truncation lets
    /// this replica drop: the [`Replica::compaction_target`] when `up_to`
    /// reaches it, else the slot below the floor that keeps every record a
    /// retained retry at or above it reads, walked down from the floor
    /// `up_to + 1`. Never above what may drop. A result below the current
    /// floor means that nothing new goes. `None` when nothing may go.
    ///
    /// A caller that asks for less than the target must not take `up_to`
    /// as it is: a retry above `up_to` may read a record at or below it,
    /// and a refold from that floor would judge the retry `Refused` where
    /// every other node judged it `Duplicate` (`CompactsKept` of
    /// `301b57d:specs/tla/truncation-retries/`).
    ///
    /// # Panics
    ///
    /// If the positions index lost the write holding a retained record: a
    /// programmer error.
    #[must_use]
    pub(crate) fn compaction_floor<L: ChosenLog + ?Sized>(
        &self,
        log: &L,
        up_to: Slot,
    ) -> Option<Slot> {
        let target = self.compaction_target(log)?;
        // The target is a fixed point, so a request at or past it stays there.
        let start = Slot(up_to.min(target).0 + 1);
        let first = self.kept_from(log, start);
        assert!(first <= start, "a clamp never rises");
        assert!(
            first >= self.floor || start <= self.floor,
            "a clamp lies at or above the floor"
        );
        first.0.checked_sub(1).map(Slot)
    }

    /// The lowest floor at or below `first` that keeps every record a
    /// retained retry under a uuid reads: walk down to the slot holding
    /// the lowest record a retry at or above the floor read, until that is
    /// a fixed point. Never below the floor of this replica unless `first`
    /// already is.
    fn kept_from<L: ChosenLog + ?Sized>(&self, log: &L, mut first: Slot) -> Slot {
        let start = first;
        loop {
            // The index ascends by slot, so the lowest position of a slot's
            // retries sits in the lowest slot that they read.
            let needed = self
                .retries
                .range(first..)
                .map(|(_, position)| self.slot_holding(log, *position))
                .min()
                .unwrap_or(first);
            if needed >= first {
                break;
            }
            probe!(
                reachable,
                "compaction: a retained retry holds the floor down"
            );
            first = needed;
        }
        assert!(first <= start, "the fixed point lies at or below its start");
        assert!(
            first >= self.floor || first == start,
            "a compaction floor lies at or above the floor"
        );
        first
    }

    /// The slot holding the record at `position` — the write whose batch
    /// covers it — or the fold's head when `position` is at or past the
    /// journal's end (no record there to keep), or the floor when the record
    /// already lies below it (a node that jumped to a peer's trim point holds
    /// nothing below the jump, and a later `Truncate` may still name a
    /// position there). Never below the floor.
    fn slot_holding<L: ChosenLog + ?Sized>(&self, log: &L, position: Seq) -> Slot {
        if position >= self.state.next_seq {
            return self.folded;
        }
        let Some(write) = self.write_holding(position) else {
            // Nothing indexed at or below it: the record sits in a slot below
            // the floor — every position the floor's base counts is there.
            // Red→green: canary seed 3961852116714272941 (a joiner jumped to
            // slot 15, base `next_seq` 9, then folded a `Truncate` to 8 and
            // panicked looking for the record at 8).
            assert!(
                position < self.base.next_seq,
                "a record the index lacks lies below the floor"
            );
            return self.floor;
        };
        assert!(
            write.seq <= position,
            "a retained record lies at or past its write's start"
        );
        if write.slot >= self.window {
            let entry = self
                .request_at(log, write.slot, write.place)
                .and_then(Request::write)
                .expect("an indexed write is a retained chosen write");
            assert!(
                position.0 < write.seq.0 + entry.count(),
                "a retained record lies inside the write indexed below it"
            );
        }
        assert!(
            write.slot < self.folded,
            "a record's write is a folded slot"
        );
        write.slot.max(self.floor)
    }

    /// One page of a **journal read** (#204, `Read(from_seq, limit)`): the
    /// records from position `from` up, served from the fold's head and
    /// never past it.
    ///
    /// A read that starts below `first_seq` is [`LogRead::Truncated`], and
    /// nothing else, since the records there are gone. `limit` bounds the
    /// page's record count and `max_bytes` the sum of its records' bytes,
    /// except that a page that could hold a record always holds at least one
    /// — a single record larger than the budget must still be readable. A
    /// read may start inside a batch: positions are per record.
    ///
    /// A `from` at or past `next_seq` returns an empty page: the caller (the
    /// driver) decides whether to wait for the journal to grow — the
    /// long-poll is not the core's.
    ///
    /// A `from` at or past `first_seq` but below the base's `next_seq` is
    /// [`LogRead::NotHeld`]: every record the base counts sits in a slot
    /// below the floor, dropped here. A floor this replica's own truncation
    /// set keeps the slot holding `first_seq`, so this meets only a floor
    /// that rose ahead of the fold: a trim-point jump adopts the peer's base
    /// at its floor while the decided `Truncate` that let the peer's floor
    /// rise sits in a slot above it this fold has not reached yet (or a
    /// reboot's refold stopped at a hole below that slot).
    ///
    /// # Panics
    ///
    /// If the positions index does not cover a position at or past the
    /// base's `next_seq` and below `next_seq` (a programmer error).
    #[must_use]
    pub(crate) fn read<L: ChosenLog + ?Sized>(
        &self,
        log: &L,
        from: Seq,
        limit: usize,
        max_bytes: usize,
    ) -> LogRead {
        let state = self.state.view();
        if from < state.first_seq {
            return LogRead::Truncated(state);
        }
        if from < self.base.next_seq {
            // The record exists in the journal, just not here.
            assert!(
                from < state.next_seq,
                "a position below the base's end lies below the journal's end"
            );
            return LogRead::NotHeld;
        }
        let mut page = LogPage {
            from,
            records: Vec::new(),
            state,
        };
        let mut bytes = 0_usize;
        let mut at = from;
        // The record limit is checked before each record, inside the walk.
        'writes: while at < state.next_seq {
            let write = self
                .write_holding(at)
                .expect("every position below next_seq lies in a retained write");
            let left = limit.saturating_sub(page.records.len());
            if left == 0 {
                break;
            }
            if log.record(write.slot).is_none() {
                assert!(
                    write.slot < self.window,
                    "a record that is not in memory lies below the window"
                );
                // Each write holds a record at least, so the page has no use for
                // more slots. The driver reads as many of them as its bytes
                // allow.
                let slots = window::slots_on_disk(log, write.slot, self.window, left);
                return LogRead::OnDisk(slots);
            }
            let entry = self
                .request_at(log, write.slot, write.place)
                .and_then(Request::write)
                .expect("an indexed write is a retained chosen write");
            let offset = usize::try_from(at.0 - write.seq.0).expect("a batch fits in memory");
            assert!(
                offset < entry.records.len(),
                "a position below next_seq lies inside the write indexed below it"
            );
            for record in &entry.records[offset..] {
                let size = record.len();
                if page.records.len() >= limit
                    || (!page.records.is_empty() && bytes.saturating_add(size) > max_bytes)
                {
                    break 'writes;
                }
                bytes = bytes.saturating_add(size);
                page.records.push(record.clone());
                at = Seq(at.0 + 1);
            }
        }
        // Postconditions: the page never passes the fold's head, and honours
        // its bounds — the byte budget may be exceeded only by a lone record.
        // A read at or past the end returns no record: its page ends where
        // it starts.
        assert!(
            page.next() <= state.next_seq.max(from),
            "a read page ends at or below the journal's next position"
        );
        assert!(
            page.records.len() <= limit,
            "a read page honours its record limit"
        );
        assert!(
            page.records.len() <= 1 || bytes <= max_bytes,
            "a read page honours its byte budget"
        );
        LogRead::Page(page)
    }

    /// Set the apply page size (#338): the most slots one walk
    /// ([`Replica::advance`]) releases before it leaves a deferred
    /// continuation. A per-node size, never on the wire. A small page makes
    /// a burst of decisions span several walks.
    ///
    /// # Panics
    ///
    /// If `page` is zero or above [`APPLY_BATCH`]: a programmer error, never
    /// an operating condition.
    pub(crate) fn set_apply_page(&mut self, page: usize) {
        assert!(page > 0, "an apply page releases at least one slot");
        assert!(
            page <= APPLY_BATCH,
            "an apply page never exceeds its ceiling"
        );
        self.apply_page = page;
        assert!(self.apply_page == page, "the apply page is in force");
    }

    /// The most slots one walk releases (#338), in `1..=APPLY_BATCH`.
    ///
    /// # Panics
    ///
    /// If an assertion on its own invariants fails: a programmer error,
    /// never an operating condition.
    #[must_use]
    pub(crate) fn apply_page(&self) -> usize {
        assert!(self.apply_page >= 1, "an apply page releases a slot");
        assert!(
            self.apply_page <= APPLY_BATCH,
            "an apply page never exceeds its ceiling"
        );
        self.apply_page
    }

    // ---- learning -------------------------------------------------------------

    /// Learn `slot` chosen with `command`. The caller has already checked the
    /// slot is retained and not yet known chosen here, and holds the record
    /// in its `log`. A slot that fills the hole the fold is stopped at
    /// resumes the fold at once.
    ///
    /// # Panics
    ///
    /// If `slot` is already known chosen, or `log` does not hold `command`
    /// at `slot`.
    pub(crate) fn learn<L: ChosenLog + ?Sized>(&mut self, log: &L, slot: Slot, command: &Command) {
        assert!(
            !self.chosen.contains(&slot),
            "a slot is learned chosen once"
        );
        assert!(slot >= self.folded, "a folded slot is never relearned");
        // The pair of the coupling `chosen_command` reads back: the caller
        // wrote the record before it hands the slot over.
        assert!(
            log.record(slot).is_some_and(|(_, held)| held == command),
            "a learned slot's record carries the learned command"
        );
        let folded = self.folded;
        self.chosen.insert(slot);
        if slot == self.held_to {
            self.extend_held();
        }
        // The fold resumes from its head through every chosen slot it now
        // holds: a no-op unless `slot` filled the head.
        self.refold(log);
        assert!(self.chosen.contains(&slot), "a learned slot is held chosen");
        assert!(self.folded >= folded, "learning never moves the fold back");
    }

    /// Fold one slot at the fold's head, and return its verdicts: one for
    /// each request of its batch, in batch order, each judged alone.
    fn fold_one<L: ChosenLog + ?Sized>(
        &mut self,
        log: &L,
        slot: Slot,
        command: &Command,
    ) -> Vec<Outcome> {
        assert!(
            slot == self.folded,
            "the journal fold advances one slot at a time"
        );
        let before = self.state.scalars();
        if let Some(lowest) = lowest_retry(command, &before) {
            self.retries.insert(slot, lowest);
        }
        let mut outcomes = Vec::with_capacity(command.requests().len());
        for (place, request) in command.requests().iter().enumerate() {
            let mut state = std::mem::take(&mut self.state);
            // A write earlier in the same batch is already indexed, and the
            // log holds the slot's record: `accepted_at` reads it there.
            let outcome = state.apply(request, |seq| self.accepted_at(log, seq));
            self.state = state;
            if let (Outcome::Accepted { seq, .. }, Some(_)) = (&outcome, request.write()) {
                // The index stays monotone: the head's write starts past
                // every indexed one, at a slot (and place) past every
                // indexed one. The O(1) bounds in `assert_invariants` rest
                // on it.
                let write = Accepted {
                    seq: *seq,
                    slot,
                    place,
                };
                assert!(
                    self.accepted.back().is_none_or(|w| w.seq < write.seq),
                    "the positions index grows at its last position"
                );
                assert!(
                    self.accepted
                        .back()
                        .is_none_or(|w| (w.slot, w.place) < (slot, place)),
                    "the positions index grows at its last slot"
                );
                self.accepted.push_back(write);
                // The write side of the positions pair `accepted_at` reads.
                assert!(
                    self.write_holding(*seq) == Some(write),
                    "an accepted write is indexed"
                );
            }
            if matches!(outcome, Outcome::Trimmed(_)) {
                self.truncate_due = true;
            }
            outcomes.push(outcome);
        }
        let after = self.state.scalars();
        let next_seq = after.next_seq;
        if after != (JournalState { next_seq, ..before }) {
            self.history.insert(slot, after);
        }
        let accepts = |outcome: &Outcome| matches!(outcome, Outcome::Accepted { .. });
        if !outcomes.iter().all(accepts) {
            self.outcomes.insert(slot, outcomes.clone());
        }
        self.folded = Slot(slot.0 + 1);
        self.note_window_table();
        assert!(self.folded > slot, "the fold moves past the slot it folded");
        assert!(
            outcomes.len() == command.requests().len(),
            "each request of a batch gets one verdict"
        );
        // The write side of the outcomes pair `outcomes_at` reads back: a
        // reply and a rebooted node's replay both read it there.
        assert!(
            self.outcomes_at(slot) == (!outcomes.is_empty()).then(|| outcomes.clone()),
            "a folded verdict reads back as its slot's outcomes"
        );
        outcomes
    }

    /// Whether another walk can go on now: the next slot is chosen, and the
    /// fold waits for no old record.
    fn walk_continues(&self) -> bool {
        !self.fold_waits() && self.chosen.contains(&self.first_unchosen())
    }

    /// Move `held_to` over the chosen slots that follow it.
    fn extend_held(&mut self) {
        let mut end = self.held_to;
        for held in self.chosen.range(end..) {
            if *held != end {
                break;
            }
            end = Slot(end.0 + 1);
        }
        self.held_to = end;
    }

    /// The folded slots from `from` on, which is at or above the window. None
    /// while the fold is below the window, after a restart.
    fn folded_in_memory(&self, from: Slot) -> impl Iterator<Item = &Slot> {
        self.chosen.range(from.min(self.folded)..self.folded)
    }

    /// Resume the fold below the first unchosen slot, through every chosen
    /// slot it now holds.
    fn refold<L: ChosenLog + ?Sized>(&mut self, log: &L) {
        let end = self.first_unchosen();
        while self.folded < end {
            let slot = self.folded;
            if !self.chosen.contains(&slot) {
                break;
            }
            let Some((_, command)) = self.may_fold(log) else {
                break;
            };
            self.fold_one(log, slot, command);
        }
        // The loop stops at `end` or at a hole: `assert_invariants` checks
        // the hole.
        assert!(
            self.folded <= end,
            "a refold never passes the chosen prefix"
        );
    }

    /// Walk the contiguous chosen prefix forward, folding and surfacing each
    /// newly applied `(slot, command)` in order (no gaps), bounded per batch.
    /// Returns the compaction target ([`Replica::compaction_target`]) when a
    /// `Truncate` was folded, for the caller to compact *after* the walk.
    ///
    /// A fold stopped at a hole below the prefix **holds** the walk: nothing
    /// past the hole is judged until it heals.
    ///
    /// The walk reads each applied command and the ballot of its record from
    /// the deployment's `log`, and hands the ballot on with the slot
    /// ([`Replica::committed`]). A port, not the acceptor's map: the replica
    /// consumes "slot chosen, value" and must not acquire the accepted log
    /// merely because one deployment colocates the two roles.
    ///
    /// # Panics
    ///
    /// If the walk's contiguity or the chosen/accepted coupling is broken.
    pub(crate) fn advance<L: ChosenLog + ?Sized>(
        &mut self,
        log: &L,
        writes: &mut Vec<WriteOp>,
    ) -> Option<Slot> {
        let chosen_before = self.chosen_index;
        let writes_before = writes.len();
        self.refold(log);
        if self.folded == self.first_unchosen() {
            let mut next = self.first_unchosen();
            let mut advanced = 0_usize;
            while advanced < self.apply_page && self.chosen.contains(&next) {
                // The walk is the *only* writer of `chosen_index`, and it
                // advances exactly one slot per iteration — the contiguity the
                // apply seam and the boot rebuild are built on.
                assert!(
                    next == self.first_unchosen(),
                    "the chosen prefix advances one slot at a time"
                );
                // The chosen/accepted coupling, per applied slot: the log
                // holds the record of every slot known chosen.
                let Some((ballot, command)) = self.may_fold(log) else {
                    break;
                };
                self.chosen_index = Some(next);
                writes.push(WriteOp::SetChosenIndex(next));
                let outcomes = self.fold_one(log, next, command);
                self.committed.push(Committed {
                    slot: next,
                    ballot,
                    command: command.clone(),
                    outcomes,
                });
                next = Slot(next.0 + 1);
                advanced += 1;
            }
            // A small apply page (#338) makes a walk yield mid-burst.
            probe!(
                sometimes,
                advanced == self.apply_page && self.chosen.contains(&next),
                "apply: a walk yields with the next slot already chosen"
            );
            // Postcondition: either the walk consumed the entire contiguous
            // chosen prefix, or exactly one bounded chunk was released.
            assert!(
                advanced == self.apply_page
                    || self.fold_waits()
                    || !self.chosen.contains(&self.first_unchosen()),
                "the walk consumes or bounds the contiguous chosen prefix"
            );
        }
        self.advance_pending = self.walk_continues();
        // The chosen index only advances, and each advance is one durable
        // write: the walk is its only writer.
        assert!(
            self.chosen_index >= chosen_before,
            "the chosen index never decreases"
        );
        assert!(
            writes.len() - writes_before <= self.apply_page,
            "one walk writes one bounded batch"
        );
        // A cut that waits for old records stays due.
        self.compaction_due |= std::mem::take(&mut self.truncate_due);
        if self.compaction_due {
            self.compaction_target(log)
        } else {
            None
        }
    }

    /// Judge the compaction the caller ran after a walk that folded a
    /// `Truncate` (#342): call it after every [`Replica::advance`], once the
    /// caller compacted to the target it returned. A walk that folded no
    /// `Truncate` is not judged.
    ///
    /// Checked apart from [`Replica::compaction_target`], so a wrong target
    /// fails here and not only on a later refold:
    ///
    /// - **Safety.** Every retained retry under a uuid still holds the
    ///   record it was judged against. A floor that drops it leaves a refold
    ///   (a reboot, a trim-point jump) nothing to compare with, the #204
    ///   shape.
    /// - **Progress.** The floor slot is needed: it is the fold's head, or
    ///   it holds the journal's first record, or it holds a record a
    ///   retained retry read. A floor that stays below the slots a decided
    ///   truncation released never compacts (the mutants
    ///   `compaction_target -> None`, `-> Some(Default)` and
    ///   `slot_holding -> Default` of the first mutation run, #269).
    ///
    /// # Panics
    ///
    /// If the compaction dropped a record a retained retry reads, or left an
    /// unneeded slot at the floor.
    pub(crate) fn assert_compacted<L: ChosenLog + ?Sized>(&mut self, log: &L) {
        // A cut that waits is judged once it lands.
        if self.cut_waits() || !std::mem::take(&mut self.compaction_due) {
            return;
        }
        assert!(
            self.floor <= self.folded,
            "a judged compaction lies at or below the fold"
        );
        // The records the floor slot holds: those its own accepted write
        // holds, and every record below the floor's base (dropped with the
        // prefix, or never held on a node that jumped to a trim point).
        // The accepted writes of one batch are dense: they cover one range.
        let accepted = self
            .outcomes_at(self.floor)
            .into_iter()
            .flatten()
            .filter_map(|outcome| match outcome {
                Outcome::Accepted { seq, count } => Some((seq.0, seq.0 + count)),
                _ => None,
            });
        let held = accepted
            .reduce(|(start, _), (_, end)| (start, end))
            .map_or(0..0, |(start, end)| start..end);
        let at_floor = |position: Seq| position < self.base.next_seq || held.contains(&position.0);
        // The journal's first record pins the floor slot that holds it. An
        // empty journal pins nothing this way: its first position is its
        // next one, past the base and past every record the folded floor
        // slot accepted.
        let mut pinned = self.floor == self.folded || at_floor(self.state.first_seq);
        // Below the window the notes of the fold stand for the commands, which
        // checked them when they left it.
        for (_, position) in self.retries.range(..self.window) {
            assert!(
                *position >= self.base.next_seq,
                "a compaction keeps every record a retained retry reads"
            );
            pinned |= at_floor(*position);
        }
        for slot in self.folded_in_memory(self.window) {
            // A write at or past the journal's position when its slot
            // folded reads no earlier record, and its own record is
            // retained (the same test as `kept_from`).
            let at = self.state_at(*slot);
            let writes = chosen_command(log, *slot).1.requests().iter();
            for entry in writes.filter_map(Request::write) {
                if !entry.leader.is_set() || entry.seq < at.first_seq {
                    continue;
                }
                assert!(
                    entry.seq >= self.base.next_seq,
                    "a compaction keeps every record a retained retry reads"
                );
                pinned |= at_floor(entry.seq);
            }
        }
        assert!(pinned, "a compaction leaves a needed slot at the floor");
    }

    // ---- log prefix drops -----------------------------------------------------

    /// Drop everything below `first` after a decided truncation, and return
    /// the journal state there — the new base, which the caller seals
    /// durably with the truncation.
    ///
    /// # Panics
    ///
    /// If `first` lies outside `[floor, folded]`, would drop a record at or
    /// past the journal's first retained position, or would drop a record a
    /// retained retry at or above it reads ([`Replica::compaction_floor`]
    /// gives a floor that keeps them).
    pub(crate) fn truncate<L: ChosenLog + ?Sized>(&mut self, log: &L, first: Slot) -> JournalState {
        assert!(
            self.compaction_target(log)
                .is_some_and(|t| first.0 <= t.0 + 1),
            "a truncation never drops a retained record"
        );
        // Checked apart from the clamp of the caller: a floor below the
        // target is a fixed point of `kept_from`, so every retry at or above
        // it still holds the record it was judged against.
        assert!(
            self.kept_from(log, first) == first,
            "a truncation keeps every record a retry above it reads"
        );
        // Checked apart from the fold that noted them: the commands name the
        // same retries. Those below the window were checked when they left it.
        for slot in self.folded_in_memory(first.max(self.window)) {
            self.assert_retry_noted(*slot, chosen_command(log, *slot).1);
        }
        let base = self.base_at(log, first);
        // Checked apart from `compaction_target` (#269): every record the
        // dropped prefix accepted lies below the journal's first position.
        assert!(
            base.next_seq <= self.state.first_seq,
            "a truncation drops no record at or past first_seq"
        );
        let chosen_index = self.chosen_index;
        self.drop_prefix(first, base.clone());
        self.advance_pending = self.walk_continues();
        assert!(
            self.floor == first,
            "a truncation lands the floor on its slot"
        );
        assert!(
            self.chosen_index == chosen_index,
            "a truncation never moves the chosen index"
        );
        base
    }

    /// Jump below a peer's trim point (#186, [`crate::Message::TrimmedTo`]):
    /// drop everything below `point`, move the chosen index to at least
    /// `point - 1` (everything below a trim point is chosen), and take the
    /// journal state the peer sealed at its floor when this node's own fold
    /// has not reached it. A fold already past the point keeps its own state
    /// (the prefixes agree cluster-wide) and only the prefix below the point
    /// goes. Returns the new base, for the caller to seal.
    ///
    /// # Panics
    ///
    /// If `point` is slot zero (nothing lies below it, and no honest peer
    /// trims nothing).
    pub(crate) fn trim_to<L: ChosenLog + ?Sized>(
        &mut self,
        log: &L,
        point: Slot,
        sealed: JournalState,
    ) -> JournalState {
        assert!(point.0 > 0, "a trim point has a chosen slot below it");
        let boundary = Slot(point.0 - 1);
        self.chosen_index = self.chosen_index.max(Some(boundary));
        let base = if self.folded >= point {
            self.base_at(log, point)
        } else {
            self.history.clear();
            self.outcomes.clear();
            self.retries.clear();
            self.fold_reads.clear();
            self.accepted.clear();
            self.state = sealed.clone();
            self.folded = point;
            // After a restart the window can lie above the point: the records
            // from the point up to it stay on disk.
            self.window = self.window.max(point);
            self.aged = None;
            self.held_to = point;
            self.extend_held();
            sealed
        };
        self.drop_prefix(point, base.clone());
        self.refold(log);
        self.advance_pending = self.walk_continues();
        // Everything below a trim point is chosen and folded here now.
        assert!(
            self.chosen_index.is_some_and(|ci| ci >= boundary),
            "a trim jump covers the boundary with the chosen index"
        );
        assert!(self.folded >= point, "a trim jump folds past its point");
        assert!(
            self.floor == point,
            "a trim jump lands the floor on its point"
        );
        base
    }

    /// The prefix drop [`Replica::truncate`] and [`Replica::trim_to`] share:
    /// `first` becomes the floor with `base` the journal state there, and
    /// every chosen value, history entry, outcome and position below it
    /// goes.
    fn drop_prefix(&mut self, first: Slot, base: JournalState) {
        assert!(
            first >= self.floor,
            "the retention floor never moves backward"
        );
        assert!(first <= self.folded, "a prefix drop never passes the fold");
        // The base comes from this node's own fold, or from a pooled peer's
        // `TrimmedTo`. The trust rule (decision 30): a correct peer sends the
        // state its own fold reached, which holds the journal's invariants,
        // and the transport proves the bytes. A broken state is a detected
        // corruption of a peer's fold.
        base.assert_invariants();
        let old = std::mem::replace(&mut self.base, base);
        self.held_points.floor_moves(self.floor, old);
        self.floor = first;
        self.window = self.window.max(first);
        if self.window == first {
            self.aged = None;
        }
        self.fold_reads = self.fold_reads.split_off(&first);
        self.cut = None;
        self.chosen = self.chosen.split_off(&first);
        self.history = self.history.split_off(&first);
        self.outcomes = self.outcomes.split_off(&first);
        self.retries = self.retries.split_off(&first);
        let kept = self.accepted.partition_point(|w| w.slot < first);
        self.accepted.drain(..kept);
        // A deque keeps the memory of its longest length.
        self.accepted.shrink_to_fit();
        assert!(
            self.chosen.first().is_none_or(|s| *s >= first),
            "no chosen value survives below the floor"
        );
        assert!(
            self.accepted.front().is_none_or(|w| w.slot >= first),
            "no position survives below the floor"
        );
        assert!(
            self.outcomes.keys().next().is_none_or(|s| *s >= first),
            "no outcome survives below the floor"
        );
        assert!(
            self.retries.keys().next().is_none_or(|s| *s >= first),
            "no retry survives below the floor"
        );
    }
}

#[cfg(test)]
mod tests;
