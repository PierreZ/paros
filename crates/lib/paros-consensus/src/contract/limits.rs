//! The **limits** a deployment runs under: the page sizes and the read
//! window the driver picks at boot ([`Limits`]), and the ceilings each one
//! lies under. A limit is per process and never on the wire, so a mix of
//! limits across a pool is legal: a receiver checks a page against the ceiling, never
//! against the sender's size.

use crate::types::Slot;

/// Maximum accepted records and faulty entries carried by one promise page —
/// the ceiling on the `limit` [`crate::acceptor::Acceptor::promise_page`] takes, and the reason
/// a `Promise` carries a continuation cursor. A node's own page size
/// ([`Limits::promise_page`], #338) lies in `1..=PROMISE_BATCH`, so a
/// receiver checks a page against this ceiling, never the sender's size.
pub const PROMISE_BATCH: usize = 64;

// A page that cannot carry one entry could never make progress through a
// faulty or accepted suffix: the continuation cursor would never advance.
const _: () = assert!(PROMISE_BATCH > 0);

/// Maximum recovered or gap-fill Phase-2 rounds one leader-recovery pump
/// starts — the bound the bounded recovery this role holds is drained by.
pub const RECOVERY_BATCH: usize = 64;

// A page bound of zero would stall the recovery for good.
const _: () = assert!(RECOVERY_BATCH > 0);

/// Maximum `Noop` rounds one fill toward a read's watermark opens
/// (`ColocatedNode::fill_to_watermark`). It does not follow
/// [`Limits::recovery_page`]: a deployment that draws a small recovery page
/// must not make a read wait longer than its call for the slots that a
/// former leader's orphan votes left empty (#2158 (slow fill of old empty
/// slots)).
pub(crate) const FILL_PAGE: usize = RECOVERY_BATCH;

// A fill page of zero would make every held read wait for ever.
const _: () = assert!(FILL_PAGE > 0);

/// Maximum slots the contiguous apply walk releases in one batch — the
/// ceiling of the page `replica::Replica::advance` walks ([`Limits::apply_page`],
/// #338), so one `Ready` never hands the driver an unbounded run.
pub const APPLY_BATCH: usize = 64;

// A walk that releases nothing per batch would never apply a slot.
const _: () = assert!(APPLY_BATCH > 0);

/// The most decided slots one `CatchUpResponse` carries. A lagging peer that
/// needs more asks for the next pages when an answer ends below what a beat
/// told of (`CatchUp::asks_more`), and again on a beat that finds no answer
/// on its way, the retry; so a large backlog drains over several pages, never
/// one unbounded message. The server cuts each page at this bound, and a
/// receiver ignores a longer page: a correct peer never sends one
/// (decision 30, the trust rule).
pub const CATCHUP_BATCH: usize = 64;

// A replay page that carries nothing could never heal a laggard.
const _: () = assert!(CATCHUP_BATCH > 0);

/// The most pages of decided slots that answer one `CatchUpRequest`, each in
/// its own `CatchUpResponse`. An answer holds at most [`CATCHUP_BATCH`] slots
/// in all, so only pages that [`Limits::page_bytes`] cuts have company.
pub const CATCHUP_ANSWER: usize = 32;

/// The bytes of commands that bound the pages of one answer together: one
/// more page goes only if a whole page budget still fits. The first command
/// of a page always goes, so one above the page budget can pass this bound.
/// A server with a large page budget sends one page, as large as one frame.
pub const CATCHUP_ANSWER_BYTES: u64 = 1 << 20;

// An answer with no page could never heal a laggard.
const _: () = assert!(CATCHUP_ANSWER > 0);

/// The read window: the ticks a pending quorum read — waiting for its row
/// to answer whole, or for the replica to cover the index it settled on —
/// may wait before the deployment garbage-collects it (lost acks, an
/// unreachable row). Dropped silently: a read carries no durable
/// obligation, and the driver owns the client reply (its retry sweep
/// answers first, inside this window). A watermark raised by an accept
/// that never decided needs the next leader's gap fill to be covered, which
/// is why the window is not shorter than an election. A reader may wait longer
/// for its row (`crate::reader::Reader::with_window`).
pub const READ_TTL_TICKS: u64 = 20;

/// The ticks after which a reader takes an acceptor that did not answer a round
/// of pre-reads for a silent one, and sends its next reads to a row without it
/// (`crate::reader::Reader`). The round itself stays open for
/// [`READ_TTL_TICKS`], so a slow answer still counts. The floor is one normal
/// round trip: below it, an acceptor that answers in time counts as silent. An
/// answer arrives within one tick on a healthy link, and the round can open just
/// before a tick, so 3 leaves one tick to spare. An answer to any round excuses
/// the acceptor for the rounds opened before it, so one that answers each round
/// late, at a steady rate, is not silent.
pub const READ_SILENT_TICKS: u64 = 3;

/// The most reads one `Read` carries (`crate::reader::Reader`'s batch):
/// a replica ignores a larger one.
pub const READ_BATCH: usize = 64;

// A read must outlive the tick it opened in, or no row could ever answer it.
const _: () = assert!(READ_TTL_TICKS > 0);
// The reads after a silent acceptor go elsewhere before the round expires.
const _: () = assert!(0 < READ_SILENT_TICKS && READ_SILENT_TICKS < READ_TTL_TICKS);

/// The most registrations one `MatchB` page carries
/// ([`crate::matchmaker::MatchOutcome::Registered`]). A registry retains one record per ballot
/// above its watermark, and a cluster that elects often between two GC
/// rounds accumulates them; answering the whole ledger in one message is
/// the same unbounded reply the log's `Promise` is paged to avoid
/// ([`PROMISE_BATCH`]). A candidate re-asks with a cursor until the
/// answer is complete, and only a complete answer counts toward its
/// matchmaker quorum. The ceiling of a matchmaker's own page size
/// ([`Limits::registry_page`], #338): a candidate checks a page
/// against this ceiling, never the sender's size.
pub const REGISTRY_PAGE: usize = 64;

// A registry page that carries nothing could never deliver a history.
const _: () = assert!(REGISTRY_PAGE > 0);

/// The ceiling of the bootstrap transfers a matchmaker keeps in memory at
/// once ([`Limits::bootstrap_transfers`], departure M17 of
/// `docs/design/paper-departures.md`): one for each owner
/// that bootstraps it in pages. A new transfer past the bound takes the place
/// of the one that got a page least recently. After the faults stop, a journal
/// runs at most two owners, below the bound.
pub const BOOTSTRAP_TRANSFERS: usize = 4;
const _: () = assert!(BOOTSTRAP_TRANSFERS > 0);

/// The most rows of the client table that one `TrimmedTo` carries: the
/// ceiling of [`Limits::table_page`]. A table of more rows crosses in
/// several pages, so no `TrimmedTo` grows with the clients that ever wrote,
/// and a receiver ignores a longer page.
pub const TABLE_PAGE: usize = 4096;

// A table page that carries no row could never move its cursor.
const _: () = assert!(TABLE_PAGE > 0);

/// The most pages of the client table that answer one `CatchUpRequest`,
/// each in its own `TrimmedTo`: the ceiling of [`Limits::table_answer`]. An answer holds at most [`TABLE_PAGE`] rows
/// in all, so only a page smaller than that ceiling has company.
pub const TABLE_ANSWER: usize = 32;

// An answer with no page could never move the cursor of a learner.
const _: () = assert!(TABLE_ANSWER > 0);

/// The most answers of lower trim points that a learner gets, with no page of
/// the trim point it gathers in between, before it gives that point up: the
/// ceiling of [`Limits::table_patience`]. A learner that gets no page of the
/// point for that long can also give up a point that a live peer serves: it
/// then gathers the lower point, whose state is chosen too, and pulls the
/// rest from there.
pub const TABLE_PATIENCE: u32 = 32;

// A learner that counts no answer could never give a point up.
const _: () = assert!(TABLE_PATIENCE > 0);

/// The page sizes and the page byte budget one deployment runs under (#330,
/// #338), handed to its constructor and fixed for the incarnation.
/// [`Limits::DEFAULT`] runs every page at its ceiling, with no byte budget.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    /// The most rounds one page of a leader's recovery visits (#330), in
    /// `1..=RECOVERY_BATCH`.
    pub recovery_page: usize,
    /// The most accepted records and faulty entries one `Promise` carries
    /// before its continuation cursor (#338), in `1..=PROMISE_BATCH`.
    pub promise_page: usize,
    /// The most chosen slots one apply walk folds before it yields (#338),
    /// in `1..=APPLY_BATCH`.
    pub apply_page: usize,
    /// The most registrations one `Registered` answer carries (#338), in
    /// `1..=REGISTRY_PAGE`.
    pub registry_page: usize,
    /// The most rows of the client table that one `TrimmedTo` carries, in
    /// `1..=TABLE_PAGE`.
    pub table_page: usize,
    /// The most pages of the client table that answer one `CatchUpRequest`,
    /// in `1..=TABLE_ANSWER`. The server and the learner count by it, so
    /// every node of a deployment has the same.
    pub table_answer: usize,
    /// The answers of lower trim points that a learner gets before it gives up
    /// the trim point whose client table it gathers, in
    /// `1..=TABLE_PATIENCE`. The only peer that serves that point can be
    /// lost for good.
    pub table_patience: u32,
    /// The most bootstrap transfers a matchmaker keeps in memory at once, in
    /// `1..=BOOTSTRAP_TRANSFERS`. A new transfer past it takes the place of
    /// the one that got a page least recently.
    pub bootstrap_transfers: usize,
    /// The most bytes of commands one `Promise` page or one
    /// `CatchUpResponse` carries, by the weight of each command
    /// ([`crate::types::Weigh`]), at least one. A page stops before the entry that
    /// would pass it, except that a page always holds its first entry, so
    /// a command above the budget still crosses. A page cut by bytes
    /// carries a continuation like a full page. A driver whose transport
    /// has a frame limit sets it to its largest command; `u64::MAX` cuts
    /// pages by count alone.
    pub page_bytes: u64,
    /// The bytes of learned records that a node or a replica keeps in memory,
    /// by the memory that each command takes
    /// ([`Command::footprint`](crate::journal::Command::footprint)), once its
    /// driver gave back a durable batch. The oldest records leave first, and the
    /// replica reads them from disk when it needs them
    /// ([`crate::ColocatedNode::recalls`]). A record that is not folded, not
    /// reported durable or not below the acceptor floor stays, so the memory can
    /// pass this: then the next beat brings a report, and the one after it a
    /// floor. `u64::MAX` keeps every record, and zero keeps only those that
    /// must stay.
    pub window_bytes: u64,
    /// The beats of a leader from one watermark report of a learner to the
    /// next, and from one raise of the acceptor floor to the next, at least
    /// one (`Limits::mark`). Each report and each raise is a sync, so
    /// a small number costs a slow disk most of its calls. A large one keeps
    /// more votes: a campaign reads them, and they stay on the disk. The learners and
    /// the leader count the same beats, so every node of a deployment has the
    /// same number: then a raise and a report share one sync. A node that waits for a
    /// slow disk steps only the newest beat of the wait, so it can miss the one that
    /// brings a report: a later one, or a page of slots, brings it.
    pub report_beats: u64,
}

impl Limits {
    /// Every page at its ceiling, with no byte budget.
    pub const DEFAULT: Limits = Limits {
        recovery_page: RECOVERY_BATCH,
        promise_page: PROMISE_BATCH,
        apply_page: APPLY_BATCH,
        registry_page: REGISTRY_PAGE,
        table_page: TABLE_PAGE,
        table_answer: TABLE_ANSWER,
        table_patience: TABLE_PATIENCE,
        bootstrap_transfers: BOOTSTRAP_TRANSFERS,
        page_bytes: u64::MAX,
        window_bytes: u64::MAX,
        report_beats: 1,
    };

    /// The mark that goes out on the beat `beat`: `last` is the one that went out
    /// before (the last report of a learner, or the acceptor floor of a
    /// leader), and `now` where it could be. A mark rises on one beat of [`Limits::report_beats`], as frankenpaxos reports once in many
    /// entries (`sendChosenWatermarkEveryNEntries`), and sooner in two cases:
    ///
    /// - A promise page of slots waits. So a campaign reads about two pages
    ///   more than with a rise on each beat, one that the learners did not
    ///   report and one below the floor point, however fast the writes come.
    /// - Something waits for the mark (`waits`): the memory cannot get
    ///   below [`Limits::window_bytes`] without it, or the leadership did not collect the
    ///   configurations below its ballot yet. A member that leaves waits for that GC
    ///   (`node/gc.rs`), so frankenpaxos asks its replicas for their
    ///   watermarks then (`ExecutedWatermarkRequest`).
    ///
    /// On another beat the last mark goes out again, or `now` when it is lower.
    /// The leader makes its floor before the reports of the same beat come, so
    /// a floor rises one reporting beat after them.
    pub(crate) fn mark(&self, last: Slot, now: Slot, beat: u64, waits: bool) -> Slot {
        let page = u64::try_from(self.promise_page).expect("a page fits a u64");
        let rises =
            waits || now.0.saturating_sub(last.0) >= page || beat.is_multiple_of(self.report_beats);
        if rises { now } else { now.min(last) }
    }

    /// The most bytes of commands in one answer to a `CatchUpRequest`: up to
    /// [`CATCHUP_ANSWER`] pages. A driver reads as many for a learner that waits
    /// for old records
    /// ([`ColocatedNode::recalls`](crate::ColocatedNode::recalls)): with the
    /// bytes of one page, an answer has one page, and with small pages the
    /// learner pays a round trip and a disk read for each of them. The fold
    /// after a restart and a truncation wait for old records in the same way,
    /// and get as many bytes.
    #[must_use]
    pub fn answer_bytes(&self) -> u64 {
        let pages = self.page_bytes.saturating_mul(CATCHUP_ANSWER as u64);
        pages.min(CATCHUP_ANSWER_BYTES).max(self.page_bytes)
    }

    /// Checks every page against its range.
    ///
    /// # Panics
    ///
    /// If a page is zero or above its ceiling: a programmer error, never an
    /// operating condition (a driver clamps an operator's override first).
    pub fn assert_valid(&self) {
        assert!(
            self.bootstrap_transfers > 0,
            "a matchmaker keeps at least one bootstrap transfer"
        );
        assert!(
            self.bootstrap_transfers <= BOOTSTRAP_TRANSFERS,
            "a matchmaker keeps at most BOOTSTRAP_TRANSFERS bootstrap transfers"
        );
        assert!(
            self.recovery_page > 0,
            "a recovery page visits at least one slot"
        );
        assert!(
            self.recovery_page <= RECOVERY_BATCH,
            "a recovery page never exceeds its ceiling"
        );
        assert!(
            self.promise_page > 0,
            "a promise page carries at least one entry"
        );
        assert!(
            self.promise_page <= PROMISE_BATCH,
            "a promise page never exceeds its ceiling"
        );
        assert!(
            self.apply_page > 0,
            "an apply page releases at least one slot"
        );
        assert!(
            self.apply_page <= APPLY_BATCH,
            "an apply page never exceeds its ceiling"
        );
        assert!(
            self.registry_page > 0,
            "a registry page carries at least one registration"
        );
        assert!(
            self.registry_page <= REGISTRY_PAGE,
            "a registry page never exceeds its ceiling"
        );
        assert!(self.table_page > 0, "a table page carries at least one row");
        assert!(
            self.table_page <= TABLE_PAGE,
            "a table page never exceeds its ceiling"
        );
        assert!(
            self.table_answer > 0,
            "an answer holds at least one table page"
        );
        assert!(
            self.table_answer <= TABLE_ANSWER,
            "an answer of table pages never exceeds its ceiling"
        );
        assert!(
            self.table_patience > 0,
            "a learner gives a trim point up after at least one answer"
        );
        assert!(
            self.table_patience <= TABLE_PATIENCE,
            "the patience for a trim point never exceeds its ceiling"
        );
        assert!(self.page_bytes > 0, "a page budget holds at least one byte");
        assert!(
            self.report_beats > 0,
            "a learner reports at least once in some beats"
        );
    }
}

impl Default for Limits {
    fn default() -> Self {
        Self::DEFAULT
    }
}

// The default limits are valid limits.
const _: () = assert!(Limits::DEFAULT.recovery_page > 0);
const _: () = assert!(Limits::DEFAULT.promise_page > 0);
const _: () = assert!(Limits::DEFAULT.apply_page > 0);
const _: () = assert!(Limits::DEFAULT.registry_page > 0);
const _: () = assert!(Limits::DEFAULT.table_page > 0);
const _: () = assert!(Limits::DEFAULT.table_answer > 0);
const _: () = assert!(Limits::DEFAULT.table_patience > 0);
const _: () = assert!(Limits::DEFAULT.page_bytes > 0);
const _: () = assert!(Limits::DEFAULT.report_beats > 0);

#[cfg(test)]
mod tests;
