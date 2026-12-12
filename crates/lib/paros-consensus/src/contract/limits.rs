//! The **limits** a deployment runs under: the page sizes and the read
//! window the driver picks at boot ([`Limits`]), and the ceilings each one
//! lies under. A limit is per process and never on the wire, so a mix of
//! limits across a pool is legal: a receiver checks a page against the ceiling, never
//! against the sender's size.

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

/// Maximum in-flight rounds one fair re-send page carries — the bound this
/// role enforces in `proposer::Rounds::resend_page`.
pub const RESEND_BATCH: usize = 64;

// A page bound of zero would stall the recovery and the re-send for good.
const _: () = assert!(RECOVERY_BATCH > 0);
const _: () = assert!(RESEND_BATCH > 0);

/// Maximum slots the contiguous apply walk releases in one batch — the
/// ceiling of the page `replica::Replica::advance` walks ([`Limits::apply_page`],
/// #338), so one `Ready` never hands the driver an unbounded run.
pub const APPLY_BATCH: usize = 64;

// A walk that releases nothing per batch would never apply a slot.
const _: () = assert!(APPLY_BATCH > 0);

/// The most decided slots one `CatchUpResponse` carries. A lagging peer that
/// needs more asks again on the next beat, so a large backlog drains over
/// several pages, never one unbounded message. The server cuts each page at
/// this bound, and a receiver ignores a longer page: a correct peer never
/// sends one (decision 30, the trust rule).
pub const CATCHUP_BATCH: usize = 64;

// A replay page that carries nothing could never heal a laggard.
const _: () = assert!(CATCHUP_BATCH > 0);

/// The read window: the ticks a pending quorum read — waiting for its row
/// to answer whole, or for the replica to cover the index it settled on —
/// may wait before the deployment garbage-collects it (lost acks, an
/// unreachable row). Dropped silently: a read carries no durable
/// obligation, and the driver owns the client reply (its retry sweep
/// answers first, inside this window). A watermark raised by an accept
/// that never decided needs the next leader's gap fill to be covered, which
/// is why the window is not shorter than an election.
pub const READ_TTL_TICKS: u64 = 20;

// A read must outlive the tick it opened in, or no row could ever answer it.
const _: () = assert!(READ_TTL_TICKS > 0);

/// The re-sends ([`crate::ColocatedNode::resend_pending`]) a leader's open
/// round on a grid waits for its column before the leader moves it to the
/// next column (Compartmentalized Paxos §3.2: Phase 2 goes to "an arbitrary
/// column"). One dead acceptor stops its column, so a round there never
/// gets a Phase-2 quorum; the move reaches a live column after at most
/// `cols - 1` moves. Each move of a round doubles its wait
/// ([`COLUMN_MOVE_BACKOFF_CAP`]), so a round whose columns are slow, not
/// dead, stops moving once the wait outlasts the delay.
pub const COLUMN_MOVE_RESENDS: u64 = 3;
// A round that moved on its first re-send would never wait for its column.
const _: () = assert!(COLUMN_MOVE_RESENDS > 1);

/// The largest exponent of the doubling wait between two moves of one round
/// ([`COLUMN_MOVE_RESENDS`]): after this many moves the wait stays at
/// `COLUMN_MOVE_RESENDS * 2^COLUMN_MOVE_BACKOFF_CAP` re-sends.
pub const COLUMN_MOVE_BACKOFF_CAP: u32 = 6;
const _: () = assert!(COLUMN_MOVE_BACKOFF_CAP < 32);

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

/// The page sizes, the page byte budget and the proxy retention one
/// deployment runs under (#330, #338), handed to its constructor and fixed
/// for the incarnation. [`Limits::DEFAULT`] runs every page at its ceiling,
/// with no byte budget.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    /// The most rounds one page of a leader's recovery visits (#330), in
    /// `1..=RECOVERY_BATCH`.
    pub recovery_page: usize,
    /// The most accepted records and faulty entries one `Promise` carries
    /// before its continuation cursor (#338), in `1..=PROMISE_BATCH`.
    pub promise_page: usize,
    /// The most open rounds one re-send page carries (#338), in
    /// `1..=RESEND_BATCH`.
    pub resend_page: usize,
    /// The most chosen slots one apply walk folds before it yields (#338),
    /// in `1..=APPLY_BATCH`.
    pub apply_page: usize,
    /// The most registrations one `Registered` answer carries (#338), in
    /// `1..=REGISTRY_PAGE`.
    pub registry_page: usize,
    /// How many re-fan-outs a proxy leader gives an open round before
    /// [`crate::ProxyLeader::tick`] evicts it (bounded retention), at least
    /// one. An eviction is never a decision: the leader's re-delegation and
    /// take-back recover a round that is still needed. `u64::MAX` keeps
    /// every round until it closes.
    pub proxy_retention: u64,
    /// The most bytes of commands one `Promise` page or one
    /// `CatchUpResponse` carries, by the weight of each command
    /// ([`crate::types::Weigh`]), at least one. A page stops before the entry that
    /// would pass it, except that a page always holds its first entry, so
    /// a command above the budget still crosses. A page cut by bytes
    /// carries a continuation like a full page. A driver whose transport
    /// has a frame limit sets it to its largest command; `u64::MAX` cuts
    /// pages by count alone.
    pub page_bytes: u64,
}

impl Limits {
    /// Every page at its ceiling, and every proxy round kept until it
    /// closes.
    pub const DEFAULT: Limits = Limits {
        recovery_page: RECOVERY_BATCH,
        promise_page: PROMISE_BATCH,
        resend_page: RESEND_BATCH,
        apply_page: APPLY_BATCH,
        registry_page: REGISTRY_PAGE,
        proxy_retention: u64::MAX,
        page_bytes: u64::MAX,
    };

    /// Checks every page against its range.
    ///
    /// # Panics
    ///
    /// If a page is zero or above its ceiling: a programmer error, never an
    /// operating condition (a driver clamps an operator's override first).
    pub fn assert_valid(&self) {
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
            self.resend_page > 0,
            "a re-send page carries at least one round"
        );
        assert!(
            self.resend_page <= RESEND_BATCH,
            "a re-send page never exceeds its ceiling"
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
        assert!(
            self.proxy_retention > 0,
            "a proxy keeps a round for at least one re-fan-out"
        );
        assert!(self.page_bytes > 0, "a page budget holds at least one byte");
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
const _: () = assert!(Limits::DEFAULT.resend_page > 0);
const _: () = assert!(Limits::DEFAULT.apply_page > 0);
const _: () = assert!(Limits::DEFAULT.registry_page > 0);
const _: () = assert!(Limits::DEFAULT.proxy_retention > 0);
const _: () = assert!(Limits::DEFAULT.page_bytes > 0);

#[cfg(test)]
mod tests;
