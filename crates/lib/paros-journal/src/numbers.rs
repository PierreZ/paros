//! What a task of a journal knows of itself, counted: the writes of a leader,
//! the campaigns of a node, and why a journal controller waits.
//!
//! [`run_node`](crate::task::run_node) and
//! [`run_controller`](crate::task::run_controller) record here, into any
//! [`Metrics`]. The disk, the network and the answers to clients are in
//! [`measured`](crate::measured).
//!
//! A level belongs to its task: a task that ends, also in the middle of a
//! wait, gives back what it holds. No label names a journal, so a sum says how
//! many journals of a machine wait, and not which ones.

use std::time::Duration;

use paros_consensus::journal::{Command, Op};
use paros_controller::HoldReason;
/// For a task that records nothing.
pub use paros_metrics::NoMetrics;
use paros_metrics::{Counter, Definition, Held, Metrics, Unit, UpDown};

/// `paros.journal.writes`
pub static WRITES: Counter<1> = Counter::new(
    "paros.journal.writes",
    "Batches that a leader proposed: chosen, when it applied them, or dropped, when it stopped to wait. A dropped one can still be chosen later.",
    Unit::Count,
    &["outcome"],
);

/// `paros.journal.write.time`
pub static WRITE_TIME: Counter = Counter::new(
    "paros.journal.write.time",
    "Time from the arrival of each chosen batch at its leader until the leader applied it. The leader applies in order, so one late batch delays the ones after it.",
    Unit::Nanoseconds,
    &[],
);

/// `paros.journal.writes.waiting`
pub static WRITES_WAITING: UpDown = UpDown::new(
    "paros.journal.writes.waiting",
    "Batches that a leader proposed and did not apply yet. A node that lost its place keeps them for a moment.",
    Unit::Count,
    &[],
);

/// `paros.journal.records`
pub static RECORDS: Counter = Counter::new(
    "paros.journal.records",
    "Records of the batches that were chosen, counted by the leader that proposed them. A copy, or a write that its journal then refuses, counts too.",
    Unit::Count,
    &[],
);

/// `paros.journal.record`
pub static RECORD_BYTES: Counter = Counter::new(
    "paros.journal.record",
    "Bytes of the records of the batches that were chosen.",
    Unit::Bytes,
    &[],
);

/// `paros.journal.calls.held`
pub static CALLS_HELD: UpDown<1> = UpDown::new(
    "paros.journal.calls.held",
    "Calls that take a place in a node: a `read` that waits, or a change that the node has `remembered` for a while to know a copy.",
    Unit::Count,
    &["kind"],
);

/// `paros.journal.calls.held.limit`
pub static CALLS_HELD_LIMIT: UpDown<1> = UpDown::new(
    "paros.journal.calls.held.limit",
    "Calls that the nodes can hold, all nodes together. One node at its own limit answers busy.",
    Unit::Count,
    &["kind"],
);

/// `paros.journal.campaigns`
pub static CAMPAIGNS: Counter = Counter::new(
    "paros.journal.campaigns",
    "Rounds that a node opened to become the leader of its journal, or, as the leader, to move it.",
    Unit::Count,
    &[],
);

/// `paros.journal.leads`
pub static LEADS: UpDown = UpDown::new(
    "paros.journal.leads",
    "Journals whose leader is here. A leader that is cut off counts until it knows.",
    Unit::Count,
    &[],
);

/// `paros.journal.holding`
pub static HOLDING: UpDown<1> = UpDown::new(
    "paros.journal.holding",
    "Journal controllers that want to change their journal and must wait, by what they wait for. Each controller of a journal counts.",
    Unit::Count,
    &["reason"],
);

/// What this module records: for the check of the names of a program
/// ([`paros_metrics::check_definitions`]).
pub static DEFINITIONS: [&Definition; 10] = [
    WRITES.definition(),
    WRITE_TIME.definition(),
    WRITES_WAITING.definition(),
    RECORDS.definition(),
    RECORD_BYTES.definition(),
    CALLS_HELD.definition(),
    CALLS_HELD_LIMIT.definition(),
    CAMPAIGNS.definition(),
    LEADS.definition(),
    HOLDING.definition(),
];

const CHOSEN: &str = "chosen";
const DROPPED: &str = "dropped";
const READ: &str = "read";
const REMEMBERED: &str = "remembered";

/// The label of each [`HoldReason`].
const REASONS: [&str; 10] = [
    "no_leader",
    "leadership_moves",
    "matchmakers",
    "phase1_lost",
    "unsettled",
    "gc_not_effective",
    "no_spare",
    "spare_not_admitted",
    "new_configuration_lost",
    "no_spare_matchmaker",
];

fn reason(hold: &HoldReason) -> &'static str {
    let index = match hold {
        HoldReason::NoLeader => 0,
        HoldReason::LeadershipMoves => 1,
        HoldReason::Matchmakers => 2,
        HoldReason::Phase1Lost => 3,
        HoldReason::Unsettled => 4,
        HoldReason::GcNotEffective => 5,
        HoldReason::NoSpare { .. } => 6,
        HoldReason::SpareNotAdmitted { .. } => 7,
        HoldReason::NewConfigurationLost { .. } => 8,
        HoldReason::NoSpareMatchmaker { .. } => 9,
    };
    REASONS[index]
}

/// The part of one task in a level. Its drop gives the part back.
struct Part<M: Metrics, const N: usize> {
    level: &'static UpDown<N>,
    labels: [&'static str; N],
    held: Held<M, N>,
    by: usize,
}

impl<M: Metrics + Clone, const N: usize> Part<M, N> {
    fn new(level: &'static UpDown<N>, metrics: &M, labels: [&'static str; N]) -> Self {
        Self {
            level,
            labels,
            held: level.hold(metrics.clone(), labels, 0),
            by: 0,
        }
    }

    fn set(&mut self, metrics: &M, by: usize) {
        if self.by != by {
            let part = u32::try_from(by).unwrap_or(u32::MAX);
            self.held = self.level.hold(metrics.clone(), self.labels, part);
            self.by = by;
        }
    }
}

/// The numbers of one node.
pub(crate) struct NodeNumbers<M: Metrics> {
    metrics: M,
    waiting: Part<M, 0>,
    reads: Part<M, 1>,
    remembered: Part<M, 1>,
    leads: Part<M, 0>,
    _limits: [Held<M, 1>; 2],
}

/// What a node holds after an input.
pub(crate) struct Holds {
    /// Batches that it proposed and does not know chosen.
    pub(crate) waiting: usize,
    /// Reads.
    pub(crate) reads: usize,
    /// Changes that it took lately.
    pub(crate) remembered: usize,
    pub(crate) leads: bool,
}

impl<M: Metrics + Clone> NodeNumbers<M> {
    /// The numbers of a node that holds at most `limit` calls of each kind.
    pub(crate) fn new(metrics: M, limit: usize) -> Self {
        // A series that starts at zero shows its first event to an alert.
        for outcome in [CHOSEN, DROPPED] {
            WRITES.add(&metrics, [outcome], 0);
        }
        for counter in [&WRITE_TIME, &RECORDS, &RECORD_BYTES, &CAMPAIGNS] {
            counter.add(&metrics, [], 0);
        }
        let limit = u32::try_from(limit).unwrap_or(u32::MAX);
        Self {
            waiting: Part::new(&WRITES_WAITING, &metrics, []),
            reads: Part::new(&CALLS_HELD, &metrics, [READ]),
            remembered: Part::new(&CALLS_HELD, &metrics, [REMEMBERED]),
            leads: Part::new(&LEADS, &metrics, []),
            _limits: [READ, REMEMBERED]
                .map(|kind| CALLS_HELD_LIMIT.hold(metrics.clone(), [kind], limit)),
            metrics,
        }
    }

    /// The node holds `now`.
    pub(crate) fn holds(&mut self, now: &Holds) {
        self.waiting.set(&self.metrics, now.waiting);
        self.reads.set(&self.metrics, now.reads);
        self.remembered.set(&self.metrics, now.remembered);
        self.leads.set(&self.metrics, usize::from(now.leads));
    }

    pub(crate) fn campaigned(&self) {
        CAMPAIGNS.add(&self.metrics, [], 1);
    }

    /// `command` was chosen `took` after it came.
    pub(crate) fn chosen(&self, command: &Command, took: Duration) {
        let (mut records, mut bytes) = (0, 0);
        for request in command.requests() {
            if let Op::Write(entry) = &request.op {
                records += entry.records.len();
                bytes += entry
                    .records
                    .iter()
                    .map(|record| record.len())
                    .sum::<usize>();
            }
        }
        WRITES.add(&self.metrics, [CHOSEN], 1);
        let took = u64::try_from(took.as_nanos()).unwrap_or(u64::MAX);
        WRITE_TIME.add(&self.metrics, [], took);
        RECORDS.add(&self.metrics, [], records as u64);
        RECORD_BYTES.add(&self.metrics, [], bytes as u64);
    }

    /// The node does not wait any more for `batches` that it proposed.
    pub(crate) fn dropped(&self, batches: usize) {
        WRITES.add(&self.metrics, [DROPPED], batches as u64);
    }
}

/// Why one journal controller waits.
pub(crate) struct Holding<M: Metrics> {
    metrics: M,
    reason: Option<(&'static str, Held<M, 1>)>,
}

impl<M: Metrics + Clone> Holding<M> {
    pub(crate) fn new(metrics: M) -> Self {
        for reason in REASONS {
            HOLDING.change(&metrics, [reason], 0);
        }
        Self {
            metrics,
            reason: None,
        }
    }

    /// The controller waits for `hold`, or for nothing.
    pub(crate) fn set(&mut self, hold: Option<&HoldReason>) {
        let now = hold.map(reason);
        if self.reason.as_ref().map(|(reason, _)| *reason) != now {
            self.reason =
                now.map(|reason| (reason, HOLDING.hold(self.metrics.clone(), [reason], 1)));
        }
    }
}

#[cfg(test)]
mod tests;
