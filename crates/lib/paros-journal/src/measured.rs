//! The disk and the network of a task, counted.
//!
//! [`MeasuredStorage`] and [`MeasuredNetwork`] wrap what a program gives to a
//! task, and record into any [`Metrics`]: Prometheus, a map in memory, or
//! nothing. Each one gives every call and every answer through as it is. The
//! storage also reads its clock two times for each write.
//!
//! No label names a journal or a machine: a program with a thousand journals
//! has as many series as a program with one.

use std::io;
use std::time::Duration;

use paros_consensus::Slot;
use paros_consensus::journal::Outcome;
use paros_metrics::{Counter, Definition, Metrics, Unit};

use crate::config::{Address, Role};
use crate::ports::{Clock, DiskProgress, LearnedStorage, Network, Records, Scrub, Storage};
use crate::wire::{ClientAnswer, Packet};

/// `paros.store.writes`
pub static STORE_WRITES: Counter<2> = Counter::new(
    "paros.store.writes",
    "Batches that a task wrote to its store. One that failed may be on the disk or not.",
    Unit::Count,
    &["store", "outcome"],
);

/// `paros.store.write.time`
pub static STORE_WRITE_TIME: Counter<1> = Counter::new(
    "paros.store.write.time",
    "Time in the writes of the store, until the batch was durable or failed.",
    Unit::Nanoseconds,
    &["store"],
);

/// `paros.store.slow_writes`
pub static STORE_SLOW_WRITES: Counter<1> = Counter::new(
    "paros.store.slow_writes",
    "Writes of the store that took longer than the limit for a slow one. An average hides them.",
    Unit::Count,
    &["store"],
);

/// `paros.network.packets`
///
/// To see a machine that is cut off, look at the packets it received: they
/// stop. A `failed` one says something else. A packet that failed to leave had
/// a bad address or did not fit, and a `receive` that failed is the end of the
/// network of the task, and of the task.
///
/// The packets of a [`Handle`](crate::handle::Handle) are not here: it is a
/// client, not a task.
pub static NETWORK_PACKETS: Counter<3> = Counter::new(
    "paros.network.packets",
    "Packets of the tasks of the journals. Sent means given to the network, so a task that is cut off still sends, and receives nothing.",
    Unit::Count,
    &["role", "direction", "outcome"],
);

/// `paros.journal.calls`
///
/// What a client asks of a journal: a write, a truncate, a new writer, and each
/// page of a read. The answer to a change comes from the task that sends it to the
/// client: a node, a replica or an unbatcher. `not_held` is a page that the client
/// asks of another node. `busy` is a call or a page that finds a task at its bound,
/// and that its sender sends again: a call of an operator or of a journal
/// controller too, since the answer does not name the call. The other answers to
/// them are not here, nor the requests that a node gives back, to a batcher or to a
/// client that has none.
pub static CALLS: Counter<1> = Counter::new(
    "paros.journal.calls",
    "Writes, truncates, claims and pages of reads that the tasks answered to clients, and how. Busy also counts the calls of the controllers. One with no answer is in no number here.",
    Unit::Count,
    &["outcome"],
);

/// What this module records: for the check of the names of a program
/// ([`paros_metrics::check_definitions`]).
pub static DEFINITIONS: [&Definition; 5] = [
    STORE_WRITES.definition(),
    STORE_WRITE_TIME.definition(),
    STORE_SLOW_WRITES.definition(),
    NETWORK_PACKETS.definition(),
    CALLS.definition(),
];

const OK: &str = "ok";
const FAILED: &str = "failed";
const SENT: &str = "sent";
const RECEIVED: &str = "received";

const REFUSED: &str = "refused";
const NOT_HELD: &str = "not_held";
const BUSY: &str = "busy";
const ANSWERS: [&str; 4] = [OK, REFUSED, NOT_HELD, BUSY];

/// How `packet` answers what a client asked of the journal: `None` when it does not.
fn answers(packet: &Packet) -> Option<&'static str> {
    match packet {
        Packet::Reply(reply) => Some(match &reply.outcome {
            Outcome::Accepted { .. }
            | Outcome::Duplicate { .. }
            | Outcome::Leader(_)
            | Outcome::Trimmed(_) => OK,
            // No reply has one of the last two (`Reply::outcome`).
            Outcome::Refused(_)
            | Outcome::Truncated(_)
            | Outcome::LeaderRefused(_)
            | Outcome::TruncateRefused(_)
            | Outcome::Repeat(_)
            | Outcome::Stale => REFUSED,
        }),
        Packet::Answer { answer, .. } => match answer {
            ClientAnswer::Records { .. } => Some(OK),
            ClientAnswer::Truncated(_) => Some(REFUSED),
            ClientAnswer::NotServed => Some(NOT_HELD),
            ClientAnswer::Busy => Some(BUSY),
            _ => None,
        },
        _ => None,
    }
}

fn outcome<T>(result: &io::Result<T>) -> &'static str {
    if result.is_ok() { OK } else { FAILED }
}

/// A [`Storage`] that records each write once its outcome is known. A write
/// that is dropped before its end, because its task stopped, is not recorded.
/// A write that hangs shows in no number until the limit of the storage ends it
/// ([`Tunables::storage_timeout`](crate::config::Tunables::storage_timeout)).
#[derive(Debug)]
pub struct MeasuredStorage<S, C, M> {
    storage: S,
    clock: C,
    metrics: M,
    store: &'static str,
    slow: Duration,
}

impl<S: Storage, C: Clock, M: Metrics> MeasuredStorage<S, C, M> {
    /// Counts the writes of `storage`, the store of a `role`. A write that
    /// takes longer than `slow` is a slow one.
    ///
    /// `clock` measures the writes. A simulated clock that drifts moves at each
    /// read, so the times hold its drift, and the run is not the same as one
    /// with no wrapper. A clock with no drift avoids both.
    pub fn new(storage: S, clock: C, metrics: M, role: Role, slow: Duration) -> Self {
        let store = role.name();
        // A series that starts at zero shows its first failure to an alert.
        STORE_WRITES.add(&metrics, [store, OK], 0);
        STORE_WRITES.add(&metrics, [store, FAILED], 0);
        STORE_WRITE_TIME.add(&metrics, [store], 0);
        STORE_SLOW_WRITES.add(&metrics, [store], 0);
        Self {
            storage,
            clock,
            metrics,
            store,
            slow,
        }
    }
}

impl<S: Storage, C: Clock, M: Metrics> Storage for MeasuredStorage<S, C, M> {
    type Image = S::Image;
    type Write = S::Write;

    async fn load(&mut self) -> io::Result<Self::Image> {
        self.storage.load().await
    }

    async fn persist(&mut self, writes: &[Self::Write]) -> io::Result<()> {
        let start = self.clock.now();
        let written = self.storage.persist(writes).await;
        let took = self.clock.now().saturating_sub(start);
        STORE_WRITES.add(&self.metrics, [self.store, outcome(&written)], 1);
        let nanoseconds = u64::try_from(took.as_nanos()).unwrap_or(u64::MAX);
        STORE_WRITE_TIME.add(&self.metrics, [self.store], nanoseconds);
        STORE_SLOW_WRITES.add(&self.metrics, [self.store], u64::from(took > self.slow));
        written
    }

    async fn scrub(&mut self, soon: bool) -> io::Result<Scrub> {
        self.storage.scrub(soon).await
    }
}

impl<S: LearnedStorage, C: Clock, M: Metrics> LearnedStorage for MeasuredStorage<S, C, M> {
    fn progress(&self) -> DiskProgress {
        self.storage.progress()
    }

    fn keep_recent(&mut self, bytes: u64) {
        self.storage.keep_recent(bytes);
    }

    async fn recall(&mut self, slots: &[Slot], max_bytes: u64) -> io::Result<Records> {
        self.storage.recall(slots, max_bytes).await
    }
}

/// A [`Network`] that records each packet once the call that moves it ends.
#[derive(Clone, Debug)]
pub struct MeasuredNetwork<N, M> {
    network: N,
    metrics: M,
    role: &'static str,
}

impl<N: Network, M: Metrics> MeasuredNetwork<N, M> {
    /// Counts the packets of `network`, the one of a `role`.
    pub fn new(network: N, metrics: M, role: Role) -> Self {
        let role = role.name();
        for direction in [SENT, RECEIVED] {
            for outcome in [OK, FAILED] {
                NETWORK_PACKETS.add(&metrics, [role, direction, outcome], 0);
            }
        }
        for outcome in ANSWERS {
            CALLS.add(&metrics, [outcome], 0);
        }
        Self {
            network,
            metrics,
            role,
        }
    }

    fn count<T>(&self, direction: &'static str, result: &io::Result<T>) {
        NETWORK_PACKETS.add(&self.metrics, [self.role, direction, outcome(result)], 1);
    }
}

impl<N: Network, M: Metrics> Network for MeasuredNetwork<N, M> {
    async fn send(&self, to: &Address, packet: Packet) -> io::Result<()> {
        let answered = answers(&packet);
        let sent = self.network.send(to, packet).await;
        self.count(SENT, &sent);
        if let (Some(outcome), Ok(())) = (answered, &sent) {
            CALLS.add(&self.metrics, [outcome], 1);
        }
        sent
    }

    // Cancel safe, as the port asks: nothing waits after the packet came.
    async fn receive(&self) -> io::Result<Packet> {
        let received = self.network.receive().await;
        self.count(RECEIVED, &received);
        received
    }

    fn host(&self, address: &Address) -> String {
        self.network.host(address)
    }

    fn moving(&self, address: &Address) -> Option<paros_consensus::links::Moving> {
        self.network.moving(address)
    }

    fn is_dead(&self, address: &Address) -> bool {
        self.network.is_dead(address)
    }
}

#[cfg(test)]
mod tests;
