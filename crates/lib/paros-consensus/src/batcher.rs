//! **Batchers and unbatchers** (#145, Compartmentalized Paxos §4.1-§4.2,
//! `docs/knowledge/concepts/batchers.md`): the two stateless roles beside
//! the write path. A batcher puts many clients' requests into one Paxos
//! slot; an unbatcher sends each result of a slot to its client.
//!
//! A slot holds a **batch of requests** ([`Command::Batch`]), and the
//! replica judges each request alone, in batch order: a batch merges no
//! write and changes nothing a client can observe beside the order. So a
//! batcher batches every journal of either writer mode, and every kind of
//! request.
//!
//! - [`Batcher`] is pure accumulation with a flush rule: one lane per
//!   journal, flushed when it holds [`BatchLimits::flush_requests`]
//!   requests, when the next request would pass the leader's limits, or at
//!   a driver-delivered [`Batcher::tick`] (the core has no timer). Lanes
//!   never mix journals: a [`Batch`] names one journal. A request over the
//!   limits by itself goes alone, and the driver of the leader refuses
//!   or drops it at the edge.
//! - **Re-send to a new leader** (frankenpaxos `Batcher`): a batch that a
//!   node refused because it does not lead is held
//!   ([`Batcher::not_leader`]), and goes out again once the driver learns
//!   a new leader ([`Batcher::leader_changed`]). A batch can so reach two
//!   leaders and be chosen two times: the client table runs each request
//!   once ([`crate::journal::state`]). A batch that a leader took and then
//!   lost is not held: the client sends its request again.
//! - [`Unbatcher`] is a pure scatter: from a replica's [`ResultBatch`] to
//!   one [`Reply`] for each client.
//!
//! [`Command::Batch`]: crate::journal::Command::Batch

use std::collections::BTreeMap;

use crate::contract::reply::{Reply, ResultBatch};
use crate::journal::{JournalId, Request};

/// The flush rule's bounds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BatchLimits {
    /// The most records the writes of one batch may carry together: the
    /// leader's `max_batch_records`. At least 1.
    pub max_records: usize,
    /// The most record bytes the writes of one batch may carry together:
    /// the leader's `max_batch_bytes`. At least 1.
    pub max_bytes: usize,
    /// A lane flushes once it holds this many requests, before a tick (the
    /// paper's batch size). At least 1: every request flushes at once.
    pub flush_requests: usize,
}

impl BatchLimits {
    /// Whether the bounds are usable: every bound at least 1.
    #[must_use]
    pub fn valid(&self) -> bool {
        self.max_records >= 1 && self.max_bytes >= 1 && self.flush_requests >= 1
    }
}

/// The requests of one journal a batcher sends as one slot's value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Batch {
    /// The journal every request names.
    pub journal: JournalId,
    /// The requests, in the order they were pushed. At least one.
    pub requests: Vec<Request>,
}

impl Batch {
    /// The records its writes carry.
    #[must_use]
    pub fn records(&self) -> usize {
        records_of(&self.requests)
    }

    /// The record bytes its writes carry.
    #[must_use]
    pub fn bytes(&self) -> usize {
        bytes_of(&self.requests)
    }
}

/// The records the writes of `requests` carry.
fn records_of(requests: &[Request]) -> usize {
    requests
        .iter()
        .filter_map(Request::write)
        .map(|entry| entry.records.len())
        .fold(0, usize::saturating_add)
}

/// The record bytes the writes of `requests` carry.
fn bytes_of(requests: &[Request]) -> usize {
    requests
        .iter()
        .filter_map(Request::write)
        .flat_map(|entry| &entry.records)
        .map(|record| record.len())
        .fold(0, usize::saturating_add)
}

/// Pure accumulation of requests, one lane per journal, and the batches a
/// non-leader refused (see the module doc).
#[derive(Debug)]
pub struct Batcher {
    limits: BatchLimits,
    lanes: BTreeMap<JournalId, Vec<Request>>,
    held: Vec<Batch>,
}

impl Batcher {
    /// A batcher under `limits`.
    ///
    /// # Panics
    ///
    /// If `limits` is not [`BatchLimits::valid`] (a programmer error: the
    /// caller's knobs keep their floors).
    #[must_use]
    pub fn new(limits: BatchLimits) -> Self {
        assert!(limits.valid(), "a batcher's limits keep their floors");
        let batcher = Self {
            limits,
            lanes: BTreeMap::new(),
            held: Vec::new(),
        };
        assert_eq!(batcher.pending(), 0, "a new batcher holds nothing");
        batcher
    }

    /// Its bounds now.
    #[must_use]
    pub fn limits(&self) -> BatchLimits {
        self.limits
    }

    /// How many requests wait in its lanes.
    #[must_use]
    pub fn pending(&self) -> usize {
        self.lanes.values().map(Vec::len).sum()
    }

    /// How many batches wait for a new leader.
    #[must_use]
    pub fn held(&self) -> usize {
        self.held.len()
    }

    /// Lower its limits to a leader's (`max_records`, `max_bytes`), learned
    /// from a batch the leader refused as too large. A limit only goes down,
    /// and never below 1. A lane over the new limits goes out at its next
    /// flush, whole: the leader refuses it again, and the caller sends each
    /// request alone.
    ///
    /// # Panics
    ///
    /// Never: the asserts check that the limits keep their floors.
    pub fn lower_limits(&mut self, max_records: usize, max_bytes: usize) {
        let before = self.limits;
        self.limits.max_records = self.limits.max_records.min(max_records.max(1));
        self.limits.max_bytes = self.limits.max_bytes.min(max_bytes.max(1));
        assert!(self.limits.valid(), "lowered limits keep their floors");
        assert!(
            self.limits.max_records <= before.max_records
                && self.limits.max_bytes <= before.max_bytes,
            "a limit only goes down"
        );
    }

    /// Whether `requests` together are within the limits.
    fn fits(&self, requests: &[Request]) -> bool {
        records_of(requests) <= self.limits.max_records
            && bytes_of(requests) <= self.limits.max_bytes
    }

    /// Queue `request` for `journal`. Returns the batches to send now, in
    /// order: the journal's lane when this request would pass the limits
    /// beside it, a request that goes alone (over the limits by itself), or
    /// the lane once it holds [`BatchLimits::flush_requests`] requests.
    ///
    /// # Panics
    ///
    /// Never: the asserts check that every lane stays within the limits.
    pub fn push(&mut self, journal: JournalId, request: Request) -> Vec<Batch> {
        let before = self.pending();
        let mut out = Vec::new();
        let alone = std::slice::from_ref(&request);
        if !self.fits(alone) {
            // Alone, after the requests that came before it on its journal.
            if let Some(lane) = self.lanes.get_mut(&journal)
                && !lane.is_empty()
            {
                out.push(Batch {
                    journal,
                    requests: std::mem::take(lane),
                });
            }
            out.push(Batch {
                journal,
                requests: vec![request],
            });
            probe!(reachable, "batcher: a write goes alone");
            assert!(self.pending() <= before, "a lone request queues nothing");
            return out;
        }
        let mut lane = self.lanes.remove(&journal).unwrap_or_default();
        lane.push(request);
        if !self.fits(&lane) {
            let last = lane.pop().expect("the lane holds the new request");
            assert!(
                !lane.is_empty(),
                "a request that fits alone fits an empty lane"
            );
            out.push(Batch {
                journal,
                requests: std::mem::replace(&mut lane, vec![last]),
            });
        }
        assert!(self.fits(&lane), "a lane stays within the limits");
        if lane.len() >= self.limits.flush_requests {
            out.push(Batch {
                journal,
                requests: std::mem::take(&mut lane),
            });
        }
        if !lane.is_empty() {
            self.lanes.insert(journal, lane);
        }
        for batch in &out {
            assert_eq!(batch.journal, journal, "a push flushes only its journal");
            assert!(!batch.requests.is_empty(), "a batch holds a request");
        }
        out
    }

    /// Flush every lane that holds a request, in journal order: the
    /// driver-delivered tick of the flush rule.
    ///
    /// # Panics
    ///
    /// Never: the asserts check that every lane is empty after it.
    pub fn tick(&mut self) -> Vec<Batch> {
        let out: Vec<Batch> = std::mem::take(&mut self.lanes)
            .into_iter()
            .filter(|(_, requests)| !requests.is_empty())
            .map(|(journal, requests)| Batch { journal, requests })
            .collect();
        assert_eq!(self.pending(), 0, "a tick flushes every lane");
        for batch in &out {
            assert!(!batch.requests.is_empty(), "a batch holds a request");
        }
        out
    }

    /// The node `batch` went to does not lead: hold the batch until the
    /// driver learns a new leader.
    ///
    /// # Panics
    ///
    /// If `batch` holds no request: the batcher never sent one.
    pub fn not_leader(&mut self, batch: Batch) {
        assert!(!batch.requests.is_empty(), "a held batch holds a request");
        let held = self.held.len();
        self.held.push(batch);
        assert!(self.held.len() == held + 1, "a refused batch is held");
    }

    /// The driver learned a new leader: the held batches, in the order they
    /// were refused, to send to it. A batch the new leader refuses again
    /// comes back through [`Batcher::not_leader`].
    ///
    /// # Panics
    ///
    /// Never: the assert checks that nothing stays held.
    pub fn leader_changed(&mut self) -> Vec<Batch> {
        let out = std::mem::take(&mut self.held);
        probe!(
            sometimes,
            !out.is_empty(),
            "batcher: a held batch goes to a new leader"
        );
        assert!(self.held.is_empty(), "a new leader takes every held batch");
        out
    }
}

/// The **unbatcher** (§4.2): a stateless role that turns a replica's
/// [`ResultBatch`] into one [`Reply`] for each client. It holds nothing, so
/// any unbatcher serves any batch, and a lost batch is healed by the
/// client's own re-send.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Unbatcher;

impl Unbatcher {
    /// The replies of `batch`, each to its own client, in batch order.
    ///
    /// # Panics
    ///
    /// If a reply names no client or another slot: a replica builds each
    /// batch from one slot's requests of a client, so this is a programmer
    /// error.
    #[must_use]
    pub fn scatter(batch: ResultBatch) -> Vec<Reply> {
        let count = batch.replies.len();
        for reply in &batch.replies {
            assert!(reply.client.is_set(), "a reply names its client");
            assert!(reply.slot == batch.slot, "a reply names its batch's slot");
        }
        probe!(
            sometimes,
            count > 1,
            "unbatcher: a result batch answers several clients"
        );
        let replies = batch.replies;
        assert!(replies.len() == count, "one reply for each result");
        replies
    }
}

#[cfg(test)]
mod tests;
