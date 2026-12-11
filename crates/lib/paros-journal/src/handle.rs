//! The handle: the four calls of a journal, as a program makes them.
//!
//! A handle sends each call to a node of the journal and waits for the
//! answer. It finds the node that leads by itself: a node that does not
//! lead answers [`ClientAnswer::NotLeader`] with a hint, and nothing was
//! proposed, so the handle asks the hinted node. A call that gets no
//! answer within [`Tunables::call_timeout`](crate::config::Tunables::call_timeout)
//! is [`CallError::Unknown`]: it may be applied later, or never. The handle
//! never sends a call again after it left for a node that may apply it: the
//! program decides that, and a write sent again under the same position is
//! answered as a duplicate by the journal.
//!
//! A handle has its own address. Its answers come through a [`Receiver`],
//! which the program runs beside its calls.

use std::collections::BTreeMap;
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use paros_consensus::NodeId;
use paros_consensus::Value;
use paros_consensus::journal::{JournalView, LeaderUuid, Outcome, Seq};

use crate::config::{Address, JournalConfig};
use crate::ports::{Clock, Network};
use crate::race::{First, Mailbox, first};
use crate::wire::{ClientAnswer, ClientCall, Packet};

/// A write that the journal took.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Written {
    /// The position of the first record.
    pub seq: Seq,
    /// How many records.
    pub count: u64,
    /// The write was a retry of one that the journal took before at `seq`:
    /// nothing moved.
    pub duplicate: bool,
}

/// The records of a read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Page {
    /// The position of the first record.
    pub from: Seq,
    /// The records, in order: every record from `from` to the end of the
    /// journal at the point of the read, or `max` of them.
    pub records: Vec<Value>,
    /// The journal at the point of the read.
    pub view: JournalView,
}

/// Why a call did not do what it asked. Each refusal names the journal as
/// it judged the call.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CallError {
    /// A write was refused: a stale writer, a position that is not the
    /// next one, or records that differ from the ones taken there.
    Refused(JournalView),
    /// The call names a position below `first_seq`: those records are
    /// gone.
    Truncated(JournalView),
    /// A set leader lost: `old` is not the current writer.
    LeaderRefused(JournalView),
    /// A truncate was refused: its writer is not the current one.
    TruncateRefused(JournalView),
    /// The call is shaped for the other writer mode of the journal.
    WrongMode(JournalView),
    /// No answer came in time. The call may be applied later, or never.
    Unknown,
    /// A node answered with an answer that does not fit the call. A
    /// correct journal never does this.
    Unexpected(ClientAnswer),
}

/// The handle of one journal. Clone it to share it: the clones use the same
/// address and the same [`Receiver`].
pub struct Handle<N, C> {
    inner: Arc<Inner<N, C>>,
}

impl<N, C> Clone for Handle<N, C> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

/// The receiver of a handle: it hands each answer that reaches the address
/// of the handle to the call that waits for it. The program runs
/// [`Receiver::run`] beside its calls.
pub struct Receiver<N, C> {
    inner: Arc<Inner<N, C>>,
}

struct Inner<N, C> {
    config: JournalConfig,
    me: Address,
    network: N,
    clock: C,
    next_id: AtomicU64,
    waiting: Mutex<BTreeMap<u64, Mailbox<ClientAnswer>>>,
    /// The node that the next call asks first: the node that leads, as
    /// far as this handle knows, or the node after one that did not answer.
    first: Mutex<Option<NodeId>>,
}

impl<N: Network, C: Clock> Handle<N, C> {
    /// A handle of the journal of `config`, that receives its answers at
    /// `me` through `network`.
    ///
    /// # Panics
    ///
    /// When the journal has no node, or a tunable is below its floor
    /// ([`Tunables::assert_valid`](crate::config::Tunables::assert_valid)):
    /// a programmer error.
    pub fn new(config: JournalConfig, me: Address, network: N, clock: C) -> (Self, Receiver<N, C>) {
        assert!(!config.nodes.is_empty(), "a journal has a node");
        config.tunables.assert_valid();
        let inner = Arc::new(Inner {
            config,
            me,
            network,
            clock,
            next_id: AtomicU64::new(0),
            waiting: Mutex::new(BTreeMap::new()),
            first: Mutex::new(None),
        });
        let receiver = Receiver {
            inner: Arc::clone(&inner),
        };
        (Self { inner }, receiver)
    }

    /// Appends `records` at `seq`, under the writer `leader`. The journal
    /// takes the whole write, or none of it.
    ///
    /// # Errors
    ///
    /// A refusal, or [`CallError::Unknown`] when no answer came in time.
    pub async fn write(
        &self,
        leader: LeaderUuid,
        seq: Seq,
        records: Vec<Value>,
    ) -> Result<Written, CallError> {
        let call = ClientCall::Write {
            leader,
            seq,
            records,
        };
        match self.ask(call).await? {
            ClientAnswer::Applied(Outcome::Accepted { seq, count }) => Ok(Written {
                seq,
                count,
                duplicate: false,
            }),
            ClientAnswer::Applied(Outcome::Duplicate { seq, count }) => Ok(Written {
                seq,
                count,
                duplicate: true,
            }),
            answer => Err(refusal(answer)),
        }
    }

    /// Reads at most `max` records from `from`, at a linearizable point: the
    /// page holds every write that the journal took before the call.
    ///
    /// # Errors
    ///
    /// [`CallError::Truncated`] when `from` is below `first_seq`, or
    /// [`CallError::Unknown`] when no answer came in time.
    pub async fn read(&self, from: Seq, max: usize) -> Result<Page, CallError> {
        match self.ask(ClientCall::Read { from, max }).await? {
            ClientAnswer::Records {
                from,
                records,
                view,
            } => Ok(Page {
                from,
                records,
                view,
            }),
            ClientAnswer::Truncated(view) => Err(CallError::Truncated(view)),
            answer => Err(CallError::Unexpected(answer)),
        }
    }

    /// Makes `new` the writer, if `old` is the current one.
    ///
    /// # Errors
    ///
    /// [`CallError::LeaderRefused`] when `old` is not the current writer,
    /// or [`CallError::Unknown`] when no answer came in time.
    pub async fn set_leader(
        &self,
        new: LeaderUuid,
        old: Option<LeaderUuid>,
    ) -> Result<JournalView, CallError> {
        match self.ask(ClientCall::SetLeader { new, old }).await? {
            ClientAnswer::Applied(Outcome::Leader(view)) => Ok(view),
            answer => Err(refusal(answer)),
        }
    }

    /// Lets every record below `up_to` go, under the writer `leader`.
    ///
    /// # Errors
    ///
    /// [`CallError::TruncateRefused`] when `leader` is not the current
    /// writer, or [`CallError::Unknown`] when no answer came in time.
    pub async fn truncate(&self, leader: LeaderUuid, up_to: Seq) -> Result<JournalView, CallError> {
        match self.ask(ClientCall::Truncate { leader, up_to }).await? {
            ClientAnswer::Applied(Outcome::Trimmed(view)) => Ok(view),
            answer => Err(refusal(answer)),
        }
    }

    /// Sends `call` to the node that leads, as far as this handle knows,
    /// and follows the hints of the nodes that do not lead, until an answer
    /// comes or the call timeout passes.
    async fn ask(&self, call: ClientCall) -> Result<ClientAnswer, CallError> {
        let inner = &self.inner;
        let tunables = inner.config.tunables;
        let deadline = inner.clock.now() + tunables.call_timeout;
        let nodes: Vec<NodeId> = inner.config.nodes.keys().copied().collect();
        let mut target = inner.first().unwrap_or(nodes[0]);
        loop {
            let left = deadline.saturating_sub(inner.clock.now());
            if left.is_zero() {
                return Err(CallError::Unknown);
            }
            let id = inner.next_id.fetch_add(1, Ordering::Relaxed);
            let mailbox = Mailbox::new();
            inner.waiting().insert(id, mailbox.clone());
            let packet = Packet::Call {
                reply_to: inner.me.clone(),
                id,
                call: call.clone(),
            };
            let Some(address) = inner.config.nodes.get(&target) else {
                // A hint that names no node of the journal: forget it, and
                // ask the first node.
                inner.waiting().remove(&id);
                *inner.first_mut() = None;
                target = nodes[0];
                continue;
            };
            // Until this node answers, the next call asks the node after it:
            // the node may be down, or unable to serve (a node may hold a
            // read that it can never finish; the core drops it after its
            // read window, with no answer). The caller may also drop this
            // call before its timeout. So each node gets its turn, and no
            // node holds the handle for ever.
            *inner.first_mut() = Some(after(&nodes, target));
            let _ = inner.network.send(address, packet).await;
            let answer = first(mailbox.take(), inner.clock.sleep(left)).await;
            inner.waiting().remove(&id);
            // A call that left and got no answer may be applied: never send
            // it again.
            let First::Left(answer) = answer else {
                return Err(CallError::Unknown);
            };
            match answer {
                // Nothing was proposed: ask the node that the hint names, or
                // the next node after a beat.
                ClientAnswer::NotLeader(Some(hint)) if hint != target => {
                    *inner.first_mut() = Some(hint);
                    target = hint;
                    // Two nodes with stale beliefs can name each other: each
                    // hop waits one tick, so the nodes beat and the deadline
                    // comes.
                    inner
                        .clock
                        .sleep(pause(inner, tunables.tick, deadline))
                        .await;
                }
                ClientAnswer::NotLeader(_) | ClientAnswer::NotServed => {
                    target = after(&nodes, target);
                    inner
                        .clock
                        .sleep(pause(inner, tunables.tick, deadline))
                        .await;
                }
                ClientAnswer::Lost => return Err(CallError::Unknown),
                answer => {
                    // This node served the call: the next call asks it
                    // first again.
                    *inner.first_mut() = Some(target);
                    return Ok(answer);
                }
            }
        }
    }
}

/// One tick, or less when the deadline comes first.
fn pause<N, C: Clock>(inner: &Inner<N, C>, tick: Duration, deadline: Duration) -> Duration {
    tick.min(deadline.saturating_sub(inner.clock.now()))
}

impl<N: Network, C: Clock> Receiver<N, C> {
    /// Hands each answer that reaches the handle to its call, until the
    /// network of the handle stops.
    ///
    /// # Errors
    ///
    /// The error of the network.
    pub async fn run(self) -> io::Error {
        loop {
            match self.inner.network.receive().await {
                Ok(Packet::Answer { id, answer }) => {
                    if let Some(mailbox) = self.inner.waiting().get(&id) {
                        mailbox.put(answer);
                    }
                }
                // Only answers come to a handle; anything else is not for it.
                Ok(_) => {}
                Err(error) => return error,
            }
        }
    }
}

impl<N, C> Inner<N, C> {
    fn waiting(&self) -> std::sync::MutexGuard<'_, BTreeMap<u64, Mailbox<ClientAnswer>>> {
        self.waiting.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn first(&self) -> Option<NodeId> {
        *self.first_mut()
    }

    fn first_mut(&self) -> std::sync::MutexGuard<'_, Option<NodeId>> {
        self.first.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The node after `target` in `nodes`, in a circle. A `target` that is not
/// in `nodes` gives the first node.
fn after(nodes: &[NodeId], target: NodeId) -> NodeId {
    let next = nodes
        .iter()
        .position(|id| *id == target)
        .map_or(0, |i| i + 1);
    nodes[next % nodes.len()]
}

/// The refusal that an answer of a node names.
fn refusal(answer: ClientAnswer) -> CallError {
    match answer {
        ClientAnswer::Applied(Outcome::Refused(view)) => CallError::Refused(view),
        ClientAnswer::Applied(Outcome::Truncated(view)) | ClientAnswer::Truncated(view) => {
            CallError::Truncated(view)
        }
        ClientAnswer::Applied(Outcome::LeaderRefused(view)) => CallError::LeaderRefused(view),
        ClientAnswer::Applied(Outcome::TruncateRefused(view)) => CallError::TruncateRefused(view),
        ClientAnswer::Applied(Outcome::WrongMode(view)) => CallError::WrongMode(view),
        answer => CallError::Unexpected(answer),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_node_after_goes_round_the_circle() {
        let nodes = [NodeId(1), NodeId(2), NodeId(3)];
        assert_eq!(after(&nodes, NodeId(1)), NodeId(2));
        assert_eq!(after(&nodes, NodeId(2)), NodeId(3));
        assert_eq!(after(&nodes, NodeId(3)), NodeId(1));
    }

    #[test]
    fn a_node_outside_the_journal_gives_the_first_node() {
        let nodes = [NodeId(1), NodeId(2), NodeId(3)];
        assert_eq!(after(&nodes, NodeId(9)), NodeId(1));
    }
}
