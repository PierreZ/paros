//! The thin wrappers of the runner around the storage and the network of a
//! node of paros-journal. They call the [`Recorder`] and change nothing:
//! the code of the node does not know that it is observed.
//!
//! - [`RecordedStorage`]: after a boot, the promise, the votes and the
//!   damaged records that the node read back; after a persist returns, each promise and each vote of
//!   the batch, now durable.
//! - [`RecordedNetwork`]: before a packet leaves, each promise and each
//!   vote that it carries.
//!
//! The judge of votes reads these events: a promise or a vote that leaves
//! before it is durable turns the run red.

use std::io;
use std::sync::Arc;

use paros_consensus::contract::AcceptorWrite;
use paros_consensus::journal::command_fingerprint;
use paros_consensus::{Message, Slot, WriteOp};
use paros_journal::config::Address;
use paros_journal::ports::{Network, Storage};
use paros_journal::wire::{ClientAnswer, Feedback, Packet};
use paros_journal_moonpool::PacketTooLarge;

use crate::event::{Ballot, DamagedRecord, VoteRecord};
use crate::runner::Recorder;

/// The ballot of the event stream for a ballot of paros-consensus.
fn ballot(ballot: paros_consensus::Ballot) -> Ballot {
    Ballot {
        round: ballot.round,
        node: ballot.node.0,
    }
}

/// The storage of a node, recorded.
pub struct RecordedStorage<S> {
    /// The storage of the node.
    pub inner: S,
    /// Where the events go.
    pub recorder: Recorder,
}

impl<S, I> Storage for RecordedStorage<S>
where
    S: Storage<Image = Option<I>, Write = WriteOp>,
    I: paros_consensus::Storage,
{
    type Image = Option<I>;
    type Write = WriteOp;

    async fn load(&mut self) -> io::Result<Option<I>> {
        // A storage with no identity mark boots no node: nothing to record.
        let Some(image) = self.inner.load().await? else {
            return Ok(None);
        };
        let (hard_state, _) = image.initial_state();
        let mut votes = Vec::new();
        if let Some(last) = image.last_slot() {
            for slot in image.first_slot().0..=last.0 {
                if let Some((at, command)) = image.accepted(Slot(slot)) {
                    votes.push(VoteRecord {
                        slot,
                        ballot: ballot(at),
                        value: command_fingerprint(&command),
                    });
                }
            }
        }
        // A damaged record keeps its slot and ballot, and lost its value.
        let damaged: Vec<DamagedRecord> = image
            .faulty_entries()
            .into_iter()
            .map(|(slot, at)| DamagedRecord {
                slot: slot.0,
                ballot: ballot(at),
            })
            .collect();
        // The promise at a boot is the highest of the stored promise and the
        // ballots of the stored votes, the damaged ones too: a vote is a
        // promise of its ballot.
        let promise = votes
            .iter()
            .map(|vote| vote.ballot)
            .chain(damaged.iter().map(|record| record.ballot))
            .fold(ballot(hard_state.max_promised_ballot), Ord::max);
        self.recorder.booted(promise, votes, damaged);
        Ok(Some(image))
    }

    async fn persist(&mut self, writes: &[WriteOp]) -> io::Result<()> {
        self.inner.persist(writes).await?;
        for write in writes {
            match write {
                WriteOp::Acceptor(AcceptorWrite::SetPromise(promise)) => {
                    self.recorder.promised(ballot(*promise));
                }
                WriteOp::Acceptor(AcceptorWrite::AppendAccepted {
                    slot,
                    ballot: at,
                    value,
                }) => {
                    self.recorder
                        .voted(slot.0, ballot(*at), command_fingerprint(value));
                }
                _ => {}
            }
        }
        Ok(())
    }
}

/// The network of a node, recorded.
pub struct RecordedNetwork<N> {
    /// The network of the node.
    pub inner: N,
    /// Where the events go.
    pub recorder: Recorder,
    /// Called before the node sends that it retired: from then on it never
    /// runs again, even when its process crashes before the task ends.
    pub retiring: Arc<dyn Fn() + Send + Sync>,
    /// Whether the last feedback of the node said that it knows a
    /// configuration that names it: an event is recorded only on a change.
    pub named: std::sync::Mutex<Option<bool>>,
}

impl<N: Network> Network for RecordedNetwork<N> {
    async fn send(&self, to: &Address, packet: Packet) -> io::Result<()> {
        if let Packet::Answer {
            answer: ClientAnswer::Retired,
            ..
        } = &packet
        {
            (self.retiring)();
        }
        if let Packet::Peer { message, .. } = &packet {
            match message {
                Message::Promise {
                    ballot: promised, ..
                } => self.recorder.sends_promise(ballot(*promised)),
                Message::Accepted {
                    ballot: at,
                    slot,
                    vhash,
                    ..
                } => self.recorder.sends_vote(slot.0, ballot(*at), *vhash),
                _ => {}
            }
        }
        if let Packet::Feedback(Feedback::Node(feedback)) = &packet {
            let named = feedback.named > paros_consensus::Ballot::zero();
            let last = self
                .named
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .replace(named);
            if last != Some(named) {
                self.recorder.reports_named(named);
            }
        }
        self.inner.send(to, packet).await
    }

    async fn receive(&self) -> io::Result<Packet> {
        self.inner.receive().await
    }

    fn host(&self, address: &Address) -> String {
        self.inner.host(address)
    }
}

/// The generation and the members, by matchmaker id, of a set that a
/// matchmaker serves.
pub type ServedIds = (u64, Vec<u64>);

/// The network of a matchmaker: it keeps, in `serving`, the generation and
/// the members of the set that the last feedback of the matchmaker says it
/// serves (`None` while it serves none). The quiet tail reads it:
/// the set in force must end with every member serving it.
pub struct ServingNetwork<N> {
    /// The network of the matchmaker.
    pub inner: N,
    /// The set that the last feedback says the matchmaker serves.
    pub serving: Arc<dyn Fn(Option<ServedIds>) + Send + Sync>,
}

impl<N: Network> Network for ServingNetwork<N> {
    async fn send(&self, to: &Address, packet: Packet) -> io::Result<()> {
        if let Packet::Feedback(Feedback::Matchmaker(feedback)) = &packet {
            let serves = feedback.active && feedback.set.contains(feedback.id);
            (self.serving)(serves.then(|| {
                let members = feedback.set.members().iter().map(|id| id.0).collect();
                (feedback.set.generation.0, members)
            }));
        }
        self.inner.send(to, packet).await
    }

    async fn receive(&self) -> io::Result<Packet> {
        self.inner.receive().await
    }

    fn host(&self, address: &Address) -> String {
        self.inner.host(address)
    }
}

/// The network of a task or a client, checked: a packet larger than one
/// frame of the runtime ([`PacketTooLarge`]) would be lost on every try,
/// so it fails the seed. Every packet of a correct journal fits its frame.
pub struct Framed<N> {
    /// The network.
    pub inner: N,
}

impl<N: Network> Network for Framed<N> {
    async fn send(&self, to: &Address, packet: Packet) -> io::Result<()> {
        let sent = self.inner.send(to, packet).await;
        if let Err(error) = &sent
            && let Some(too_large) = error
                .get_ref()
                .and_then(|e| e.downcast_ref::<PacketTooLarge>())
        {
            panic!("a packet of the journal fits its frame: {too_large}");
        }
        sent
    }

    async fn receive(&self) -> io::Result<Packet> {
        self.inner.receive().await
    }

    fn host(&self, address: &Address) -> String {
        self.inner.host(address)
    }
}
