//! The thin wrappers of the runner around the storage and the network of a
//! node of paros-journal. They call the [`Recorder`] and change nothing:
//! the code of the node does not know that it is observed.
//!
//! - [`RecordedStorage`]: after a boot, the promise, the votes and the
//!   damaged records that the node read back; after a persist returns, each promise and each vote of
//!   the batch, now durable.
//! - [`RecordedMatchmakerStorage`]: a chosen set, once: the successor of
//!   the set of a matchmaker, when a persist that writes it returns or
//!   when a boot reads it back (a persist can fail after its batch is
//!   durable), and the set whose registry a member installs.
//! - [`RecordedNetwork`]: before a packet leaves, each promise and each
//!   vote that it carries, each result of a request (a reply, or the
//!   results of a slot to an unbatcher), and the feedback of a node or a
//!   matchmaker ([`Report`]), when it changed.
//!
//! Each storage wrapper also judges its store against moonpool's fault
//! engine ([`Agreement`]).
//!
//! The judge of votes reads the promises and the votes: a promise or a vote
//! that leaves before it is durable turns the run red. The judge of the
//! quiet tail reads the reports: the state that the journal settled in.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::Arc;

use moonpool_sim::assert_sometimes;
use paros_consensus::contract::AcceptorWrite;
use paros_consensus::contract::feedback::{MatchmakerFeedback, NodeFeedback};
use paros_consensus::journal::state::JournalState;
use paros_consensus::journal::{Outcome, command_fingerprint};
use paros_consensus::matchmaker::{
    MatchmakerHardState, MatchmakerWriteOp, ReconfigurePurpose, RegistryStorage, ToMatchmaker,
};
use paros_consensus::membership::MatchmakerId;
use paros_consensus::{Message, NodeId, Slot, Storage as _, WriteOp};
use paros_journal::config::Address;
use paros_journal::ports::{Network, Storage};
use paros_journal::wire::{ClientAnswer, ClientCall, Feedback, Packet};
use paros_journal_moonpool::PacketTooLarge;
use paros_journal_moonpool::storage::{NodeImage, NodeRecord};

use super::agreement::Agreement;
use crate::event::{
    AcceptorId, Ballot, DamagedRecord, LeadReport, MatchmakerRef, MatchmakerReport, NodeReport,
    VoteRecord,
};
use crate::runner::Recorder;

/// The ballot of the event stream for a ballot of paros-consensus.
pub(super) fn ballot(ballot: paros_consensus::Ballot) -> Ballot {
    Ballot {
        round: ballot.round,
        node: ballot.node.0,
        step: ballot.step,
    }
}

/// The storage of a matchmaker, recorded.
pub struct RecordedMatchmakerStorage<S> {
    /// The storage of the matchmaker.
    inner: S,
    /// Where the events go.
    recorder: Recorder,
    /// The generation of the last chosen set recorded since this boot.
    learned: Option<u64>,
    /// The sets that the matchmaker holds a bootstrap for, by generation:
    /// a member installs only the registry of one of them, once chosen.
    bootstraps: BTreeMap<u64, Vec<MatchmakerRef>>,
    /// The judge of the store against the fault engine.
    agreement: Agreement,
}

impl<S> RecordedMatchmakerStorage<S> {
    /// The storage `inner` of a matchmaker that boots, recorded.
    pub fn new(inner: S, recorder: &Recorder, agreement: Agreement) -> Self {
        Self {
            inner,
            recorder: recorder.clone(),
            learned: None,
            bootstraps: BTreeMap::new(),
            agreement,
        }
    }

    /// Remembers the bootstraps of `scalars` and records their successor
    /// once.
    fn learn(&mut self, scalars: &MatchmakerHardState) {
        for bootstrap in &scalars.pending {
            self.bootstraps.insert(
                bootstrap.set.generation.0,
                matchmakers(bootstrap.set.members()),
            );
        }
        if let Some(successor) = &scalars.successor {
            self.chosen(successor.generation.0, matchmakers(successor.members()));
        }
    }

    /// Records the set `members` of `generation` chosen, once for each
    /// boot and higher generation.
    fn chosen(&mut self, generation: u64, members: Vec<MatchmakerRef>) {
        if self.learned.is_none_or(|known| generation > known) {
            self.learned = Some(generation);
            self.recorder.chose_set(generation, members);
        }
    }
}

impl<S> Storage for RecordedMatchmakerStorage<S>
where
    S: Storage<Write = MatchmakerWriteOp>,
    S::Image: RegistryStorage,
{
    type Image = S::Image;
    type Write = MatchmakerWriteOp;

    async fn load(&mut self) -> io::Result<S::Image> {
        self.agreement.before_open();
        let image = self.agreement.judge(self.inner.load().await)?;
        self.agreement.opened_clean();
        // A batch can be durable and its persist still fail: the boot
        // finds the successor first.
        self.learn(&image.initial_state());
        Ok(image)
    }

    async fn persist(&mut self, writes: &[MatchmakerWriteOp]) -> io::Result<()> {
        self.inner.persist(writes).await?;
        for write in writes {
            match write {
                MatchmakerWriteOp::SetScalars(scalars) => self.learn(scalars),
                MatchmakerWriteOp::InstallRegistry { scalars, .. } => {
                    let generation = scalars.generation.0;
                    if let Some(members) = self.bootstraps.get(&generation).cloned() {
                        self.chosen(generation, members);
                    }
                    self.learn(scalars);
                }
                _ => {}
            }
        }
        Ok(())
    }

    async fn scrub(&mut self, spare: bool) -> io::Result<bool> {
        let scrubbed = self.inner.scrub(spare).await;
        self.agreement.judge(scrubbed)
    }
}

/// Under a leader, a client table with this many truncates does not fit in
/// the metainfo of a moonpool journal (4,004 bytes): the row of each one
/// holds a random client id and a random leader uuid, 26 bytes.
const CROWDED_TABLE: usize = 154;

/// The clients of `state` whose last request was a truncate that applied.
fn trims(state: &JournalState) -> usize {
    let outcomes = state.clients.values().map(|row| &row.outcome);
    outcomes
        .filter(|outcome| matches!(outcome, Outcome::Trimmed(view) if view.leader.is_some()))
        .count()
}

/// The storage of a node, recorded.
pub struct RecordedStorage<S> {
    /// The storage of the node.
    pub inner: S,
    /// Where the events go.
    pub recorder: Recorder,
    /// The judge of the store against the fault engine.
    pub agreement: Agreement,
    /// The node booted with a damaged sealed state and did not write it
    /// again yet.
    pub sealed_damaged: bool,
}

impl<S> Storage for RecordedStorage<S>
where
    S: Storage<Image = Option<NodeImage>, Write = WriteOp>,
{
    type Image = Option<NodeImage>;
    type Write = WriteOp;

    async fn load(&mut self) -> io::Result<Option<NodeImage>> {
        self.agreement.before_open();
        // A storage with no identity mark boots no node: nothing to record.
        let Some(image) = self.agreement.judge(self.inner.load().await)? else {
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
        let lost: BTreeSet<u64> = damaged
            .iter()
            .map(|record| NodeRecord::Vote(Slot(record.slot)).id())
            .chain(
                image
                    .learned_faulty()
                    .iter()
                    .map(|slot| NodeRecord::Learned(*slot).id()),
            )
            .chain(image.sealed_damaged().then(|| NodeRecord::Sealed.id()))
            .collect();
        if lost.is_empty() {
            self.agreement.opened_clean();
        } else {
            self.agreement.opened_damaged(&lost);
        }
        assert_sometimes!(
            image.sealed_damaged(),
            "journal-sim: a node boots with a damaged sealed state"
        );
        self.sealed_damaged = image.sealed_damaged();
        // The promise at a boot is the highest of the stored promise and the
        // ballots of the stored votes, the damaged ones too: a vote is a
        // promise of its ballot.
        let promise = votes
            .iter()
            .map(|vote| vote.ballot)
            .chain(damaged.iter().map(|record| record.ballot))
            .fold(ballot(hard_state.max_promised_ballot), Ord::max);
        self.recorder.booted(
            promise,
            votes,
            damaged,
            image.learned_faulty().iter().map(|slot| slot.0).collect(),
        );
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
                WriteOp::Learned { slot, .. } => self.recorder.learned(slot.0),
                WriteOp::Truncate { sealed: state, .. } | WriteOp::TrimmedTo { state, .. } => {
                    assert_sometimes!(
                        state.leader.is_some() && trims(state) >= CROWDED_TABLE,
                        "journal-sim: a sealed state outgrows the metainfo"
                    );
                    // A node that still holds its learned records folds them
                    // again and truncates alone: only a trim jump is a heal
                    // from a peer.
                    let damaged = std::mem::take(&mut self.sealed_damaged);
                    assert_sometimes!(
                        damaged && matches!(write, WriteOp::TrimmedTo { .. }),
                        "journal-sim: a peer heals a damaged sealed state"
                    );
                }
                _ => {}
            }
        }
        Ok(())
    }

    async fn scrub(&mut self, spare: bool) -> io::Result<bool> {
        let scrubbed = self.inner.scrub(spare).await;
        self.agreement.judge(scrubbed)
    }
}

/// The network of a node or a matchmaker, recorded.
pub struct RecordedNetwork<N> {
    /// The network of the task.
    pub inner: N,
    /// Where the events go.
    pub recorder: Recorder,
    /// Called before the node sends that it retired: from then on it never
    /// runs again, even when its process crashes before the task ends.
    pub retiring: Arc<dyn Fn() + Send + Sync>,
    /// The last report that this boot recorded, and whether the faults had
    /// stopped then: a report is recorded when it changes, and once more
    /// after the faults stop, so that the last report of a task that runs
    /// is its state now.
    pub last: std::sync::Mutex<Option<(Report, bool)>>,
}

impl<N> RecordedNetwork<N> {
    /// The network `inner` of a task, recorded by `recorder`.
    /// `retiring` runs before the task sends that it retired.
    pub fn new(inner: N, recorder: Recorder, retiring: Arc<dyn Fn() + Send + Sync>) -> Self {
        Self {
            inner,
            recorder,
            retiring,
            last: std::sync::Mutex::new(None),
        }
    }

    /// Records `report` if it differs from the last one of this boot, or
    /// if the faults stopped since then.
    fn report(&self, report: Report) {
        let quiet = self.recorder.quiet();
        let mut last = self
            .last
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if last.as_ref() == Some(&(report.clone(), quiet)) {
            return;
        }
        *last = Some((report.clone(), quiet));
        drop(last);
        match report {
            Report::Node(report) => self.recorder.reports_node(report),
            Report::Matchmaker(report) => self.recorder.reports_matchmaker(report),
        }
    }
}

impl<N> RecordedNetwork<N> {
    /// Records each result that leaves, for the judge of one run per
    /// request.
    fn replies(&self, replies: &[paros_consensus::contract::reply::Reply]) {
        for reply in replies {
            self.recorder
                .sends_reply(reply.client.0, reply.id.0, format!("{:?}", reply.outcome));
        }
    }
}

/// What a task reports, as the event stream holds it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Report {
    /// The report of a node.
    Node(NodeReport),
    /// The report of a matchmaker.
    Matchmaker(MatchmakerReport),
}

/// The acceptors of the event stream for the nodes `ids`.
fn acceptors(ids: &[NodeId]) -> Vec<AcceptorId> {
    ids.iter()
        .map(|id| AcceptorId(u64::from(super::node_task(*id).0)))
        .collect()
}

/// The matchmakers of the event stream for the matchmakers `ids`.
fn matchmakers(ids: &[MatchmakerId]) -> Vec<MatchmakerRef> {
    ids.iter()
        .map(|id| MatchmakerRef(u64::from(super::matchmaker_task(*id).0)))
        .collect()
}

/// The report of the event stream for the feedback of a node, and whether
/// its store is whole.
fn node_report(feedback: &NodeFeedback, whole: bool) -> NodeReport {
    NodeReport {
        whole,
        ballot: ballot(feedback.ballot),
        since: ballot(feedback.since),
        members: acceptors(feedback.acceptors.members()),
        leading: feedback.leading.as_ref().map(|leading| LeadReport {
            settled: leading.settled,
            prior: leading
                .prior
                .iter()
                .map(|config| acceptors(config.members()))
                .collect(),
            missed: leading
                .missed
                .iter()
                .map(|(node, windows)| (AcceptorId(u64::from(super::node_task(*node).0)), *windows))
                .collect(),
        }),
    }
}

/// The report of the event stream for the feedback of a matchmaker.
fn matchmaker_report(feedback: &MatchmakerFeedback) -> MatchmakerReport {
    MatchmakerReport {
        generation: feedback.set.generation.0,
        members: matchmakers(feedback.set.members()),
        active: feedback.active,
        stopped: feedback.stopped,
        retired: acceptors(&feedback.retired),
    }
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
        match &packet {
            Packet::Peer { message, .. } => match message {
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
            },
            Packet::Feedback {
                feedback: Feedback::Node { node, whole },
                ..
            } => {
                self.report(Report::Node(node_report(node, *whole)));
            }
            Packet::Reply(reply) => self.replies(std::slice::from_ref(reply)),
            Packet::Results(results) => self.replies(&results.replies),
            Packet::Feedback {
                feedback: Feedback::Matchmaker(feedback),
                ..
            } => {
                self.report(Report::Matchmaker(matchmaker_report(feedback)));
            }
            _ => {}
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

/// The network of a journal controller, with a coverage mark for each kind
/// of order that it sends. It changes nothing.
pub struct Ordered<N> {
    /// The network of the controller.
    pub inner: N,
}

impl<N: Network> Network for Ordered<N> {
    async fn send(&self, to: &Address, packet: Packet) -> io::Result<()> {
        match &packet {
            Packet::ToMatchmaker {
                request: ToMatchmaker::Reconfigure(request),
                ..
            } => assert_sometimes!(
                matches!(request.purpose, ReconfigurePurpose::Chosen { .. }),
                "journal-sim: a controller tells a matchmaker the set in force"
            ),
            Packet::Call { call, .. } => assert_sometimes!(
                matches!(call, ClientCall::Publish { .. }),
                "journal-sim: a controller tells a node the set in force"
            ),
            _ => {}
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
