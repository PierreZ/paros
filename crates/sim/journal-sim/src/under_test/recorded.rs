//! The thin wrappers of the runner around the storage and the network of a
//! node of paros-journal. They call the [`Recorder`] and change nothing:
//! the code of the node does not know that it is observed.
//!
//! - each storage: every batch before the store takes it, and again once it
//!   is durable, and all that a boot read back, in the types of the event
//!   stream ([`translate`]). The judge of the stores compares the two.
//! - [`RecordedStorage`]: after a boot, the promise, the votes and the
//!   damaged records that the node read back; after a persist returns, each
//!   promise and each vote of the batch, now durable.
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
//! engine ([`Agreement`]), and the two wrappers of a node judge together
//! each report of a whole store ([`WholeReports`]) and each watermark
//! ([`HeldSlots`]).
//!
//! The judge of votes reads the promises and the votes: a promise or a vote
//! that leaves before it is durable turns the run red. The judge of the
//! quiet tail reads the reports: the state that the journal settled in.

use std::collections::BTreeSet;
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
use paros_journal::ports::{DiskProgress, LearnedStorage, Network, Records, Scrub, Storage};
use paros_journal::wire::{ClientAnswer, ClientCall, Feedback, Packet};

use super::helpers::Program;
use paros_journal_moonpool::PacketTooLarge;
use paros_journal_moonpool::storage::{NodeImage, NodeRecord};

use super::agreement::Agreement;
use super::held::HeldSlots;
use super::lossy::{Damaged, LostBase};
use super::matchmaker_task;
use super::translate;
use super::whole::WholeReports;
use crate::event::{AcceptorId, Ballot, LeadReport, MatchmakerRef, MatchmakerReport, NodeReport};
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
            agreement,
        }
    }

    /// Records the successor of `scalars` once.
    fn learn(&mut self, scalars: &MatchmakerHardState) {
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
        let scalars = image.initial_state();
        self.learn(&scalars);
        self.recorder.read_matchmaker_store(
            translate::matchmaker_image(&image),
            translate::is_formatted(&scalars),
        );
        Ok(image)
    }

    async fn persist(&mut self, writes: &[MatchmakerWriteOp]) -> io::Result<()> {
        self.recorder
            .matchmaker_persists(writes.iter().map(translate::matchmaker_write).collect());
        let persisted = self.inner.persist(writes).await;
        self.agreement.judge_running(persisted)?;
        self.recorder.matchmaker_persisted();
        for write in writes {
            match write {
                MatchmakerWriteOp::SetScalars(scalars) => self.learn(scalars),
                MatchmakerWriteOp::InstallRegistry { scalars, .. } => {
                    self.chosen(scalars.generation.0, matchmakers(scalars.members()));
                    self.learn(scalars);
                }
                _ => {}
            }
        }
        Ok(())
    }

    async fn scrub(&mut self, soon: bool) -> io::Result<Scrub> {
        let scrubbed = self.inner.scrub(soon).await;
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

/// The bytes of old records that the judge of a load reads at once.
const OLD_BYTES: u64 = 1024 * 1024;

/// The storage of a node, recorded.
pub struct RecordedStorage<S> {
    /// The storage of the node.
    pub inner: S,
    /// Where the events go.
    pub recorder: Recorder,
    /// The judge of the store against the fault engine.
    pub agreement: Agreement,
    /// The judge of the reports of a whole store, which the network of the
    /// node shares ([`RecordedNetwork::judging`]).
    pub whole: WholeReports,
    /// The judge of the watermarks, which the network of the node shares.
    pub held: HeldSlots,
    /// The node booted with a damaged sealed state and did not write it
    /// again yet.
    pub sealed_damaged: bool,
    /// The base that damage took from the node.
    pub base: LostBase,
    /// The learned slots that the last load reported damaged, and that no write
    /// healed since.
    pub damaged: BTreeSet<Slot>,
}

impl<S> Storage for RecordedStorage<S>
where
    S: LearnedStorage<Image = Option<NodeImage>>,
{
    type Image = Option<NodeImage>;
    type Write = WriteOp;

    async fn load(&mut self) -> io::Result<Option<NodeImage>> {
        self.agreement.before_open();
        // A storage with no identity mark boots no node: nothing to record.
        let Some(image) = self.agreement.judge(self.inner.load().await)? else {
            return Ok(None);
        };
        // The judges of the store read the whole log.
        let mut left = translate::left_on_disk(&image);
        let mut old = Records::new();
        while !left.is_empty() {
            let part = self.inner.recall(&left, OLD_BYTES).await;
            let part = self.agreement.judge(part)?;
            assert!(!part.is_empty(), "a store reads one old record at least");
            left.drain(..part.len());
            old.extend(part);
        }
        assert_sometimes!(
            !old.is_empty(),
            "journal-sim: a boot leaves old records on the disk"
        );
        let read = translate::node_image(&image, &old);
        self.recorder.read_store(read.clone());
        self.held.opened(&image);
        self.damaged = image.learned_faulty().into_iter().collect();
        let (votes, damaged) = (read.votes, read.damaged_votes);
        let lost: BTreeSet<u64> = damaged
            .iter()
            .map(|record| NodeRecord::Vote(Slot(record.slot)).id())
            .chain(
                image
                    .learned_faulty()
                    .iter()
                    .map(|slot| NodeRecord::Learned(*slot).id()),
            )
            .chain(image.sealed_unread().iter().map(|record| record.id()))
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
        assert_sometimes!(
            image.sealed_ahead(),
            "journal-sim: a sealed state is ahead of its metainfo"
        );
        assert_sometimes!(
            image.sealed_rebased(),
            "journal-sim: a node boots from a base that lost its metainfo"
        );
        assert_sometimes!(
            image.sealed_outrun(),
            "journal-sim: an old base reads well again above cleared slots"
        );
        assert_sometimes!(
            image.vote_ahead(),
            "journal-sim: a node boots with a vote above its stored promise"
        );
        self.whole
            .opened((image.first_slot(), image.learned_first()));
        self.sealed_damaged = image.sealed_damaged();
        self.recorder
            .booted(read.promise, votes, damaged, read.damaged_learned);
        let image = Some(image);
        self.base = image.lost_base();
        self.whole.is_behind(self.base.stands());
        Ok(image)
    }

    async fn persist(&mut self, writes: &[WriteOp]) -> io::Result<()> {
        self.recorder
            .persists(writes.iter().filter_map(translate::node_write).collect());
        let persisted = self.inner.persist(writes).await;
        self.agreement.judge_running(persisted)?;
        self.recorder.persisted();
        self.whole.persisted(writes);
        self.held.persisted(writes);
        let lost = self.base.lost();
        let sealed = self.base.wrote(writes);
        self.whole.is_behind(self.base.stands());
        let learned = !self.base.stands() && lost.is_some_and(|lost| self.base.floor() < lost);
        assert_sometimes!(
            learned && self.base.floor() > Slot(0),
            "journal-sim: learned slots end the loss of a state"
        );
        if learned {
            // No later state heals this damage: the learned slots ended it.
            self.sealed_damaged = false;
        }
        if sealed {
            assert_sometimes!(
                self.base.stands(),
                "journal-sim: an older sealed state ends no damage"
            );
        }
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
                WriteOp::Learned { slot, command, .. } => {
                    self.damaged.remove(slot);
                    self.recorder.learned(slot.0, command_fingerprint(command));
                }
                WriteOp::Truncate { sealed: state, .. } | WriteOp::TrimmedTo { state, .. } => {
                    assert_sometimes!(
                        state.leader.is_some() && trims(state) >= CROWDED_TABLE,
                        "journal-sim: a sealed state outgrows the metainfo"
                    );
                    // A node that still holds its learned records folds them
                    // again and truncates alone: only a trim jump is a heal
                    // from a peer. A state below the lost floor heals
                    // nothing.
                    let ends = !self.base.stands();
                    let damaged = ends && std::mem::take(&mut self.sealed_damaged);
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

    async fn scrub(&mut self, soon: bool) -> io::Result<Scrub> {
        self.whole.scrubs();
        let scrubbed = self.inner.scrub(soon).await;
        let scrubbed = self.agreement.judge(scrubbed)?;
        self.whole.scrubbed(scrubbed.found);
        Ok(scrubbed)
    }
}

impl<S> LearnedStorage for RecordedStorage<S>
where
    S: LearnedStorage<Image = Option<NodeImage>>,
{
    fn progress(&self) -> DiskProgress {
        self.inner.progress()
    }

    fn keep_recent(&mut self, bytes: u64) {
        self.inner.keep_recent(bytes);
    }

    async fn recall(&mut self, slots: &[Slot], max_bytes: u64) -> io::Result<Records> {
        assert!(
            slots.iter().all(|slot| !self.damaged.contains(slot)),
            "a node reads no old record that its load reported damaged: {slots:?}"
        );
        let records = self.inner.recall(slots, max_bytes).await;
        assert_sometimes!(records.is_err(), "journal-sim: an old record does not read");
        self.agreement.judge_running(records)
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
    /// The last report that this boot recorded, and the phase of the faults
    /// then ([`Registry::phase`](crate::event::Registry::phase)): a report
    /// is recorded when it changes, and once more each time the faults stop
    /// or start again, so that the last report of a task that runs is its
    /// state now.
    pub last: std::sync::Mutex<Option<(Report, u64)>>,
    /// The judge of the reports of a whole store, for a node whose storage
    /// is recorded too.
    pub whole: Option<WholeReports>,
    /// The judge of the watermarks, for a node or a replica.
    pub held: Option<HeldSlots>,
    /// The task is a controller. The feedback of a matchmaker that it sends
    /// is one that it passes on, and no report.
    pub controller: bool,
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
            whole: None,
            held: None,
            controller: false,
        }
    }

    /// The same network, of a controller.
    #[must_use]
    pub fn of_controller(self) -> Self {
        Self {
            controller: true,
            ..self
        }
    }

    /// The same network, whose reports of a whole store `whole` judges.
    #[must_use]
    pub fn judging(self, whole: WholeReports) -> Self {
        Self {
            whole: Some(whole),
            ..self
        }
    }

    /// The same network, whose watermarks `held` judges.
    #[must_use]
    pub fn holding(self, held: HeldSlots) -> Self {
        Self {
            held: Some(held),
            ..self
        }
    }

    /// Records `report` if it differs from the last one of this boot, or
    /// if the faults stopped or started again since then.
    fn report(&self, report: Report) {
        let phase = self.recorder.phase();
        let mut last = self
            .last
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if last.as_ref() == Some(&(report.clone(), phase)) {
            return;
        }
        *last = Some((report.clone(), phase));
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
            let outcome = format!("{:?}", reply.outcome);
            self.recorder
                .sends_reply(reply.client.0, reply.id.0, reply.slot.0, outcome);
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
                Message::HeartbeatAck {
                    chosen_watermark: watermark,
                    ..
                }
                | Message::ChosenWatermark { watermark, .. } => {
                    if let Some(judge) = &self.held {
                        judge.reports(*watermark);
                    }
                }
                Message::Heartbeat {
                    commit: Some(applied),
                    ..
                } => {
                    if let Some(judge) = &self.held {
                        judge.applied(*applied);
                    }
                }
                _ => {}
            },
            Packet::Feedback {
                feedback: Feedback::Node { node, whole },
                ..
            } => {
                if let Some(judge) = &self.whole {
                    judge.reports(*whole, !node.acceptors.contains(node.id));
                }
                self.report(Report::Node(node_report(node, *whole)));
            }
            Packet::Reply(reply) => self.replies(std::slice::from_ref(reply)),
            Packet::Results(results) => {
                if let Some(judge) = &self.held {
                    judge.applied(results.slot);
                }
                self.replies(&results.replies);
            }
            Packet::Feedback {
                feedback: Feedback::Matchmaker(feedback),
                ..
            } if !self.controller => {
                assert_eq!(
                    matchmaker_task(feedback.id),
                    self.recorder.task(),
                    "a matchmaker reports itself"
                );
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

    fn moving(&self, address: &Address) -> Option<paros_consensus::links::Moving> {
        self.inner.moving(address)
    }

    fn is_dead(&self, address: &Address) -> bool {
        self.inner.is_dead(address)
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

    fn moving(&self, address: &Address) -> Option<paros_consensus::links::Moving> {
        self.inner.moving(address)
    }

    fn is_dead(&self, address: &Address) -> bool {
        self.inner.is_dead(address)
    }
}

/// The network of a task or a client, checked: a packet larger than one
/// frame of the runtime ([`PacketTooLarge`]) would be lost on every try,
/// so it fails the seed. Every packet of a correct journal fits its frame.
/// Its program sees each packet to a helper that moved, for the judge of the
/// places ([`crate::judge::places`]).
pub struct Framed<N> {
    /// The network.
    pub inner: N,
    /// The program that the task or the client runs in.
    pub program: Program,
}

impl<N: Network> Network for Framed<N> {
    async fn send(&self, to: &Address, packet: Packet) -> io::Result<()> {
        self.program.sends(to, &packet);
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

    fn moving(&self, address: &Address) -> Option<paros_consensus::links::Moving> {
        self.inner.moving(address)
    }

    fn is_dead(&self, address: &Address) -> bool {
        self.inner.is_dead(address)
    }
}
