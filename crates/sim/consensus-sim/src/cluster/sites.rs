//! The parties of a cluster: each state machine with its disk.

use paros_consensus::contract::mem_storage::MemStorage;
use paros_consensus::contract::write::AcceptorWrite;
use paros_consensus::membership::MatchmakerSet;

use paros_consensus::matchmaker::{
    FromMatchmaker, GcAck, GcRequest, MatchReply, Matchmaker, MatchmakerConfig, MemRegistry,
    ReconfigureReply, ReconfigureRequest,
};
use paros_consensus::membership::{MatchmakerId, ProxyId};
use paros_consensus::{ColocatedNode, Config, Limits, NodeId, ProxyLeader, ReplicaNode, WriteOp};

use super::Mutant;
use super::former::Former;

/// An acceptor: its disk, and the node when it is up.
pub(super) struct NodeSite {
    pub(super) id: NodeId,
    pub(super) config: Config,
    pub(super) disk: MemStorage,
    pub(super) live: Option<ColocatedNode>,
    /// Everything that changed the disk, in order: what a crash or a
    /// mutant rebuilds the disk from.
    history: Vec<DiskStep>,
    /// The steps of `history` that an fsync covers: a crash keeps them.
    synced: usize,
    /// The learned records that the crashes since the last boot lost: they
    /// were relaxed writes no fsync covered (`MustSync::Relaxed`).
    lost_learned: Vec<paros_consensus::Slot>,
}

/// One change of a node's disk.
#[derive(Clone, Debug)]
enum DiskStep {
    /// The disk took a write.
    Write(WriteOp),
    /// The disk lost the value of the vote at this slot.
    Rot(paros_consensus::Slot),
    /// The disk lost the value of the learned record at this slot.
    RotLearned(paros_consensus::Slot),
}

impl NodeSite {
    pub(super) fn new(id: NodeId, config: Config) -> Self {
        Self {
            id,
            disk: MemStorage::new(config.clone()),
            config,
            live: None,
            history: Vec::new(),
            synced: 0,
            lost_learned: Vec::new(),
        }
    }

    /// The disk takes one write. It is volatile until the next
    /// [`sync`](Self::sync).
    pub(super) fn persist(&mut self, op: &WriteOp) {
        self.disk.apply(std::slice::from_ref(op));
        self.history.push(DiskStep::Write(op.clone()));
    }

    /// An fsync: every step so far survives a crash.
    pub(super) fn sync(&mut self) {
        self.synced = self.history.len();
    }

    /// The next boot reads only the newest learned records into memory, about
    /// `bytes` of them. A boot that leaves older ones on the disk leaves only
    /// durable ones there (`Storage::learned_window`): it syncs the disk
    /// first, as the open of the real store does.
    pub(super) fn keep_recent(&mut self, bytes: u64) {
        use paros_consensus::Storage;
        self.disk.keep_recent(bytes);
        if self.disk.learned_window() > self.disk.learned_first() {
            self.sync();
        }
    }

    /// How many writes no fsync covers yet.
    pub(super) fn unsynced(&self) -> usize {
        self.history.len() - self.synced
    }

    /// The disk loses the value of the record at `slot` and keeps its
    /// identity. A rot is damage, not a write: a crash never undoes it,
    /// and a rebuild rots the record again.
    pub(super) fn rot(&mut self, slot: paros_consensus::Slot) {
        let _ = self.disk.rot(slot);
        self.history.push(DiskStep::Rot(slot));
    }

    /// The disk loses the value of the learned record at `slot`: the
    /// replica pulls it again. Damage like [`rot`](Self::rot).
    pub(super) fn rot_learned(&mut self, slot: paros_consensus::Slot) {
        self.disk.rot_learned(slot);
        self.history.push(DiskStep::RotLearned(slot));
    }

    /// The node crashes: its memory is gone. The disk keeps every step an
    /// fsync covers and the first `keep` steps after them (`None`: all of
    /// them). The writes apply in order, so a crash keeps a prefix. A
    /// mutant may damage the disk more: returns whether it did.
    pub(super) fn crash(&mut self, mutant: Option<Mutant>, keep: Option<usize>) -> bool {
        self.live = None;
        let learned_before = self.learned_slots();
        if let Some(keep) = keep {
            let tail = self.history.split_off(self.synced);
            let before = tail.len();
            let mut kept = 0;
            for step in tail {
                match step {
                    DiskStep::Rot(_) | DiskStep::RotLearned(_) => self.history.push(step),
                    DiskStep::Write(_) if kept < keep => {
                        kept += 1;
                        self.history.push(step);
                    }
                    DiskStep::Write(_) => {}
                }
            }
            if self.history.len() - self.synced < before {
                self.rebuild();
            }
        }
        let planted = match mutant {
            Some(Mutant::LoseChosenIndex) => {
                self.lose_chosen_index();
                true
            }
            Some(Mutant::ForgetVotes) => self.forget_votes(),
            _ => false,
        };
        let learned_after = self.learned_slots();
        self.lost_learned
            .extend(learned_before.difference(&learned_after));
        planted
    }

    /// Whether the learned record at `slot` survives any crash: the disk
    /// holds it readable, and an fsync covers its last write.
    pub(super) fn durable_learned(&self, slot: paros_consensus::Slot) -> bool {
        use paros_consensus::Storage;
        if self.disk.learned(slot).is_none() {
            return false;
        }
        self.history
            .iter()
            .rposition(|step| {
                matches!(step, DiskStep::Write(WriteOp::Learned { slot: s, .. }) if *s == slot)
            })
            .is_some_and(|last| last < self.synced)
    }

    /// The slots of the learned log, readable or faulty.
    fn learned_slots(&self) -> std::collections::BTreeSet<paros_consensus::Slot> {
        use paros_consensus::Storage;
        let mut slots: std::collections::BTreeSet<_> =
            self.disk.learned_faulty().into_iter().collect();
        if let Some(last) = self.disk.learned_last() {
            slots.extend(
                (self.disk.learned_first().0..=last.0)
                    .map(paros_consensus::Slot)
                    .filter(|slot| self.disk.learned(*slot).is_some()),
            );
        }
        slots
    }

    /// The learned records that the crashes since the last boot lost, for
    /// the trace of the boot.
    pub(super) fn take_lost_learned(&mut self) -> Vec<paros_consensus::Slot> {
        let mut lost = std::mem::take(&mut self.lost_learned);
        lost.sort_unstable();
        lost.dedup();
        lost
    }

    /// [`Mutant::LoseChosenIndex`]: the disk loses its last chosen-index
    /// write, even one an fsync covers, and keeps every other write.
    fn lose_chosen_index(&mut self) {
        let Some(last) = self
            .history
            .iter()
            .rposition(|step| matches!(step, DiskStep::Write(WriteOp::SetChosenIndex(_))))
        else {
            return;
        };
        self.history.remove(last);
        if last < self.synced {
            self.synced -= 1;
        }
        self.rebuild();
    }

    /// [`Mutant::ForgetVotes`]: the disk keeps its promise and its chosen
    /// prefix, and loses every vote above that prefix. Returns whether it
    /// lost a vote.
    fn forget_votes(&mut self) -> bool {
        let chosen = self.disk.hard_state().chosen_index;
        let kept: Vec<DiskStep> = self
            .history
            .iter()
            .filter(|step| match step {
                DiskStep::Write(WriteOp::Acceptor(AcceptorWrite::AppendAccepted {
                    slot, ..
                })) => chosen.is_some_and(|c| *slot <= c),
                _ => true,
            })
            .cloned()
            .collect();
        let forgot = kept.len() < self.history.len();
        self.history = kept;
        self.synced = self.history.len();
        self.rebuild();
        forgot
    }

    /// The disk again, from its history.
    fn rebuild(&mut self) {
        let mut disk = MemStorage::new(self.config.clone());
        for step in &self.history {
            match step {
                DiskStep::Write(op) => disk.apply(std::slice::from_ref(op)),
                DiskStep::Rot(slot) => {
                    let _ = disk.rot(*slot);
                }
                // A crash may have lost the relaxed write of the record the
                // damage hit: nothing is left to damage.
                DiskStep::RotLearned(slot) => {
                    if paros_consensus::Storage::learned(&disk, *slot).is_some() {
                        disk.rot_learned(*slot);
                    }
                }
            }
        }
        self.disk = disk;
    }
}

/// A proxy leader: no disk; it restarts empty.
pub(super) struct ProxySite {
    pub(super) id: ProxyId,
    pub(super) live: Option<ProxyLeader>,
    /// It stays down for the quiet tail.
    pub(super) dead_for_good: bool,
}

impl ProxySite {
    pub(super) fn new(id: ProxyId, config: &Config) -> Self {
        Self {
            id,
            live: Some(ProxyLeader::new(id, config)),
            dead_for_good: false,
        }
    }
}

/// A replica: its disk, and the replica when it is up.
pub(super) struct ReplicaSite {
    pub(super) id: NodeId,
    pub(super) disk: MemStorage,
    pub(super) live: Option<ReplicaNode>,
    /// The former store of its place, until this one holds as much.
    pub(super) former: Option<Former>,
    config: Config,
    /// Every write of the disk, in order: what a crash rebuilds it from.
    history: Vec<WriteOp>,
    /// The writes of `history` that an fsync covers: a crash keeps them.
    synced: usize,
}

impl ReplicaSite {
    pub(super) fn new(id: NodeId, config: Config, limits: Limits) -> Self {
        let disk = MemStorage::new(config.clone());
        let live = Some(ReplicaNode::new(super::replica_rank(id), &disk, limits));
        Self {
            id,
            disk,
            live,
            former: None,
            config,
            history: Vec::new(),
            synced: 0,
        }
    }

    /// The disk takes one write. It is volatile until the next
    /// [`sync`](Self::sync).
    pub(super) fn persist(&mut self, op: &WriteOp) {
        self.disk.apply(std::slice::from_ref(op));
        self.history.push(op.clone());
    }

    /// An fsync: every write so far survives a crash.
    pub(super) fn sync(&mut self) {
        self.synced = self.history.len();
    }

    /// The next boot reads only the newest learned records into memory, about
    /// `bytes` of them. A boot that leaves older ones on the disk leaves only
    /// durable ones there (`Storage::learned_window`): it syncs the disk
    /// first, as the open of the real store does.
    pub(super) fn keep_recent(&mut self, bytes: u64) {
        use paros_consensus::Storage;
        self.disk.keep_recent(bytes);
        if self.disk.learned_window() > self.disk.learned_first() {
            self.sync();
        }
    }

    /// How many writes no fsync covers yet.
    pub(super) fn unsynced(&self) -> usize {
        self.history.len() - self.synced
    }

    /// The replica crashes: its memory is gone, and the disk keeps every
    /// write an fsync covers and the first `keep` writes after them
    /// (`None`: all of them). The relaxed writes of its learned log are
    /// all a replica writes with no fsync.
    pub(super) fn crash(&mut self, keep: Option<usize>) {
        self.live = None;
        let Some(keep) = keep else {
            return;
        };
        self.history.truncate(self.synced + keep);
        let mut disk = MemStorage::new(self.config.clone());
        disk.apply(&self.history);
        self.disk = disk;
    }

    /// The replica crashes, and its place moves to an empty store. The old
    /// one keeps what an fsync covers, and stays as the former store.
    pub(super) fn leave(&mut self, limits: Limits) {
        self.crash(Some(0));
        self.former = Some(Former::new(self.id, self.disk.clone(), limits));
        self.wipe();
    }

    /// The replica crashes and loses its disk: an empty one takes its place.
    pub(super) fn wipe(&mut self) {
        self.live = None;
        self.history.clear();
        self.synced = 0;
        self.disk = MemStorage::new(self.config.clone());
    }

    /// Whether the learned record at `slot` survives any crash.
    pub(super) fn durable_learned(&self, slot: paros_consensus::Slot) -> bool {
        use paros_consensus::Storage;
        self.disk.learned(slot).is_some()
            && self
                .history
                .iter()
                .rposition(|op| matches!(op, WriteOp::Learned { slot: s, .. } if *s == slot))
                .is_some_and(|last| last < self.synced)
    }
}

/// A matchmaker: its registry on disk, and the matchmaker when it is up.
pub(super) struct MatchmakerSite {
    pub(super) id: MatchmakerId,
    config: MatchmakerConfig,
    limits: Limits,
    disk: MemRegistry,
    pub(super) live: Option<Matchmaker>,
}

impl MatchmakerSite {
    pub(super) fn new(id: MatchmakerId, bootstrap: Vec<MatchmakerId>, limits: Limits) -> Self {
        let mut site = Self {
            id,
            config: MatchmakerConfig { id, bootstrap },
            limits,
            disk: MemRegistry::formatted(),
            live: None,
        };
        site.boot();
        site
    }

    /// The disk is lost (a wiped or replaced store), and the matchmaker is
    /// down: its next boot reads a store with no format marker.
    pub(super) fn wipe(&mut self) {
        self.live = None;
        self.disk = MemRegistry::default();
    }

    /// The set that the disk serves or froze: generation 0's bootstrap set
    /// until a later generation is durable.
    pub(super) fn set_on_disk(&self) -> MatchmakerSet {
        match &self.live {
            Some(matchmaker) => matchmaker.set().clone(),
            None => Matchmaker::new(&self.config, &self.disk, self.limits)
                .set()
                .clone(),
        }
    }

    /// Whether the disk holds the state of `set`: it serves or froze it, or
    /// it holds its bootstrap.
    pub(super) fn holds_state_of(&self, set: &MatchmakerSet) -> bool {
        self.set_on_disk() == *set
            || self
                .disk
                .hard_state()
                .pending
                .iter()
                .any(|pending| pending.set == *set)
    }

    /// The hard state on disk.
    pub(super) fn hard_state(&self) -> &paros_consensus::matchmaker::MatchmakerHardState {
        self.disk.hard_state()
    }

    /// The generation on disk.
    pub(super) fn generation(&self) -> paros_consensus::membership::MatchmakerGeneration {
        self.disk.hard_state().generation
    }

    /// Whether the matchmaker booted from a store that lost its contents:
    /// nothing written and no format marker, so it is inactive.
    pub(super) fn lost_its_store(&self) -> bool {
        let state = self.disk.hard_state();
        let lost =
            state.phase == paros_consensus::matchmaker::MatchmakerPhase::Fresh && !state.formatted;
        if lost && let Some(live) = &self.live {
            assert!(
                live.phase() == paros_consensus::matchmaker::MatchmakerPhase::Inactive,
                "a matchmaker whose store lost its contents boots inactive"
            );
        }
        lost
    }

    /// Boot from the registry on disk, when down.
    pub(super) fn boot(&mut self) {
        if self.live.is_none() {
            self.live = Some(Matchmaker::new(&self.config, &self.disk, self.limits));
        }
    }

    /// The registry takes the writes of the batch.
    pub(super) fn persist(&mut self) {
        let Some(matchmaker) = self.live.as_mut() else {
            return;
        };
        let ready = matchmaker.ready();
        for op in ready.writes() {
            self.disk.apply(op);
        }
        drop(ready);
    }

    /// Every answer of the batch, once its writes are on disk.
    fn take_answers(&mut self) -> Vec<FromMatchmaker> {
        let Some(matchmaker) = self.live.as_mut() else {
            return Vec::new();
        };
        let ready = matchmaker.ready();
        let answers = ready
            .replies()
            .into_iter()
            .map(|(_, answer)| answer)
            .collect();
        ready.advance();
        answers
    }

    /// The matchmaking replies of the batch, once its writes are on disk.
    pub(super) fn take_replies(&mut self) -> Vec<MatchReply> {
        self.take_answers()
            .into_iter()
            .map(|answer| match answer {
                FromMatchmaker::Match(reply) => reply,
                other => panic!("a matchmaking request gets a matchmaking answer: {other:?}"),
            })
            .collect()
    }

    /// Answer a handover's request: step, persist, then the replies.
    /// `None` when the matchmaker is down.
    pub(super) fn reconfigure(
        &mut self,
        request: ReconfigureRequest,
    ) -> Option<Vec<ReconfigureReply>> {
        self.live.as_mut()?.step(request);
        self.persist();
        let replies = self
            .take_answers()
            .into_iter()
            .map(|answer| match answer {
                FromMatchmaker::Reconfigure(reply) => reply,
                other => panic!("a handover's request gets a handover answer: {other:?}"),
            })
            .collect();
        Some(replies)
    }

    /// Raise the GC watermark: step, persist, then the ack.
    pub(super) fn gc(&mut self, request: &GcRequest) -> Option<GcAck> {
        self.live.as_mut()?.step(*request);
        self.persist();
        let answers = self.take_answers();
        let [FromMatchmaker::Gc(ack)] = &answers[..] else {
            panic!("a garbage-collection request gets one ack: {answers:?}");
        };
        Some(ack.clone())
    }
}
