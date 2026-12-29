//! The parties of a cluster: each state machine with its disk.

use std::collections::BTreeSet;

use paros_consensus::membership::MatchmakerSet;

use paros_consensus::matchmaker::{
    FromMatchmaker, GcAck, GcRequest, MatchReply, Matchmaker, MatchmakerConfig, MemRegistry,
    ReconfigureReply, ReconfigureRequest,
};
use paros_consensus::membership::{MatchmakerId, ProxyId};
use paros_consensus::{ColocatedNode, Config, Limits, NodeId, ProxyLeader, ReplicaNode, Slot};

use super::Mutant;
use super::disk::{Disk, Kept};
use super::former::Former;

/// An acceptor: its disk, and the node when it is up.
pub(super) struct NodeSite {
    pub(super) id: NodeId,
    pub(super) disk: Disk,
    pub(super) live: Option<ColocatedNode>,
    /// The learned records that the crashes since the last boot lost: they
    /// were relaxed writes no fsync covered (`MustSync::Relaxed`).
    lost_learned: BTreeSet<Slot>,
}

impl NodeSite {
    pub(super) fn new(id: NodeId, config: Config) -> Self {
        Self {
            id,
            disk: Disk::new(config),
            live: None,
            lost_learned: BTreeSet::new(),
        }
    }

    /// The node crashes: its memory is gone, and the disk keeps what
    /// [`Disk::crash`] says. A mutant may damage the disk more: returns
    /// whether it did.
    pub(super) fn crash(&mut self, mutant: Option<Mutant>, kept: Kept) -> bool {
        self.live = None;
        let before = self.disk.learned_slots();
        self.disk.crash(kept);
        let planted = match mutant {
            Some(Mutant::LoseChosenIndex) => {
                self.disk.lose_chosen_index();
                true
            }
            Some(Mutant::ForgetVotes) => self.disk.forget_votes(),
            _ => false,
        };
        let after = self.disk.learned_slots();
        self.lost_learned.extend(before.difference(&after));
        planted
    }

    /// A crash inside a write left the disk as it is now ([`Disk::tear`]): of
    /// the learned records `held` before it, some are gone. A record that the
    /// chosen index covers is not lost: a sealed state took its place.
    pub(super) fn torn(&mut self, held: &BTreeSet<Slot>) {
        let covered = self.disk.hard_state().chosen_index;
        let after = self.disk.learned_slots();
        let gone = held.difference(&after);
        self.lost_learned
            .extend(gone.filter(|slot| Some(**slot) > covered));
    }

    /// The learned records that the crashes since the last boot lost, for
    /// the trace of the boot.
    pub(super) fn take_lost_learned(&mut self) -> Vec<Slot> {
        std::mem::take(&mut self.lost_learned).into_iter().collect()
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
    pub(super) disk: Disk,
    pub(super) live: Option<ReplicaNode>,
    /// The former store of its place, until this one holds as much.
    pub(super) former: Option<Former>,
    config: Config,
}

impl ReplicaSite {
    pub(super) fn new(id: NodeId, config: Config, limits: Limits) -> Self {
        let disk = Disk::new(config.clone());
        let live = Some(ReplicaNode::new(super::replica_rank(id), &*disk, limits));
        Self {
            id,
            disk,
            live,
            former: None,
            config,
        }
    }

    /// The replica crashes: its memory is gone, and the disk keeps what
    /// [`Disk::crash`] says. The relaxed writes of its learned log are all a
    /// replica writes with no fsync.
    pub(super) fn crash(&mut self, kept: Kept) {
        self.live = None;
        self.disk.crash(kept);
    }

    /// The replica crashes, and its place moves to an empty store. The old
    /// one keeps what an fsync covers, and stays as the former store.
    pub(super) fn leave(&mut self, limits: Limits) {
        self.crash(Kept::First(0));
        self.former = Some(Former::new(self.id, self.disk.clone(), limits));
        self.wipe();
    }

    /// The replica crashes and loses its disk: an empty one takes its place.
    pub(super) fn wipe(&mut self) {
        self.live = None;
        self.disk = Disk::new(self.config.clone());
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
