//! The disk faults of a walk ([`Action::Rot`](super::Action::Rot)): a disk
//! loses the value of one record. A vote keeps its identity, the
//! recoverable faulty entry of CTRL (Stage 8): a node that runs may find
//! the damage by a scrub and write the vote again from its own copy
//! (`ColocatedNode::repair_record`); a node that boots on the disk reports
//! the slot faulty and repairs it from its peers. A learned record is a
//! hole in the replica's log: the node pulls it again from its peers.

use moonpool_walk::{Cx, sometimes};
use paros_consensus::{NodeId, Slot, Storage, WriteOp};

use super::{Cluster, reach};

impl Cluster {
    /// Rot one readable record of one node's disk, or, aimed at the split
    /// floor, every copy of one trimmed slot.
    ///
    /// At most one disk holds a faulty copy of a slot that no peer trimmed:
    /// CTRL repairs a faulty record from the readable copies of its peers,
    /// and a fault on every copy of a chosen slot loses the slot, which no
    /// protocol recovers. Below a peer's trim point the slot is chosen and
    /// the trim point carries the journal state its value folded to, so a
    /// fault on every copy that is left loses nothing: a node recovers the
    /// slot with the trim-point jump.
    pub(super) fn rot(&mut self, cx: &mut Cx<'_, Self>) {
        // Each kind of copy keeps its own rule: at most one disk holds a
        // faulty vote of a slot, and at most one disk a faulty learned
        // record of it.
        let faulty: Vec<Slot> = self
            .nodes
            .iter()
            .flat_map(|site| site.disk.faulty_entries())
            .map(|(slot, _)| slot)
            .collect();
        let learned_faulty: Vec<Slot> = self
            .nodes
            .iter()
            .flat_map(|site| site.disk.learned_faulty())
            .collect();
        // Half the rots aim at the split floor, when the cluster has one.
        let split = self.split_floor();
        if !split.is_empty() && cx.rng().chance(1, 2) {
            let slot = *cx.rng().pick(&split).expect("a split slot");
            self.rot_split(slot, cx);
            return;
        }
        let ids: Vec<_> = self.nodes.iter().map(|site| site.id).collect();
        let Some(&id) = cx.rng().pick(&ids) else {
            return;
        };
        // A learned record rots beside the vote: the replica pulls it again
        // from its peers. The rot of a vote below keeps the odds and the
        // candidates of a walk with no learned log.
        let disk = &self.node(id).disk;
        let learned: Vec<Slot> = disk
            .learned_last()
            .into_iter()
            .flat_map(|last| disk.learned_first().0..=last.0)
            .map(Slot)
            .filter(|slot| disk.learned(*slot).is_some() && !learned_faulty.contains(slot))
            .filter(|slot| self.learned_elsewhere(id, *slot))
            .collect();
        if let Some(&slot) = cx.rng().pick(&learned) {
            sometimes!(true, reach::ROT_LEARNED);
            self.node_mut(id).disk.rot_learned(slot);
        }
        let disk = &self.node(id).disk;
        let first = disk.first_slot().0;
        let readable: Vec<Slot> = disk
            .last_slot()
            .into_iter()
            .flat_map(|last| first..=last.0)
            .map(Slot)
            .filter(|slot| disk.accepted(*slot).is_some() && !faulty.contains(slot))
            .collect();
        let Some(&slot) = cx.rng().pick(&readable) else {
            return;
        };
        let chosen = disk.hard_state().chosen_index.is_some_and(|c| slot <= c);
        sometimes!(chosen, reach::ROT_CHOSEN);
        self.node_mut(id).disk.rot(slot);
        // A scrub finds the damage while the node runs, or it stays latent
        // until the next boot reads the disk.
        if cx.rng().chance(1, 2)
            && let Some(node) = self.node_mut(id).live.as_mut()
        {
            let rewritten = node.repair_record(slot);
            sometimes!(rewritten.is_some(), reach::SCRUBBED);
            self.drain_node(id, cx);
        }
    }

    /// Whether the slot survives the rot of `id`'s learned record. While
    /// every acceptor keeps its vote of the slot, a campaign learns it
    /// again. Below the leader's floor point the acceptors drop their
    /// votes, and the learned logs are the only copies of the slot: a rot
    /// never takes the last durable one, or the trim point of a peer that
    /// folded it (D7 of `docs/design/paper-departures.md`: at most f of the
    /// f+1 learners that report a slot fail).
    fn learned_elsewhere(&self, id: NodeId, slot: Slot) -> bool {
        self.nodes.iter().all(|site| site.disk.first_slot() <= slot)
            || self.nodes.iter().any(|site| {
                site.id != id
                    && (site.disk.durable_learned(slot) || site.disk.learned_first() > slot)
            })
            || self
                .replicas
                .iter()
                .any(|site| site.disk.durable_learned(slot))
    }

    /// The split floor: each slot that a node already trimmed, that a
    /// second node still holds a readable copy of, and that a node which
    /// did not trim it has not learned chosen. That node learns the slot
    /// only from the trim point, and its campaign counts on the copies
    /// left below it.
    fn split_floor(&self) -> Vec<Slot> {
        let trimmed = self
            .nodes
            .iter()
            .map(|site| site.disk.learned_first())
            .max()
            .unwrap_or(Slot(0));
        let lowest = self
            .nodes
            .iter()
            .map(|site| site.disk.learned_first())
            .min()
            .unwrap_or(Slot(0));
        (lowest.0..trimmed.0)
            .map(Slot)
            .filter(|slot| {
                let below = |site: &&super::sites::NodeSite| site.disk.learned_first() <= *slot;
                let held = self
                    .nodes
                    .iter()
                    .filter(below)
                    .any(|site| holds(site, *slot));
                let lagging = self.nodes.iter().filter(below).any(|site| {
                    site.disk
                        .hard_state()
                        .chosen_index
                        .is_none_or(|c| c < *slot)
                });
                held && lagging
            })
            .collect()
    }

    /// Rot every readable copy of `slot` on the disks that did not trim it.
    /// A node that runs on such a disk meets the read error and stops: the
    /// walk restarts it later, and its boot reports the slot faulty. No
    /// scrub runs, so the campaign of the node that lags meets only faulty
    /// copies, its repair blocks on the slot, and the trim point of the
    /// node that trimmed it resolves the repair (the probe "a trim-point
    /// jump resolves a repair probe's blocked slot").
    pub(super) fn rot_split(&mut self, slot: Slot, cx: &mut Cx<'_, Self>) {
        let holders: Vec<NodeId> = self
            .nodes
            .iter()
            .filter(|site| site.disk.learned_first() <= slot && holds(site, slot))
            .map(|site| site.id)
            .collect();
        assert!(!holders.is_empty(), "a split slot has a readable copy");
        sometimes!(true, reach::ROT_SPLIT_FLOOR);
        for &id in &holders {
            if self.node(id).disk.accepted(slot).is_some() {
                self.node_mut(id).disk.rot(slot);
            }
            // The learned copy goes too: only the trim point is left.
            if self.node(id).disk.learned(slot).is_some() {
                self.node_mut(id).disk.rot_learned(slot);
            }
        }
        // The nodes that trimmed the slot stop too, so the nodes that lag
        // can elect a leader among themselves: its repair blocks on the
        // slot, and the trim point reaches it when a node that trimmed is
        // back and hears its beat.
        let down: Vec<NodeId> = self
            .nodes
            .iter()
            .filter(|site| holders.contains(&site.id) || site.disk.learned_first() > slot)
            .map(|site| site.id)
            .collect();
        for id in down {
            if self.node(id).live.is_some() {
                self.crash_node(id, cx);
                cx.crashed(&super::Party::Node(id));
            }
        }
    }

    /// After node `id` persisted `writes`: when they compact its log, a
    /// peer that lags may now need the trim point, and half the time a
    /// disk fault strikes the split floor at once, while the peers still
    /// hold the slots that this node dropped. Returns whether node `id`
    /// still runs.
    pub(super) fn rot_at_compaction(
        &mut self,
        id: NodeId,
        writes: &[WriteOp],
        cx: &mut Cx<'_, Self>,
    ) -> bool {
        let compacted = writes
            .iter()
            .any(|op| matches!(op, WriteOp::Truncate { .. }));
        if compacted && self.flavor.allows(super::Action::Rot) && cx.rng().chance(1, 2) {
            let split = self.split_floor();
            if let Some(&slot) = cx.rng().pick(&split) {
                self.rot_split(slot, cx);
            }
        }
        self.node(id).live.is_some()
    }
}

/// Whether a disk holds a readable copy of `slot`: its vote, or its
/// learned record (the only copy once its acceptor floor passed the slot).
fn holds(site: &super::sites::NodeSite, slot: Slot) -> bool {
    site.disk.accepted(slot).is_some() || site.disk.learned(slot).is_some()
}
