//! The learned records that a party holds only on disk
//! (`Limits::window_bytes`): the driver reads them when the core asks for
//! them, and the oracles read them there.

use std::collections::{BTreeMap, BTreeSet};

use moonpool_walk::{Cx, Phase, sometimes};
use paros_consensus::contract::mem_storage::MemStorage;
use paros_consensus::journal::Command;
use paros_consensus::replica::Replica;
use paros_consensus::{Ballot, NodeId, ReplicaNode, Slot, Storage};

use super::{Cluster, Party, reach};

/// The records of `slots`, or `None` when one of them is damaged: a store
/// fails the whole read then.
fn read(disk: &MemStorage, slots: &[Slot]) -> Option<BTreeMap<Slot, (Ballot, Command)>> {
    let records = slots.iter().map(|slot| Some((*slot, disk.learned(*slot)?)));
    records.collect()
}

/// The records from the floor of `replica` up to its window, on its `disk`.
///
/// # Panics
///
/// If the disk lost one of them with no damage: a record left the memory
/// before it was durable.
pub(super) fn old_records(replica: &Replica, disk: &MemStorage) -> Vec<(Slot, Command)> {
    let old = replica.chosen().range(..replica.window());
    old.filter_map(|slot| {
        let record = disk.learned(*slot);
        assert!(
            record.is_some() || disk.learned_faulty().contains(slot),
            "an old record is on disk: slot {} is not",
            slot.0
        );
        record.map(|(_, command)| (*slot, command))
    })
    .collect()
}

/// Judge the records of `replica` below its window: each is `durable`, or its
/// `disk` knows it as damaged, or it is one of `healed`, which are in memory. A relaxed write can still be in a buffer of the
/// store, where a crash loses it.
///
/// # Panics
///
/// If one of them is not.
pub(super) fn judge_durable(
    replica: &Replica,
    healed: &BTreeSet<Slot>,
    disk: &MemStorage,
    durable: impl Fn(Slot) -> bool,
) {
    for slot in replica.chosen().range(..replica.window()) {
        assert!(
            durable(*slot) || disk.learned_faulty().contains(slot) || healed.contains(slot),
            "an old record is durable: slot {} is not",
            slot.0
        );
    }
}

/// How the driver answers a party that waits for old records.
enum Recall {
    /// Nothing waits, or the disk is slow.
    Later,
    /// The first of the records that it named.
    Records(BTreeMap<Slot, (Ballot, Command)>),
    /// One of the records is damaged: the party stops, and its next boot
    /// reports the slot faulty.
    Damaged,
}

/// The judge of a wait: a party that knows the slots `chosen`, less the ones
/// that it knows damaged, and has `healed` in memory asks its disk for `slots`.
///
/// # Panics
///
/// If it names a slot that it knows damaged, or learned again.
fn judge_readable(chosen: &BTreeSet<Slot>, healed: &BTreeSet<Slot>, slots: &[Slot]) {
    let readable = |slot: &Slot| chosen.contains(slot) && !healed.contains(slot);
    assert!(
        slots.iter().all(readable),
        "a party asks its disk only for records that it can read: {slots:?}"
    );
}

/// The driver's answer to a party with `replica` that waits for `slots`, all
/// retained, and has `healed` in memory. Until the walk settles, the disk is late half the time, and a read ends after any slot: a
/// slow disk is no fault.
///
/// # Panics
///
/// If the party names a slot that its disk dropped, or lost with no damage. Or
/// if it names one that it knows damaged, or learned again and not durable yet:
/// the store fails that read, and the process stops for nothing.
fn recall(
    (replica, healed): (&Replica, &BTreeSet<Slot>),
    disk: &MemStorage,
    slots: &[Slot],
    cx: &mut Cx<'_, Cluster>,
) -> Recall {
    if slots.is_empty() {
        return Recall::Later;
    }
    assert!(
        slots.iter().all(|slot| *slot >= disk.learned_first()),
        "a party waits only for retained records"
    );
    judge_readable(replica.chosen(), healed, slots);
    let slow = cx.phase() != Phase::Settle;
    if slow && cx.rng().chance(1, 2) {
        sometimes!(true, reach::RECALL_LATE);
        return Recall::Later;
    }
    let count = if slow {
        1 + cx.rng().below(slots.len() as u64)
    } else {
        slots.len() as u64
    };
    let count = usize::try_from(count).expect("a small page");
    let Some(records) = read(disk, &slots[..count]) else {
        let faulty = disk.learned_faulty();
        let mut lost = slots[..count]
            .iter()
            .filter(|s| disk.learned(**s).is_none());
        assert!(
            lost.all(|slot| faulty.contains(slot)),
            "a record that the disk does not have is damaged"
        );
        sometimes!(true, reach::RECALL_DAMAGED);
        return Recall::Damaged;
    };
    sometimes!(true, reach::RECALLED);
    Recall::Records(records)
}

impl Cluster {
    /// Hand node `id` the old records that it waits for.
    pub(super) fn recall_node(&mut self, id: NodeId, cx: &mut Cx<'_, Self>) {
        let site = self.node_mut(id);
        let Some(node) = &site.live else {
            return;
        };
        match recall(
            (node.replica(), node.healed()),
            &site.disk,
            &node.recalls(),
            cx,
        ) {
            Recall::Later => {}
            Recall::Records(records) => {
                let node = site.live.as_mut();
                node.expect("it runs still").recalled(records);
            }
            Recall::Damaged => {
                self.crash_node(id, cx);
                if cx.phase() == Phase::Chaos {
                    cx.crashed(&Party::Node(id));
                } else {
                    // The walk restarts no node after the faults: the
                    // process starts again by itself.
                    self.boot_node(id, true, cx);
                }
            }
        }
    }

    /// Hand replica `id` the old records that it waits for.
    pub(super) fn recall_replica(&mut self, id: NodeId, cx: &mut Cx<'_, Self>) {
        let site = self.replica_mut(id);
        if let Some(replica) = site.live.as_mut() {
            recall_from(&site.disk, replica, cx);
        }
    }
}

/// Hand `replica` the old records on its `disk` that it waits for.
pub(super) fn recall_from(disk: &MemStorage, replica: &mut ReplicaNode, cx: &mut Cx<'_, Cluster>) {
    let party = (replica.replica(), replica.healed());
    match recall(party, disk, &replica.recalls(), cx) {
        Recall::Later => {}
        Recall::Records(records) => replica.recalled(records),
        Recall::Damaged => unreachable!("no fault damages a record of a replica"),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::{Slot, judge_readable};

    fn judge(slots: &[u64]) {
        let chosen = BTreeSet::from([0, 1, 3].map(Slot));
        let healed = BTreeSet::from([Slot(3)]);
        let slots: Vec<Slot> = slots.iter().copied().map(Slot).collect();
        judge_readable(&chosen, &healed, &slots);
    }

    #[test]
    fn a_wait_for_durable_records_is_green() {
        judge(&[0, 1]);
    }

    #[test]
    #[should_panic(expected = "only for records that it can read")]
    fn a_wait_for_a_damaged_record_turns_red() {
        judge(&[1, 2]);
    }

    #[test]
    #[should_panic(expected = "only for records that it can read")]
    fn a_wait_for_a_record_learned_again_turns_red() {
        judge(&[1, 3]);
    }
}
