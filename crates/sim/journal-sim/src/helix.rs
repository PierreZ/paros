//! The helical damage state (#1765 (adopt the record! layout)): every
//! node of the configuration in force holds at least one faulty slot at
//! the same time, and each faulty slot is faulty on a minority of those
//! nodes, so a majority of clean copies of each slot remains. A slot is
//! faulty on a node when its vote or its learned record there is faulty:
//! an acceptor keeps its votes only above the floor point, and below it
//! the learned record is the copy of the slot on the node.
//!
//! The node stores declare each entry as a record (`record!`), so a fault
//! on the disk costs one entry, not the whole copy, and moonpool's fault
//! engine keeps a majority of clean copies of each entry. A node learns a
//! damaged entry at its boot, as a faulty entry with its ballot (CTRL), and
//! a leader repairs it in place. Damage on every node at once is the case
//! that a whole-copy rule would never allow: [`reached`] says whether a run
//! reached it, read from the events of the run.

use std::collections::{BTreeMap, BTreeSet};

use crate::event::{AcceptorId, Event, Stamped};

/// Did the run reach the helical damage state at some point of `events`?
///
/// A node's faulty slots are the damaged votes and the faulty learned
/// records of its last boot, less each slot it made a vote or a learned
/// record durable at since: either write clears the slot, whichever of the
/// two was faulty (the repair writes the slot again). A node that lost its
/// state (wiped, or damaged as a whole) holds none. The configuration in
/// force is the one of the last report of a leader.
#[must_use]
pub fn reached(events: &[Stamped]) -> bool {
    let mut faulty: BTreeMap<AcceptorId, BTreeSet<u64>> = BTreeMap::new();
    let mut members: Vec<AcceptorId> = Vec::new();
    for stamped in events {
        match &stamped.event {
            Event::Boot {
                acceptor, damaged, ..
            } => {
                faulty.insert(*acceptor, damaged.iter().map(|d| d.slot).collect());
            }
            Event::LearnedFaulty { acceptor, slots } => {
                faulty.entry(*acceptor).or_default().extend(slots);
            }
            Event::Vote { acceptor, slot, .. } | Event::Learned { acceptor, slot, .. } => {
                if let Some(slots) = faulty.get_mut(acceptor) {
                    slots.remove(slot);
                }
            }
            Event::Wiped { acceptor } | Event::Damaged { acceptor } => {
                faulty.remove(acceptor);
            }
            Event::NodeReport { report, .. } if report.leading.is_some() => {
                members.clone_from(&report.members);
            }
            _ => continue,
        }
        if helical(&faulty, &members) {
            return true;
        }
    }
    false
}

/// Does each of `members` hold a faulty slot, with each faulty slot faulty
/// on a minority of `members`?
fn helical(faulty: &BTreeMap<AcceptorId, BTreeSet<u64>>, members: &[AcceptorId]) -> bool {
    let members: BTreeSet<AcceptorId> = members.iter().copied().collect();
    if members.len() < 2 {
        return false;
    }
    let mut copies: BTreeMap<u64, usize> = BTreeMap::new();
    for member in &members {
        let Some(slots) = faulty.get(member).filter(|slots| !slots.is_empty()) else {
            return false;
        };
        for slot in slots {
            *copies.entry(*slot).or_default() += 1;
        }
    }
    copies.values().all(|faulty| faulty * 2 < members.len())
}

#[cfg(test)]
mod tests {
    use super::reached;
    use crate::event::{AcceptorId, Ballot, DamagedRecord, Event, LeadReport, NodeReport, Stamped};

    fn stamped(events: Vec<Event>) -> Vec<Stamped> {
        (0u64..)
            .zip(events)
            .map(|(seq, event)| Stamped {
                seq,
                time_ms: seq,
                event,
            })
            .collect()
    }

    fn boot(acceptor: u64, slots: &[u64]) -> Event {
        Event::Boot {
            acceptor: AcceptorId(acceptor),
            promise: Ballot {
                round: 1,
                node: 1,
                step: 0,
            },
            votes: Vec::new(),
            damaged: slots
                .iter()
                .map(|slot| DamagedRecord {
                    slot: *slot,
                    ballot: Ballot {
                        round: 1,
                        node: 1,
                        step: 0,
                    },
                })
                .collect(),
        }
    }

    fn leader(members: &[u64]) -> Event {
        Event::NodeReport {
            acceptor: AcceptorId(members[0]),
            report: NodeReport {
                whole: true,
                ballot: Ballot {
                    round: 1,
                    node: 1,
                    step: 0,
                },
                since: Ballot {
                    round: 1,
                    node: 1,
                    step: 0,
                },
                members: members.iter().copied().map(AcceptorId).collect(),
                leading: Some(LeadReport::default()),
            },
        }
    }

    fn vote(acceptor: u64, slot: u64) -> Event {
        Event::Vote {
            acceptor: AcceptorId(acceptor),
            slot,
            ballot: Ballot {
                round: 2,
                node: 1,
                step: 0,
            },
            value: 0,
        }
    }

    #[test]
    fn every_member_with_a_slot_of_its_own_is_helical() {
        let events = stamped(vec![
            leader(&[1, 2, 3]),
            boot(1, &[5]),
            boot(2, &[6]),
            boot(3, &[7]),
        ]);
        assert!(reached(&events));
    }

    #[test]
    fn a_member_with_no_faulty_slot_is_not_helical() {
        let events = stamped(vec![
            leader(&[1, 2, 3]),
            boot(1, &[5]),
            boot(2, &[6]),
            boot(3, &[]),
        ]);
        assert!(!reached(&events));
    }

    #[test]
    fn a_repaired_slot_no_longer_counts() {
        let events = stamped(vec![
            leader(&[1, 2, 3]),
            boot(1, &[5]),
            boot(2, &[6]),
            vote(1, 5),
            boot(3, &[7]),
        ]);
        assert!(!reached(&events));
    }

    fn learned_faulty(acceptor: u64, slots: &[u64]) -> Event {
        Event::LearnedFaulty {
            acceptor: AcceptorId(acceptor),
            slots: slots.to_vec(),
        }
    }

    #[test]
    fn a_faulty_learned_record_is_a_faulty_slot() {
        let events = stamped(vec![
            leader(&[1, 2, 3]),
            boot(1, &[5]),
            boot(2, &[]),
            learned_faulty(2, &[6]),
            boot(3, &[]),
            learned_faulty(3, &[7]),
        ]);
        assert!(reached(&events));
    }

    #[test]
    fn a_learned_record_written_again_no_longer_counts() {
        let events = stamped(vec![
            leader(&[1, 2, 3]),
            boot(1, &[]),
            learned_faulty(1, &[5]),
            Event::Learned {
                acceptor: AcceptorId(1),
                slot: 5,
                value: 0,
            },
            boot(2, &[6]),
            boot(3, &[7]),
        ]);
        assert!(!reached(&events));
    }

    #[test]
    fn a_slot_faulty_on_a_majority_is_not_helical() {
        let events = stamped(vec![
            leader(&[1, 2, 3]),
            boot(1, &[5]),
            boot(2, &[5]),
            boot(3, &[7]),
        ]);
        assert!(!reached(&events));
    }
}
