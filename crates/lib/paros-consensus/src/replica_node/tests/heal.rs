//! The heals of the segment a replica keeps (R8 of §4.7): the read of the
//! chain, the version that stamps its report, and the peers of the healed
//! set (`specs/tla/heal-learn/`, `specs/tla/held-reseat/`).

use std::collections::BTreeMap;

use super::segments::{beat, commit, drain, multi, roll, sent, write};
use crate::contract::config::Config;
use crate::contract::limits::Limits;
use crate::contract::mem_storage::MemStorage;
use crate::contract::message::{Audience, Message};
use crate::journal::segment::{ReplicaSet, SegmentId};
use crate::journal::state::JournalState;
use crate::journal::{Heal, HealNumber, Seq};
use crate::matchmaker::{HealReply, HealRequest};
use crate::membership::{MatchmakerGeneration, MatchmakerId, MatchmakerSet};
use crate::replica_node::ReplicaNode;
use crate::types::{NodeId, Slot};

fn set(ids: &[u64]) -> ReplicaSet {
    ReplicaSet::new(ids.iter().copied().map(NodeId))
}

/// A replica `id` of a matchmaker deployment with three matchmakers, whose
/// first segment's set is 10 and 11.
fn healing(id: u64) -> Config {
    Config {
        id: NodeId(id),
        nodes: vec![NodeId(0), NodeId(1), NodeId(2)],
        matchmakers: (0..3).map(MatchmakerId).collect(),
        segment_replicas: Some(set(&[10, 11])),
        ..multi()
    }
}

/// A replica of the first segment, sealed with its whole segment.
fn sealed(id: u64) -> (ReplicaNode, MemStorage) {
    let mut disk = MemStorage::new(healing(id));
    let mut replica = ReplicaNode::new(&disk, Limits::DEFAULT);
    replica.step(commit(0, write(7)));
    replica.step(commit(1, roll(1)));
    let _ = drain(&mut replica, &mut disk);
    assert_eq!(replica.replica().sealed_end(), Some(Slot(2)));
    (replica, disk)
}

/// The reads of the heals that one batch queues, acknowledged.
fn reads(replica: &mut ReplicaNode) -> Vec<(MatchmakerId, HealRequest)> {
    let ready = replica.ready();
    let out = ready.heal_reads().to_vec();
    ready.advance();
    out
}

/// The heals of the chain from `steps`: `(number, base, replicas)`.
fn chain(steps: &[(u32, &[u64], &[u64])]) -> BTreeMap<HealNumber, Heal> {
    steps
        .iter()
        .map(|(n, base, replicas)| {
            (
                HealNumber(*n),
                Heal {
                    base: set(base),
                    replicas: set(replicas),
                },
            )
        })
        .collect()
}

/// The answer of matchmaker `m` at generation `g` with `heals` of the first
/// segment.
fn heals(m: u64, g: u64, heals: BTreeMap<HealNumber, Heal>) -> HealReply {
    HealReply::Heals {
        matchmaker: MatchmakerId(m),
        generation: MatchmakerGeneration(g),
        segment: SegmentId::FIRST,
        heals: [(SegmentId::FIRST, heals)].into_iter().collect(),
        next: None,
    }
}

/// The version stamp of the `SegmentHeld` report a beat gets back.
fn stamp(replica: &mut ReplicaNode, disk: &mut MemStorage) -> Option<u32> {
    replica.step(beat());
    sent(replica, disk).into_iter().find_map(|(_, m)| match m {
        Message::SegmentHeld { version, .. } => Some(version),
        _ => None,
    })
}

/// A sealed replica reads the heals of its segment from each matchmaker,
/// learns them in order, each on the set of the one before it, and stamps
/// its report with the number of the last one: a heal off its set, or one
/// past a gap, changes nothing.
#[test]
fn a_sealed_replica_reads_its_heals_and_stamps_its_report_with_them() {
    let (mut replica, mut disk) = sealed(10);
    assert_eq!(
        stamp(&mut replica, &mut disk),
        Some(0),
        "the set of the fold"
    );
    replica.read_heals();
    assert_eq!(
        reads(&mut replica),
        (0..3)
            .map(|m| (
                MatchmakerId(m),
                HealRequest::Read {
                    from: NodeId(10),
                    generation: MatchmakerGeneration(0),
                    segment: SegmentId::FIRST,
                }
            ))
            .collect::<Vec<_>>()
    );
    assert!(
        !replica.on_heal_reply(&heals(0, 0, chain(&[(1, &[10, 12], &[10, 13])]))),
        "a heal off the set of the fold"
    );
    assert!(
        !replica.on_heal_reply(&heals(0, 0, chain(&[(2, &[10, 11], &[10, 12])]))),
        "a heal past a gap"
    );
    assert_eq!(replica.heal_version(), 0);
    let two = chain(&[(1, &[10, 11], &[10, 12]), (2, &[10, 12], &[10, 11])]);
    assert!(replica.on_heal_reply(&heals(1, 0, two.clone())));
    assert_eq!(replica.heal_version(), 2);
    assert!(
        !replica.on_heal_reply(&heals(2, 0, two)),
        "each heal is learned once"
    );
    assert!(
        !replica.on_heal_reply(&heals(9, 0, chain(&[(3, &[10, 11], &[10, 14])]))),
        "an answer from outside the believed set"
    );
    assert!(
        !replica.on_heal_reply(&heals(0, 1, chain(&[(3, &[10, 11], &[10, 14])]))),
        "an answer of another generation"
    );
    assert_eq!(stamp(&mut replica, &mut disk), Some(2));
}

/// A replica of the open segment that its fold names reads no heal: an
/// open segment has none. Nor does a plain replica, which ignores every
/// heal reply.
#[test]
fn an_open_or_plain_replica_reads_no_heal() {
    let mut disk = MemStorage::new(healing(10));
    let mut open = ReplicaNode::new(&disk, Limits::DEFAULT);
    open.step(commit(0, write(7)));
    let _ = drain(&mut open, &mut disk);
    open.read_heals();
    assert_eq!(reads(&mut open), []);

    let disk = MemStorage::new(multi());
    let mut plain = ReplicaNode::new(&disk, Limits::DEFAULT);
    plain.read_heals();
    assert_eq!(reads(&mut plain), []);
    assert!(!plain.on_heal_reply(&heals(0, 0, chain(&[(1, &[10, 11], &[10, 12])]))));
    assert_eq!(plain.heal_version(), 0);
}

/// A refusal that names a later matchmaker set teaches it: the next read
/// asks that set at its generation, and an answer of the old generation
/// changes nothing. A set outside the pool, or one not later, is not taken.
#[test]
fn a_refused_read_of_the_heals_teaches_the_later_set() {
    let (mut replica, _disk) = sealed(10);
    let refused = |newer: MatchmakerSet| HealReply::Refused {
        matchmaker: MatchmakerId(0),
        generation: MatchmakerGeneration(0),
        segment: SegmentId::FIRST,
        newer: Some(newer),
    };
    let outside = MatchmakerSet::new(MatchmakerGeneration(1), vec![MatchmakerId(7)]);
    assert!(!replica.on_heal_reply(&refused(outside)));
    let same = MatchmakerSet::new(MatchmakerGeneration(0), vec![MatchmakerId(1)]);
    assert!(!replica.on_heal_reply(&refused(same)));
    replica.read_heals();
    assert_eq!(reads(&mut replica).len(), 3, "the set is unchanged");
    let later = MatchmakerSet::new(
        MatchmakerGeneration(1),
        vec![MatchmakerId(1), MatchmakerId(2)],
    );
    assert!(!replica.on_heal_reply(&refused(later)), "the version stays");
    replica.read_heals();
    let asked = reads(&mut replica);
    assert_eq!(
        asked.iter().map(|(m, _)| *m).collect::<Vec<_>>(),
        (0..3).map(MatchmakerId).collect::<Vec<_>>(),
        "a read asks the whole pool"
    );
    assert!(
        asked
            .iter()
            .all(|(_, r)| r.generation() == MatchmakerGeneration(1))
    );
    assert!(
        !replica.on_heal_reply(&heals(1, 0, chain(&[(1, &[10, 11], &[10, 12])]))),
        "an answer of the old generation"
    );
    assert!(
        !replica.on_heal_reply(&heals(0, 1, chain(&[(1, &[10, 11], &[10, 12])]))),
        "heals from a matchmaker outside the believed set"
    );
    assert!(replica.on_heal_reply(&heals(1, 1, chain(&[(1, &[10, 11], &[10, 12])]))));
    assert_eq!(replica.heal_version(), 1);
}

/// A member that only a heal names (12, in place of 11) reads the heals
/// while its segment is open: its fold leaves it out. It takes the chain's
/// set, pulls the segment from the healed set once the acceptors dropped
/// it, and the sealed peer that read the heal serves it.
#[test]
fn a_member_that_a_heal_adds_pulls_its_segment_from_the_healed_set() {
    let (mut peer, mut peer_disk) = sealed(10);
    let healed = chain(&[(1, &[10, 11], &[10, 12])]);
    let mut disk = MemStorage::new(healing(12));
    let mut new = ReplicaNode::new(&disk, Limits::DEFAULT);
    new.read_heals();
    assert_eq!(reads(&mut new).len(), 3, "the fold leaves it out");
    assert!(new.on_heal_reply(&heals(0, 0, healed.clone())));
    assert_eq!(new.heal_version(), 1);
    let state = JournalState {
        next_seq: Seq(1),
        segment: crate::journal::segment::Segment {
            id: SegmentId(1),
            start: Slot(2),
        },
        ..JournalState::default()
    };
    new.step(Message::TrimmedTo {
        from: NodeId(0),
        point: Slot(3),
        state,
        first_seq: Seq(0),
    });
    let pulls = sent(&mut new, &mut disk);
    assert_eq!(
        pulls,
        vec![(
            Audience::ReplicasOf {
                segment: SegmentId::FIRST,
                replicas: set(&[10]),
            },
            Message::CatchUpRequest {
                from: NodeId(12),
                from_slot: Slot(0),
            }
        )],
        "the pull goes to the healed set"
    );
    // The peer serves 12 only once it read the heal.
    peer.step(pulls[0].1.clone());
    assert_eq!(sent(&mut peer, &mut peer_disk), Vec::new());
    assert!(peer.on_heal_reply(&heals(0, 0, healed)));
    peer.step(pulls[0].1.clone());
    let pages = sent(&mut peer, &mut peer_disk);
    assert_eq!(pages.len(), 1);
    new.step(pages[0].1.clone());
    assert_eq!(drain(&mut new, &mut disk), vec![Slot(0), Slot(1)]);
    assert_eq!(new.replica().sealed_end(), Some(Slot(2)));
    assert_eq!(stamp(&mut new, &mut disk), Some(1), "whole, at version 1");
}

/// A replica that booted on the bootstrap set after a handover still learns
/// the set in force: a matchmaker of the pool outside the believed set that
/// refuses with a later set teaches it.
#[test]
fn a_matchmaker_outside_the_believed_set_teaches_the_set_in_force() {
    let mut disk = MemStorage::new(Config {
        matchmaker_pool: (0..4).map(MatchmakerId).collect(),
        ..healing(10)
    });
    let mut replica = ReplicaNode::new(&disk, Limits::DEFAULT);
    replica.step(commit(0, write(7)));
    replica.step(commit(1, roll(1)));
    let _ = drain(&mut replica, &mut disk);
    replica.read_heals();
    assert_eq!(
        reads(&mut replica)
            .iter()
            .map(|(m, _)| m.0)
            .collect::<Vec<_>>(),
        [0, 1, 2, 3],
        "the pool outside the believed set is asked too"
    );
    let later = MatchmakerSet::new(MatchmakerGeneration(1), vec![MatchmakerId(3)]);
    assert!(!replica.on_heal_reply(&HealReply::Refused {
        matchmaker: MatchmakerId(3),
        generation: MatchmakerGeneration(0),
        segment: SegmentId::FIRST,
        newer: Some(later),
    }));
    assert!(replica.on_heal_reply(&heals(3, 1, chain(&[(1, &[10, 11], &[10, 12])]))));
    assert_eq!(replica.heal_version(), 1);
}

/// A heal that drops the peer a pull or a page was queued for drops that
/// message from the batch, as the network may: the batch names only
/// replicas that the set it knows serves.
#[test]
fn a_heal_drops_the_queued_messages_to_a_replica_it_removed() {
    let (mut replica, mut disk) = sealed(10);
    // Peer 11 asks for the segment; the page is queued for it.
    replica.step(Message::CatchUpRequest {
        from: NodeId(11),
        from_slot: Slot(0),
    });
    assert!(replica.on_heal_reply(&heals(0, 0, chain(&[(1, &[10, 11], &[10, 12])]))));
    assert_eq!(
        sent(&mut replica, &mut disk),
        Vec::new(),
        "the page to the removed 11 is dropped"
    );
}

/// The heals a replica learned are those of the segment it keeps: a join of
/// a later segment starts at version 0, with the set of its own fold.
#[test]
fn a_join_forgets_the_heals_of_the_segment_it_leaves() {
    let mut disk = MemStorage::new(healing(12));
    let mut replica = ReplicaNode::new(&disk, Limits::DEFAULT);
    replica.read_heals();
    assert_eq!(reads(&mut replica).len(), 3);
    assert!(replica.on_heal_reply(&heals(0, 0, chain(&[(1, &[10, 11], &[10, 12])]))));
    assert_eq!(replica.heal_version(), 1);
    replica.read_heals();
    let state = JournalState {
        next_seq: Seq(1),
        segment: crate::journal::segment::Segment {
            id: SegmentId(1),
            start: Slot(2),
        },
        replicas: Some(set(&[12, 13])),
        ..JournalState::default()
    };
    assert_eq!(replica.join_segment(Slot(2), state), Ok(()));
    assert_eq!(replica.heal_version(), 0, "the joined segment has no heal");
    assert_eq!(reads(&mut replica), [], "the queued reads are dropped");
    let _ = drain(&mut replica, &mut disk);
}

/// A member that a `SetReplicas` removed stopped for good: it reads no heal.
#[test]
fn a_moved_replica_reads_no_heal() {
    let mut disk = MemStorage::new(healing(11));
    let mut replica = ReplicaNode::new(&disk, Limits::DEFAULT);
    replica.step(commit(
        0,
        crate::journal::Command::SetReplicas(crate::journal::segment::SetReplicas {
            segment: SegmentId::FIRST,
            replicas: set(&[10, 12]),
        }),
    ));
    let _ = drain(&mut replica, &mut disk);
    assert!(replica.replica().is_moved());
    replica.read_heals();
    assert_eq!(reads(&mut replica), []);
}

/// A member that only a heal names knows no set to check the first heal
/// against: a `SetReplicas` inside the segment can make the sealed set
/// differ from the bootstrap set its fold starts from, and it still takes
/// the chain's first heal.
#[test]
fn a_member_that_only_a_heal_names_takes_the_chain_first_heal() {
    let disk = MemStorage::new(healing(12));
    let mut new = ReplicaNode::new(&disk, Limits::DEFAULT);
    assert!(!new.replica().is_sealed());
    let healed = chain(&[(1, &[10, 13], &[10, 12, 13])]);
    assert!(new.on_heal_reply(&heals(0, 0, healed)));
    assert_eq!(new.heal_version(), 1, "the first heal is the chain's");
}

/// The heals a replica holds are each on the set of the one before it: the
/// invariant check sees a broken chain.
#[test]
#[should_panic(expected = "each heal a replica knows is on the set of the one before it")]
fn the_invariants_see_heals_off_their_chain() {
    let (mut replica, _disk) = sealed(10);
    let broken = chain(&[(1, &[10, 11], &[10, 12]), (2, &[10, 11], &[10, 13])]);
    replica.heals = broken.into_values().collect();
    replica.assert_invariants();
}

/// A replica of a deployment whose first segment no set names has no heal
/// to learn while the segment is open: the first heal changes the set of
/// its seal. It reads only once sealed.
#[test]
fn an_open_replica_that_no_set_names_reads_no_heal() {
    let config = Config {
        segment_replicas: None,
        ..healing(10)
    };
    let mut disk = MemStorage::new(config);
    let mut replica = ReplicaNode::new(&disk, Limits::DEFAULT);
    replica.read_heals();
    assert_eq!(
        reads(&mut replica),
        Vec::new(),
        "open, and no set leaves it out"
    );
    replica.step(commit(0, write(7)));
    replica.step(commit(1, roll(1)));
    let _ = drain(&mut replica, &mut disk);
    assert!(replica.replica().is_sealed());
    replica.read_heals();
    assert_eq!(reads(&mut replica).len(), 3, "sealed, it reads the pool");
}
