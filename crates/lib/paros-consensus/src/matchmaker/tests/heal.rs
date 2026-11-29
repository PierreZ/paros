//! The heals of a sealed segment at a matchmaker (R8 of §4.7,
//! `specs/tla/heal-chain/`): the decree of each heal is durable and fenced by
//! generation, a frozen member votes no more and reports its records, a
//! publish merges the chosen heals into the chain, and an activation merges
//! the carried records into what the member holds.

use super::*;
use crate::journal::{Heal, HealNumber, ReplicaSet, SegmentId};
use crate::types::Slot;

const SEGMENT: SegmentId = SegmentId(2);

fn replicas(nodes: &[u64]) -> ReplicaSet {
    ReplicaSet::new(nodes.iter().map(|n| NodeId(*n)))
}

fn heal(base: &[u64], new: &[u64]) -> Heal {
    Heal {
        base: replicas(base),
        replicas: replicas(new),
    }
}

fn prepare(generation: MatchmakerGeneration, number: u32, ballot: Ballot) -> HealRequest {
    HealRequest::Prepare {
        from: NodeId(ballot.node.0),
        generation,
        segment: SEGMENT,
        heal: HealNumber(number),
        ballot,
    }
}

fn accept(
    generation: MatchmakerGeneration,
    number: u32,
    ballot: Ballot,
    value: Heal,
) -> HealRequest {
    HealRequest::Accept {
        from: NodeId(ballot.node.0),
        generation,
        segment: SEGMENT,
        heal: HealNumber(number),
        ballot,
        value,
    }
}

fn publish(generation: MatchmakerGeneration, heals: &[Heal]) -> HealRequest {
    HealRequest::Publish {
        from: NodeId(1),
        generation,
        segment: SEGMENT,
        start: Slot(5),
        end: Slot(9),
        heals: (1..).map(HealNumber).zip(heals.iter().cloned()).collect(),
    }
}

/// Step `request` at `mm` and drain what it did.
fn step(mm: &mut Matchmaker, request: HealRequest) -> (Vec<MatchmakerWriteOp>, HealReply) {
    mm.step_heal(request);
    let ready = mm.ready();
    let writes = ready.writes().to_vec();
    let replies = ready.heal_replies().to_vec();
    ready.advance();
    assert_eq!(replies.len(), 1, "one reply for one request");
    (writes, replies[0].clone())
}

fn record(mm: &Matchmaker, number: u32) -> Option<&DecreeRecord<Heal>> {
    mm.heal_votes()
        .get(&SEGMENT)
        .and_then(|heals| heals.get(&HealNumber(number)))
}

#[test]
fn a_heal_decree_is_durable_and_refuses_a_lower_ballot() {
    let mut mm = fresh(0);
    let value = heal(&[1, 2], &[1, 3]);
    let (writes, reply) = step(&mut mm, prepare(G0, 1, ballot(2, 4)));
    assert_eq!(writes.len(), 1, "a promise is durable");
    assert!(matches!(
        reply,
        HealReply::Promised {
            vote: None,
            generation: G0,
            ..
        }
    ));
    let (writes, reply) = step(&mut mm, accept(G0, 1, ballot(2, 4), value.clone()));
    assert_eq!(writes.len(), 1, "a vote is durable");
    assert!(matches!(reply, HealReply::Accepted { .. }));
    // The same Accept again (its answer was lost) is answered again and
    // writes nothing.
    let (writes, reply) = step(&mut mm, accept(G0, 1, ballot(2, 4), value.clone()));
    assert_eq!(writes, []);
    assert!(matches!(reply, HealReply::Accepted { .. }));
    // A lower ballot is refused with the promise, and writes nothing.
    let (writes, reply) = step(&mut mm, prepare(G0, 1, ballot(1, 5)));
    assert_eq!(writes, []);
    assert!(matches!(reply, HealReply::Nacked { promised, .. } if promised == ballot(2, 4)));
    let (writes, reply) = step(&mut mm, accept(G0, 1, ballot(1, 5), heal(&[1, 2], &[2, 3])));
    assert_eq!(writes, []);
    assert!(matches!(reply, HealReply::Nacked { .. }));
    // A higher ballot learns the vote (P2c's input).
    let (_, reply) = step(&mut mm, prepare(G0, 1, ballot(3, 5)));
    assert!(matches!(
        &reply,
        HealReply::Promised { vote: Some((b, v)), .. } if *b == ballot(2, 4) && *v == value
    ));
    // Each heal number is its own decree.
    let (_, reply) = step(&mut mm, prepare(G0, 2, ballot(1, 5)));
    assert!(matches!(reply, HealReply::Promised { vote: None, .. }));
    // A reboot reads every record back.
    let rebooted = Matchmaker::new(&mmconfig(0, &[0, 1, 2]), &image(&mm), Limits::DEFAULT);
    assert_eq!(rebooted.heal_votes(), mm.heal_votes());
    assert_eq!(record(&rebooted, 1).map(|r| r.promised), Some(ballot(3, 5)));
}

/// A promise of the ballot it holds already writes nothing, and keeps no
/// record in memory that the disk lacks.
#[test]
fn a_promise_that_changes_nothing_stages_nothing() {
    let mut mm = fresh(0);
    let (writes, reply) = step(&mut mm, prepare(G0, 1, Ballot::zero()));
    assert_eq!(writes, []);
    assert!(matches!(reply, HealReply::Promised { vote: None, .. }));
    assert!(mm.heal_votes().is_empty());
}

#[test]
fn a_request_of_another_generation_is_refused() {
    let mut mm = fresh(0);
    let later = MatchmakerGeneration(3);
    let (writes, reply) = step(&mut mm, prepare(later, 1, ballot(1, 4)));
    assert_eq!(writes, []);
    assert!(matches!(
        reply,
        HealReply::Refused { generation, newer: None, segment, .. }
            if generation == later && segment == SEGMENT
    ));
    assert!(mm.heal_votes().is_empty());
}

/// A frozen member votes no more once its report left (the control
/// `heal_frozen` of `specs/tla/heal-chain/`), and its report carries its
/// decree records.
#[test]
fn a_frozen_member_votes_no_more_and_reports_its_records() {
    let mut mm = fresh(0);
    let _ = step(&mut mm, prepare(G0, 1, ballot(2, 4)));
    let _ = step(&mut mm, accept(G0, 1, ballot(2, 4), heal(&[1], &[2])));
    mm.step_reconfigure(ReconfigureRequest::Stop {
        from: NodeId(5),
        generation: G0,
    });
    let (_, replies) = drain_reconfigure(&mut mm);
    let ReconfigureReply::Stopped { registry, .. } = &replies[0] else {
        panic!("expected Stopped, got {:?}", replies[0]);
    };
    assert_eq!(registry.heals, *mm.heal_votes());
    let held = mm.heal_votes().clone();
    for request in [
        prepare(G0, 1, ballot(3, 4)),
        accept(G0, 1, ballot(3, 4), heal(&[1], &[3])),
        publish(G0, &[heal(&[1], &[2])]),
    ] {
        let (writes, reply) = step(&mut mm, request);
        assert_eq!(writes, []);
        assert!(matches!(reply, HealReply::Refused { .. }));
    }
    assert_eq!(*mm.heal_votes(), held);
    assert!(mm.chain().is_none());
}

#[test]
fn a_publish_merges_the_chosen_heals_into_the_chain() {
    let mut mm = fresh(0);
    let first = heal(&[1, 2], &[1, 3]);
    let second = heal(&[1, 3], &[1, 2]);
    let (writes, reply) = step(&mut mm, publish(G0, std::slice::from_ref(&first)));
    assert_eq!(writes.len(), 1, "a publish is durable");
    assert!(matches!(
        reply,
        HealReply::Published {
            last: Some(HealNumber(1)),
            ..
        }
    ));
    let record = &mm.chain().expect("a chain")[&SEGMENT];
    assert_eq!(record.end, Some(Slot(9)));
    assert_eq!(record.healed(), Some(&replicas(&[1, 3])));
    // The same publish again writes nothing; the next heal adds to it, and
    // the set returns to an earlier value.
    let (writes, _) = step(&mut mm, publish(G0, std::slice::from_ref(&first)));
    assert_eq!(writes, []);
    let (writes, reply) = step(&mut mm, publish(G0, &[first, second]));
    assert_eq!(writes.len(), 1);
    assert!(matches!(
        reply,
        HealReply::Published {
            last: Some(HealNumber(2)),
            ..
        }
    ));
    assert_eq!(
        mm.chain().expect("a chain")[&SEGMENT].healed(),
        Some(&replicas(&[1, 2]))
    );
    let rebooted = Matchmaker::new(&mmconfig(0, &[0, 1, 2]), &image(&mm), Limits::DEFAULT);
    assert_eq!(rebooted.chain(), mm.chain());
}

#[test]
#[should_panic(expected = "R8: two records of one heal agree on its value")]
fn a_publish_of_another_value_is_a_safety_violation() {
    let mut mm = fresh(0);
    let _ = step(&mut mm, publish(G0, &[heal(&[1], &[2])]));
    mm.step_heal(publish(G0, &[heal(&[1], &[3])]));
}

#[test]
#[should_panic(expected = "R8: a heal changes the set that the heal before it gave")]
fn a_heal_on_another_base_is_a_bug() {
    let mut mm = fresh(0);
    mm.step_heal(publish(G0, &[heal(&[1], &[2]), heal(&[1], &[3])]));
}

/// A member of the successor merges the carried records into its own: the
/// maximum promise and the higher vote (`Activate` of
/// `specs/tla/heal-chain/`).
#[test]
fn an_activation_merges_the_carried_heal_records() {
    let mut mm = fresh(0);
    // Its own vote of heal 1 at a low ballot, and a promise of heal 2.
    let _ = step(&mut mm, prepare(G0, 1, ballot(1, 4)));
    let _ = step(&mut mm, accept(G0, 1, ballot(1, 4), heal(&[1], &[2])));
    let _ = step(&mut mm, prepare(G0, 2, ballot(5, 4)));
    let carried_vote = DecreeRecord {
        promised: ballot(3, 6),
        vote: Some((ballot(2, 6), heal(&[1], &[3]))),
    };
    let carried_promise = DecreeRecord {
        promised: ballot(2, 6),
        vote: None,
    };
    let heals: HealVotes = BTreeMap::from([(
        SEGMENT,
        BTreeMap::from([
            (HealNumber(1), carried_vote.clone()),
            (HealNumber(2), carried_promise),
        ]),
    )]);
    let successor = set(1, &[0, 3]);
    mm.step_reconfigure(ReconfigureRequest::Bootstrap {
        from: NodeId(9),
        bootstrap: PendingBootstrap {
            set: successor.clone(),
            registry: JournalRegistry {
                heals,
                ..JournalRegistry::default()
            },
        },
    });
    mm.ready().advance();
    let _ = chosen(&mut mm, 9, &successor);
    assert_eq!(*mm.set(), successor);
    assert_eq!(record(&mm, 1), Some(&carried_vote), "the higher vote wins");
    assert_eq!(
        record(&mm, 2).map(|r| r.promised),
        Some(ballot(5, 4)),
        "its own higher promise stays"
    );
    // The new generation serves the decree on the merged records.
    let generation = successor.generation;
    let (_, reply) = step(&mut mm, prepare(generation, 1, ballot(2, 7)));
    assert!(
        matches!(reply, HealReply::Nacked { promised, .. } if promised == ballot(3, 6)),
        "a ballot at or below the carried promise is refused"
    );
    let rebooted = Matchmaker::new(&mmconfig(0, &[0, 1, 2]), &image(&mm), Limits::DEFAULT);
    assert_eq!(rebooted.heal_votes(), mm.heal_votes());
}

fn publish_at(segment: u64, heals: &[Heal]) -> HealRequest {
    HealRequest::Publish {
        from: NodeId(1),
        generation: G0,
        segment: SegmentId(segment),
        start: Slot(segment * 10),
        end: Slot(segment * 10 + 10),
        heals: (1..).map(HealNumber).zip(heals.iter().cloned()).collect(),
    }
}

fn read(generation: MatchmakerGeneration, segment: u64) -> HealRequest {
    HealRequest::Read {
        from: NodeId(1),
        generation,
        segment: SegmentId(segment),
    }
}

/// A read of the heals answers the chosen heals of each segment from the
/// asked one on that has any, a page at a time, and writes nothing.
#[test]
fn a_read_answers_the_chosen_heals_a_page_at_a_time() {
    let limits = Limits {
        registry_page: 2,
        ..Limits::DEFAULT
    };
    let mut mm = Matchmaker::new(&mmconfig(0, &[0, 1, 2]), &MemRegistry::default(), limits);
    let (_, reply) = step(&mut mm, read(G0, 0));
    assert_eq!(
        reply,
        HealReply::Heals {
            matchmaker: MatchmakerId(0),
            generation: G0,
            segment: SegmentId(0),
            heals: BTreeMap::new(),
            next: None,
        },
        "an empty chain has no heal"
    );
    let one = heal(&[1, 2], &[1, 3]);
    let _ = step(&mut mm, publish_at(1, std::slice::from_ref(&one)));
    let _ = step(&mut mm, publish_at(2, &[]));
    let _ = step(
        &mut mm,
        publish_at(3, &[one.clone(), heal(&[1, 3], &[1, 4])]),
    );
    let _ = step(&mut mm, publish_at(4, std::slice::from_ref(&one)));
    let (writes, reply) = step(&mut mm, read(G0, 0));
    assert_eq!(writes, [], "a read writes nothing");
    let HealReply::Heals { heals, next, .. } = reply else {
        panic!("a read is answered with the heals, got {reply:?}");
    };
    assert_eq!(
        heals.keys().copied().collect::<Vec<_>>(),
        [SegmentId(1), SegmentId(3)],
        "a segment with no heal is left out"
    );
    assert_eq!(heals[&SegmentId(3)].len(), 2);
    assert_eq!(next, Some(SegmentId(4)), "a full page is cut short");
    let (_, reply) = step(&mut mm, read(G0, 4));
    let HealReply::Heals { heals, next, .. } = reply else {
        panic!("a read is answered with the heals, got {reply:?}");
    };
    assert_eq!(heals.keys().copied().collect::<Vec<_>>(), [SegmentId(4)]);
    assert_eq!(next, None, "the last page");
}

/// A read is fenced by generation, as every heal request: a member asked
/// at another generation, or frozen, refuses and writes nothing.
#[test]
fn a_read_off_its_generation_or_at_a_frozen_member_is_refused() {
    let mut mm = fresh(0);
    let _ = step(&mut mm, publish(G0, &[heal(&[1], &[2])]));
    let later = MatchmakerGeneration(3);
    let (writes, reply) = step(&mut mm, read(later, 0));
    assert_eq!(writes, []);
    assert!(matches!(
        &reply,
        HealReply::Refused { generation, .. } if *generation == later
    ));
    let (_, reply) = step(&mut mm, read(G0, 0));
    assert!(matches!(
        &reply,
        HealReply::Heals { heals, .. } if heals[&SEGMENT].len() == 1
    ));
    mm.step_reconfigure(ReconfigureRequest::Stop {
        from: NodeId(5),
        generation: G0,
    });
    let _ = drain_reconfigure(&mut mm);
    let (writes, reply) = step(&mut mm, read(G0, 0));
    assert_eq!(writes, []);
    assert!(
        matches!(reply, HealReply::Refused { .. }),
        "a frozen member"
    );
}
