use super::{HeldTally, SealedSegment};
use std::collections::BTreeMap;

use crate::journal::{Heal, HealNumber, ReplicaSet, SegmentId, Seq};
use crate::membership::{AcceptorConfig, MatchmakerId, QuorumSystem};
use crate::types::{NodeId, Slot};

const SEG: SegmentId = SegmentId(0);

fn three() -> AcceptorConfig {
    AcceptorConfig::new((1..=3).map(NodeId).collect(), QuorumSystem::Majority)
}

fn sealed(replicas: Option<&[u64]>) -> SealedSegment {
    SealedSegment {
        start: Slot(0),
        end: Slot(5),
        next_seq: Seq(1),
        replicas: replicas.map(|r| ReplicaSet::new(r.iter().copied().map(NodeId))),
    }
}

#[test]
fn a_segment_is_held_by_f_plus_one_replicas_with_its_end_in_the_chain() {
    let mut tally = HeldTally::default();
    assert!(!tally.report(NodeId(7), SEG, Slot(5), 0), "not noted yet");
    tally.note(SEG, sealed(Some(&[7, 8, 9])));
    tally.note(SEG, sealed(Some(&[7, 8, 9])));
    assert_eq!(tally.sealed(SEG), Some(&sealed(Some(&[7, 8, 9]))));
    assert!(tally.report(NodeId(7), SEG, Slot(5), 0));
    assert!(!tally.judge(SEG, &three(), true, Seq(0)), "F = 1: one copy");
    assert!(tally.report(NodeId(8), SEG, Slot(5), 0));
    assert_eq!(tally.reporters(SEG), 2);
    assert!(
        !tally.judge(SEG, &three(), false, Seq(0)),
        "the end is not in the chain"
    );
    assert!(!tally.is_held(SEG));
    assert!(tally.judge(SEG, &three(), true, Seq(0)));
    assert!(tally.is_held(SEG));
    assert_eq!(tally.held().collect::<Vec<_>>(), vec![SEG]);
    assert_eq!(tally.reporters(SEG), 0, "a held segment keeps no report");
    assert!(!tally.judge(SEG, &three(), true, Seq(0)), "marked once");
    assert!(tally.is_held(SEG));
}

#[test]
fn a_report_counts_only_from_a_replica_of_the_fold_with_its_end() {
    let mut tally = HeldTally::default();
    tally.note(SEG, sealed(Some(&[7, 8, 9])));
    tally.note(SegmentId(1), sealed(None));
    assert!(!tally.report(NodeId(1), SEG, Slot(5), 0), "not a replica");
    assert!(!tally.report(NodeId(7), SEG, Slot(4), 0), "another end");
    assert!(
        !tally.report(NodeId(7), SegmentId(1), Slot(5), 0),
        "no replicas"
    );
    assert!(!tally.judge(SegmentId(1), &three(), true, Seq(0)));
    assert!(tally.report(NodeId(7), SEG, Slot(5), 0));
    assert!(
        tally.report(NodeId(7), SEG, Slot(5), 0),
        "a repeat counts once"
    );
    assert_eq!(tally.reporters(SEG), 1);
    assert!(!tally.judge(SEG, &three(), true, Seq(0)));
    assert!(
        !tally.judge(SegmentId(2), &three(), true, Seq(0)),
        "not noted"
    );
    assert!(!tally.is_held(SEG));
}

#[test]
#[should_panic(expected = "R3: one segment is sealed one way")]
fn two_notes_of_one_segment_that_differ_are_a_bug() {
    let mut tally = HeldTally::default();
    tally.note(SEG, sealed(Some(&[7, 8, 9])));
    tally.note(SEG, sealed(Some(&[7, 8])));
}

#[test]
fn a_report_of_a_held_segment_changes_nothing() {
    let mut tally = HeldTally::default();
    tally.note(SEG, sealed(Some(&[7, 8, 9])));
    assert!(tally.report(NodeId(7), SEG, Slot(5), 0));
    assert!(tally.report(NodeId(8), SEG, Slot(5), 0));
    assert!(tally.judge(SEG, &three(), true, Seq(0)));
    assert!(
        !tally.report(NodeId(9), SEG, Slot(5), 0),
        "a held segment counts no report"
    );
    assert_eq!(tally.reporters(SEG), 0, "a held segment keeps no report");
    assert!(tally.is_held(SEG));
}

/// A segment whose writes all lie below `first_seq` is held with no report,
/// and a segment with no replicas too: a `Truncate` released its records.
/// Its end must still be in the chain.
#[test]
fn a_released_segment_is_held_with_no_report() {
    let mut tally = HeldTally::default();
    tally.note(SEG, sealed(None));
    tally.note(SegmentId(1), sealed(Some(&[7, 8, 9])));
    assert!(!tally.judge(SEG, &three(), true, Seq(0)), "not released");
    assert_eq!(
        tally.released(Seq(1)).collect::<Vec<_>>(),
        [SEG, SegmentId(1)]
    );
    assert!(
        !tally.judge(SEG, &three(), false, Seq(1)),
        "not in the chain"
    );
    assert!(tally.judge(SEG, &three(), true, Seq(1)), "released");
    assert!(tally.is_held(SEG));
    assert_eq!(tally.released(Seq(1)).collect::<Vec<_>>(), [SegmentId(1)]);
    assert!(
        tally.judge(SegmentId(1), &three(), true, Seq(2)),
        "released, with replicas"
    );
    assert_eq!(tally.held().collect::<Vec<_>>(), [SEG, SegmentId(1)]);
}

fn set(ids: &[u64]) -> ReplicaSet {
    ReplicaSet::new(ids.iter().copied().map(NodeId))
}

fn heals(steps: &[(u32, &[u64], &[u64])]) -> BTreeMap<HealNumber, Heal> {
    steps
        .iter()
        .map(|(k, base, replicas)| {
            (
                HealNumber(*k),
                Heal {
                    base: set(base),
                    replicas: set(replicas),
                },
            )
        })
        .collect()
}

/// A heal of a held segment (R8) moves the set in force and its version,
/// drops the reports of the version before, and makes the tally judge the
/// segment again over the healed set: the segment stays held, and is held
/// in force again only once `F + 1` members of the healed set report it
/// (`specs/tla/held-reseat/`, the rule `inforce` with `version`).
#[test]
fn a_heal_makes_the_tally_judge_a_held_segment_again_over_the_healed_set() {
    let mut tally = HeldTally::default();
    tally.note(SEG, sealed(Some(&[7, 8, 9])));
    assert_eq!(tally.version(SEG), 0);
    assert_eq!(tally.in_force(SEG), Some(&set(&[7, 8, 9])));
    assert!(tally.report(NodeId(7), SEG, Slot(5), 0));
    assert!(tally.report(NodeId(9), SEG, Slot(5), 0));
    assert!(tally.judge(SEG, &three(), true, Seq(0)));
    assert!(tally.held_in_force(SEG));
    // Heal 1 replaces 9 by 10.
    assert!(tally.learn_heals(SEG, &heals(&[(1, &[7, 8, 9], &[7, 8, 10])])));
    assert_eq!(tally.version(SEG), 1);
    assert_eq!(tally.in_force(SEG), Some(&set(&[7, 8, 10])));
    assert!(tally.is_held(SEG), "the segment stays held through a heal");
    assert!(
        !tally.held_in_force(SEG),
        "the healed set is not judged yet"
    );
    assert_eq!(tally.held().collect::<Vec<_>>(), [SEG]);
    assert!(
        !tally.learn_heals(SEG, &heals(&[(1, &[7, 8, 9], &[7, 8, 10])])),
        "a heal is learned once"
    );
    assert!(
        !tally.report(NodeId(9), SEG, Slot(5), 1),
        "the removed member counts no more"
    );
    assert!(
        !tally.report(NodeId(7), SEG, Slot(5), 0),
        "a report stamped with the set before the heal counts no more"
    );
    assert!(
        !tally.report(NodeId(7), SEG, Slot(5), 2),
        "a report stamped with a heal the tally has not learned waits"
    );
    assert!(tally.report(NodeId(7), SEG, Slot(5), 1));
    assert_eq!(tally.reporters(SEG), 1);
    assert!(!tally.judge(SEG, &three(), true, Seq(0)), "one copy, F = 1");
    assert!(tally.report(NodeId(10), SEG, Slot(5), 1));
    assert!(
        !tally.judge(SEG, &three(), false, Seq(0)),
        "the end is not in the chain"
    );
    assert!(tally.judge(SEG, &three(), true, Seq(0)));
    assert!(tally.held_in_force(SEG));
    assert_eq!(tally.reporters(SEG), 0, "held in force: no report kept");
    assert!(!tally.report(NodeId(8), SEG, Slot(5), 1), "held in force");
    assert!(!tally.judge(SEG, &three(), true, Seq(0)), "marked once");
}

/// A report counts only at the version its sender stamped it with: a set
/// that goes back to an earlier value does not count the report of a member
/// that left and came back, even one delivered late (the controls
/// `back_nostamp` and `back_arrival` of `specs/tla/held-reseat-back/`).
#[test]
fn a_report_counts_only_at_the_version_its_sender_stamped() {
    let mut tally = HeldTally::default();
    tally.note(SEG, sealed(Some(&[7, 8, 9])));
    assert!(tally.report(NodeId(9), SEG, Slot(5), 0));
    assert!(tally.report(NodeId(8), SEG, Slot(5), 0));
    assert_eq!(tally.reporters(SEG), 2);
    // Two heals: 9 leaves, then comes back.
    assert!(tally.learn_heals(
        SEG,
        &heals(&[(1, &[7, 8, 9], &[7, 8, 10]), (2, &[7, 8, 10], &[7, 8, 9])])
    ));
    assert_eq!(tally.version(SEG), 2);
    assert_eq!(tally.in_force(SEG), Some(&set(&[7, 8, 9])));
    assert_eq!(tally.reporters(SEG), 0, "the old reports count no more");
    assert!(
        !tally.report(NodeId(9), SEG, Slot(5), 0),
        "a report that 9 sent before it left, delivered late, does not count \
         (the control `back_arrival`)"
    );
    assert!(!tally.judge(SEG, &three(), true, Seq(0)));
    assert!(tally.report(NodeId(9), SEG, Slot(5), 2));
    assert!(tally.report(NodeId(7), SEG, Slot(5), 2));
    assert!(tally.judge(SEG, &three(), true, Seq(0)));
    assert!(tally.held_in_force(SEG));
}

/// A heal that the tally cannot place changes nothing: a segment not noted
/// or with no replicas, a gap, a base that is not the set in force, an
/// older heal. Wire input, never asserted.
#[test]
fn a_heal_that_the_tally_cannot_place_changes_nothing() {
    let mut tally = HeldTally::default();
    let one = heals(&[(1, &[7, 8, 9], &[7, 8, 10])]);
    assert!(!tally.learn_heals(SEG, &one), "not noted");
    assert_eq!(tally.in_force(SEG), None);
    tally.note(SegmentId(1), sealed(None));
    assert!(!tally.learn_heals(SegmentId(1), &one), "no replicas");
    assert_eq!(tally.version(SegmentId(1)), 0);
    tally.note(SEG, sealed(Some(&[7, 8, 9])));
    assert!(
        !tally.learn_heals(SEG, &heals(&[(2, &[7, 8, 10], &[7, 8, 11])])),
        "a gap"
    );
    assert!(
        !tally.learn_heals(SEG, &heals(&[(1, &[7, 8, 6], &[7, 8, 10])])),
        "a base that is not the set in force"
    );
    assert_eq!(tally.version(SEG), 0);
    assert!(tally.learn_heals(
        SEG,
        &heals(&[(1, &[7, 8, 9], &[7, 8, 10]), (3, &[7, 8, 11], &[7, 8, 12])])
    ));
    assert_eq!(tally.version(SEG), 1, "learned up to the gap");
    assert!(!tally.learn_heals(SEG, &one), "an older heal");
    assert!(
        !tally.learn_heals(SEG, &heals(&[(2, &[7, 8, 9], &[7, 8, 11])])),
        "heal 2 must change the set of heal 1"
    );
    assert_eq!(tally.in_force(SEG), Some(&set(&[7, 8, 10])));
}

/// A released segment held at an earlier version is held in force again
/// at the next judgement, with no report.
#[test]
fn a_released_segment_is_held_in_force_again_after_a_heal_with_no_report() {
    let mut tally = HeldTally::default();
    tally.note(SEG, sealed(Some(&[7, 8, 9])));
    assert!(tally.judge(SEG, &three(), true, Seq(1)), "released");
    assert!(tally.learn_heals(SEG, &heals(&[(1, &[7, 8, 9], &[7, 8, 10])])));
    assert!(!tally.held_in_force(SEG));
    assert!(tally.judge(SEG, &three(), true, Seq(1)));
    assert!(tally.held_in_force(SEG));
    assert_eq!(tally.released(Seq(1)).count(), 0, "held already");
}

/// The tally reads the heals only with a segment that a heal can change,
/// and pages its reads of each matchmaker on its own: members lag each
/// other, so the next page of one says nothing of another's. An answer to an
/// earlier read, or a next page that is not past the asked segment, moves
/// nothing.
#[test]
fn the_reads_of_the_heals_page_over_the_chain_of_each_matchmaker() {
    let (m0, m1) = (MatchmakerId(0), MatchmakerId(1));
    let mut tally = HeldTally::default();
    assert!(!tally.reads_heals(), "nothing noted");
    tally.note(SEG, sealed(None));
    assert!(!tally.reads_heals(), "no replicas: no heal");
    tally.note(SegmentId(1), sealed(Some(&[7, 8, 9])));
    assert!(tally.reads_heals());
    assert_eq!(tally.read_from(m0), SegmentId::FIRST);
    assert!(
        !tally.note_read(m0, SegmentId(4), Some(SegmentId(9))),
        "another read"
    );
    assert_eq!(tally.read_from(m0), SegmentId::FIRST);
    // A lagging member pages further than an up-to-date one: each keeps its
    // own cursor.
    assert!(tally.note_read(m0, SegmentId::FIRST, Some(SegmentId(5))));
    assert!(tally.note_read(m1, SegmentId::FIRST, Some(SegmentId(3))));
    assert_eq!(tally.read_from(m0), SegmentId(5));
    assert_eq!(tally.read_from(m1), SegmentId(3));
    assert!(
        !tally.note_read(m0, SegmentId::FIRST, None),
        "a stale answer"
    );
    assert!(
        !tally.note_read(m1, SegmentId(3), Some(SegmentId(3))),
        "a next page that is not past the asked segment"
    );
    assert_eq!(tally.read_from(m1), SegmentId(3));
    assert!(tally.note_read(m1, SegmentId(3), None));
    assert_eq!(tally.read_from(m1), SegmentId::FIRST, "the last page");
    assert_eq!(tally.read_from(m0), SegmentId(5));
}
