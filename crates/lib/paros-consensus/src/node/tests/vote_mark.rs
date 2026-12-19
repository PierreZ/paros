//! The durable vote mark (#1718 (a spare stays a spare)): a node of a
//! deployment with matchmakers writes [`WriteOp::Voted`] once, with its
//! first vote that counts, and a restart reads it back. A spare that only a
//! campaign that lost named never writes it.

use super::matchmaking::open_phase1;
use super::messages::{accept, prepare, promise};
use super::*;
use crate::contract::AcceptorWrite;
use crate::test_support::one;

/// The vote marks in `writes`.
fn marks(writes: &[WriteOp]) -> usize {
    writes
        .iter()
        .filter(|op| matches!(op, WriteOp::Voted))
        .count()
}

/// Persist `n`'s ready batch into `storage`, as a driver does, and return
/// the vote marks it wrote.
fn persist(n: &mut ColocatedNode, storage: &mut MemStorage) -> usize {
    let ready = n.ready();
    storage.apply(ready.writes());
    let written = marks(ready.writes());
    ready.advance();
    written
}

#[test]
fn an_acceptor_marks_its_first_vote_once_and_a_restart_reads_it_back() {
    let mut storage = MemStorage::for_node(1, &[0, 1, 2]);
    storage.config.matchmakers = vec![MatchmakerId(0)];
    let mut n = ColocatedNode::new(&storage, Limits::DEFAULT);
    assert!(
        !n.voted() && !n.feedback().voted,
        "a fresh node never voted"
    );
    n.step(accept(0, ballot(4, 0), 0, ucmd(1, 1, 9)));
    assert_eq!(persist(&mut n, &mut storage), 1, "the first vote marks");
    assert!(n.voted() && n.feedback().voted);
    n.step(accept(0, ballot(4, 0), 1, ucmd(1, 2, 9)));
    assert_eq!(persist(&mut n, &mut storage), 0, "the mark is written once");
    let r = ColocatedNode::new(&storage, Limits::DEFAULT);
    assert!(r.voted() && r.feedback().voted, "the mark is durable");
}

#[test]
fn a_plain_node_writes_no_vote_mark() {
    let mut n = node(1, &[0, 1, 2]);
    n.step(accept(0, ballot(4, 0), 0, ucmd(1, 1, 9)));
    assert_eq!(
        marks(&drain_writes(&mut n)),
        0,
        "the None arm writes nothing new"
    );
    assert!(!n.voted() && !n.feedback().voted);
}

#[test]
fn a_spare_that_a_campaign_named_writes_no_vote_mark() {
    // Spare 3 hears the Phase 1 of a campaign that names it, and promises.
    // A promise is no vote.
    let mut n = deployed_node(3, &[0, 1, 2], &[0, 1, 2, 3], 1);
    n.step(prepare(0, ballot(4, 0)));
    assert_eq!(marks(&drain_writes(&mut n)), 0);
    assert!(!n.voted());
}

#[test]
fn a_leader_marks_its_own_round_only_as_a_member() {
    // Leader 0 is a member of its configuration: its own record is a vote.
    let mut member = deployed_node(0, &[0, 1, 2], &[0, 1, 2], 1);
    open_phase1(&mut member, &[]);
    assert!(member.is_leader());
    let _ = drain_writes(&mut member);
    let _ = member.propose(one(entry(1, 1, 7)));
    assert_eq!(marks(&drain_writes(&mut member)), 1);
    assert!(member.voted());
    // Leader 3 leads the configuration {0, 1, 2}: its own record is a stray
    // copy, not a vote.
    let mut outside = deployed_node(3, &[0, 1, 2], &[0, 1, 2, 3], 1);
    // A node outside its configuration waits a second election timeout.
    fire_election(&mut outside);
    open_phase1(&mut outside, &[]);
    for from in [0, 1] {
        outside.step(promise(from, outside.ballot()));
    }
    assert!(outside.is_leader());
    let _ = outside.propose(one(entry(1, 1, 7)));
    let writes = drain_writes(&mut outside);
    assert!(
        writes.iter().any(|op| matches!(
            op,
            WriteOp::Acceptor(AcceptorWrite::AppendAccepted { .. })
        )),
        "the leader records its own round"
    );
    assert_eq!(marks(&writes), 0);
    assert!(!outside.voted());
}
