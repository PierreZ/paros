//! The grid column that a leader picks for a round (`node/columns.rs`): the
//! one of the pair rule, past a late column.

use super::*;
use crate::contract::message::Audience;
use crate::membership::QuorumSystem;

/// The beats of each part of a test: more than an election timeout of a
/// driver.
const BEATS: u64 = 9;

/// Node 0 leads a grid of `rows` by `cols` nodes, with `proxies` proxy
/// leaders.
fn leader_of(rows: usize, cols: usize, proxies: usize) -> ColocatedNode {
    let ids: Vec<u64> = (0..(rows * cols) as u64).collect();
    let mut nodes: Vec<ColocatedNode> = ids
        .iter()
        .map(|id| {
            let mut storage = MemStorage::for_node(*id, &ids);
            storage.config.quorum_system = QuorumSystem::grid(rows, cols);
            storage.config.proxy_count = proxies;
            ColocatedNode::new(&storage, Limits::DEFAULT)
        })
        .collect();
    make_leader(&mut nodes, 0);
    // The rounds alternate, and round 1 does not skip.
    nodes[0].step_down();
    make_leader(&mut nodes, 0);
    let mut leader = nodes.swap_remove(0);
    let _ = drain(&mut leader);
    leader
}

/// `node` campaigns again until its round is one that skips.
fn campaign_to_a_round_that_skips(node: &mut ColocatedNode) {
    loop {
        node.step_down();
        node.campaign();
        let _ = drain(node);
        if node.round_skips() {
            return;
        }
    }
}

/// Member `from` answers the beat of `node` that is `age` beats old.
fn answer(node: &mut ColocatedNode, from: u64, ballot: Ballot, age: u64) {
    node.step(Message::HeartbeatAck {
        from: NodeId(from),
        ballot,
        floor: None,
        watermark: None,
        chosen_watermark: Slot(0),
        beat: node.beats - age,
    });
}

/// `ticks` beats of `node`, each answered by the members of `answering`.
fn beats(node: &mut ColocatedNode, ticks: u64, answering: &[u64]) {
    for _ in 0..ticks {
        node.tick();
        let _ = drain(node);
        let ballot = node.ballot();
        for from in answering {
            answer(node, *from, ballot, 0);
        }
        assert!(node.is_leader(), "the leader leads on");
    }
}

/// The columns of the first `slots` slots of `node`, by the core's own pick.
fn picks(node: &ColocatedNode, slots: u64) -> Vec<usize> {
    (0..slots)
        .map(|slot| node.pick_column(Slot(slot)).expect("a grid"))
        .collect()
}

/// The columns that the pair rule alone gives to the first `slots` slots.
fn pairs(node: &ColocatedNode, slots: u64) -> Vec<usize> {
    let round = node.ballot().round;
    (0..slots)
        .map(|slot| node.acceptors().column_of(Slot(slot), round))
        .map(|column| column.expect("a grid"))
        .collect()
}

/// The slots of a late column go round the others, and each
/// other slot stays where the pair rule puts it. One beat behind is not late.
#[test]
fn a_column_with_a_late_member_gets_no_slot() {
    for proxies in [0, 3] {
        for late in 1..6_u64 {
            let mut node = leader_of(2, 3, proxies);
            let others: Vec<u64> = (1..6).filter(|id| *id != late).collect();
            let column = usize::try_from(late % 3).expect("small");
            beats(&mut node, BEATS, &[1, 2, 3, 4, 5]);
            beats(&mut node, 1, &others);
            assert_eq!(picks(&node, 36), pairs(&node, 36));
            beats(&mut node, 1, &others);
            let picked = picks(&node, 36);
            for (picked, pair) in picked.iter().zip(pairs(&node, 36)) {
                assert!(*picked == pair || pair == column);
            }
            for other in (0..3).filter(|other| *other != column) {
                let count = picked.iter().filter(|p| **p == other).count();
                assert_eq!(count, 18, "the slots of column {column} are shared evenly");
            }
        }
    }
}

/// The round that a proposal opens runs in the picked column: its `Accept`
/// goes to the members of that column, or names it to the proxy leader.
#[test]
fn a_proposal_skips_a_column_with_a_late_member() {
    for proxies in [0, 3] {
        // Member 3 is late: column 1 of the 2 x 2 grid.
        let mut node = leader_of(2, 2, proxies);
        beats(&mut node, 2, &[1, 2]);
        for seq in 1..=4 {
            assert!(matches!(
                node.propose_entry(entry(1, seq, 1)),
                ProposeResult::Accepted(_)
            ));
        }
        let ready = node.ready();
        let accepts: Vec<_> = ready
            .messages()
            .iter()
            .filter_map(|(to, message)| match message {
                Message::Accept { slot, column, .. } => Some((to.clone(), *slot, *column)),
                _ => None,
            })
            .collect();
        ready.advance();
        assert_eq!(accepts.len(), 4);
        for (to, slot, column) in accepts {
            assert_eq!(node.round_column(slot), Some(0));
            if proxies == 0 {
                let config = node.acceptors().clone();
                let wanted = Audience::AcceptorsOf {
                    config,
                    column: Some(0),
                };
                assert_eq!((to, column), (wanted, None));
            } else {
                assert_eq!(column, Some(0), "the delegation names the column");
            }
        }
    }
}

/// An answer to a newer beat brings the column of a member back, and a late
/// copy of an older answer changes nothing.
#[test]
fn a_member_that_answers_again_gets_its_column_back() {
    let mut node = leader_of(2, 2, 3);
    beats(&mut node, BEATS, &[1, 2]);
    let ballot = node.ballot();
    answer(&mut node, 3, ballot, 2);
    assert!(!picks(&node, 12).contains(&1));
    answer(&mut node, 3, ballot, 1);
    assert_eq!(picks(&node, 12), pairs(&node, 12));
    answer(&mut node, 3, ballot, BEATS - 1);
    assert_eq!(picks(&node, 12), pairs(&node, 12));
}

/// A column counts as its slowest member. One that is slow gets the slots of one
/// with a member that is down, and columns that are as slow share them by the
/// pair rule. The leader is never late itself: it answers no beat.
#[test]
fn a_slow_column_serves_when_the_other_one_is_down() {
    let mut node = leader_of(2, 2, 3);
    beats(&mut node, BEATS, &[1, 3]);
    assert!(!picks(&node, 12).contains(&0), "member 2 is late");
    let mut node = leader_of(2, 2, 3);
    beats(&mut node, BEATS, &[1]);
    let ballot = node.ballot();
    answer(&mut node, 2, ballot, 5);
    assert!(!picks(&node, 12).contains(&1), "2 is slow, and 3 is down");
    answer(&mut node, 3, ballot, 3);
    assert!(!picks(&node, 12).contains(&0), "3 is less slow than 2");
    answer(&mut node, 2, ballot, 4);
    assert_eq!(picks(&node, 12), pairs(&node, 12), "a beat apart");
    let mut node = leader_of(2, 2, 3);
    beats(&mut node, BEATS, &[1, 2, 3]);
    assert_eq!(picks(&node, 12), pairs(&node, 12), "nobody is late");
    let mut node = leader_of(2, 2, 3);
    beats(&mut node, BEATS, &[]);
    assert_eq!(picks(&node, 12), pairs(&node, 12), "nobody answers");
}

/// A member that joins counts from the first beat that it is sent, and one
/// that left is forgotten.
#[test]
fn a_new_member_has_the_time_to_answer() {
    /// `ticks` beats to the configuration in force, answered by 1 and 2.
    fn beats(node: &mut ColocatedNode, ticks: u64) {
        for _ in 0..ticks {
            node.beats += 1;
            node.expect_answers();
            for id in [1, 2] {
                node.hear_answer(NodeId(id), node.beats);
            }
        }
    }
    let mut node = leader_of(2, 2, 3);
    beats(&mut node, BEATS);
    assert!(!picks(&node, 12).contains(&1), "member 3 never answered");
    let members = [0, 1, 2, 9].map(NodeId).to_vec();
    let grid = AcceptorConfig::new(members, QuorumSystem::grid(2, 2)).with_counts(3, 0);
    let before = std::mem::replace(&mut node.belief, crate::belief::Belief::new(grid, false));
    beats(&mut node, 2);
    assert_eq!(picks(&node, 12), pairs(&node, 12));
    beats(&mut node, 1);
    assert!(!picks(&node, 12).contains(&1), "member 9 never answered");
    node.belief = before;
    beats(&mut node, 1);
    assert_eq!(picks(&node, 12), pairs(&node, 12), "member 3 starts again");
}

/// What the leader heard outlives the leadership: the same node leads again
/// at a later ballot, and its first round that skips leaves out the column.
#[test]
fn a_leader_remembers_at_its_next_ballot_who_is_late() {
    let mut node = leader_of(2, 2, 3);
    beats(&mut node, 2, &[1, 2]);
    let before = node.ballot();
    campaign_to_a_round_that_skips(&mut node);
    let ballot = node.ballot();
    assert!(ballot > before);
    node.step(promise(1, ballot));
    assert!(node.is_leader());
    assert!(!picks(&node, 12).contains(&1));
}

/// The rounds of the slots that a new leader recovers skip the column that it
/// already knows is late, as the rounds of its writes do.
#[test]
fn a_recovered_slot_skips_a_column_with_a_late_member() {
    for proxies in [0, 3] {
        let mut node = leader_of(2, 2, proxies);
        beats(&mut node, 2, &[1, 2]);
        let before = node.ballot();
        campaign_to_a_round_that_skips(&mut node);
        let reported = (0..4).map(|slot| (Slot(slot), (before, ucmd(1, slot + 1, 1))));
        node.step(promise(1, node.ballot()).accepted(reported.collect()));
        assert!(node.is_leader());
        assert!(pairs(&node, 4).contains(&1), "the pair rule meets it");
        for slot in 0..4 {
            assert_eq!(node.round_column(Slot(slot)), Some(0), "slot {slot}");
        }
    }
}

/// A slot that stalls in every round meets every column with every proxy
/// leader, also a late column: the one that is not late can be the
/// one that no proxy leader reaches. The rounds alternate, so one of three rounds
/// in a row skips. With no proxy leader, every round skips.
#[test]
fn a_stalled_slot_meets_every_column_in_the_rounds_of_the_pair_rule() {
    for (cols, proxies) in [(2, 0), (3, 0), (2, 3), (3, 2), (4, 3)] {
        let mut node = leader_of(2, cols, proxies);
        // The last member is late: the last column is skipped.
        let answering: Vec<u64> = (1..(2 * cols - 1) as u64).collect();
        beats(&mut node, 2, &answering);
        let pairs = (proxies.max(1) * cols) as u64;
        for slot in 0..2 * pairs {
            let mut met = std::collections::BTreeSet::new();
            let mut in_a_row = 0;
            for round in 0..2 * pairs {
                node.ballot.round = round;
                let column = node.pick_column(Slot(slot)).expect("a grid");
                if proxies == 0 || node.round_skips() {
                    in_a_row = 0;
                    assert_ne!(column, cols - 1, "the last column is skipped");
                } else {
                    in_a_row += 1;
                    assert!(in_a_row < 3, "a late column holds slots in few rounds");
                    met.insert((node.pick_proxy(Slot(slot)), column));
                }
            }
            assert_eq!(met.len(), proxies * cols, "slot {slot} meets all");
        }
    }
}

/// Only an answer at the leader's ballot, to a beat that it sent, from a
/// member of its configuration counts, and only at a leader.
#[test]
fn a_stray_answer_changes_nothing() {
    let mut node = leader_of(2, 2, 3);
    beats(&mut node, BEATS, &[1, 2]);
    let ballot = node.ballot();
    let older = Ballot {
        round: ballot.round - 1,
        ..ballot
    };
    let picked = picks(&node, 12);
    assert!(!picked.contains(&1));
    answer(&mut node, 3, older, 0);
    let beat = node.beats + 1;
    for (from, beat) in [(3, beat), (7, beat - 1)] {
        node.step(Message::HeartbeatAck {
            from: NodeId(from),
            ballot,
            floor: None,
            watermark: None,
            chosen_watermark: Slot(0),
            beat,
        });
    }
    assert_eq!(picks(&node, 12), picked);
    node.step_down();
    answer(&mut node, 3, ballot, 0);
    assert_eq!(picks(&node, 12), picked);
}
