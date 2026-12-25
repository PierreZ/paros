//! The proxy leader that a leader picks for a round (`node/proxies.rs`):
//! the one of the pair rule, past a proxy leader that is behind.

use super::*;
use crate::membership::{ProxyId, QuorumSystem};

/// The beats of each part of a test: more than an election timeout of a
/// driver.
const BEATS: u64 = 9;

/// Node 0 leads three nodes and `proxies` proxy leaders.
fn leader_of(proxies: usize) -> ColocatedNode {
    let mut nodes = [0, 1, 2].map(|id| {
        let mut storage = MemStorage::for_node(id, &[0, 1, 2]);
        storage.config.proxy_count = proxies;
        ColocatedNode::new(&storage, Limits::DEFAULT)
    });
    make_leader(&mut nodes, 0);
    // The rounds alternate, and round 1 does not skip.
    nodes[0].step_down();
    make_leader(&mut nodes, 0);
    let [mut leader, ..] = nodes;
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

/// Proxy leader `from` answers the beat of `node` that is `age` beats old.
fn answer(node: &mut ColocatedNode, from: u64, ballot: Ballot, age: u64) {
    let beat = node.beats - age;
    node.step(Message::ProxyHeartbeatAck {
        from: ProxyId(from),
        ballot,
        beat,
    });
}

/// `ticks` beats of `node`, each answered by the proxy leaders of
/// `answering`.
fn beats(node: &mut ColocatedNode, ticks: u64, answering: &[u64]) {
    for _ in 0..ticks {
        node.tick();
        let _ = drain(node);
        let ballot = node.ballot();
        for proxy in answering {
            answer(node, *proxy, ballot, 0);
        }
        assert!(node.is_leader(), "the leader leads on");
    }
}

/// The proxies of the first `slots` slots of `node`, by the core's own pick.
fn picks(node: &ColocatedNode, slots: u64) -> Vec<u64> {
    (0..slots)
        .map(|slot| node.pick_proxy(Slot(slot)).expect("a proxy deployment").0)
        .collect()
}

/// The proxies that the pair rule alone gives to the first `slots` slots.
fn pairs(node: &ColocatedNode, slots: u64) -> Vec<u64> {
    let round = node.ballot().round;
    (0..slots)
        .map(|slot| {
            let proxy = node.acceptors().proxy_of(Slot(slot), round);
            proxy.expect("a proxy deployment").0
        })
        .collect()
}

/// The slots of a proxy leader that is behind go round the others, and each
/// other slot stays where the pair rule puts it.
#[test]
fn a_proxy_that_is_behind_gets_no_slot() {
    for behind in 0..4 {
        let mut node = leader_of(4);
        let others: Vec<u64> = (0..4).filter(|id| *id != behind).collect();
        beats(&mut node, BEATS, &[0, 1, 2, 3]);
        assert_eq!(picks(&node, 24), pairs(&node, 24));
        // No proxy leader answered the new beat yet: none is behind.
        beats(&mut node, 1, &[]);
        assert_eq!(picks(&node, 24), pairs(&node, 24));
        beats(&mut node, 1, &others);
        let picked = picks(&node, 24);
        for (picked, pair) in picked.iter().zip(pairs(&node, 24)) {
            assert!(*picked == pair || pair == behind);
        }
        for id in others {
            let count = picked.iter().filter(|p| **p == id).count();
            assert_eq!(count, 8, "the slots of proxy {behind} are shared evenly");
        }
    }
}

/// The round that a proposal opens goes to the proxy that the leader picked.
#[test]
fn a_proposal_skips_a_proxy_that_is_behind() {
    let mut node = leader_of(3);
    let behind = pairs(&node, 1)[0];
    let others: Vec<u64> = (0..3).filter(|id| *id != behind).collect();
    beats(&mut node, 1, &others);
    assert!(matches!(
        node.propose_entry(entry(1, 1, 1)),
        ProposeResult::Accepted(Slot(0))
    ));
    let rounds = node.delegated_rounds();
    assert_eq!(rounds.len(), 1);
    assert!(others.contains(&rounds[0].1.0));
}

/// An answer to the newest beat brings a proxy leader back, and an answer to
/// an older one does not.
#[test]
fn a_proxy_that_answers_again_gets_slots_again() {
    let mut node = leader_of(3);
    beats(&mut node, BEATS, &[0, 2]);
    let ballot = node.ballot();
    answer(&mut node, 1, ballot, 1);
    assert!(!picks(&node, 9).contains(&1));
    answer(&mut node, 1, ballot, 0);
    assert_eq!(picks(&node, 9), pairs(&node, 9));
    // A late copy of an older answer changes nothing.
    answer(&mut node, 1, ballot, BEATS);
    assert_eq!(picks(&node, 9), pairs(&node, 9));
}

/// A proxy leader that is slower than the others gets no slot, however many
/// beats it answers: its slots do not come and go. When all of them are as
/// slow, each keeps its slots.
#[test]
fn a_slow_proxy_is_behind_the_faster_ones() {
    for late in 1..2 * BEATS {
        let mut node = leader_of(3);
        beats(&mut node, 3 * BEATS, &[0, 1, 2]);
        beats(&mut node, late, &[0, 2]);
        let ballot = node.ballot();
        for _ in 0..4 * BEATS {
            answer(&mut node, 1, ballot, late);
            assert!(!picks(&node, 9).contains(&1));
            beats(&mut node, 1, &[0, 2]);
        }
        let mut node = leader_of(3);
        beats(&mut node, late + 1, &[]);
        let ballot = node.ballot();
        for _ in 0..BEATS {
            for proxy in 0..3 {
                answer(&mut node, proxy, ballot, late);
            }
            assert_eq!(picks(&node, 9), pairs(&node, 9));
            beats(&mut node, 1, &[]);
        }
    }
}

/// With no proxy leader that answers, the pair rule stands.
#[test]
fn with_no_proxy_that_answers_the_pair_rule_stands() {
    let mut node = leader_of(3);
    beats(&mut node, BEATS, &[]);
    assert_eq!(picks(&node, 9), pairs(&node, 9));
}

/// A proxy leader that leaves the configuration does not count, and it gets
/// slots again at its first answer once a later configuration has it.
#[test]
fn a_changed_number_of_proxies_keeps_the_rule() {
    let mut node = leader_of(3);
    beats(&mut node, 1, &[2]);
    let three = node.acceptors().clone();
    let two = three.clone().with_counts(2, 0);
    node.belief = crate::belief::Belief::new(two, false);
    assert_eq!(picks(&node, 8), pairs(&node, 8));
    beats(&mut node, 1, &[0, 1]);
    assert_eq!(picks(&node, 8), pairs(&node, 8));
    node.belief = crate::belief::Belief::new(three, false);
    assert!(!picks(&node, 9).contains(&2));
    beats(&mut node, 1, &[0, 1, 2]);
    assert_eq!(picks(&node, 9), pairs(&node, 9));
}

/// What the leader heard outlives the leadership: the same node leads again
/// at a later ballot, and its first round that skips leaves out the proxy leader.
#[test]
fn a_leader_remembers_at_its_next_ballot_who_is_behind() {
    let mut node = leader_of(3);
    beats(&mut node, 1, &[0, 2]);
    let before = node.ballot();
    campaign_to_a_round_that_skips(&mut node);
    let ballot = node.ballot();
    assert!(ballot > before);
    node.step(promise(1, ballot));
    assert!(node.is_leader());
    assert!(!picks(&node, 9).contains(&1));
}

/// A slot that stalls in every round meets every proxy leader, also one that
/// is behind: one that answers before the others can be the one that reaches
/// no acceptor. The rounds alternate, so one of three rounds in a row skips the ones
/// behind.
#[test]
fn a_stalled_slot_meets_every_proxy_in_the_rounds_of_the_pair_rule() {
    for (proxies, cols) in [(2, 1), (2, 2), (3, 1), (3, 2)] {
        let mut node = leader_of(proxies);
        beats(&mut node, 1, &[0]);
        if cols > 1 {
            let grid = QuorumSystem::Grid { rows: 2, cols };
            let members = (0..2 * cols).map(|id| NodeId(id as u64)).collect();
            let config = AcceptorConfig::new(members, grid).with_counts(proxies, 0);
            node.belief = crate::belief::Belief::new(config, false);
        }
        let pairs = (proxies * cols) as u64;
        for slot in 0..2 * pairs {
            let mut met = std::collections::BTreeSet::new();
            let mut in_a_row = 0;
            for round in 0..2 * pairs {
                node.ballot.round = round;
                let proxy = node.pick_proxy(Slot(slot)).expect("a proxy deployment");
                if node.round_skips() {
                    in_a_row = 0;
                    assert_eq!(proxy, ProxyId(0), "the others are behind");
                } else {
                    in_a_row += 1;
                    assert!(in_a_row < 3, "a proxy behind holds slots in few rounds");
                    met.insert((proxy, node.acceptors().column_of(Slot(slot), round)));
                }
            }
            assert_eq!(met.len(), proxies * cols, "slot {slot} meets every pair");
        }
    }
}

/// Only an answer at the leader's ballot, to a beat that it sent, from a proxy
/// leader of its configuration counts, and only at a leader.
#[test]
fn a_stray_answer_changes_nothing() {
    let mut node = leader_of(3);
    beats(&mut node, BEATS, &[0, 2]);
    let ballot = node.ballot();
    let older = Ballot {
        round: ballot.round - 1,
        ..ballot
    };
    let picked = picks(&node, 9);
    answer(&mut node, 1, older, 0);
    let beat = node.beats + 1;
    for (from, beat) in [(1, beat), (3, beat - 1)] {
        node.step(Message::ProxyHeartbeatAck {
            from: ProxyId(from),
            ballot,
            beat,
        });
    }
    assert_eq!(picks(&node, 9), picked);
    node.step_down();
    answer(&mut node, 1, ballot, 0);
    assert_eq!(picks(&node, 9), picked);
}
