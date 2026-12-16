use super::*;
use crate::journal::{Command, Entry, LeaderUuid, Seq, command_fingerprint};
use crate::membership::QuorumSystem;
use crate::types::{NodeId, Value};

fn ballot(round: u64, node: u64) -> Ballot {
    Ballot {
        round,
        node: NodeId(node),
        step: 0,
    }
}

fn cmd(seq: u64) -> Command {
    crate::test_support::write_command(Entry {
        leader: LeaderUuid(1),
        seq: Seq(seq),
        records: vec![Value::from(seq.to_le_bytes().to_vec())],
    })
}

/// One command per (slot, ballot) (P2b, #317): a vote at the round's own
/// ballot for another value is a broken invariant, never ignored.
#[test]
#[should_panic(expected = "an Accepted at an open round's ballot names the round's command")]
fn a_same_ballot_vote_for_another_value_panics() {
    let mut rounds: Rounds<NodeId, Command> = Rounds::new();
    rounds.open(Slot(5), ballot(1, 0), cmd(1), Some(NodeId(0)), None);
    let _ = rounds.fold_accepted(NodeId(1), ballot(1, 0), Slot(5), 0);
}

/// The tally stands on its own: opened, folded, decided and closed
/// with no proposer around it — the shape the proxy leader embeds.
#[test]
fn a_standalone_tally_decides_on_a_configuration_quorum() {
    let config = AcceptorConfig::new(
        vec![NodeId(0), NodeId(1), NodeId(2)],
        QuorumSystem::Majority,
    );
    let mut rounds: Rounds<NodeId, Command> = Rounds::new();
    assert!(rounds.is_empty());
    rounds.open(Slot(5), ballot(1, 0), cmd(1), Some(NodeId(0)), None);
    assert_eq!(rounds.column(Slot(5)), Some(None));
    assert!(rounds.decided(Slot(5), &config).is_none());
    assert!(
        !rounds.fold_accepted(
            NodeId(1),
            ballot(2, 0),
            Slot(5),
            command_fingerprint(&cmd(1))
        ),
        "a vote at another ballot never counts"
    );
    assert!(rounds.fold_accepted(
        NodeId(1),
        ballot(1, 0),
        Slot(5),
        command_fingerprint(&cmd(1))
    ));
    assert_eq!(
        rounds.decided(Slot(5), &config),
        Some((ballot(1, 0), cmd(1)))
    );
    assert!(rounds.is_open_at(Slot(5), ballot(1, 0)));
    assert!(!rounds.is_open_at(Slot(5), ballot(2, 0)));
    assert!(!rounds.is_open_at(Slot(6), ballot(1, 0)));
    rounds.close(Slot(5));
    assert!(rounds.is_empty());
    assert_eq!(rounds.column(Slot(5)), None);
}

/// `retain_from` drops the rounds below a slot, and `clear` drops them
/// all.
#[test]
fn a_tally_retains_from_a_slot_and_dies_whole() {
    let mut rounds: Rounds<NodeId, Command> = Rounds::new();
    for slot in 0..3 {
        rounds.open(Slot(slot), ballot(1, 0), cmd(slot), None, None);
    }
    rounds.retain_from(Slot(1));
    assert_eq!(rounds.by_slot().len(), 2);
    assert!(!rounds.by_slot().contains_key(&Slot(0)));
    rounds.clear();
    assert!(rounds.is_empty());
}

/// A delegated round is remembered, never counted and never decided
/// here.
#[test]
fn a_delegated_round_is_the_proxys() {
    let config = AcceptorConfig::new(
        vec![NodeId(0), NodeId(1), NodeId(2)],
        QuorumSystem::Majority,
    );
    let mut rounds: Rounds<NodeId, Command> = Rounds::new();
    rounds.open_delegated(Slot(3), ballot(1, 0), cmd(3), None, ProxyId(1));
    let round = rounds.by_slot().get(&Slot(3)).expect("open");
    assert_eq!(round.proxy(), Some(ProxyId(1)));
    assert!(round.accepted_by().is_none());
    assert!(
        !rounds.fold_accepted(
            NodeId(1),
            ballot(1, 0),
            Slot(3),
            command_fingerprint(&cmd(3))
        ),
        "a delegated round counts no vote here"
    );
    assert!(rounds.decided(Slot(3), &config).is_none());
    assert!(rounds.is_open_at(Slot(3), ballot(1, 0)));
}

/// `all_at` holds only when every open round runs at the ballot.
#[test]
fn all_at_holds_only_when_every_round_runs_at_the_ballot() {
    let mut rounds: Rounds<NodeId, Command> = Rounds::new();
    rounds.open(Slot(1), ballot(1, 0), cmd(1), None, None);
    assert!(rounds.all_at(ballot(1, 0)));
    rounds.open(Slot(2), ballot(2, 0), cmd(2), None, None);
    assert!(!rounds.all_at(ballot(2, 0)));
    rounds.close(Slot(1));
    assert!(rounds.all_at(ballot(2, 0)));
}

/// `fold_accepted_in` at the role (#907 (core unit tests)): the addressee
/// guard counts a vote only from the round's own column of the
/// configuration. A vote from another column, from outside the
/// configuration, or for a slot with no round never counts, and only the
/// round's full column decides it.
#[test]
fn a_vote_counts_only_from_the_rounds_column() {
    // A 2 x 2 grid, members in row order: column 1 holds nodes 1 and 3.
    let config = AcceptorConfig::new(
        vec![NodeId(0), NodeId(1), NodeId(2), NodeId(3)],
        QuorumSystem::grid(2, 2),
    );
    let vhash = command_fingerprint(&cmd(1));
    let mut rounds: Rounds<NodeId, Command> = Rounds::new();
    rounds.open(Slot(5), ballot(1, 0), cmd(1), None, Some(1));
    assert!(
        !rounds.fold_accepted_in(&config, NodeId(0), ballot(1, 0), Slot(5), vhash),
        "a vote from another column is not the round's"
    );
    assert!(
        !rounds.fold_accepted_in(&config, NodeId(9), ballot(1, 0), Slot(5), vhash),
        "a vote from outside the configuration never counts"
    );
    assert!(
        !rounds.fold_accepted_in(&config, NodeId(1), ballot(1, 0), Slot(6), vhash),
        "a vote for a slot with no round never counts"
    );
    assert!(rounds.fold_accepted_in(&config, NodeId(1), ballot(1, 0), Slot(5), vhash));
    assert!(
        rounds.decided(Slot(5), &config).is_none(),
        "one vote of a full column does not decide"
    );
    assert!(rounds.fold_accepted_in(&config, NodeId(3), ballot(1, 0), Slot(5), vhash));
    assert_eq!(
        rounds.decided(Slot(5), &config),
        Some((ballot(1, 0), cmd(1))),
        "the full column decides"
    );
}
