use super::*;
use crate::membership::ReaderId;
use crate::types::NodeId;

/// Take the whole rounds as `(ctx, index)` pairs.
fn whole(reads: &mut QuorumReads<NodeId>) -> Vec<(u64, Option<Slot>)> {
    reads
        .take_whole()
        .iter()
        .map(|w| (w.ctx, w.index))
        .collect()
}

fn grid() -> AcceptorConfig {
    AcceptorConfig::new((1..=6).map(NodeId).collect(), QuorumSystem::grid(2, 3))
}

fn basis(config: AcceptorConfig, since: Ballot) -> ReadBasis<NodeId> {
    ReadBasis::new(config, since, None)
}

fn ballot(round: u64) -> Ballot {
    Ballot {
        round,
        node: NodeId(0),
        step: 0,
    }
}

/// The tally: a round addressed to row 1 is whole on that row alone (a row
/// that is not a column) at the maximum watermark.
#[test]
fn a_round_is_whole_on_its_row_at_the_maximum_watermark() {
    let mut reads: QuorumReads<NodeId> = QuorumReads::new();
    assert!(reads.is_empty(), "no round is open yet");
    let addressees = reads.open(1, Some(1), basis(grid(), ballot(0)), 0);
    assert_eq!(addressees, Some(vec![NodeId(4), NodeId(5), NodeId(6)]));
    assert_eq!(reads.pending()[0].row(), Some(1));
    assert_eq!(reads.pending()[0].since(), ballot(0));
    assert_eq!(reads.pending()[0].config(), &grid());
    assert_eq!(
        reads.fold(1, NodeId(5), Some(Slot(2)), None),
        PreReadFold::Counted
    );
    assert!(whole(&mut reads).is_empty(), "one answer is no row");
    assert_eq!(
        reads.fold(1, NodeId(4), Some(Slot(3)), None),
        PreReadFold::Counted
    );
    assert_eq!(
        reads.fold(1, NodeId(4), Some(Slot(9)), None),
        PreReadFold::Ignored,
        "an acceptor answers once"
    );
    assert_eq!(
        reads.fold(2, NodeId(6), Some(Slot(3)), None),
        PreReadFold::Ignored,
        "no round at that token"
    );
    assert!(whole(&mut reads).is_empty(), "two of three is no row");
    assert_eq!(
        reads.pending()[0].watermarks().get(&NodeId(4)),
        Some(&Some(Slot(3)))
    );
    assert_eq!(
        reads.fold(1, NodeId(6), None, None),
        PreReadFold::Counted,
        "a never-voted acceptor still answers"
    );
    assert_eq!(whole(&mut reads), vec![(1, Some(Slot(3)))]);
    assert!(reads.is_empty(), "a whole round leaves the tally");
}

/// The row guard is the tally's: an answer from outside the round's row
/// is never counted, and a newer ballot it names abandons nothing.
#[test]
fn an_answer_from_outside_the_row_is_ignored() {
    let mut reads: QuorumReads<NodeId> = QuorumReads::new();
    // Row 1 = {4, 5, 6}; node 1 is in row 0.
    let _ = reads.open(1, Some(1), basis(grid(), ballot(1)), 0);
    assert_eq!(
        reads.fold(1, NodeId(1), Some(Slot(9)), None),
        PreReadFold::Ignored,
        "a row-0 acceptor is not an addressee of row 1"
    );
    assert_eq!(
        reads.fold(1, NodeId(1), Some(Slot(9)), Some(ballot(2))),
        PreReadFold::Ignored,
        "an answer from outside the row abandons nothing"
    );
    assert_eq!(reads.pending().len(), 1);
    assert!(reads.pending()[0].watermarks().is_empty());
    for id in [4, 5, 6] {
        assert_eq!(
            reads.fold(1, NodeId(id), Some(Slot(2)), None),
            PreReadFold::Counted
        );
    }
    assert_eq!(whole(&mut reads), vec![(1, Some(Slot(2)))]);
}

/// A majority that never voted is whole at the empty index.
#[test]
fn an_unvoted_row_is_whole_at_the_empty_index() {
    let mut reads: QuorumReads<NodeId> = QuorumReads::new();
    let majority = AcceptorConfig::new((0..3).map(NodeId).collect(), QuorumSystem::Majority);
    let addressees = reads.open(4, None, basis(majority, ballot(0)), 0);
    assert_eq!(addressees, Some(vec![NodeId(0), NodeId(1), NodeId(2)]));
    assert_eq!(reads.fold(4, NodeId(1), None, None), PreReadFold::Counted);
    assert!(whole(&mut reads).is_empty(), "one of three is no majority");
    assert_eq!(reads.fold(4, NodeId(0), None, None), PreReadFold::Counted);
    assert_eq!(whole(&mut reads), vec![(4, None)]);
}

/// An answer that names a ballot above the round's basis abandons the
/// round: the row asked need not meet the columns of the newer leadership.
/// The basis's own ballot does not.
#[test]
fn a_newer_ballot_abandons_the_round() {
    let mut reads: QuorumReads<NodeId> = QuorumReads::new();
    let _ = reads.open(0, Some(0), basis(grid(), ballot(1)), 0);
    assert_eq!(
        reads.fold(0, NodeId(1), Some(Slot(1)), Some(ballot(1))),
        PreReadFold::Counted,
        "the basis's own ballot is not newer"
    );
    assert_eq!(
        reads.fold(0, NodeId(2), Some(Slot(1)), Some(ballot(2))),
        PreReadFold::Superseded
    );
    assert!(reads.is_empty());
    assert!(!reads.is_open(0));
}

/// The TTL: a round that never completes is dropped, and its token is
/// returned.
#[test]
fn a_round_expires_by_ttl() {
    let mut reads: QuorumReads<NodeId> = QuorumReads::new();
    let _ = reads.open(0, Some(0), basis(grid(), ballot(0)), 5);
    let _ = reads.open(1, Some(1), basis(grid(), ballot(0)), 9);
    assert_eq!(reads.expire(13, 8), Vec::<u64>::new(), "at the window edge");
    assert_eq!(reads.expire(15, 8), vec![0]);
    assert_eq!(reads.pending().len(), 1);
    assert_eq!(reads.pending()[0].ctx(), 1);
    assert_eq!(reads.expire(30, 8), vec![1]);
    assert!(reads.is_empty());
}

/// A named row: any row of the grid is honoured, a row past the last or one
/// under a majority falls back to `ctx % rows` / the whole membership
/// (`read_row`).
#[test]
fn a_named_read_row_is_honoured_or_falls_back() {
    let grid = grid();
    assert_eq!(
        grid.read_row(4, Some(1)),
        Some(1),
        "a named row is honoured"
    );
    assert_eq!(
        grid.read_row(4, None),
        Some(0),
        "the default row is ctx % rows"
    );
    assert_eq!(
        grid.read_row(5, Some(2)),
        Some(1),
        "a row past the last falls back"
    );
    let majority = AcceptorConfig::new((1..=3).map(NodeId).collect(), QuorumSystem::Majority);
    assert_eq!(
        majority.read_row(4, Some(0)),
        None,
        "a majority names no row"
    );
    let mut reads: QuorumReads<NodeId> = QuorumReads::new();
    let addressees = reads.open(0, Some(2), basis(grid, ballot(0)), 0);
    assert_eq!(addressees, Some(vec![NodeId(1), NodeId(2), NodeId(3)]));
    assert_eq!(reads.pending()[0].row(), Some(0));
}

/// The basis's fence (#260): a row whose watermarks all sit below the
/// fence is whole at the fence: what an earlier configuration chose is not
/// the row's to report.
#[test]
fn a_round_is_whole_at_its_basis_fence() {
    let mut reads: QuorumReads<NodeId> = QuorumReads::new();
    let majority = AcceptorConfig::new((0..3).map(NodeId).collect(), QuorumSystem::Majority);
    let fenced = ReadBasis::new(majority, ballot(7), Some(Slot(3)));
    let _ = reads.open(0, None, fenced, 0);
    assert_eq!(
        reads.pending()[0].fence(),
        Some(Slot(3)),
        "the round keeps its basis fence"
    );
    for id in [0, 1] {
        assert_eq!(
            reads.fold(0, NodeId(id), Some(Slot(1)), Some(ballot(7))),
            PreReadFold::Counted
        );
    }
    let taken = reads.take_whole();
    assert_eq!(
        taken,
        vec![WholeRound {
            ctx: 0,
            index: Some(Slot(3)),
            since: ballot(7)
        }]
    );
}

/// A token already open is refused, and opens again once its round left.
#[test]
fn a_token_in_use_opens_nothing() {
    let mut reads: QuorumReads<NodeId> = QuorumReads::new();
    assert!(!reads.is_open(7));
    assert!(
        reads
            .open(7, Some(0), basis(grid(), ballot(1)), 0)
            .is_some()
    );
    assert!(reads.is_open(7));
    assert!(!reads.is_open(8));
    assert_eq!(
        reads.open(7, Some(1), basis(grid(), ballot(2)), 3),
        None,
        "a second open at one token is refused"
    );
    assert_eq!(reads.pending().len(), 1);
    assert_eq!(reads.pending()[0].row(), Some(0), "the first round is kept");
    let _ = reads.expire(100, 8);
    assert!(!reads.is_open(7));
    assert!(
        reads
            .open(7, Some(1), basis(grid(), ballot(2)), 100)
            .is_some()
    );
}

/// The held reads of a replica: each waits until the prefix covers its
/// index, surfaces once, in arrival order, and a duplicate is held once.
#[test]
fn a_held_read_surfaces_once_its_index_is_covered() {
    let mut held = HeldReads::new();
    held.hold(ReaderId(9), &[1, 2], Some(Slot(3)), true, 0);
    held.hold(ReaderId(8), &[1], None, true, 0);
    held.hold(ReaderId(9), &[2], Some(Slot(3)), true, 1);
    assert_eq!(held.pending().len(), 3, "a duplicate is held once");
    assert_eq!(held.highest(), Some(Slot(3)));
    held.serve(|index| index <= Some(Slot(2)));
    assert_eq!(
        held.served(),
        &[ReadState {
            reader: ReaderId(8),
            ctx: 1,
            index: None
        }]
    );
    held.clear_served();
    assert!(held.served().is_empty(), "nothing is left");
    held.serve(|index| index <= Some(Slot(3)));
    assert_eq!(
        held.served().iter().map(|r| r.ctx).collect::<Vec<_>>(),
        vec![1, 2]
    );
    assert!(held.pending().is_empty(), "nothing is left");
    assert_eq!(held.highest(), None);
}

/// A held read that the prefix never reaches expires by TTL.
#[test]
fn a_held_read_expires_by_ttl() {
    let mut held = HeldReads::new();
    held.hold(ReaderId(9), &[1], Some(Slot(3)), true, 5);
    held.hold(ReaderId(9), &[2], Some(Slot(3)), true, 9);
    held.expire(13, 8);
    assert_eq!(held.pending().len(), 2, "at the window edge");
    held.expire(15, 8);
    assert_eq!(
        held.pending().iter().map(|r| r.ctx).collect::<Vec<_>>(),
        vec![2]
    );
}

/// A held read is a duplicate only on the same reader, token and index: the
/// same token at another index is a new read. Only linearizable reads count
/// for the highest held index (the one a leader fills up to).
#[test]
fn a_token_at_another_index_is_held_again_and_only_linearizable_reads_are_highest() {
    let mut held = HeldReads::new();
    held.hold(ReaderId(9), &[1], Some(Slot(3)), true, 0);
    held.hold(ReaderId(9), &[1], Some(Slot(5)), true, 0);
    held.hold(ReaderId(9), &[1], Some(Slot(3)), true, 1);
    assert_eq!(held.pending().len(), 2, "one read per index");
    assert_eq!(held.highest(), Some(Slot(5)));
    held.hold(ReaderId(9), &[2], Some(Slot(9)), false, 1);
    assert_eq!(held.pending().len(), 3);
    assert_eq!(
        held.highest(),
        Some(Slot(5)),
        "a sequential read asks for no fill"
    );
}
