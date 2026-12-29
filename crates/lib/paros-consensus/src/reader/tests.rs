use super::*;
use crate::membership::{AcceptorConfig, QuorumSystem, ReaderId};

const ME: ReaderId = ReaderId(100);
const REPLICA: NodeId = NodeId(50);

fn ballot(round: u64) -> Ballot {
    Ballot::new(round, NodeId(1))
}

fn majority() -> AcceptorConfig {
    AcceptorConfig::new((1..=3).map(NodeId).collect(), QuorumSystem::Majority)
}

fn refusal(ctxs: Vec<u64>, since: Ballot, fence: Option<Slot>) -> Message {
    Message::ReadRefused {
        from: REPLICA,
        ctxs,
        config: majority(),
        since,
        fence,
    }
}

fn ack(from: u64, round: u64, watermark: Option<Slot>, fence: Option<Ballot>) -> Message {
    Message::PreReadAck {
        from: NodeId(from),
        ctx: round,
        watermark,
        config_since: fence,
    }
}

/// The rounds of `PreRead`s sent: (addressee, round).
fn pre_reads(messages: &[(NodeId, Message)]) -> Vec<(NodeId, u64)> {
    messages
        .iter()
        .filter_map(|(to, m)| match m {
            Message::PreRead { reply_to, ctx } => {
                assert_eq!(*reply_to, ME, "a pre-read names the reader");
                Some((*to, *ctx))
            }
            _ => None,
        })
        .collect()
}

/// The `Read`s sent: (addressee, ctxs, at).
fn reads(messages: &[(NodeId, Message)]) -> Vec<(NodeId, Vec<u64>, ReadAt)> {
    messages
        .iter()
        .filter_map(|(to, m)| match m {
            Message::Read { reply_to, ctxs, at } => {
                assert_eq!(*reply_to, ME, "a read names the reader");
                Some((*to, ctxs.clone(), *at))
            }
            _ => None,
        })
        .collect()
}

/// A reader with no basis asks the replica for one; the refusal teaches
/// it; one round of `PreRead`s asks the majority; once a majority answered,
/// the `Read` goes to the replica at the maximum of the watermarks and the
/// fence, and the reader forgets the read.
#[test]
fn a_read_asks_a_basis_then_a_row_then_the_replica() {
    let mut reader = Reader::new(ME, 2);
    assert_eq!(reader.id(), ME);
    assert_eq!(reader.read(7, REPLICA, None), ReadOpen::Opened);
    assert!(reader.is_open(7));
    assert_eq!(
        reads(&reader.take_messages()),
        vec![(REPLICA, vec![], ReadAt::Basis)],
        "no basis: the reader asks the replica"
    );
    // A second read in the same tick asks no basis again.
    assert_eq!(reader.read(8, REPLICA, None), ReadOpen::Opened);
    assert!(reader.take_messages().is_empty(), "one ask a tick");
    reader.step(refusal(vec![], ballot(4), Some(Slot(5))));
    assert_eq!(reader.basis().map(|b| b.since), Some(ballot(4)));
    let sent = reader.take_messages();
    assert_eq!(
        pre_reads(&sent),
        vec![(NodeId(1), 0), (NodeId(2), 0), (NodeId(3), 0)],
        "one round for both reads"
    );
    assert_eq!(reader.round_reads(0), Some(&[7, 8][..]));
    assert_eq!(
        reader.rounds().pending().len(),
        1,
        "the tally holds the round"
    );
    assert_eq!(reader.counters().rounds, 1);
    reader.step(ack(1, 0, Some(Slot(3)), Some(ballot(4))));
    assert!(
        reader.take_messages().is_empty(),
        "one answer is no majority"
    );
    reader.step(ack(7, 0, Some(Slot(9)), None));
    assert!(
        reader.take_messages().is_empty(),
        "an outsider never counts"
    );
    reader.step(ack(2, 0, Some(Slot(6)), Some(ballot(4))));
    assert_eq!(
        reads(&reader.take_messages()),
        vec![(
            REPLICA,
            vec![7, 8],
            ReadAt::Linearizable {
                index: Some(Slot(6)),
                since: ballot(4)
            }
        )]
    );
    assert!(!reader.is_open(7), "the replica holds the read now");
    assert!(reader.rounds().is_empty());
    // A late answer changes nothing.
    reader.step(ack(3, 0, Some(Slot(8)), None));
    assert!(reader.take_messages().is_empty(), "nothing is left");
}

/// The fence of the basis is the floor of the read index.
#[test]
fn the_read_index_is_at_least_the_basis_fence() {
    let mut reader = Reader::new(ME, 1);
    reader.learn_basis(ReadBasis::new(majority(), ballot(4), Some(Slot(5))));
    let _ = reader.read(1, REPLICA, None);
    let _ = reader.take_messages();
    reader.step(ack(1, 0, Some(Slot(2)), None));
    reader.step(ack(2, 0, None, None));
    assert_eq!(
        reads(&reader.take_messages()),
        vec![(
            REPLICA,
            vec![1],
            ReadAt::Linearizable {
                index: Some(Slot(5)),
                since: ballot(4)
            }
        )]
    );
}

/// A lane flushes at `flush_reads`, and at a tick below it.
#[test]
fn a_lane_flushes_when_full_or_at_a_tick() {
    let mut reader = Reader::new(ME, 2);
    reader.learn_basis(ReadBasis::new(majority(), ballot(1), None));
    let _ = reader.read(1, REPLICA, None);
    assert!(reader.take_messages().is_empty(), "one read of two waits");
    let _ = reader.read(2, REPLICA, None);
    assert_eq!(
        pre_reads(&reader.take_messages()).len(),
        3,
        "a full lane flushes"
    );
    let _ = reader.read(3, REPLICA, None);
    let _ = reader.read(4, NodeId(51), None);
    assert!(reader.take_messages().is_empty(), "nothing is left");
    reader.tick();
    assert_eq!(
        pre_reads(&reader.take_messages()).len(),
        6,
        "a tick flushes each lane in its own round"
    );
    assert_eq!(reader.round_reads(1), Some(&[3][..]));
    assert_eq!(reader.round_reads(2), Some(&[4][..]));
}

/// One acceptor that promised a campaign that never won refuses every
/// round. The two others hold a quorum: each read reaches the replica, and
/// the reader asks the replica for a newer basis at each refusal.
#[test]
fn an_acceptor_above_the_basis_stops_no_read() {
    let mut reader = Reader::new(ME, 1);
    reader.learn_basis(ReadBasis::new(majority(), ballot(2), None));
    for read in 0..5 {
        assert_eq!(reader.read(read, REPLICA, None), ReadOpen::Opened);
        assert_eq!(pre_reads(&reader.take_messages()).len(), 3);
        reader.step(ack(1, read, Some(Slot(9)), Some(ballot(3))));
        assert_eq!(
            reads(&reader.take_messages()),
            vec![(REPLICA, vec![], ReadAt::Basis)],
            "a refusal asks for a newer basis"
        );
        reader.step(ack(2, read, Some(Slot(4)), Some(ballot(2))));
        assert!(reader.take_messages().is_empty(), "one answer is no quorum");
        reader.step(ack(3, read, Some(Slot(5)), None));
        let at = ReadAt::Linearizable {
            index: Some(Slot(5)),
            since: ballot(2),
        };
        assert_eq!(
            reads(&reader.take_messages()),
            vec![(REPLICA, vec![read], at)],
            "the quorum that did not refuse serves the read"
        );
        reader.tick();
    }
    assert_eq!(reader.counters().superseded, 0);
}

/// The same on a full grid, where a row needs each of its members: a round
/// on the row of the acceptor ends, and the read goes on with another row.
#[test]
fn an_acceptor_above_the_basis_stops_no_read_of_a_grid() {
    let mut reader = Reader::new(ME, 1);
    reader.learn_basis(ReadBasis::new(grid(), ballot(2), None));
    let mut served = BTreeSet::new();
    for read in 0..10 {
        let _ = reader.read(read, REPLICA, None);
        // The answers of the first tick can end the round on the row of
        // acceptor 1; the round of the next tick asks the other row.
        for _ in 0..2 {
            for _ in 0..2 {
                for (to, message) in reader.take_messages() {
                    match message {
                        Message::PreRead { ctx, .. } => {
                            let fence = if to == NodeId(1) { 3 } else { 2 };
                            reader.step(ack(to.0, ctx, None, Some(ballot(fence))));
                        }
                        Message::Read { ctxs, .. } => served.extend(ctxs),
                        _ => {}
                    }
                }
            }
            reader.tick();
        }
    }
    assert_eq!(served, (0..10).collect(), "every read is served");
    assert!(
        reader.counters().superseded > 0,
        "a row of acceptor 1 ended"
    );
}

/// Two lanes on a full grid of two rows, one round each at each tick, and a
/// replica that never answers the ask of a basis: the lanes take turns on
/// the round tokens, so one lane has the row of acceptor 1 as its default
/// at each tick. Both lanes are served all the same.
#[test]
fn an_acceptor_above_the_basis_starves_no_lane_of_a_grid() {
    const OTHER: NodeId = NodeId(REPLICA.0 + 1);
    let config = AcceptorConfig::new((1..=4).map(NodeId).collect(), QuorumSystem::grid(2, 2));
    let mut reader = Reader::new(ME, 32);
    reader.learn_basis(ReadBasis::new(config, ballot(2), None));
    let mut served = BTreeSet::new();
    for tick in 0..100 {
        let _ = reader.read(2 * tick, REPLICA, None);
        let _ = reader.read(2 * tick + 1, OTHER, None);
        reader.tick();
        for _ in 0..2 {
            for (to, message) in reader.take_messages() {
                match message {
                    Message::PreRead { ctx, .. } => {
                        let fence = if to == NodeId(1) { 3 } else { 2 };
                        reader.step(ack(to.0, ctx, None, Some(ballot(fence))));
                    }
                    Message::Read { ctxs, .. } => served.extend(ctxs),
                    _ => {}
                }
            }
        }
    }
    // The first round on the row of acceptor 1 ends: its reads go at the
    // next tick, and no later round asks that row.
    assert_eq!(served, (0..200).collect(), "every read is served");
    assert_eq!(reader.counters().superseded, 1);
}

/// Answers above the basis that leave no quorum end the round. Its read
/// queues again, and reads on the newest basis at the next tick, the same
/// one when the replica knows no newer one.
#[test]
fn answers_above_the_basis_supersede_the_round() {
    let mut reader = Reader::new(ME, 1);
    reader.learn_basis(ReadBasis::new(majority(), ballot(2), None));
    let _ = reader.read(1, REPLICA, None);
    let _ = reader.take_messages();
    reader.step(ack(1, 0, Some(Slot(2)), Some(ballot(3))));
    assert_eq!(reader.counters().superseded, 0, "two acceptors are left");
    reader.step(ack(2, 0, Some(Slot(2)), Some(ballot(3))));
    assert_eq!(reader.counters().superseded, 1);
    assert!(reader.is_open(1), "the read queues again");
    assert_eq!(
        reads(&reader.take_messages()),
        vec![(REPLICA, vec![], ReadAt::Basis)]
    );
    reader.tick();
    assert_eq!(pre_reads(&reader.take_messages()).len(), 3);
    assert_eq!(reader.round_reads(1), Some(&[1][..]));
}

/// A replica's refusal of a `Read` teaches a newer basis and puts the
/// refused reads in a new round, at most `flush_reads` reads a round.
#[test]
fn a_refused_read_reads_again_on_the_newer_basis() {
    let mut reader = Reader::new(ME, 2);
    reader.learn_basis(ReadBasis::new(majority(), ballot(2), None));
    for ctx in [4, 5, 6] {
        let _ = reader.read(ctx, REPLICA, None);
    }
    reader.tick();
    // Rounds 0 = [4, 5] and 1 = [6] complete: the replica gets the reads.
    for round in [0, 1] {
        for from in [1, 2] {
            reader.step(ack(from, round, None, None));
        }
    }
    assert!(reader.rounds().is_empty());
    let _ = reader.take_messages();
    // A token this reader never opened is not read again.
    reader.step(refusal(vec![4, 5, 6, 7], ballot(7), Some(Slot(1))));
    assert_eq!(reader.counters().refused, 3);
    assert!(!reader.is_open(7));
    assert_eq!(reader.basis().map(|b| b.since), Some(ballot(7)));
    let rounds: BTreeSet<u64> = pre_reads(&reader.take_messages())
        .iter()
        .map(|(_, round)| *round)
        .collect();
    assert_eq!(rounds.len(), 2, "three reads at two a round");
    assert_eq!(reader.round_reads(2), Some(&[4, 5][..]));
    assert_eq!(reader.round_reads(3), Some(&[6][..]));
    // A basis never moves back.
    reader.learn_basis(ReadBasis::new(majority(), ballot(3), None));
    assert_eq!(reader.basis().map(|b| b.since), Some(ballot(7)));
}

/// Sequential and eventual reads go straight to the replica.
#[test]
fn a_sequential_read_asks_the_replica_alone() {
    let mut reader = Reader::new(ME, 1);
    reader.read_at_least(3, REPLICA, Some(Slot(4)));
    reader.read_at_least(4, REPLICA, None);
    assert_eq!(
        reads(&reader.take_messages()),
        vec![
            (REPLICA, vec![3], ReadAt::AtLeast(Some(Slot(4)))),
            (REPLICA, vec![4], ReadAt::AtLeast(None)),
        ]
    );
    assert!(!reader.is_open(3));
}

/// A token in use is a result; a read that waits too long expires, queued
/// or in a round.
#[test]
fn reads_expire_and_tokens_are_checked() {
    let mut reader = Reader::new(ME, 1);
    let _ = reader.read(1, REPLICA, None);
    assert_eq!(reader.read(1, REPLICA, None), ReadOpen::TokenInUse);
    for _ in 0..=READ_TTL_TICKS {
        reader.tick();
    }
    assert!(!reader.is_open(1), "a queued read expires");
    reader.learn_basis(ReadBasis::new(majority(), ballot(1), None));
    let _ = reader.read(2, REPLICA, None);
    assert!(reader.is_open(2));
    for _ in 0..=READ_TTL_TICKS {
        reader.tick();
    }
    assert!(!reader.is_open(2), "a round expires");
    assert_eq!(reader.counters().expired, 2);
    // Messages not for a reader change nothing.
    reader.step(Message::PreRead {
        reply_to: ReaderId(1),
        ctx: 0,
    });
    assert!(reader.rounds().is_empty());
}

/// The driver hears that a task works on some reads: they outlive their window,
/// queued or in a round, and the others expire. The round of such a read goes on,
/// because its answers are on their way.
#[test]
fn a_renewed_read_outlives_its_window() {
    for in_round in [false, true] {
        let mut reader = Reader::new(ME, 1);
        if in_round {
            reader.learn_basis(ReadBasis::new(majority(), ballot(1), None));
        }
        for ctx in [1, 2] {
            let _ = reader.read(ctx, REPLICA, None);
        }
        if !in_round {
            assert!(reader.waiting_reads().eq([1, 2]), "both need a basis");
        }
        let round = |reader: &Reader| {
            let holds = |round: &u64| reader.round_reads(*round).is_some_and(|r| r.contains(&1));
            (0..100).find(holds)
        };
        let first = round(&reader);
        assert_eq!(first.is_some(), in_round);
        for _ in 0..3 {
            for _ in 0..READ_TTL_TICKS {
                reader.tick();
            }
            reader.renew(&[1]);
        }
        reader.tick();
        assert!(reader.is_open(1), "in a round: {in_round}");
        assert!(!reader.is_open(2), "in a round: {in_round}");
        assert_eq!(round(&reader), first, "no second round for the read");
        for _ in 0..=READ_TTL_TICKS {
            reader.tick();
        }
        assert!(!reader.is_open(1), "no word came: {in_round}");
    }
}

/// A round that no quorum of the basis answered asks the replica for its
/// basis: the members of an old basis may be gone for good, and then no
/// answer ever says that a newer configuration is in force.
#[test]
fn a_round_with_no_quorum_asks_the_replica_for_a_newer_basis() {
    let mut reader = Reader::new(ME, 1);
    reader.learn_basis(ReadBasis::new(majority(), ballot(1), None));
    let _ = reader.read(1, REPLICA, None);
    assert_eq!(pre_reads(&reader.take_messages()).len(), 3);
    for _ in 0..READ_TTL_TICKS {
        reader.tick();
    }
    assert!(reader.take_messages().is_empty(), "the round still waits");
    reader.tick();
    assert_eq!(
        reads(&reader.take_messages()),
        [(REPLICA, vec![], ReadAt::Basis)]
    );
    // The old basis stays until the replica answers: a read still opens a
    // round on it.
    let _ = reader.read(2, REPLICA, None);
    assert_eq!(pre_reads(&reader.take_messages()).len(), 3);
    reader.step(refusal(vec![], ballot(2), None));
    assert_eq!(reader.basis().map(|b| b.since), Some(ballot(2)));
}

/// An acceptor on a slow disk answers after `READ_TTL_TICKS`. A reader whose
/// window is longer takes the answer, and asked for a newer basis meanwhile.
#[test]
fn a_reader_with_a_longer_window_takes_a_late_answer() {
    let late = READ_TTL_TICKS + 5;
    for (window, taken) in [(READ_TTL_TICKS, false), (3 * READ_TTL_TICKS, true)] {
        let mut reader = Reader::new(ME, 1).with_window(window);
        reader.learn_basis(ReadBasis::new(majority(), ballot(1), None));
        let _ = reader.read(1, REPLICA, None);
        for _ in 0..late {
            reader.tick();
        }
        assert_eq!(
            reads(&reader.take_messages()),
            [(REPLICA, vec![], ReadAt::Basis)]
        );
        reader.step(ack(1, 0, Some(Slot(7)), Some(ballot(1))));
        reader.step(ack(2, 0, Some(Slot(6)), Some(ballot(1))));
        let at = ReadAt::Linearizable {
            index: Some(Slot(7)),
            since: ballot(1),
        };
        let expected: &[_] = if taken {
            &[(REPLICA, vec![1], at)]
        } else {
            &[]
        };
        assert_eq!(reads(&reader.take_messages()), expected);
        for _ in late..=window {
            reader.tick();
        }
        assert!(reader.rounds().is_empty(), "no round outlives its window");
    }
}

/// A reader batch never passes the bound of one `Read`.
#[test]
#[should_panic(expected = "a read batch fits one Read")]
fn a_batch_larger_than_a_read_is_refused() {
    let _ = Reader::new(ME, READ_BATCH + 1);
}

fn grid() -> AcceptorConfig {
    AcceptorConfig::new((1..=6).map(NodeId).collect(), QuorumSystem::grid(2, 3))
}

/// The addressees of the `PreRead`s of `round` in `messages`.
fn addressees(messages: &[(NodeId, Message)], round: u64) -> Vec<NodeId> {
    pre_reads(messages)
        .into_iter()
        .filter(|(_, r)| *r == round)
        .map(|(to, _)| to)
        .collect()
}

/// Answer each `PreRead` that `reader` sends, except the ones to `down`, and
/// give the reads that go to the replica, and the acceptors that were asked.
fn exchange(reader: &mut Reader, down: Option<u64>) -> (Vec<u64>, BTreeSet<u64>) {
    let (mut served, mut asked) = (Vec::new(), BTreeSet::new());
    loop {
        let messages = reader.take_messages();
        if messages.is_empty() {
            return (served, asked);
        }
        for (to, message) in messages {
            match message {
                Message::PreRead { ctx, .. } => {
                    asked.insert(to.0);
                    if down != Some(to.0) {
                        reader.step(ack(to.0, ctx, None, Some(ballot(1))));
                    }
                }
                Message::Read { ctxs, .. } => served.extend(ctxs),
                _ => {}
            }
        }
    }
}

/// Node 1 of row 0 is down. The first read on its row waits, and each read
/// after `READ_SILENT_TICKS` is served at once by row 1, also when a new
/// leadership gives a new basis. Once node 1 answers, its row serves again.
#[test]
fn a_silent_acceptor_stops_no_read_of_a_grid_and_serves_once_it_answers() {
    let mut reader = Reader::new(ME, 1);
    reader.learn_basis(ReadBasis::new(grid(), ballot(1), None));
    let _ = reader.read(0, REPLICA, None);
    let (served, asked) = exchange(&mut reader, Some(1));
    assert_eq!((served, asked), (vec![], [1, 2, 3].into()));
    for _ in 1..READ_SILENT_TICKS {
        reader.tick();
        assert!(reader.avoided.silent.is_empty(), "a slow answer is normal");
    }
    reader.tick();
    assert_eq!(reader.avoided.silent, [NodeId(1)].into());
    for read in 1..5 {
        let _ = reader.read(read, REPLICA, None);
        assert_eq!(exchange(&mut reader, Some(1)).0, [read]);
    }
    reader.learn_basis(ReadBasis::new(grid(), ballot(2), None));
    for read in 5..9 {
        let _ = reader.read(read, REPLICA, None);
        assert_eq!(exchange(&mut reader, Some(1)).0, [read]);
    }

    // Node 1 is up. It is asked at most once a tick, with the round of row 1.
    reader.tick();
    let _ = reader.read(9, REPLICA, None);
    assert_eq!(
        exchange(&mut reader, None),
        (vec![9], [1, 4, 5, 6].into()),
        "the round of row 1 also asks the silent node"
    );
    assert!(reader.avoided.silent.is_empty());
    let mut asked = BTreeSet::new();
    for read in 10..12 {
        let _ = reader.read(read, REPLICA, None);
        let (served, by) = exchange(&mut reader, None);
        assert_eq!(served, [read]);
        asked.extend(by);
    }
    assert_eq!(asked, (1..=6).collect(), "both rows serve");
}

/// Node 1 loses one `PreRead` and answers all others: its answer ends the note
/// for good, also while the round of the lost message is open.
#[test]
fn an_answer_excuses_an_acceptor_for_the_rounds_before_it() {
    let mut reader = Reader::new(ME, 1);
    reader.learn_basis(ReadBasis::new(grid(), ballot(1), None));
    let _ = reader.read(0, REPLICA, None);
    let _ = exchange(&mut reader, Some(1));
    for _ in 0..READ_SILENT_TICKS {
        reader.tick();
    }
    assert_eq!(reader.avoided.silent, [NodeId(1)].into());
    let _ = reader.read(1, REPLICA, None);
    assert_eq!(exchange(&mut reader, None).0, [1]);
    for _ in READ_SILENT_TICKS..READ_TTL_TICKS {
        reader.tick();
        assert!(reader.rounds().is_open(0), "the first round waits");
        assert!(reader.avoided.silent.is_empty(), "node 1 answered since");
    }
}

/// Row 0 is up and lost one message, and node 4 of row 1 is down. Once the
/// reader knows node 4, every read goes to row 0 and is served at once.
#[test]
fn one_lost_message_does_not_hide_the_row_that_is_up() {
    let mut reader = Reader::new(ME, 1);
    reader.learn_basis(ReadBasis::new(grid(), ballot(1), None));
    let _ = reader.read(0, REPLICA, None);
    let _ = exchange(&mut reader, Some(1));
    let mut stalled = Vec::new();
    for read in 1..READ_TTL_TICKS {
        reader.tick();
        let _ = reader.read(read, REPLICA, None);
        if exchange(&mut reader, Some(4)).0 != [read] {
            stalled.push(read);
        }
    }
    assert!(
        stalled.iter().all(|read| *read <= READ_SILENT_TICKS + 1),
        "the reads {stalled:?} waited"
    );
}

/// An acceptor outside the row of a round answers above the basis: no read
/// goes to its row, and the round goes on without it.
#[test]
fn a_silent_acceptor_that_refuses_stops_its_row() {
    let mut reader = Reader::new(ME, 1);
    reader.learn_basis(ReadBasis::new(grid(), ballot(1), None));
    reader.avoided.silent.insert(NodeId(1));
    let _ = reader.read(0, REPLICA, None);
    let _ = reader.take_messages();
    reader.step(ack(1, 0, None, Some(ballot(2))));
    assert!(reader.avoided.silent.is_empty());
    assert_eq!(reader.avoided.refused, [NodeId(1)].into());
    assert!(reader.rounds().is_open(0));
    assert_eq!(reader.counters().superseded, 0);
    assert_eq!(
        reads(&reader.take_messages()),
        [(REPLICA, vec![], ReadAt::Basis)],
        "a newer basis can be in force"
    );
}

/// A silent node gets one question a tick, however many rounds open.
#[test]
fn a_silent_acceptor_is_asked_once_a_tick() {
    let mut reader = Reader::new(ME, 1);
    reader.learn_basis(ReadBasis::new(grid(), ballot(2), None));
    reader.avoided.silent.insert(NodeId(1));
    for tick in 0..3 {
        for read in 0..4 {
            let _ = reader.read(4 * tick + read, REPLICA, None);
        }
        let asked = pre_reads(&reader.take_messages());
        let probes = asked.iter().filter(|(to, _)| *to == NodeId(1)).count();
        assert_eq!((asked.len(), probes), (4 * 3 + 1, 1));
        reader.tick();
    }
}

/// A silent acceptor that is not in the next basis is forgotten.
#[test]
fn a_silent_acceptor_leaves_with_its_configuration() {
    let mut reader = Reader::new(ME, 1);
    reader.learn_basis(ReadBasis::new(grid(), ballot(1), None));
    reader.avoided.silent.insert(NodeId(1));
    let moved = AcceptorConfig::new((2..=7).map(NodeId).collect(), QuorumSystem::grid(2, 3));
    let _ = reader.read(0, REPLICA, None);
    let _ = reader.take_messages();
    reader.learn_basis(ReadBasis::new(moved, ballot(2), None));
    assert!(reader.avoided.silent.is_empty());
    // The old round has no answer: its members outside the basis stay out.
    for _ in 0..READ_SILENT_TICKS {
        reader.tick();
    }
    assert_eq!(
        reader.avoided.silent,
        [NodeId(4), NodeId(5), NodeId(6)].into()
    );
}

/// A read on row 1 (nodes 4, 5, 6) that the replica refuses reads again on
/// row 1, not on the default row of its token (row 0 for token 4).
#[test]
fn a_refused_read_keeps_its_row() {
    let mut reader = Reader::new(ME, 1);
    reader.learn_basis(ReadBasis::new(grid(), ballot(2), None));
    let _ = reader.read(4, REPLICA, Some(1));
    assert_eq!(
        addressees(&reader.take_messages(), 0),
        vec![NodeId(4), NodeId(5), NodeId(6)]
    );
    for from in [4, 5, 6] {
        reader.step(ack(from, 0, None, None));
    }
    let _ = reader.take_messages();
    reader.step(Message::ReadRefused {
        from: REPLICA,
        ctxs: vec![4],
        config: grid(),
        since: ballot(3),
        fence: None,
    });
    assert_eq!(
        addressees(&reader.take_messages(), 1),
        vec![NodeId(4), NodeId(5), NodeId(6)],
        "the read keeps row 1"
    );
}

/// A refusal that comes after the read's window reads nothing again.
#[test]
fn a_read_refused_past_its_window_stays_dropped() {
    let mut reader = Reader::new(ME, 1);
    reader.learn_basis(ReadBasis::new(majority(), ballot(2), None));
    let _ = reader.read(4, REPLICA, None);
    for from in [1, 2] {
        reader.step(ack(from, 0, None, None));
    }
    for _ in 0..=READ_TTL_TICKS {
        reader.tick();
    }
    let _ = reader.take_messages();
    reader.step(refusal(vec![4], ballot(3), None));
    assert!(!reader.is_open(4), "the read outlived its window");
    assert_eq!(pre_reads(&reader.take_messages()), Vec::new());
    assert_eq!(reader.counters().refused, 0, "no read of this reader");
}

/// A superseded read keeps its row: it reads again on row 1.
#[test]
fn a_superseded_read_keeps_its_row() {
    let mut reader = Reader::new(ME, 1);
    reader.learn_basis(ReadBasis::new(grid(), ballot(2), None));
    let _ = reader.read(4, REPLICA, Some(1));
    let _ = reader.take_messages();
    reader.step(ack(4, 0, None, Some(ballot(5))));
    assert_eq!(reader.counters().superseded, 1);
    assert!(reader.is_open(4), "the read queues again");
    let _ = reader.take_messages();
    reader.learn_basis(ReadBasis::new(grid(), ballot(5), None));
    reader.tick();
    assert_eq!(
        addressees(&reader.take_messages(), 1),
        vec![NodeId(4), NodeId(5), NodeId(6)],
        "the read keeps row 1"
    );
}

/// A round expires with its oldest read; a younger read in it reads again
/// on its own window.
#[test]
fn a_round_expires_with_its_oldest_read_and_a_younger_read_reads_again() {
    let mut reader = Reader::new(ME, 2);
    let _ = reader.read(1, REPLICA, None);
    for _ in 0..READ_TTL_TICKS - 1 {
        reader.tick();
    }
    let _ = reader.read(2, REPLICA, None);
    reader.learn_basis(ReadBasis::new(majority(), ballot(2), None));
    reader.tick();
    assert_eq!(reader.round_reads(0), Some(&[1, 2][..]));
    reader.tick();
    assert!(!reader.is_open(1), "the oldest read outlived its window");
    assert_eq!(reader.counters().expired, 1);
    assert_eq!(
        reader.round_reads(1),
        Some(&[2][..]),
        "the younger read reads again"
    );
}

/// A queued read whose window the reader forgot breaks the check.
#[test]
#[should_panic(expected = "a queued read is inside its window")]
fn a_queued_read_outside_its_window_breaks_the_check() {
    let mut reader = Reader::new(ME, 2);
    let _ = reader.read(1, REPLICA, None);
    reader.born.clear();
    reader.assert_invariants();
}

/// A read held in two places breaks the check.
#[test]
#[should_panic(expected = "a read is in one place at most")]
fn a_read_in_two_places_breaks_the_check() {
    let mut reader = Reader::new(ME, 2);
    let _ = reader.read(1, REPLICA, None);
    let again = reader.queued[0];
    reader.queued.push(again);
    reader.assert_invariants();
}
