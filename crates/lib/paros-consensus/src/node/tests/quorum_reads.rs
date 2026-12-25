//! Reads (#143, Compartmentalized Paxos §3.4): a node answers a client
//! reader as an acceptor (`PreRead`) and as a replica (`Read<x, i>`).

use super::*;
use crate::contract::limits::{FILL_PAGE, READ_BATCH};
use crate::contract::message::ReadAt;
use crate::membership::ReaderId;
use crate::reader::Reader;

/// The reader the tests read as: a client, outside every pool.
const READER: ReaderId = ReaderId(7);

/// A grid cluster led by node 0 with slots `0..=2` chosen everywhere.
fn grid_with_three_chosen() -> Vec<ColocatedNode> {
    let mut nodes: Vec<ColocatedNode> = (0..6).map(grid_node).collect();
    make_leader(&mut nodes, 0);
    for (seq, b) in [(1u64, 10u8), (2, 20), (3, 30)] {
        let _ = nodes[0].propose_entry(entry(1, seq, b));
        pump(&mut nodes, 0);
    }
    for n in &nodes {
        assert_eq!(n.hard_state().chosen_index, Some(Slot(2)));
    }
    nodes
}

/// One batch of `n`, after it is advanced: what goes to nodes, the answers
/// to readers, and the reads served.
#[expect(clippy::type_complexity, reason = "a test helper's three lists")]
fn drain_reads(
    n: &mut ColocatedNode,
) -> (
    Vec<(NodeId, Message)>,
    Vec<(ReaderId, Message)>,
    Vec<ReadState>,
) {
    drain_all(n, |ready| ready.read_states().to_vec())
}

/// The answers one batch of `n` sends to readers, after it is advanced.
/// The batch sends no node anything.
fn answers(n: &mut ColocatedNode) -> Vec<(ReaderId, Message)> {
    let (to_nodes, to_readers, _) = drain_reads(n);
    assert!(
        to_nodes.is_empty(),
        "no node is sent anything: {to_nodes:?}"
    );
    to_readers
}

/// Deliver what `reader` sends, by hand, until it is quiet: a `PreRead` to
/// each node `reach` lets through, whose answer comes back to the reader,
/// and a `Read` to its replica node, whose refusal comes back too. Returns
/// the reads the nodes served, and every `ReadRefused` the reader got.
fn run_reader(
    nodes: &mut [ColocatedNode],
    reader: &mut Reader,
    reach: impl Fn(NodeId) -> bool,
) -> (Vec<ReadState>, Vec<Message>) {
    let mut served = Vec::new();
    let mut refused = Vec::new();
    loop {
        let sent = reader.take_messages();
        if sent.is_empty() {
            return (served, refused);
        }
        for (to, m) in sent {
            if !reach(to) {
                continue;
            }
            let n = node_at(nodes, to);
            n.step(m);
            let (_, answers, reads) = drain_reads(n);
            served.extend(reads);
            for (dest, answer) in answers {
                if dest != reader.id() {
                    continue;
                }
                match answer {
                    Message::PreReadAck { .. } => reader.step(answer),
                    Message::ReadRefused { .. } => {
                        refused.push(answer.clone());
                        reader.step(answer);
                    }
                    _ => {}
                }
            }
        }
    }
}

/// The reader [`READER`], with the basis of node `at`.
fn reader_at(nodes: &[ColocatedNode], at: usize) -> Reader {
    let mut reader = Reader::new(READER, 1);
    if let Some(basis) = nodes[at].read_basis() {
        reader.learn_basis(basis);
    }
    reader
}

/// The read half of the grid: a reader asks row 1, three acceptors that are
/// not a column, and the read completes on that row alone, with no leader,
/// no beat and no ack in the exchange; node 4 serves it at the maximum
/// watermark.
#[test]
fn a_read_completes_on_a_row_that_is_not_a_column() {
    let mut nodes = grid_with_three_chosen();
    let mut reader = reader_at(&nodes, 4);
    assert_eq!(
        reader.read(1, NodeId(4), Some(1)),
        crate::quorum_read::ReadOpen::Opened
    );
    let (served, refused) = run_reader(&mut nodes, &mut reader, |_| true);
    assert!(refused.is_empty(), "nothing is left");
    assert_eq!(
        served,
        vec![ReadState {
            reader: READER,
            ctx: 1,
            index: Some(Slot(2)),
        }],
        "the row {{3, 4, 5}} answered whole: served at the maximum watermark"
    );
    assert!(
        !nodes[0]
            .pending_messages
            .iter()
            .any(|(_, m)| matches!(m, Message::Heartbeat { .. })),
        "the leader took no part: no beat was broadcast for the read"
    );
}

/// The safety trade, pinned: an accept that reached a row member but never
/// decided raises that member's watermark, so the read index is past the
/// chosen prefix and the replica *holds* the read, served only once the
/// slot is learned there.
#[test]
fn a_read_waits_for_the_replica_to_cover_the_index() {
    let mut nodes = grid_with_three_chosen();
    let c = nodes[0]
        .acceptors()
        .column_of(Slot(3), nodes[0].ballot().round)
        .expect("a grid names a column");
    let voter = 3 + c;
    let replica = 3 + (c + 1) % 3;
    assert!(matches!(
        nodes[0].propose_entry(entry(1, 4, 40)),
        ProposeResult::Accepted(Slot(3))
    ));
    let q = drain(&mut nodes[0]);
    let late = std::cell::RefCell::new(Vec::new());
    deliver_filtered(&mut nodes, q, |to, m| {
        if matches!(m, Message::Accepted { .. }) {
            late.borrow_mut().push((to, m.clone()));
            return false;
        }
        true
    });
    assert_eq!(chosen_at(&nodes[0], 3), None);
    assert_eq!(nodes[voter].acceptor().vote_watermark(), Some(Slot(3)));

    let mut reader = reader_at(&nodes, replica);
    let replica_id = nodes[replica].config().id;
    let _ = reader.read(3, replica_id, Some(1));
    let (served, _) = run_reader(&mut nodes, &mut reader, |_| true);
    assert!(
        served.is_empty(),
        "slot 3 is not chosen here yet: the read waits"
    );
    assert_eq!(
        nodes[replica].held_reads().pending(),
        vec![ReadState {
            reader: READER,
            ctx: 3,
            index: Some(Slot(3)),
        }],
        "the replica holds the read at the voter's watermark"
    );
    // The voter's late `Accepted` reaches the leader; the decision reaches
    // the replica, its prefix covers slot 3, and the read is served.
    for (to, m) in late.into_inner() {
        nodes[usize::try_from(to.0).expect("a small id")].step(m);
    }
    let q = drain(&mut nodes[0]);
    let mut served = Vec::new();
    for (to, m) in q {
        let n = node_at(&mut nodes, to);
        n.step(m);
        let (_, reads) = drain_with(n, |ready| ready.read_states().to_vec());
        served.extend(reads);
    }
    assert_eq!(chosen_at(&nodes[replica], 3), Some(val(40)));
    assert_eq!(
        served,
        vec![ReadState {
            reader: READER,
            ctx: 3,
            index: Some(Slot(3)),
        }]
    );
}

/// A held read is independent of the leadership (a role change drops
/// nothing) and bounded by its TTL.
#[test]
fn a_held_read_survives_a_role_change_and_expires_by_ttl() {
    let mut nodes = grid_with_three_chosen();
    nodes[0].step(Message::Read {
        reply_to: READER,
        ctxs: vec![4],
        at: ReadAt::AtLeast(Some(Slot(9))),
    });
    let _ = drain(&mut nodes[0]);
    nodes[0].step_down();
    assert_eq!(
        nodes[0].held_reads().pending().len(),
        1,
        "stepping down drops no held read"
    );
    for _ in 0..READ_TTL_TICKS {
        nodes[0].tick();
    }
    assert_eq!(nodes[0].held_reads().pending().len(), 1);
    nodes[0].tick();
    assert!(
        nodes[0].held_reads().pending().is_empty(),
        "one tick past the window the read is gone"
    );
    assert!(nodes[0].pending_read_states().is_empty(), "nothing is left");
}

/// Under a majority the row is the whole membership and any majority of
/// answers completes the read, on the plain deployment.
#[test]
fn a_read_on_a_plain_cluster_completes_on_a_majority() {
    let mut nodes = cluster_with_three_chosen();
    let mut reader = reader_at(&nodes, 1);
    assert_eq!(
        reader.basis().map(|b| (b.since, b.fence)),
        Some((Ballot::zero(), None)),
        "a plain basis is the static configuration"
    );
    let _ = reader.read(5, NodeId(1), None);
    // Node 0 never answers: {1, 2} is a majority.
    let (served, _) = run_reader(&mut nodes, &mut reader, |to| to != NodeId(0));
    assert_eq!(
        served,
        vec![ReadState {
            reader: READER,
            ctx: 5,
            index: Some(Slot(2)),
        }]
    );
}

/// Sequential and eventual reads (§3.6) ask no acceptor: the replica serves
/// an eventual read at once, and a sequential one once it covers the
/// index.
#[test]
fn a_sequential_read_waits_for_its_index_and_an_eventual_read_does_not() {
    let mut nodes = cluster_with_three_chosen();
    let mut reader = Reader::new(READER, 1);
    reader.read_at_least(1, NodeId(2), None);
    reader.read_at_least(2, NodeId(2), Some(Slot(2)));
    reader.read_at_least(3, NodeId(2), Some(Slot(3)));
    let (served, _) = run_reader(&mut nodes, &mut reader, |_| true);
    assert_eq!(
        served.iter().map(|r| r.ctx).collect::<Vec<_>>(),
        vec![1, 2],
        "slot 3 is not chosen: that read waits"
    );
    assert_eq!(nodes[2].held_reads().pending().len(), 1);
}

/// A replica's basis channel: a linearizable read on a basis older than the
/// node's is refused with the node's basis, a basis ask gets it too, and a
/// read on the node's own basis is held. A node with no basis answers a
/// basis ask with nothing.
#[test]
fn a_node_refuses_a_read_on_an_older_basis() {
    let c6 = cfg(&[0, 1, 3]);
    let mut n = deployed_node(3, &[0, 1, 2, 3], &[0, 1, 2, 3], 1);
    n.step(Message::Read {
        reply_to: READER,
        ctxs: vec![],
        at: ReadAt::Basis,
    });
    assert!(answers(&mut n).is_empty(), "no basis, no answer");
    n.step(beat(0, ballot(6, 0)).config(c6.clone()).fence(Slot(2)));
    let _ = drain(&mut n);
    n.step(Message::Read {
        reply_to: READER,
        ctxs: vec![1, 2],
        at: ReadAt::Linearizable {
            index: None,
            since: ballot(5, 0),
        },
    });
    let sent = answers(&mut n);
    assert_eq!(
        sent,
        vec![(
            READER,
            Message::ReadRefused {
                from: NodeId(3),
                ctxs: vec![1, 2],
                config: c6,
                since: ballot(6, 0),
                fence: Some(Slot(2)),
            }
        )]
    );
    assert!(
        n.held_reads().pending().is_empty(),
        "a refused read is not held"
    );
    n.step(Message::Read {
        reply_to: READER,
        ctxs: vec![3],
        at: ReadAt::Linearizable {
            index: Some(Slot(7)),
            since: ballot(6, 0),
        },
    });
    assert!(answers(&mut n).is_empty(), "nothing is left");
    assert_eq!(
        n.held_reads().pending().len(),
        1,
        "a read on the node's basis waits"
    );
    // An oversized batch is dropped.
    n.step(Message::Read {
        reply_to: READER,
        ctxs: (0..=READ_BATCH as u64).collect(),
        at: ReadAt::AtLeast(Some(Slot(99))),
    });
    assert!(answers(&mut n).is_empty(), "nothing is left");
    assert_eq!(n.held_reads().pending().len(), 1);
    n.step(Message::Read {
        reply_to: READER,
        ctxs: (0..READ_BATCH as u64).collect(),
        at: ReadAt::AtLeast(Some(Slot(99))),
    });
    assert_eq!(
        n.held_reads().pending().len(),
        1 + READ_BATCH,
        "a full batch is held"
    );
}

/// A vote watermark past a settled leader's frontier (a stale vote its
/// Phase-1 quorum never saw) is filled with `Noop`s by the leader once a
/// read held there waits on it: nothing else would ever propose there
/// (#204). A follower holding the same read fills nothing.
#[test]
fn a_leader_fills_its_frontier_to_a_held_read() {
    let mut nodes = cluster_with_three_chosen();
    for at in [1_usize, 0] {
        nodes[at].step(Message::Read {
            reply_to: READER,
            ctxs: vec![9],
            at: ReadAt::Linearizable {
                index: Some(Slot(5)),
                since: Ballot::zero(),
            },
        });
    }
    assert_eq!(
        nodes[1].counters().watermark_fills,
        0,
        "a follower never proposes"
    );
    assert_eq!(
        nodes[0].counters().watermark_fills,
        3,
        "slots 3, 4 and 5 are filled"
    );
    let q = drain(&mut nodes[0]);
    let filled: Vec<Slot> = q
        .iter()
        .filter_map(|(_, m)| match m {
            Message::Accept { slot, command, .. } if *command == Command::Noop => Some(*slot),
            _ => None,
        })
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    assert_eq!(filled, vec![Slot(3), Slot(4), Slot(5)]);
    deliver_all(&mut nodes, q);
    for n in &nodes {
        assert_eq!(n.hard_state().chosen_index, Some(Slot(5)));
    }
}

/// A far index of a linearizable read is filled one page of [`FILL_PAGE`] at a time: the `Read`
/// opens one page of `Noop` rounds, and each tick opens the next while the read waits. The page
/// does not follow the recovery page: a recovery page of one fills as fast.
#[test]
fn a_far_index_is_filled_one_page_a_tick() {
    let limits = Limits {
        recovery_page: 1,
        ..Limits::DEFAULT
    };
    let page = FILL_PAGE as u64;
    let mut nodes: Vec<ColocatedNode> = (0..3)
        .map(|id| limited_node(id, &[0, 1, 2], limits))
        .collect();
    make_leader(&mut nodes, 0);
    let _ = drain(&mut nodes[0]);
    let frontier = nodes[0].proposer().next_slot();
    nodes[0].step(Message::Read {
        reply_to: READER,
        ctxs: vec![9],
        at: ReadAt::Linearizable {
            index: Some(Slot(frontier.0 + page + 5)),
            since: Ballot::zero(),
        },
    });
    assert_eq!(
        nodes[0].counters().watermark_fills,
        page,
        "one page per call"
    );
    nodes[0].tick();
    assert_eq!(
        nodes[0].counters().watermark_fills,
        page + 6,
        "the tick fills the last page, which stops past the index"
    );
    assert_eq!(nodes[0].proposer().next_slot(), Slot(frontier.0 + page + 6));
    nodes[0].tick();
    assert_eq!(
        nodes[0].counters().watermark_fills,
        page + 6,
        "nothing is left to fill"
    );
}

/// The #260 mechanism, pinned: a basis is a **won** leadership's, never a
/// campaign's configuration. Node 3 hears the leader of `C_6 = {0, 1, 3}`
/// beat at ballot 6, then promises a campaign at 7 for `C_7 = {0, 2, 3}`:
/// its basis stays `(C_6, 6)`. Once the leadership of 7 beats with its
/// fence, the basis is `(C_7, 7)` with that fence.
#[test]
fn a_campaign_configuration_is_no_read_basis() {
    let c6 = cfg(&[0, 1, 3]);
    let c7 = cfg(&[0, 2, 3]);
    let mut n = deployed_node(3, &[0, 1, 2, 3], &[0, 1, 2, 3], 1);
    assert!(n.read_basis().is_none(), "no won leadership heard");
    n.step(beat(0, ballot(6, 0)).config(c6.clone()).fence(Slot(2)));
    let _ = drain(&mut n);
    assert_eq!(
        n.read_basis().map(|b| (b.config, b.since, b.fence)),
        Some((c6.clone(), ballot(6, 0), Some(Slot(2))))
    );
    n.step(prepare(0, ballot(7, 0)).config(c7.clone()));
    let _ = drain(&mut n);
    assert_eq!(
        *n.acceptors(),
        c7,
        "the campaign's configuration is believed"
    );
    assert_eq!(
        n.read_basis().map(|b| (b.config, b.since)),
        Some((c6, ballot(6, 0))),
        "a campaign is no read basis"
    );
    n.step(beat(0, ballot(7, 0)).config(c7.clone()).fence(Slot(3)));
    let _ = drain(&mut n);
    assert_eq!(
        n.read_basis().map(|b| (b.config, b.since, b.fence)),
        Some((c7, ballot(7, 0), Some(Slot(3))))
    );
}

/// A beat teaches its basis whatever this node promised: any won basis is
/// safe to read on (the answers end a read a newer leadership passed), so
/// a node above the leader still hands readers the leader's basis. The
/// beat is not followed.
#[test]
fn a_beat_below_the_promise_still_teaches_its_basis() {
    let c6 = cfg(&[0, 1, 3]);
    let mut n = deployed_node(3, &[0, 1, 2, 3], &[0, 1, 2, 3], 1);
    n.step(prepare(1, ballot(9, 1)).config(c6.clone()));
    let _ = drain(&mut n);
    assert_eq!(n.acceptor().promised(), ballot(9, 1));
    n.step(beat(0, ballot(6, 0)).config(c6.clone()).fence(Slot(2)));
    let sent = drain(&mut n);
    assert!(
        !sent
            .iter()
            .any(|(_, m)| matches!(m, Message::HeartbeatAck { .. })),
        "a beat below the promise is not acked"
    );
    assert_ne!(n.leader(), Some(NodeId(0)), "nor followed");
    assert_eq!(
        n.read_basis().map(|b| (b.config, b.since)),
        Some((c6, ballot(6, 0)))
    );
}

/// Every acceptor answers a `PreRead` (Compartmentalized Paxos §3.4), a
/// rebooted one whose belief is still the bootstrap default too. Its answer
/// carries its durable promise as the read fence, so a round on a basis
/// below that promise ends (`301b57d:specs/tla/reads/`, `reboot_promise_open`; the
/// control `reboot_belief_open` fences on the belief alone and finds a
/// stale read).
#[test]
fn a_rebooted_acceptor_answers_a_pre_read_with_its_promise() {
    let promised = ballot(3, 2);
    let mut storage = MemStorage::for_node(1, &[0, 1, 2]);
    storage.config.matchmakers = (0..3).map(MatchmakerId).collect();
    storage.hard_state.max_promised_ballot = promised;
    let mut n = ColocatedNode::new(&storage, Limits::DEFAULT);
    assert_eq!(n.belief_source(), BeliefSource::Bootstrap);
    n.step(Message::PreRead {
        reply_to: READER,
        ctx: 7,
    });
    let fences: Vec<_> = answers(&mut n)
        .into_iter()
        .filter_map(|(to, m)| match m {
            Message::PreReadAck {
                ctx: 7,
                config_since,
                ..
            } => Some((to, config_since)),
            _ => None,
        })
        .collect();
    assert_eq!(
        fences,
        vec![(READER, Some(promised))],
        "the answer carries the durable promise"
    );
}

/// Node 0 wins `b_old` under `C_old = {0, 1, 2}`, beats, and has one write
/// chosen everywhere, so nodes 1 and 2 hold the basis `(C_old, b_old)`.
fn settle_under_c_old(nodes: &mut [ColocatedNode], mms: &mut [Matchmaker]) -> Ballot {
    campaign(&mut nodes[0]);
    let requests = drain_match_requests(&mut nodes[0]);
    for reply in matchmake(mms, requests) {
        nodes[0].on_match_reply(reply);
    }
    pump(nodes, 0);
    assert!(nodes[0].is_leader());
    nodes[0].set_election_timeout(NO_CHECK_QUORUM);
    nodes[0].tick();
    pump(nodes, 0);
    let b_old = nodes[0].ballot();
    let _ = nodes[0].propose_entry(entry(1, 1, 1));
    pump(nodes, 0);
    assert_eq!(nodes[0].hard_state().chosen_index, Some(Slot(0)));
    for n in &nodes[1..3] {
        assert_eq!(
            n.read_basis().map(|b| (b.config, b.since)),
            Some((cfg(&[0, 1, 2]), b_old)),
            "node {} holds (C_old, b_old)",
            n.config().id.0
        );
    }
    b_old
}

/// Finding 1 of the paros-consensus review of 2026-11-16: a `PreReadAck`
/// fences a round with the promise, not the belief ballot
/// (`301b57d:specs/tla/reads/Reads.tla`, `Fence`; the control `fence_belief_lag`).
///
/// - `C_old = {0, 1, 2}`, led by node 0 at `b_old`; the reader at node 2's
///   address reads on `(C_old, b_old)`.
/// - Nodes 1 and 2 have a lagging pool `{0, 1, 2}`. Node 0 reconfigures to
///   `C_new = {0, 3, 4}` at `b_new`; node 1 promises `b_new` but ignores
///   `C_new` (not drawn from its pool), so its belief stays at `b_old`.
/// - `W` is chosen at `{0, 3}` of `C_new`. The reader asks `C_old`, and only
///   nodes 1 and 2 answer: a Phase-1 quorum of `C_old`.
///
/// Expected: the answer of node 1 names `b_new` above the basis and is
/// not counted. No read is served below `W`.
#[test]
fn a_promise_above_the_basis_is_not_counted_even_when_the_configuration_was_ignored() {
    let wide = [0, 1, 2, 3, 4];
    let lagging = [0, 1, 2];
    let mut nodes = vec![
        deployed_node(0, &[0, 1, 2], &wide, 1),
        deployed_node(1, &[0, 1, 2], &lagging, 1),
        deployed_node(2, &[0, 1, 2], &lagging, 1),
        deployed_node(3, &[0, 1, 2], &wide, 1),
        deployed_node(4, &[0, 1, 2], &wide, 1),
    ];
    let mut mms = registries(1);
    let b_old = settle_under_c_old(&mut nodes, &mut mms);
    let mut reader = reader_at(&nodes, 2);

    let c_new = cfg(&[0, 3, 4]);
    let ReconfigureResult::Started(b_new) = nodes[0].reconfigure(&c_new) else {
        panic!("the reconfiguration starts");
    };
    assert!(b_new > b_old);
    let requests = drain_match_requests(&mut nodes[0]);
    for reply in matchmake(&mut mms, requests) {
        let _ = nodes[0].on_match_reply(reply);
    }
    let q = drain(&mut nodes[0]);
    deliver_filtered(&mut nodes, q, |to, _| to != NodeId(2));
    assert!(
        nodes[0].is_leader(),
        "{{0, 1}} is a Phase-1 quorum of C_old"
    );
    assert_eq!(nodes[1].acceptor().promised(), b_new);
    assert_eq!(nodes[1].acceptors_since(), b_old);

    let _ = nodes[0].propose_entry(entry(1, 2, 2));
    let q = drain(&mut nodes[0]);
    deliver_filtered(&mut nodes, q, |to, _| to == NodeId(0) || to == NodeId(3));
    let w_slot = nodes[0]
        .hard_state()
        .chosen_index
        .expect("W is chosen at the leader");
    assert_eq!(chosen_at(&nodes[0], w_slot.0), Some(val(2)), "W is chosen");

    let _ = reader.read(9, NodeId(2), None);
    let (served, _) = run_reader(&mut nodes, &mut reader, |to| to != NodeId(0));
    assert!(
        served.is_empty(),
        "stale read: served {served:?} below W at {w_slot:?}"
    );
    // Node 0 is away and node 1 refuses: node 2 alone is no quorum.
    let refused: Vec<_> = reader
        .rounds()
        .pending()
        .iter()
        .flat_map(|round| round.refused().iter().copied())
        .collect();
    assert_eq!(refused, vec![NodeId(1)], "node 1 names b_new");
    assert!(reader.is_open(9), "the read waits for another answer");
}

/// A node of the full `2 × 2` grid `G = {0, 1, 2, 3}` (rows `{0, 1}` and
/// `{2, 3}`) with node 4 in its pool and one matchmaker.
fn deployed_grid_node(id: u64) -> ColocatedNode {
    let mut storage = MemStorage::for_node(id, &[0, 1, 2, 3]);
    storage.config.nodes = (0..5).map(NodeId).collect();
    storage.config.matchmakers = vec![MatchmakerId(0)];
    storage.config.quorum_system = crate::membership::QuorumSystem::grid(2, 2);
    ColocatedNode::new(&storage, Limits::DEFAULT)
}

/// Decision 31 (#1209): a Phase 1 seals each row of each full grid of
/// `H_b` other than `C_b`. The trace of `301b57d:specs/tla/reads/`, check
/// `grid_full`, on real nodes:
///
/// - Node 2 leads `b1` under the full `2 × 2` grid `G`; one write is chosen
///   everywhere, and a reader at node 0's address reads on `(G, b1)`.
/// - Node 2 moves to `H = {1, 2, 3, 4}` at `b2`. Only nodes 3 and 4 get the
///   fence `Prepare`: node 2 leads `b2`, but decides nothing there yet,
///   because no acceptor of the row `{0, 1}` of `G` promised `b2`.
/// - Once node 1 promises, the fence is covered, `W` is chosen without
///   nodes 0 and 1, and the answer of node 1 to the reader's round over
///   `{0, 1}` names `b2` and ends it. No read is served below `W`.
#[test]
fn a_phase1_seals_each_row_of_an_old_full_grid() {
    let mut nodes: Vec<ColocatedNode> = (0..5).map(deployed_grid_node).collect();
    let mut mms = registries(1);
    let g = AcceptorConfig::new(
        (0..4).map(NodeId).collect(),
        crate::membership::QuorumSystem::grid(2, 2),
    );
    campaign(&mut nodes[2]);
    let requests = drain_match_requests(&mut nodes[2]);
    for reply in matchmake(&mut mms, requests) {
        nodes[2].on_match_reply(reply);
    }
    pump(&mut nodes, 2);
    assert!(nodes[2].is_leader());
    nodes[2].set_election_timeout(NO_CHECK_QUORUM);
    nodes[2].tick();
    pump(&mut nodes, 2);
    let b1 = nodes[2].ballot();
    let _ = nodes[2].propose_entry(entry(1, 1, 1));
    pump(&mut nodes, 2);
    assert_eq!(nodes[2].hard_state().chosen_index, Some(Slot(0)));
    assert_eq!(
        nodes[0].read_basis().map(|b| (b.config, b.since)),
        Some((g, b1)),
        "node 0 holds (G, b1)"
    );
    let mut reader = reader_at(&nodes, 0);

    let h = AcceptorConfig::new(
        (1..5).map(NodeId).collect(),
        crate::membership::QuorumSystem::grid(2, 2),
    );
    let ReconfigureResult::Started(b2) = nodes[2].reconfigure(&h) else {
        panic!("the reconfiguration starts");
    };
    let requests = drain_match_requests(&mut nodes[2]);
    for reply in matchmake(&mut mms, requests) {
        let _ = nodes[2].on_match_reply(reply);
    }
    let prepares = drain(&mut nodes[2]);
    let to_node_1: Vec<(NodeId, Message)> = prepares
        .iter()
        .filter(|(to, m)| *to == NodeId(1) && matches!(m, Message::Prepare { .. }))
        .cloned()
        .collect();
    assert_eq!(
        to_node_1.len(),
        1,
        "the fence Prepare of b2 reaches for node 1"
    );
    deliver_filtered(&mut nodes, prepares, |to, _| {
        to == NodeId(2) || to == NodeId(3) || to == NodeId(4)
    });
    // A move keeps the leadership, and its fence Phase 1 holds every
    // decision at `b2` until each row of `G` promised.
    assert!(nodes[2].is_leader());
    assert_eq!(nodes[2].ballot(), b2);
    assert!(
        nodes[2].proposer().fence().is_some(),
        "the row {{0, 1}} of G heard nothing of b2: the fence of b2 is not sealed"
    );
    deliver_filtered(&mut nodes, to_node_1, |to, _| to != NodeId(0));
    assert!(
        nodes[2].proposer().fence().is_none(),
        "a sealed fence is covered"
    );
    assert!(nodes[2].is_leader());
    assert_eq!(nodes[2].ballot(), b2);

    let _ = nodes[2].propose_entry(entry(1, 2, 2));
    let q = drain(&mut nodes[2]);
    deliver_filtered(&mut nodes, q, |to, _| to != NodeId(0));
    let w_slot = nodes[2]
        .hard_state()
        .chosen_index
        .expect("W is chosen at the leader");
    assert_eq!(chosen_at(&nodes[2], w_slot.0), Some(val(2)), "W is chosen");

    // The reader asks the row {0, 1} of G and reads at node 0's replica.
    let _ = reader.read(0, NodeId(0), Some(0));
    let (served, _) = run_reader(&mut nodes, &mut reader, |_| true);
    assert!(
        served.is_empty(),
        "stale read: served {served:?} below W at {w_slot:?} over the row {{0, 1}} of G"
    );
    assert!(
        reader.counters().superseded >= 1,
        "the answer of node 1 names b2 and ends the round"
    );
}

/// An orphan vote at a replica (#1709 (orphan vote blocks reads)). Node 0
/// led and voted slot 3 alone; node 1 won the next ballot with the promise
/// quorum `{1, 2}`, so its frontier is slot 3 and its Phase 1 reported
/// nothing there. A read that asks node 0 gets watermark 3 and is held at
/// node 0. Node 0's beat ack carries the watermark, the leader fills slot 3
/// with a `Noop`, and the read is served.
#[test]
fn an_orphan_vote_rides_the_beat_ack_and_the_leader_fills_it() {
    let mut nodes = cluster_with_three_chosen();
    let _ = nodes[0].propose_entry(entry(1, 4, 40));
    let _ = drain(&mut nodes[0]);
    assert_eq!(nodes[0].acceptor().vote_watermark(), Some(Slot(3)));
    campaign(&mut nodes[1]);
    let q = drain(&mut nodes[1]);
    let away = |to: NodeId, m: &Message| to != NodeId(0) && m.sender() != Party::Node(NodeId(0));
    deliver_filtered(&mut nodes, q, away);
    assert!(nodes[1].is_leader(), "node 1 won on {{1, 2}}");
    // The reader at node 0's address asks {0, 2}; node 1 never hears it.
    let mut reader = reader_at(&nodes, 0);
    let _ = reader.read(7, NodeId(0), None);
    let (served, _) = run_reader(&mut nodes, &mut reader, |to| to != NodeId(1));
    assert!(served.is_empty(), "the read waits on slot 3");
    assert_eq!(nodes[1].counters().watermark_fills, 0);
    // The leader beats; node 0 follows it and acks.
    nodes[1].set_election_timeout(NO_CHECK_QUORUM);
    nodes[1].tick();
    let mut served = Vec::new();
    let mut queue = drain(&mut nodes[1]);
    while let Some((to, m)) = queue.pop() {
        let n = node_at(&mut nodes, to);
        n.step(m);
        let (out, reads) = drain_with(n, |ready| ready.read_states().to_vec());
        served.extend(reads);
        queue.extend(out);
    }
    assert_eq!(
        nodes[1].counters().watermark_fills,
        1,
        "the leader fills slot 3 from node 0's beat ack"
    );
    for n in &nodes {
        assert_eq!(n.chosen_at(Slot(3)), Some(&Command::Noop));
    }
    assert_eq!(
        served,
        vec![ReadState {
            reader: READER,
            ctx: 7,
            index: Some(Slot(3)),
        }],
        "the read held at node 0 is served at the orphan watermark"
    );
}

/// A sequential read past the frontier opens no `Noop` round: it waits for
/// the writes it names, and only a linearizable read asks the leader to fill.
#[test]
fn a_sequential_read_past_the_frontier_fills_nothing() {
    let mut nodes: Vec<ColocatedNode> = (0..3).map(|id| node(id, &[0, 1, 2])).collect();
    make_leader(&mut nodes, 0);
    let _ = drain(&mut nodes[0]);
    let frontier = nodes[0].proposer().next_slot();
    nodes[0].step(Message::Read {
        reply_to: READER,
        ctxs: vec![9],
        at: ReadAt::AtLeast(Some(Slot(frontier.0 + 5))),
    });
    nodes[0].tick();
    assert_eq!(nodes[0].counters().watermark_fills, 0);
    assert_eq!(nodes[0].proposer().next_slot(), frontier);
}
