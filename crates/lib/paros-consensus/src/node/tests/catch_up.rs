use super::*;

#[test]
fn follower_missing_only_slot_zero_catches_up_on_an_idle_beat() {
    // Pins the #56 bug: the heartbeat used to encode "nothing chosen" as
    // `Slot(0)`, so a leader that had genuinely chosen slot 0 was
    // indistinguishable on the wire from a leader that had chosen nothing. A
    // follower with an empty prefix read the beat as "no lag" and never pulled,
    // and every other healing path is closed here — the leader re-sends
    // `Accept`s only for slots still in `proposer` (slot 0 left it at
    // `try_decide`), the reverse push needs the sender to be strictly behind,
    // and the healthy beats keep resetting `election_elapsed` so the follower
    // never campaigns. With `commit: Option<Slot>` the beat says `Some(Slot(0))`,
    // which is strictly above the follower's `None`, and the ordinary catch-up
    // pull heals it.
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);

    // Slot 0 — the *only* slot this cluster ever decides. Node 2 receives the
    // `Accept` but not the `Commit`, so it accepted the value without ever
    // learning it was chosen: an empty contiguous prefix (`chosen_index: None`).
    nodes[0].propose_entry(entry(1, 1, 10));
    let q = drain(&mut nodes[0]);
    deliver_filtered(&mut nodes, q, |to, m| {
        !(to == NodeId(2) && matches!(m, Message::Commit { .. }))
    });
    assert_eq!(
        nodes[0].hard_state().chosen_index,
        Some(Slot(0)),
        "the leader chose slot 0"
    );
    assert_eq!(
        nodes[2].hard_state().chosen_index,
        None,
        "follower 2 never learned slot 0 was chosen"
    );

    // The cluster now idles: nothing but heartbeats. Several beats, so a single
    // dropped round trip could not explain a failure to converge.
    for _ in 0..3 {
        nodes[0].tick();
        pump(&mut nodes, 0);
    }

    assert_eq!(
        chosen_at(&nodes[2], 0),
        Some(val(10)),
        "an idle beat advertising `Some(Slot(0))` reveals the lag"
    );
    assert_eq!(
        nodes[2].hard_state().chosen_index,
        Some(Slot(0)),
        "follower 2 converged to the cluster's one-slot chosen prefix"
    );
}

#[test]
fn a_leader_that_lost_its_chosen_index_is_pushed_the_first_slot_back() {
    // The other half of #56, on the reverse-push guard: a leader whose relaxed
    // (non-fsync'd) chosen index did not survive a crash beats `None`, and a
    // follower that *does* know slot 0 is decided must push it back. Under the
    // old encoding both sides said `Slot(0)` — the leader meaning "nothing", the
    // follower meaning "slot 0" — so `commit < ci` was false, nobody pushed, and
    // the leader kept advertising an empty prefix that no follower could correct.
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);
    nodes[0].propose_entry(entry(1, 1, 10));
    pump(&mut nodes, 0);

    // The leader forgets: it beats an empty watermark at its current ballot.
    let b = nodes[0].ballot();
    nodes[1].step(beat(0, b));
    let replayed = drain(&mut nodes[1]).into_iter().any(|(to, m)| {
        to == NodeId(0)
            && matches!(m, Message::CatchUpResponse { ref entries, .. } if entries.contains_key(&Slot(0)))
    });
    assert!(
        replayed,
        "the follower pushes the decided slot back to the leader that forgot it"
    );
}

#[test]
fn follower_fills_a_hole_via_commit_replay_catch_up() {
    // Pins the #18 bug: a follower that missed both the `Accept` and the `Commit`
    // for a decided slot keeps a permanent hole (the leader re-sends `Accept`s only
    // for still-pending slots, never a `Commit`), until commit-replay catch-up
    // heals it. `paros_sim::audit` catches this in simulation; this is the
    // deterministic unit pin.
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);

    // Slot 0: healthy — every node learns it.
    nodes[0].propose_entry(entry(1, 1, 10));
    pump(&mut nodes, 0);

    // Slot 1: drop *every* message addressed to node 2. Node 0 still decides with
    // the {0,1} quorum, so slot 1 is chosen — but node 2 misses both the `Accept`
    // and the `Commit`, opening a permanent hole.
    nodes[0].propose_entry(entry(1, 2, 20));
    let q = drain(&mut nodes[0]);
    deliver_filtered(&mut nodes, q, |to, _| to != NodeId(2));
    assert_eq!(
        chosen_at(&nodes[0], 1),
        Some(val(20)),
        "leader chose slot 1"
    );
    assert_eq!(
        chosen_at(&nodes[2], 1),
        None,
        "follower 2 has a hole at slot 1"
    );

    // Slot 2: healthy again — node 2 receives it, but its *contiguous* prefix is
    // stuck behind the slot-1 hole.
    nodes[0].propose_entry(entry(1, 3, 30));
    pump(&mut nodes, 0);
    assert_eq!(
        nodes[2].hard_state().chosen_index,
        Some(Slot(0)),
        "follower 2's prefix stalls at the hole (slot 2 chosen out of order)"
    );

    // A heartbeat now advertises the leader's commit = slot 2. Node 2 sees it is
    // behind, requests the decided range, the leader replays slots 1..=2, and node
    // 2 fills the hole and converges to the cluster prefix.
    nodes[0].tick();
    pump(&mut nodes, 0);
    assert_eq!(
        chosen_at(&nodes[2], 1),
        Some(val(20)),
        "the hole is filled via commit-replay catch-up"
    );
    assert_eq!(
        nodes[2].hard_state().chosen_index,
        Some(Slot(2)),
        "follower 2 converged to the cluster's chosen prefix"
    );
}

#[test]
fn compact_clamps_to_chosen_index_and_prunes_both_maps() {
    let mut nodes = cluster_with_three_chosen();
    let leader = &mut nodes[0];
    assert_eq!(leader.hard_state().chosen_index, Some(Slot(2)));

    // A partial compaction drops slots 0..=1 and keeps slot 2.
    let floor = leader.compact(Slot(1));
    assert_eq!(floor, Slot(2), "floor is one past the last dropped slot");
    assert_eq!(leader.learned().floor(), Slot(2));
    assert_eq!(
        leader
            .learned()
            .records()
            .keys()
            .copied()
            .collect::<Vec<_>>(),
        vec![Slot(2)],
        "only slot 2 is retained in the learned log"
    );
    assert_eq!(
        leader.replica.chosen().iter().copied().collect::<Vec<_>>(),
        vec![Slot(2)],
        "only slot 2 is retained in the chosen map"
    );

    // Over-requesting past the chosen index clamps to it: everything drops.
    let floor = leader.compact(Slot(100));
    assert_eq!(floor, Slot(3), "clamped to chosen_index + 1");
    assert_eq!(leader.learned().floor(), Slot(3));
    assert!(leader.learned().records().is_empty());
    assert!(leader.replica.chosen().is_empty());
}

#[test]
fn truncate_control_command_raises_the_floor_cluster_wide_on_apply() {
    // Leader-driven, Paxos-decided truncation: the leader decides a
    // `Truncate` control command into the log; every node truncates lazily
    // when it applies that slot (the fused-node analogue of a cluster-wide
    // floor), dropping every slot whose records all lie below the new first
    // position (#204).
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);
    let _ = nodes[0].propose_anonymous_control(Control::SetLeader {
        new: Some(LeaderUuid(1)),
        old: None,
    });
    pump(&mut nodes, 0);
    // Slots 1..=3 hold positions 0..=2.
    for seq in 0..3u64 {
        let _ = nodes[0].propose_entry(Entry {
            leader: LeaderUuid(1),
            seq: Seq(seq),
            records: vec![val(u8::try_from(seq).expect("small"))],
        });
        pump(&mut nodes, 0);
    }
    for n in &nodes {
        assert_eq!(n.acceptor().first_slot(), Slot(0), "no truncation yet");
        assert_eq!(n.hard_state().chosen_index, Some(Slot(3)));
    }

    // The leader admits the truncate as a control command at the next slot (4).
    let r = nodes[0].propose_anonymous_control(Control::Truncate {
        leader: LeaderUuid(1),
        up_to: Seq(2),
        seen: Seq(u64::MAX),
    });
    assert!(
        matches!(r, ProposeResult::Accepted(Slot(4))),
        "control command takes the next free slot"
    );
    pump(&mut nodes, 0);

    // Once every node applied slot 4, it lazily compacted below the slot
    // holding position 2 (slot 3): the floor rose to 3 everywhere, and the
    // control slot itself is chosen.
    for (i, n) in nodes.iter().enumerate() {
        assert_eq!(
            n.learned().floor(),
            Slot(3),
            "node {i} truncated to the decided floor"
        );
        assert_eq!(
            n.hard_state().chosen_index,
            Some(Slot(4)),
            "node {i} chose the control slot"
        );
        assert!(
            !n.learned().records().contains_key(&Slot(2)),
            "node {i} dropped slot 2"
        );
        assert!(
            n.learned().records().contains_key(&Slot(3)),
            "node {i} keeps slot 3"
        );
        assert_eq!(n.replica().journal().first_seq, Seq(2));
    }
}

#[test]
fn compact_below_the_current_floor_is_a_no_op() {
    let mut nodes = cluster_with_three_chosen();
    let leader = &mut nodes[0];
    leader.compact(Slot(1)); // floor -> 2
    let _ = drain(leader); // clear the pending Truncate write

    let floor = leader.compact(Slot(0)); // below the current floor
    assert_eq!(floor, Slot(2), "the floor does not move backward");
    assert!(
        !drain_writes(leader)
            .iter()
            .any(|w| matches!(w, WriteOp::Truncate { .. })),
        "a below-floor compaction emits no Truncate write"
    );
}

#[test]
fn a_compact_batch_requires_fsync() {
    let mut nodes = cluster_with_three_chosen();
    let leader = &mut nodes[0];
    let _ = drain(leader); // clear any pending writes from the proposal round

    let floor = leader.compact(Slot(2));
    assert_eq!(floor, Slot(3));
    let writes = drain_writes(leader);
    assert!(
        writes
            .iter()
            .any(|w| matches!(w, WriteOp::Truncate { first, .. } if *first == Slot(3))),
        "the batch carries the Truncate delta"
    );
    assert!(
        writes.iter().any(WriteOp::needs_sync),
        "a truncate must fsync before the batch's messages are sent"
    );
}

#[test]
fn restart_from_truncated_storage_rebuilds_floor_and_next_slot() {
    let mut nodes = cluster_with_three_chosen();
    let leader = &mut nodes[0];
    leader.compact(Slot(2)); // full compaction: floor -> 3, learned log empty
    leader.raise_acceptor_floor(Slot(3)); // the floor point drops the votes
    assert!(leader.learned().records().is_empty());
    assert!(leader.acceptor().records().is_empty());

    let storage = MemStorage::from_node(leader);
    let restarted = ColocatedNode::new(&storage, Limits::DEFAULT);
    assert_eq!(
        restarted.acceptor().first_slot(),
        Slot(3),
        "floor survives a restart"
    );
    assert!(
        restarted.acceptor().records().is_empty(),
        "the truncated log rebuilds empty"
    );
    assert_eq!(
        restarted.hard_state().chosen_index,
        Some(Slot(2)),
        "the chosen index is unchanged by truncation"
    );
    assert_eq!(
        restarted.proposer().next_slot(),
        Slot(3),
        "next_slot falls back to first-unchosen when the log is empty"
    );
}

#[test]
fn serve_catchup_sends_nothing_below_the_floor() {
    let mut nodes = cluster_with_three_chosen();
    let leader = &mut nodes[0];
    leader.compact(Slot(1)); // floor -> 2 (slot 2 retained)
    let _ = drain(leader);

    // A request below the floor cannot be served: the decided entries are gone.
    leader.step(Message::CatchUpRequest {
        from: NodeId(1),
        from_slot: Slot(0),
        table_from: None,
    });
    let out = drain(leader);
    assert!(
        !sends(&out, "CatchUpResponse"),
        "a below-floor catch-up request is answered with nothing"
    );

    // A request at the floor is served normally (positive control).
    leader.step(Message::CatchUpRequest {
        from: NodeId(1),
        from_slot: Slot(2),
        table_from: None,
    });
    let out = drain(leader);
    assert!(
        out.iter().any(|(_, m)| matches!(
            m,
            Message::CatchUpResponse { entries, .. } if entries.contains_key(&Slot(2))
        )),
        "a request at the floor still gets the retained decided entry"
    );
}

#[test]
fn below_floor_catchup_request_is_answered_with_the_trim_point() {
    // A node truncated its chosen prefix; a peer that missed it asks for a slot
    // below the floor. We cannot replay the trimmed entries, so we tell it
    // where the retained log starts — no bytes, no ballot (#186).
    let mut nodes = cluster_with_three_chosen();
    let n = &mut nodes[0];
    n.compact(Slot(1)); // floor -> 2, chosen_index 2
    let _ = drain(n);

    n.step(Message::CatchUpRequest {
        from: NodeId(1),
        from_slot: Slot(0), // below our floor
        table_from: None,
    });
    let out = drain(n);
    assert!(
        out.iter().any(|(to, m)| *to == NodeId(1)
            && matches!(m, Message::TrimmedTo { point, .. } if *point == Slot(2))),
        "the requester is told the trim point"
    );
    assert!(
        !sends(&out, "CatchUpResponse"),
        "a below-floor request is answered by the trim point, not a replay"
    );
}

/// A client table larger than one page crosses in several `TrimmedTo` of
/// one point: after a full page, which is a whole answer, the node asks for
/// the next one from its cursor, and jumps only with the last one, holding
/// the whole table.
#[test]
fn a_trim_point_jump_waits_for_every_page_of_the_client_table() {
    use crate::contract::limits::TABLE_PAGE;
    use crate::journal::state::{Executed, JournalState, Outcome};
    use crate::journal::{ClientId, RequestId};
    let full = TABLE_PAGE as u64;
    let row = |c: u64| Executed {
        id: RequestId(c),
        outcome: Outcome::Accepted {
            seq: Seq(c),
            count: 1,
        },
    };
    let scalars = JournalState {
        leader: Some(LeaderUuid(7)),
        term: 1,
        next_seq: Seq(4),
        first_seq: Seq(2),
        clients: std::collections::BTreeMap::default(),
    };
    let mut first = scalars.clone();
    first
        .clients
        .extend((1..=full).map(|c| (ClientId(c), row(c))));
    let mut second = scalars.clone();
    second.clients.insert(ClientId(full + 1), row(full + 1));

    let mut n = node(1, &[0, 1, 2]);
    let _ = n.catch_up_request(Slot(0));
    let _ = drain(&mut n);
    n.step(Message::TrimmedTo {
        from: NodeId(0),
        point: Slot(6),
        state: first,
        start: None,
        next: Some(ClientId(full + 1)),
    });
    assert_eq!(
        n.hard_state().chosen_index,
        None,
        "no jump on the first page"
    );
    let out = drain(&mut n);
    assert!(
        out.iter().any(|(to, m)| *to == NodeId(0)
            && matches!(
                m,
                Message::CatchUpRequest {
                    table_from: Some(ClientId(from)),
                    ..
                } if *from == full + 1
            )),
        "the node asks the same peer for the next page"
    );
    n.step(Message::TrimmedTo {
        from: NodeId(0),
        point: Slot(6),
        state: second,
        start: Some(ClientId(full + 1)),
        next: None,
    });
    assert_eq!(
        n.hard_state().chosen_index,
        Some(Slot(5)),
        "the last page jumps"
    );
    assert_eq!(
        n.replica()
            .journal()
            .clients
            .into_keys()
            .collect::<Vec<_>>(),
        (1..=full + 1).map(ClientId).collect::<Vec<_>>(),
        "the jump holds the whole table"
    );
}

/// A node below the floor of a peer gets the client table of the trim point
/// in pages: each `TrimmedTo` holds at most `Limits::table_page` rows from
/// the cursor before it, and names the first client of the next. One request
/// brings them all when they are few.
#[test]
fn a_trim_point_is_served_in_pages_of_the_client_table() {
    use crate::journal::{ClientAddress, ClientId, Op, Request, RequestId};
    let limits = Limits {
        table_page: 1,
        ..Limits::DEFAULT
    };
    let mut nodes = [
        limited_node(0, &[0, 1, 2], limits),
        limited_node(1, &[0, 1, 2], limits),
        limited_node(2, &[0, 1, 2], limits),
    ];
    make_leader(&mut nodes, 0);
    let request = |client: u64| Request {
        client: ClientId(client),
        id: RequestId(1),
        reply_to: ClientAddress::default(),
        op: Op::Write(entry(1, client, 1)),
    };
    let r = nodes[0].propose(vec![request(7), request(8), request(9)]);
    let ProposeResult::Accepted(slot) = r else {
        panic!("the leader takes it: {r:?}")
    };
    pump(&mut nodes, 0);
    assert!(nodes[0].chosen_at(slot).is_some());
    let n = &mut nodes[0];
    n.compact(slot);
    let _ = drain(n);

    n.step(Message::CatchUpRequest {
        from: NodeId(1),
        from_slot: Slot(0),
        table_from: None,
    });
    let mut table_from = None;
    let mut rows = Vec::new();
    for (_, message) in drain(n) {
        let Message::TrimmedTo {
            state, start, next, ..
        } = message
        else {
            panic!("trim points answer the request: {message:?}")
        };
        assert_eq!(start, table_from, "each page starts where the last ended");
        assert_eq!(state.clients.len(), 1, "a page holds one row");
        rows.extend(state.clients.into_keys());
        table_from = next;
    }
    assert_eq!(
        rows,
        [ClientId(7), ClientId(8), ClientId(9)],
        "the pages hold the table"
    );
    assert_eq!(table_from, None, "the last page names no next one");

    // A request with a cursor is answered from there.
    n.step(Message::CatchUpRequest {
        from: NodeId(1),
        from_slot: Slot(0),
        table_from: Some(ClientId(8)),
    });
    assert_eq!(
        page_starts(drain(n)),
        [Some(ClientId(8)), Some(ClientId(9))]
    );
}

/// The first client of each page of a trim point in `messages`.
fn page_starts(messages: Vec<(NodeId, Message)>) -> Vec<Option<crate::journal::ClientId>> {
    messages
        .into_iter()
        .map(|(_, message)| match message {
            Message::TrimmedTo { start, .. } => start,
            other => panic!("trim points answer the request: {other:?}"),
        })
        .collect()
}

/// A node that learns the slots below a trim point by other means, in the
/// middle of an answer, asks nothing for the rest of the answer.
#[test]
fn a_node_past_a_trim_point_asks_nothing_for_its_pages() {
    use crate::journal::{ClientId, JournalState};
    let page = |client: u64| Message::TrimmedTo {
        from: NodeId(0),
        point: Slot(4),
        state: JournalState::default(),
        start: (client > 1).then_some(ClientId(client)),
        next: Some(ClientId(client + 1)),
    };
    // The learner needs the point itself, or the slot after it.
    for last in [3, 4] {
        let mut n = node(1, &[0, 1, 2]);
        let _ = n.catch_up_request(Slot(0));
        n.step(page(1));
        for slot in 0..=last {
            n.step(commit(2, ballot(1, 2), slot, ucmd(1, slot, 0xAA)));
        }
        assert_eq!(n.hard_state().chosen_index, Some(Slot(last)));
        let _ = drain(&mut n);
        for client in 2..20 {
            n.step(page(client));
        }
        let asked = drain(&mut n);
        assert!(asked.is_empty(), "the pages teach nothing: {asked:?}");
        // The first page of the table asks for the slots that follow, once.
        n.step(page(1));
        assert_eq!(drain(&mut n).len(), 1);
    }
}

/// The node holds the first page of the trim point 9 of node 0, and follows
/// node 2, whose trim point is 7. While node 0 answers, the node jumps to 9.
/// Once node 0 is lost, no peer serves the point 9: the node gives it up and
/// jumps to 7, at the default limits.
#[test]
fn a_node_leaves_a_trim_point_whose_only_peer_is_lost() {
    use crate::journal::ClientId;
    use crate::replica::catch_up::serve::pages_of_table;
    let table = state_of(5);
    let trimmed = |from: u64, point: u64, start: Option<ClientId>| {
        let page = pages_of_table(table.clone(), start, 2, 1).swap_remove(0);
        Message::TrimmedTo {
            from: NodeId(from),
            point: Slot(point),
            state: page.state,
            start,
            next: page.next,
        }
    };
    for lost in [false, true] {
        let mut n = node(1, &[0, 1, 2]);
        let _ = n.catch_up_request(Slot(0));
        n.step(trimmed(0, 9, None));
        let mut beats = 0;
        while n.hard_state().chosen_index.is_none() {
            beats += 1;
            assert!(beats <= 2 * Limits::DEFAULT.table_patience, "lost: {lost}");
            n.step(Message::Heartbeat {
                from: NodeId(2),
                ballot: ballot(1, 2),
                commit: Some(Slot(8)),
                config: None,
                fence: None,
                gc_floor: None,
                floor: Slot(0),
                beat: 0,
            });
            let mut asked = drain(&mut n);
            while let Some((to, message)) = asked.pop() {
                let Message::CatchUpRequest { table_from, .. } = message else {
                    continue;
                };
                match to.0 {
                    0 if !lost => n.step(trimmed(0, 9, table_from)),
                    2 => n.step(trimmed(2, 7, table_from)),
                    _ => {}
                }
                asked.extend(drain(&mut n));
            }
        }
        let point = if lost { 7 } else { 9 };
        assert_eq!(n.hard_state().chosen_index, Some(Slot(point - 1)));
        assert_eq!(n.replica().journal().clients, table.clients, "lost: {lost}");
    }
}

/// The state of a journal with the clients `1..=clients`.
fn state_of(clients: u64) -> crate::journal::state::JournalState {
    use crate::journal::state::{Executed, JournalState, Outcome};
    use crate::journal::{ClientId, RequestId};
    let mut state = JournalState::default();
    for c in 1..=clients {
        state.clients.insert(
            ClientId(c),
            Executed {
                id: RequestId(c),
                outcome: Outcome::Accepted {
                    seq: Seq(c),
                    count: 1,
                },
            },
        );
    }
    state
}

/// The answer of node `from` at the trim point `point`, whose journal has
/// `clients` clients, from the cursor `start`, in pages of `rows` rows.
fn table_answer(
    (from, point): (u64, u64),
    (clients, rows): (u64, usize),
    start: Option<u64>,
) -> impl Iterator<Item = Message> {
    use crate::journal::ClientId;
    use crate::replica::catch_up::serve::pages_of_table;
    pages_of_table(
        state_of(clients),
        start.map(ClientId),
        rows,
        Limits::DEFAULT.table_answer,
    )
    .into_iter()
    .map(move |page| Message::TrimmedTo {
        from: NodeId(from),
        point: Slot(point),
        state: page.state,
        start: page.start,
        next: page.next,
    })
}

/// Node 1 of three, which won its campaign and holds nothing chosen, and
/// node 2, which asked for a catch-up.
fn a_leader_and_a_follower_that_asked() -> [ColocatedNode; 2] {
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 1);
    let [_, mut leader, mut follower] = nodes;
    let _ = follower.catch_up_request(Slot(0));
    let _ = (drain(&mut leader), drain(&mut follower));
    [leader, follower]
}

/// Who `n` asked for a catch-up in this batch, and from which client.
fn table_asked(n: &mut ColocatedNode) -> Vec<(u64, Option<u64>)> {
    drain(n)
        .into_iter()
        .filter_map(|(to, message)| match message {
            Message::CatchUpRequest { table_from, .. } => Some((to.0, table_from.map(|c| c.0))),
            _ => None,
        })
        .collect()
}

/// A beat makes a leader pull nothing: a peer that is ahead of it pushes, from
/// the first page of the client table. A table of more pages than one answer
/// holds still crosses when the request for the rest is lost: the next push
/// makes the leader ask again, once in one batch. The same for an answer of 32
/// small pages and for an answer of one full page.
#[test]
fn a_push_asks_again_for_the_pages_that_it_cannot_bring() {
    use crate::contract::limits::{TABLE_ANSWER, TABLE_PAGE};
    for (rows, answer) in [(1, TABLE_ANSWER as u64), (TABLE_PAGE, TABLE_PAGE as u64)] {
        let table = (answer + 2, rows);
        let push = || table_answer((0, 9), table, None);
        let after = Some(answer + 1);
        let [mut n, mut follower] = a_leader_and_a_follower_that_asked();

        // The campaign asked every peer. A push that comes inside the answer
        // brings the pages that are missing, and the end asks for the rest.
        if rows == 1 {
            push().take(3).for_each(|page| n.step(page));
            push().take(1).for_each(|page| n.step(page));
            assert_eq!(table_asked(&mut n), [], "the push brings the next page");
        }
        push().for_each(|page| n.step(page));
        assert_eq!(table_asked(&mut n), [(0, after)], "the answer ended");

        // That request is lost. Each batch with a push asks one time again.
        for _ in 0..2 {
            push().chain(push()).for_each(|page| n.step(page));
            assert_eq!(table_asked(&mut n), [(0, after)], "a push is the retry");
            assert_eq!(n.hard_state().chosen_index, None);
        }
        table_answer((0, 9), table, after).for_each(|page| n.step(page));
        assert_eq!(n.hard_state().chosen_index, Some(Slot(8)));
        assert_eq!(n.replica().journal().clients, state_of(answer + 2).clients);

        // A follower pulls at the next beat, so a copy of a page asks nothing.
        push().for_each(|page| follower.step(page));
        assert_eq!(table_asked(&mut follower), [(0, after)]);
        push().for_each(|page| follower.step(page));
        assert_eq!(table_asked(&mut follower), []);
    }
}

/// Two peers push at different trim points, and every request is lost. The
/// leader keeps the higher point while its peer pushes, and gives it up once
/// that peer is lost: then it asks the peer that is left.
#[test]
fn a_leader_keeps_a_pushed_trim_point_while_its_peer_lives() {
    use crate::contract::limits::TABLE_PAGE;
    let table = (TABLE_PAGE as u64 + 2, TABLE_PAGE);
    let after = Some(TABLE_PAGE as u64 + 1);
    let patience = Limits::DEFAULT.table_patience;
    let [mut n, _] = a_leader_and_a_follower_that_asked();
    let mut push = |peers: &[(u64, u64)]| {
        for peer in peers {
            table_answer(*peer, table, None).for_each(|page| n.step(page));
        }
        table_asked(&mut n)
    };
    assert_eq!(push(&[(0, 9)]), [(0, after)]);
    for _ in 0..2 * patience {
        assert_eq!(push(&[(0, 9), (2, 7)]), [(0, after)], "node 0 lives");
    }
    // The last push of node 2 above counts as the first answer.
    for _ in 2..patience {
        assert_eq!(push(&[(2, 7)]), [], "a lower point asks nothing");
    }
    assert_eq!(push(&[(2, 7)]), [(2, None)], "the point 9 is given up");
}

/// A trim point whose page holds more than `TABLE_PAGE` rows comes from no
/// correct peer: the node ignores it whole.
#[test]
fn a_trim_point_page_past_the_ceiling_is_ignored() {
    use crate::contract::limits::TABLE_PAGE;
    use crate::journal::state::{Executed, JournalState, Outcome};
    use crate::journal::{ClientId, RequestId};
    let mut state = JournalState::default();
    for c in 1..=TABLE_PAGE as u64 + 1 {
        state.clients.insert(
            ClientId(c),
            Executed {
                id: RequestId(c),
                outcome: Outcome::Accepted {
                    seq: Seq(c),
                    count: 1,
                },
            },
        );
    }
    let mut n = node(1, &[0, 1, 2]);
    let _ = n.catch_up_request(Slot(0));
    let _ = drain(&mut n);
    n.step(Message::TrimmedTo {
        from: NodeId(0),
        point: Slot(6),
        state: state.clone(),
        start: None,
        next: None,
    });
    assert_eq!(n.hard_state().chosen_index, None, "no jump");
    assert!(drain(&mut n).is_empty(), "nothing answers it");

    // A page of exactly the ceiling is taken.
    state.clients.pop_last();
    n.step(Message::TrimmedTo {
        from: NodeId(0),
        point: Slot(6),
        state,
        start: None,
        next: None,
    });
    assert_eq!(
        n.hard_state().chosen_index,
        Some(Slot(5)),
        "a full page jumps"
    );
}

#[test]
fn a_trim_point_jump_moves_the_prefix_and_never_the_promise() {
    // A node that missed a trimmed prefix learns the trim point 6: it jumps
    // its chosen prefix to 5, raises its floor to 6, and keeps its promise
    // (#180's rule).
    let mut n = node(1, &[0, 1, 2]);
    assert_eq!(n.hard_state().chosen_index, None);
    let promised = n.hard_state().max_promised_ballot;

    // A trim point is taken only as the answer to a request.
    let _ = n.catch_up_request(Slot(0));
    n.step(Message::TrimmedTo {
        from: NodeId(0),
        point: Slot(6),
        state: crate::journal::JournalState {
            leader: Some(LeaderUuid(7)),
            term: 1,
            next_seq: Seq(4),
            first_seq: Seq(2),
            clients: std::collections::BTreeMap::default(),
        },
        start: None,
        next: None,
    });
    assert_eq!(
        n.hard_state().chosen_index,
        Some(Slot(5)),
        "jumped to one below the trim point"
    );
    assert_eq!(n.learned().floor(), Slot(6), "the floor is the point");
    assert_eq!(
        n.acceptor().first_slot(),
        Slot(0),
        "one learner's floor drops no vote"
    );
    assert_eq!(
        n.hard_state().max_promised_ballot,
        promised,
        "a trim-point jump never moves the promise"
    );
    assert_eq!(
        n.replica().journal().next_seq,
        Seq(4),
        "the journal state below the point is adopted"
    );

    let r = n.ready();
    assert!(
        r.writes().iter().any(|w| matches!(
            w,
            WriteOp::TrimmedTo { point, .. } if *point == Slot(6)
        )),
        "the jump surfaced a durable WriteOp::TrimmedTo"
    );
    assert!(
        r.committed().is_empty(),
        "a jump walks nothing: the slots below the point are gone"
    );
    r.advance();

    // A stale point at or below our floor is ignored.
    n.step(Message::TrimmedTo {
        from: NodeId(0),
        point: Slot(4),
        state: crate::journal::JournalState::default(),
        start: None,
        next: None,
    });
    assert_eq!(n.hard_state().chosen_index, Some(Slot(5)));
    assert_eq!(n.learned().floor(), Slot(6));
}

/// A trim-point jump must re-drive the contiguous walk: a `Commit` learned
/// out of order can already sit in `chosen` just above the point, and
/// without the walk the node freezes at `point - 1` forever — catch-up loops
/// (`mark_chosen`'s already-chosen early return never re-drives either), and
/// if the node later leads, its read fence sits above its prefix so no read
/// ever confirms.
#[test]
fn a_trim_point_jump_advances_over_an_out_of_order_chosen_slot() {
    let mut x = node(0, &[0, 1, 2]);

    // Slot 10 arrives out of order (reordered/duplicated `Commit`): chosen,
    // but far above the (empty) contiguous prefix.
    x.step(commit(2, ballot(3, 2), 10, ucmd(1, 1, 0xAA)));
    let _ = drain(&mut x);
    assert_eq!(x.hard_state().chosen_index, None, "nothing contiguous yet");
    assert!(x.replica.is_chosen(Slot(10)));

    // A peer answers the below-floor catch-up with its trim point 10.
    // A trim point is taken only as the answer to a request.
    let _ = x.catch_up_request(Slot(0));
    x.step(Message::TrimmedTo {
        from: NodeId(2),
        point: Slot(10),
        state: crate::journal::JournalState::default(),
        start: None,
        next: None,
    });
    let _ = drain(&mut x);

    assert_eq!(
        x.hard_state().chosen_index,
        Some(Slot(10)),
        "the walk resumed over the out-of-order chosen slot at the point"
    );
    assert_eq!(
        x.replica().chosen_gap(),
        None,
        "no stranded chosen slot survives the jump"
    );
}

/// A follower behind the beats pulls from the beat's sender, and once its
/// pulls at one chosen index outlast the fallback it asks the whole pool;
/// a beat with no gap starts the count over.
#[test]
fn a_stalled_pull_asks_the_whole_pool_after_the_fallback() {
    let mut n = node(1, &[0, 1, 2]);
    n.set_election_timeout(1);
    let beat = |commit: Option<Slot>| Message::Heartbeat {
        from: NodeId(0),
        ballot: ballot(1, 0),
        commit,
        config: None,
        fence: None,
        gc_floor: None,
        floor: Slot(0),
        beat: 0,
    };
    let pulls = |n: &mut ColocatedNode, commit: Option<Slot>| -> Vec<NodeId> {
        n.step(beat(commit));
        drain(n)
            .into_iter()
            .filter(|(_, m)| matches!(m, Message::CatchUpRequest { .. }))
            .map(|(to, _)| to)
            .collect()
    };
    for _ in 0..crate::node::PULL_FALLBACK_BEATS {
        assert_eq!(pulls(&mut n, Some(Slot(5))), vec![NodeId(0)]);
    }
    let all = pulls(&mut n, Some(Slot(5)));
    assert!(all.len() > 1, "the whole pool is asked: {all:?}");
    // A beat with no gap resets the count: the next pulls ask the sender.
    assert_eq!(pulls(&mut n, None), Vec::new());
    for _ in 0..crate::node::PULL_FALLBACK_BEATS {
        assert_eq!(pulls(&mut n, Some(Slot(5))), vec![NodeId(0)]);
    }
}

/// A leader sends copies of one beat while it waits for its disk. A follower
/// answers each one, and it reconciles its chosen prefix with the first alone,
/// whether it is behind the leader or ahead of it.
#[test]
fn a_copy_of_a_beat_is_answered_and_asks_for_no_catch_up() {
    let mut nodes = cluster_with_three_chosen();
    let n = &mut nodes[1];
    let b = n.hard_state().max_promised_ballot;
    let mut answers = |commit: u64, number: u64| {
        let mut message = beat(0, b).commit(Some(Slot(commit)));
        if let Message::Heartbeat { beat, .. } = &mut message {
            *beat = number;
        }
        n.step(message);
        let sent = drain(n);
        let count = |f: fn(&Message) -> bool| sent.iter().filter(|(_, m)| f(m)).count();
        (
            count(|m| matches!(m, Message::HeartbeatAck { .. })),
            count(|m| {
                matches!(
                    m,
                    Message::CatchUpRequest { .. } | Message::CatchUpResponse { .. }
                )
            }),
        )
    };
    for (number, commit) in [(100, 0), (101, 5)] {
        assert_eq!(answers(commit, number), (1, 1), "the beat {number}");
        assert_eq!(answers(commit, number), (1, 0), "its copy");
    }
    assert_eq!(answers(5, 102), (1, 1), "the next beat");
}

/// A follower pulls at most once in one batch: the beats that queued while
/// its disk was slow come in one batch, and only the first one pulls. The
/// first beat of the next batch is the retry.
#[test]
fn a_follower_pulls_once_for_the_beats_of_one_batch() {
    let mut n = node(1, &[0, 1, 2]);
    let pulls = |sent: Vec<(NodeId, Message)>| {
        sent.iter()
            .filter(|(_, m)| matches!(m, Message::CatchUpRequest { .. }))
            .count()
    };
    let numbered = |number: u64| {
        let mut message = beat(0, ballot(1, 0)).commit(Some(Slot(5)));
        if let Message::Heartbeat { beat, .. } = &mut message {
            *beat = number;
        }
        message
    };
    for number in 1..=4 {
        n.step(numbered(number));
    }
    assert_eq!(pulls(drain(&mut n)), 1, "one pull for the batch");
    n.step(numbered(5));
    assert_eq!(pulls(drain(&mut n)), 1, "the next batch retries");
}

/// The pull count belongs to one chosen index: a follower that learns a slot
/// between two pulls starts the count over and keeps asking the sender.
#[test]
fn a_pull_at_a_new_chosen_index_starts_the_count_over() {
    let mut n = node(1, &[0, 1, 2]);
    n.set_election_timeout(1);
    let pulls = |n: &mut ColocatedNode| -> Vec<NodeId> {
        n.step(beat(0, ballot(1, 0)).commit(Some(Slot(5))));
        drain(n)
            .into_iter()
            .filter(|(_, m)| matches!(m, Message::CatchUpRequest { .. }))
            .map(|(to, _)| to)
            .collect()
    };
    for _ in 0..crate::node::PULL_FALLBACK_BEATS {
        assert_eq!(pulls(&mut n), vec![NodeId(0)]);
    }
    n.step(commit(0, ballot(1, 0), 0, ucmd(7, 7, 1)));
    let _ = drain(&mut n);
    assert_eq!(n.hard_state().chosen_index, Some(Slot(0)));
    for _ in 0..crate::node::PULL_FALLBACK_BEATS {
        assert_eq!(pulls(&mut n), vec![NodeId(0)], "the count started over");
    }
    assert!(pulls(&mut n).len() > 1, "the fallback still comes");
}

/// A follower ahead of a beat replays what the sender misses, from one past
/// the sender's chosen index; a beat at its own chosen index asks nothing.
#[test]
fn a_follower_ahead_replays_from_past_the_beat_s_commit() {
    let mut nodes = cluster_with_three_chosen();
    let replay = |n: &mut ColocatedNode, commit: Option<Slot>| -> Vec<Slot> {
        n.step(beat(0, n.hard_state().max_promised_ballot).commit(commit));
        drain(n)
            .into_iter()
            .filter_map(|(_, m)| match m {
                Message::CatchUpResponse { entries, .. } => Some(entries.into_keys()),
                _ => None,
            })
            .flatten()
            .collect()
    };
    assert_eq!(replay(&mut nodes[1], Some(Slot(0))), vec![Slot(1), Slot(2)]);
    nodes[1].step(beat(0, nodes[1].hard_state().max_promised_ballot).commit(Some(Slot(2))));
    assert!(
        !drain(&mut nodes[1]).iter().any(|(_, m)| matches!(
            m,
            Message::CatchUpResponse { .. } | Message::TrimmedTo { .. }
        )),
        "a beat at the follower's own chosen index asks no replay"
    );
}

/// A trim-point jump during a campaign moves the floor past a slot that a
/// promise reported faulty: the won leadership's repair probe leaves that
/// slot out, so a late promise that holds the slot decides nothing below
/// the floor.
#[test]
fn a_jump_during_a_campaign_keeps_its_slot_out_of_the_repair_probe() {
    let mut c = node(0, &[0, 1, 2, 3, 4]);
    campaign(&mut c);
    let b = c.ballot;
    let _ = drain(&mut c);
    c.step(promise(1, b).faulty(BTreeMap::from([(Slot(0), ballot(1, 4))])));
    let _ = c.catch_up_request(Slot(0));
    c.step(Message::TrimmedTo {
        from: NodeId(4),
        point: Slot(1),
        state: crate::journal::JournalState::default(),
        start: None,
        next: None,
    });
    assert_eq!(c.settled_floor(), Slot(1));
    c.step(promise(2, b));
    assert!(c.is_leader(), "promises of 0, 1 and 2 elect node 0");
    assert!(
        c.proposer().probe().is_none(),
        "the only faulty slot lies below the floor: nothing is blocked"
    );
    assert_eq!(c.counters().blocked_repairs, 0);
    c.step(promise(3, b).accepted(BTreeMap::from([(Slot(0), (ballot(1, 4), Command::Noop))])));
    assert!(c.is_leader());
    assert!(c.proposer().probe().is_none());
}

/// A compaction during a campaign moves the floor past a slot that a
/// promise reported faulty: the candidate learns the slots chosen at a
/// lower ballot, one of them a decided `Truncate`, and the won
/// leadership's repair probe leaves the slot out.
#[test]
fn a_compaction_during_a_campaign_keeps_its_slot_out_of_the_repair_probe() {
    let mut c = node(4, &[0, 1, 2, 3, 4]);
    campaign(&mut c);
    let b = c.ballot;
    let low = ballot(b.round, 1);
    assert!(low < b);
    let _ = drain(&mut c);
    c.step(promise(1, b).faulty(BTreeMap::from([(Slot(1), low)])));
    let commands = [
        crate::test_support::control_command(Control::SetLeader {
            new: Some(LeaderUuid(1)),
            old: None,
        }),
        crate::test_support::write_command(Entry {
            leader: LeaderUuid(1),
            seq: Seq(0),
            records: vec![val(0)],
        }),
        crate::test_support::write_command(Entry {
            leader: LeaderUuid(1),
            seq: Seq(1),
            records: vec![val(1)],
        }),
        crate::test_support::control_command(Control::Truncate {
            leader: LeaderUuid(1),
            up_to: Seq(1),
            seen: Seq(u64::MAX),
        }),
    ];
    for (slot, command) in (0u64..).zip(commands.iter().cloned()) {
        c.step(Message::Commit {
            from: Party::Node(NodeId(1)),
            ballot: low,
            slot: Slot(slot),
            command,
        });
    }
    assert_eq!(c.role, NodeRole::Candidate, "the campaign is still open");
    assert!(c.settled_floor() >= Slot(2));
    // Node 2 is in the quorum that chose the commands at `low`: its promise
    // reports its votes above the candidate's floor (a learn writes no
    // vote, so the candidate's own log holds none there).
    c.step(
        promise(2, b).accepted(
            (2usize..4)
                .map(|slot| (Slot(slot as u64), (low, commands[slot].clone())))
                .collect(),
        ),
    );
    assert!(c.is_leader(), "promises of 4, 1 and 2 elect node 4");
    assert!(
        c.proposer().probe().is_none(),
        "the only faulty slot lies below the floor: nothing is blocked"
    );
    c.step(promise(3, b).accepted(BTreeMap::from([(Slot(1), (low, Command::Noop))])));
    assert!(c.is_leader());
    assert!(c.proposer().probe().is_none());
}

/// A replay page stops at the byte budget of its server
/// (`Limits::page_bytes`): one entry per page when the budget holds one,
/// and the first entry always crosses, even above the budget. The entries
/// that a budget cut off follow in the next page of the same answer, and
/// only the last page ends it.
#[test]
fn a_replay_page_stops_at_its_byte_budget() {
    use crate::types::Weigh;
    let weight = crate::test_support::write_command(entry(1, 1, 10)).weight();
    let replay_under = |page_bytes: u64| -> Vec<(Vec<u64>, bool)> {
        let limits = Limits {
            page_bytes,
            ..Limits::DEFAULT
        };
        let mut nodes: [ColocatedNode; 3] =
            std::array::from_fn(|i| limited_node(i as u64, &[0, 1, 2], limits));
        make_leader(&mut nodes, 0);
        for (seq, b) in [(1u64, 10u8), (2, 20), (3, 30)] {
            let _ = nodes[0].propose_entry(entry(1, seq, b));
            pump(&mut nodes, 0);
        }
        let n = &mut nodes[1];
        n.step(beat(0, n.hard_state().max_promised_ballot).commit(Some(Slot(0))));
        drain(n)
            .into_iter()
            .filter_map(|(_, m)| match m {
                Message::CatchUpResponse { entries, ends, .. } => {
                    assert!(
                        ends.is_none_or(|from| from == Slot(1)),
                        "a push names its first slot"
                    );
                    Some((entries.into_keys().map(|s| s.0).collect(), ends.is_some()))
                }
                _ => None,
            })
            .collect()
    };
    let one = vec![(vec![1, 2], true)];
    let two = vec![(vec![1], false), (vec![2], true)];
    assert_eq!(replay_under(u64::MAX), one);
    assert_eq!(replay_under(2 * weight), one);
    assert_eq!(replay_under(2 * weight - 1), two, "one byte short");
    assert_eq!(replay_under(1), two, "the first entry crosses");
}

/// Three nodes under `limits`: node 0 leads, and node 1 heard nothing of the
/// `slots` that the two others chose, each a write of one record of `bytes`.
fn backlog(limits: Limits, slots: u64, bytes: usize) -> [ColocatedNode; 3] {
    let mut nodes: [ColocatedNode; 3] =
        std::array::from_fn(|i| limited_node(i as u64, &[0, 1, 2], limits));
    make_leader(&mut nodes, 0);
    for seq in 1..=slots {
        let _ = nodes[0].propose_entry(Entry {
            records: vec![vec![1; bytes].into()],
            ..entry(1, seq, 1)
        });
        let [leader, _, voter] = &mut nodes;
        for _ in 0..4 {
            for (to, m) in drain(leader) {
                if to == NodeId(2) {
                    voter.step(m);
                }
            }
            for (to, m) in drain(voter) {
                if to == NodeId(0) {
                    leader.step(m);
                }
            }
        }
    }
    nodes
}

/// One answer is bounded in three ways: its slots, its pages and its bytes.
/// Its pages follow one another, and only the last one ends it.
#[test]
fn an_answer_is_bounded_in_slots_pages_and_bytes() {
    use crate::contract::limits::{CATCHUP_ANSWER, CATCHUP_ANSWER_BYTES, CATCHUP_BATCH};
    let sizes = |page_bytes: u64, bytes: usize| -> Vec<usize> {
        let limits = Limits {
            page_bytes,
            ..Limits::DEFAULT
        };
        let mut nodes = backlog(limits, CATCHUP_BATCH as u64 + 10, bytes);
        nodes[0].step(Message::CatchUpRequest {
            from: NodeId(1),
            from_slot: Slot(0),
            table_from: None,
        });
        let pages: Vec<(Vec<u64>, bool)> = drain(&mut nodes[0])
            .into_iter()
            .filter_map(|(_, m)| match m {
                Message::CatchUpResponse { entries, ends, .. } => {
                    assert!(
                        ends.is_none_or(|from| from == Slot(0)),
                        "it names the request"
                    );
                    Some((entries.into_keys().map(|s| s.0).collect(), ends.is_some()))
                }
                _ => None,
            })
            .collect();
        let slots: Vec<u64> = pages.iter().flat_map(|(slots, _)| slots.clone()).collect();
        assert_eq!(slots, (0..slots.len() as u64).collect::<Vec<_>>());
        let ends: Vec<bool> = pages.iter().map(|(_, last)| *last).collect();
        assert_eq!(ends.iter().filter(|last| **last).count(), 1);
        assert_eq!(ends.last(), Some(&true));
        pages.into_iter().map(|(slots, _)| slots.len()).collect()
    };
    assert_eq!(sizes(1, 8), vec![1; CATCHUP_ANSWER], "the pages");
    let mut slots = vec![3; CATCHUP_BATCH / 3];
    slots.push(CATCHUP_BATCH % 3);
    assert_eq!(sizes(3 * 8, 8), slots, "the slots");
    assert_eq!(sizes(u64::MAX, 8), vec![CATCHUP_BATCH], "one page of all");
    // Four page budgets fit in the bytes of an answer, and one that is a byte
    // larger fits three times.
    let quarter = CATCHUP_ANSWER_BYTES / 4;
    let record = usize::try_from(quarter).expect("a record size");
    assert_eq!(sizes(quarter, record), vec![1; 4], "the bytes");
    assert_eq!(sizes(quarter + 1, record), vec![1; 4 - 1], "the bytes");
}

/// A long backlog under a small byte budget drains a full answer for each
/// request, not one small page: the round trips do not grow with the size of
/// a page (#2189 (a move waits for a slow catch-up)).
#[test]
fn a_backlog_of_small_pages_takes_one_request_for_each_answer() {
    use crate::contract::limits::CATCHUP_ANSWER;
    let limits = Limits {
        page_bytes: 1,
        ..Limits::DEFAULT
    };
    let answers = 4;
    let slots = (CATCHUP_ANSWER * answers) as u64;
    let mut nodes = backlog(limits, slots, 1);
    let last = nodes[0].replica.chosen_index();
    assert!(last >= Some(Slot(slots - 1)), "the backlog is chosen");
    let [leader, behind, _] = &mut nodes;
    behind.step(beat(0, behind.hard_state().max_promised_ballot).commit(last));
    let mut requests = 0;
    while behind.replica.chosen_index() < last {
        let asked = drain(behind);
        assert!(!asked.is_empty(), "the learner stalls behind the beat");
        for (_, m) in asked {
            if matches!(m, Message::CatchUpRequest { .. }) {
                requests += 1;
                leader.step(m);
            }
        }
        for (to, m) in drain(leader) {
            if to == NodeId(1) {
                behind.step(m);
            }
        }
    }
    assert!(
        requests <= answers + 1,
        "{requests} requests for {answers} answers"
    );
}

/// The commit of the beats in the tests of one long backlog.
const TOLD: Slot = Slot(255);

/// The beat `number` of node 0, which tells of [`TOLD`].
fn told(n: &mut ColocatedNode, number: u64) -> Vec<Slot> {
    let mut message = beat(0, n.hard_state().max_promised_ballot).commit(Some(TOLD));
    if let Message::Heartbeat { beat, .. } = &mut message {
        *beat = number;
    }
    n.step(message);
    asked_from(n)
}

/// The slots that the requests of `n` ask from.
fn asked_from(n: &mut ColocatedNode) -> Vec<Slot> {
    drain(n)
        .into_iter()
        .filter_map(|(_, m)| match m {
            Message::CatchUpRequest { from_slot, .. } => Some(from_slot),
            _ => None,
        })
        .collect()
}

/// The one-slot pages of the answer to a request from `from`, as node 0
/// sends them.
fn small_pages(from: Slot) -> Vec<Message> {
    use crate::contract::limits::CATCHUP_ANSWER;
    let slots = from.0..(from.0 + CATCHUP_ANSWER as u64).min(TOLD.0 + 1);
    let end = slots.end - 1;
    slots
        .map(|slot| Message::CatchUpResponse {
            from: NodeId(0),
            entries: BTreeMap::from([(Slot(slot), (ballot(7, 0), crate::journal::Command::Noop))]),
            ends: (slot == end).then_some(from),
        })
        .collect()
}

/// Only the end of an answer asks for more, and a request from another place
/// inside an answer (a stalled repair, a campaign) opens no second chain: the
/// answers in flight then overlap, and only the end of the newest one asks
/// (#2189).
#[test]
fn overlapping_answers_keep_one_chain_of_requests() {
    let mut n = node(1, &[0, 1, 2]);
    let mut wire: std::collections::VecDeque<Message> = std::collections::VecDeque::new();
    let mut pulls = told(&mut n, 1);
    let (mut others, mut taken, mut chained) = (0, 0, 0);
    loop {
        for from in pulls.drain(..) {
            wire.extend(small_pages(from));
        }
        let Some(page) = wire.pop_front() else { break };
        n.step(page);
        taken += 1;
        pulls = asked_from(&mut n);
        chained += pulls.len();
        // Five more requests, each inside an answer.
        if others < 5 && taken % 36 == 0 {
            others += 1;
            let from = n.first_unchosen();
            let _ = n.catch_up_request(from);
            pulls.push(from);
        }
    }
    assert_eq!(n.replica.chosen_index(), Some(TOLD), "the backlog drains");
    assert_eq!(others, 5, "the requests landed inside the answers");
    let answers = 256 / crate::contract::limits::CATCHUP_ANSWER;
    assert!(
        chained <= answers,
        "{chained} requests for {answers} answers"
    );
}

/// Node 1 of [`backlog`] drains 640 one-slot pages over a slow link: a page
/// takes 5 ms, and node 0 beats each 50 ms, so three beats land inside
/// each answer. The time that it takes, and the pages that its peers send.
/// With `dead` the requests to node 0 are lost, and only its beats arrive.
fn drain_over_a_slow_link(dead: bool) -> (u64, u64) {
    const SLOTS: u64 = 640;
    let limits = Limits {
        page_bytes: 1,
        ..Limits::DEFAULT
    };
    let mut nodes = backlog(limits, SLOTS, 1);
    let last = Some(Slot(SLOTS - 1));
    assert!(nodes[2].replica.chosen_index() >= last, "a peer holds all");
    nodes[1].set_election_timeout(10);
    // The messages on their way to each node, by time and order of sending.
    let mut wire: BTreeMap<(u64, u64), (usize, Message)> = BTreeMap::new();
    let mut free = [0; 3];
    let (mut sent, mut pages) = (0, 0);
    for number in 1..=600 {
        let mut message = beat(0, nodes[0].hard_state().max_promised_ballot).commit(last);
        if let Message::Heartbeat { beat, .. } = &mut message {
            *beat = number;
        }
        sent += 1;
        wire.insert((number * 50, sent), (1, message));
    }
    while let Some(((now, _), (to, message))) = wire.pop_first() {
        nodes[to].step(message);
        if nodes[1].replica.chosen_index() >= last {
            return (now, pages);
        }
        for (receiver, message) in drain(&mut nodes[to]) {
            let at = match message {
                Message::CatchUpRequest { .. } if to == 1 => {
                    if dead && receiver == NodeId(0) {
                        continue;
                    }
                    now + 1
                }
                Message::CatchUpResponse { .. } if receiver == NodeId(1) => {
                    pages += 1;
                    free[to] = now.max(free[to]) + 5;
                    free[to] + 1
                }
                _ => continue,
            };
            sent += 1;
            let receiver = usize::try_from(receiver.0).expect("a node");
            wire.insert((at, sent), (receiver, message));
        }
    }
    unreachable!("node 1 never drains")
}

/// A beat that lands inside an answer asks for nothing, so no page crosses
/// two times, and the backlog drains at the pace of the link (#2189). It is
/// so too when the pool answers for a leader that no request reaches (#641):
/// the beats of that leader do not end the chain of the peer that answers.
#[test]
fn a_beat_inside_an_answer_asks_for_nothing() {
    let (time, pages) = drain_over_a_slow_link(false);
    assert_eq!(pages, 640, "each page crosses one time");
    assert!(time < 640 * 5 + 200, "it took {time} ms");
    let (time, pages) = drain_over_a_slow_link(true);
    assert_eq!(pages, 640, "each page crosses one time");
    // The fallback to the pool waits for more than one election timeout.
    assert!(time < 640 * 5 + 200 + 11 * 50, "it took {time} ms");
}

/// A lost page of an answer costs one request: its end asks again from the
/// lost page at once. A lost first page waits for the next beat, and the
/// answer to that beat goes on past all the slots that the learner held.
#[test]
fn a_lost_page_costs_one_request_or_one_beat() {
    let without = |n: &mut ColocatedNode, from: Slot, lost: usize| -> Vec<Slot> {
        for (at, page) in small_pages(from).into_iter().enumerate() {
            if at != lost {
                n.step(page);
            }
        }
        asked_from(n)
    };
    let mut n = node(1, &[0, 1, 2]);
    assert_eq!(told(&mut n, 1), vec![Slot(0)], "the beat pulls");
    assert_eq!(without(&mut n, Slot(0), 5), vec![Slot(5)], "the lost page");

    let mut n = node(1, &[0, 1, 2]);
    assert_eq!(told(&mut n, 1), vec![Slot(0)], "the beat pulls");
    assert!(without(&mut n, Slot(0), 0).is_empty(), "nothing moved");
    assert_eq!(told(&mut n, 2), vec![Slot(0)], "the next beat pulls");
    assert_eq!(
        without(&mut n, Slot(0), usize::MAX),
        vec![Slot(32)],
        "its answer goes on, though its last page moved nothing"
    );
}

/// A node behind a beat's commit asks for the next page as soon as a page
/// moves its prefix, from the same peer: a long backlog drains at the pace
/// of the answers, not one page per beat (#2178). A copy of a page, a page
/// that answers no request for a next page, and a page that reaches what
/// the beat told of ask nothing; the next beat pulls again, as the retry of
/// a lost answer.
#[test]
fn a_page_below_the_beat_asks_for_the_next_page_at_once() {
    let mut n = node(1, &[0, 1, 2]);
    let b = n.hard_state().max_promised_ballot;
    let page = |slots: std::ops::Range<u64>| -> BTreeMap<Slot, (Ballot, Command)> {
        slots
            .map(|s| (Slot(s), (ballot(7, 0), crate::journal::Command::Noop)))
            .collect()
    };
    let asked = |n: &mut ColocatedNode| -> Vec<(NodeId, Slot)> {
        drain(n)
            .into_iter()
            .filter_map(|(to, m)| match m {
                Message::CatchUpRequest { from_slot, .. } => Some((to, from_slot)),
                _ => None,
            })
            .collect()
    };
    let mut message = beat(0, b).commit(Some(Slot(9)));
    if let Message::Heartbeat { beat, .. } = &mut message {
        *beat = 1;
    }
    n.step(message);
    assert_eq!(asked(&mut n), vec![(NodeId(0), Slot(0))], "the beat pulls");

    let answer = |n: &mut ColocatedNode, slots: std::ops::Range<u64>| {
        let ends = Some(Slot(slots.start));
        n.step(Message::CatchUpResponse {
            from: NodeId(0),
            entries: page(slots),
            ends,
        });
    };
    answer(&mut n, 0..3);
    assert_eq!(
        asked(&mut n),
        vec![(NodeId(0), Slot(3))],
        "a page below the beat asks for the next one at once"
    );
    answer(&mut n, 0..3);
    assert!(
        asked(&mut n).is_empty(),
        "a copy answers no request for a next page and asks nothing"
    );
    answer(&mut n, 3..6);
    assert_eq!(
        asked(&mut n),
        vec![(NodeId(0), Slot(6))],
        "the chain goes on"
    );
    answer(&mut n, 7..8);
    assert!(
        asked(&mut n).is_empty(),
        "a page that moves no index asks nothing"
    );
    n.step(Message::CatchUpResponse {
        from: NodeId(2),
        entries: page(5..7),
        ends: Some(Slot(5)),
    });
    assert!(
        asked(&mut n).is_empty(),
        "a page that moves the index but answers no request for a next page asks nothing"
    );
    answer(&mut n, 6..9);
    assert_eq!(
        asked(&mut n),
        vec![(NodeId(0), Slot(9))],
        "the answer of the open request goes on past what the other pages taught"
    );
    for (number, pulled) in [(2, vec![]), (3, vec![(NodeId(0), Slot(9))])] {
        let mut message = beat(0, b).commit(Some(Slot(9)));
        if let Message::Heartbeat { beat, .. } = &mut message {
            *beat = number;
        }
        n.step(message);
        assert_eq!(
            asked(&mut n),
            pulled,
            "the first beat waits for the answer, and the next one pulls"
        );
    }
    answer(&mut n, 0..3);
    assert!(
        asked(&mut n).is_empty(),
        "with no request for a next page open, a copy moves nothing and asks nothing"
    );
    answer(&mut n, 9..10);
    assert!(
        asked(&mut n).is_empty(),
        "a page that reaches the beat's commit asks nothing"
    );
    assert_eq!(n.replica.chosen_index(), Some(Slot(9)));
}

/// The second beat ends the wait for the answer of a request for a next page:
/// when that answer is lost and other pages move the prefix past it, the page
/// that answers the beat's pull asks for the next one again (#2178).
#[test]
fn a_beat_ends_the_wait_for_a_lost_next_page() {
    let mut n = node(1, &[0, 1, 2]);
    let b = n.hard_state().max_promised_ballot;
    let page = |slots: std::ops::Range<u64>| -> BTreeMap<Slot, (Ballot, Command)> {
        slots
            .map(|s| (Slot(s), (ballot(7, 0), crate::journal::Command::Noop)))
            .collect()
    };
    let asked = |n: &mut ColocatedNode| -> Vec<(NodeId, Slot)> {
        drain(n)
            .into_iter()
            .filter_map(|(to, m)| match m {
                Message::CatchUpRequest { from_slot, .. } => Some((to, from_slot)),
                _ => None,
            })
            .collect()
    };
    let beat_number = |number: u64| {
        let mut message = beat(0, b).commit(Some(Slot(20)));
        if let Message::Heartbeat { beat, .. } = &mut message {
            *beat = number;
        }
        message
    };
    n.step(beat_number(1));
    assert_eq!(asked(&mut n), vec![(NodeId(0), Slot(0))], "the beat pulls");
    n.step(Message::CatchUpResponse {
        from: NodeId(0),
        entries: page(0..3),
        ends: Some(Slot(0)),
    });
    assert_eq!(asked(&mut n), vec![(NodeId(0), Slot(3))], "the chain opens");
    // The answer from 3 is lost; a page of another peer, an answer to an
    // older request, moves the prefix.
    n.step(Message::CatchUpResponse {
        from: NodeId(2),
        entries: page(2..6),
        ends: Some(Slot(2)),
    });
    assert!(
        asked(&mut n).is_empty(),
        "it answers no request for a next page"
    );
    n.step(beat_number(2));
    assert!(asked(&mut n).is_empty(), "the answer can still come");
    n.step(beat_number(3));
    assert_eq!(
        asked(&mut n),
        vec![(NodeId(0), Slot(6))],
        "the next beat pulls again"
    );
    n.step(Message::CatchUpResponse {
        from: NodeId(0),
        entries: page(6..9),
        ends: Some(Slot(6)),
    });
    assert_eq!(
        asked(&mut n),
        vec![(NodeId(0), Slot(9))],
        "the answer of the beat's pull asks for the next page again"
    );
}

/// The answer to the newest request goes on, also when the learner got its
/// slots by another way meanwhile and the answer moves nothing (#2178).
#[test]
fn an_answer_that_moves_nothing_still_goes_on() {
    let mut n = node(1, &[0, 1, 2]);
    let b = n.hard_state().max_promised_ballot;
    let page = |slots: std::ops::Range<u64>| -> BTreeMap<Slot, (Ballot, Command)> {
        slots
            .map(|s| (Slot(s), (ballot(7, 0), crate::journal::Command::Noop)))
            .collect()
    };
    let asked = |n: &mut ColocatedNode| -> Vec<(NodeId, Slot)> {
        drain(n)
            .into_iter()
            .filter_map(|(to, m)| match m {
                Message::CatchUpRequest { from_slot, .. } => Some((to, from_slot)),
                _ => None,
            })
            .collect()
    };
    let mut message = beat(0, b).commit(Some(Slot(20)));
    if let Message::Heartbeat { beat, .. } = &mut message {
        *beat = 1;
    }
    n.step(message);
    assert_eq!(asked(&mut n), vec![(NodeId(0), Slot(0))], "the beat pulls");
    let answer = |n: &mut ColocatedNode, from: u64, slots: std::ops::Range<u64>| {
        let ends = Some(Slot(slots.start));
        n.step(Message::CatchUpResponse {
            from: NodeId(from),
            entries: page(slots),
            ends,
        });
    };
    answer(&mut n, 0, 0..3);
    assert_eq!(asked(&mut n), vec![(NodeId(0), Slot(3))], "the chain opens");
    answer(&mut n, 2, 2..6);
    assert!(
        asked(&mut n).is_empty(),
        "it answers no request for a next page"
    );
    answer(&mut n, 0, 3..6);
    assert_eq!(
        asked(&mut n),
        vec![(NodeId(0), Slot(6))],
        "the answer of the open request moves nothing and goes on"
    );
    answer(&mut n, 2, 5..8);
    assert!(
        asked(&mut n).is_empty(),
        "the end of an older answer asks nothing, though it moves the prefix"
    );
}

/// Node 0 learns the first request of client `slot` at `slot`, and cuts its
/// log after it.
fn write_and_truncate(server: &mut ColocatedNode, slot: u64) {
    use crate::journal::{ClientAddress, ClientId, Op, Request, RequestId};
    let request = Request {
        client: ClientId(slot + 1),
        id: RequestId(1),
        reply_to: ClientAddress::default(),
        op: Op::Write(entry(1, slot, 1)),
    };
    server.step(Message::Commit {
        from: Party::Node(NodeId(2)),
        ballot: ballot(1, 2),
        slot: Slot(slot),
        command: Command::single(request),
    });
    server.compact(Slot(slot));
    let _ = drain(server);
    assert_eq!(server.learned().floor(), Slot(slot + 1), "the floor moves");
}

/// Clients truncate the journal in each round trip of a learner that is below
/// the floor. The client table takes eight round trips. The server answers it
/// at the point of the first one, so the learner jumps there, and then goes on
/// to a later point. A server that answers at its floor makes the learner start
/// again in each round trip, for ever.
#[test]
fn a_client_table_crosses_while_each_round_trip_moves_the_floor() {
    use crate::journal::ClientId;
    let limits = Limits {
        table_page: 1,
        table_answer: 1,
        ..Limits::DEFAULT
    };
    let mut server = limited_node(0, &[0, 1, 2], limits);
    let mut learner = limited_node(1, &[0, 1, 2], limits);
    (0..8).for_each(|slot| write_and_truncate(&mut server, slot));
    let mut end = 7;
    let mut points = Vec::new();
    while points.len() < 2 {
        assert!(end < 40, "the learner never jumps: {points:?}");
        // A beat asks when no answer did.
        let mut asked = drain(&mut learner);
        if asked.is_empty() {
            let need = learner.catch_up_need();
            let request = learner.catch_up_request(need);
            asked.push((NodeId(0), request));
        }
        for (_, request) in asked {
            server.step(request);
        }
        let answer = drain(&mut server);
        end += 1;
        write_and_truncate(&mut server, end);
        let floor = learner.learned().floor();
        for (_, page) in answer {
            learner.step(page);
        }
        if learner.learned().floor() > floor {
            let point = learner.learned().floor();
            let rows = learner.replica().journal().clients.into_keys();
            assert!(
                rows.eq((1..=point.0).map(ClientId)),
                "the table at {point:?}"
            );
            points.push(point);
        }
    }
    assert_eq!(points[0], Slot(8), "the point of the first answer");
    assert!(points[1] > points[0], "the learner goes on");
}
