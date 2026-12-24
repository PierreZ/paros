use super::*;

#[test]
fn leader_streams_multiple_slots_and_all_nodes_agree() {
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);

    for (seq, b) in [(1u64, 10u8), (2, 20), (3, 30)] {
        let r = nodes[0].propose_entry(entry(1, seq, b));
        assert!(
            matches!(r, ProposeResult::Accepted(_)),
            "leader admits proposal"
        );
        pump(&mut nodes, 0);
    }

    for n in &nodes {
        assert_eq!(chosen_at(n, 0), Some(val(10)));
        assert_eq!(chosen_at(n, 1), Some(val(20)));
        assert_eq!(chosen_at(n, 2), Some(val(30)));
        let listed: Vec<(Slot, Option<Value>)> = n
            .chosen_commands()
            .map(|(slot, command)| {
                (
                    slot,
                    crate::test_support::only_write(command).map(|e| e.records[0].clone()),
                )
            })
            .filter(|(_, value)| value.is_some())
            .collect();
        assert_eq!(
            listed,
            vec![
                (Slot(0), Some(val(10))),
                (Slot(1), Some(val(20))),
                (Slot(2), Some(val(30))),
            ],
            "`chosen_commands` lists every chosen write, in slot order"
        );
        let summed: u64 = n
            .acceptor()
            .records()
            .values()
            .filter_map(|(_, command)| crate::test_support::only_write(command))
            .flat_map(|entry| entry.records.iter())
            .map(|record| record.len() as u64)
            .sum();
        assert_eq!(summed, 3, "three one-byte records are retained");
        assert_eq!(
            n.retained_bytes(),
            2 * summed,
            "the retained bytes are the bytes of the votes and of the learned records"
        );
        assert_eq!(
            n.hard_state().chosen_index,
            Some(Slot(2)),
            "the contiguous prefix reached slot 2"
        );
    }
}

#[test]
fn non_leader_propose_redirects() {
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);
    // node 1 learned the leader via the election traffic.
    let r = nodes[1].propose_entry(entry(1, 1, 7));
    assert_eq!(r, ProposeResult::NotLeader(Some(NodeId(0))));
    assert!(
        drain(&mut nodes[1]).is_empty(),
        "a follower proposes nothing"
    );
}

#[test]
fn chosen_index_advances_only_over_contiguous_prefix() {
    // Learn slots 0 and 2 (gap at 1): the applied prefix stops at 0. Filling
    // slot 1 then jumps it to 2.
    let mut n = node(1, &[0, 1, 2]);
    let b = ballot(3, 0);
    n.step(commit(0, b, 0, ucmd(1, 1, 10)));
    n.step(commit(0, b, 2, ucmd(1, 3, 30)));
    assert_eq!(
        n.hard_state().chosen_index,
        Some(Slot(0)),
        "gap at slot 1 holds the prefix at slot 0"
    );
    n.step(commit(0, b, 1, ucmd(1, 2, 20)));
    assert_eq!(
        n.hard_state().chosen_index,
        Some(Slot(2)),
        "filling the gap advances the prefix to slot 2"
    );
}

/// One command per (slot, ballot) (P2b, #317): an `Accepted` at the open
/// round's own ballot that names another command is a broken invariant, not a
/// vote to ignore.
#[test]
#[should_panic(expected = "an Accepted at an open round's ballot names the round's command")]
fn accepted_fingerprint_must_match_the_inflight_command() {
    let mut n = node(0, &[0, 1, 2]);
    campaign(&mut n);
    let _ = drain(&mut n);
    let camp = n.ballot();
    n.step(promise(1, camp));
    let _ = drain(&mut n);

    let ProposeResult::Accepted(slot) = n.propose_entry(entry(4, 5, 6)) else {
        panic!("leader must admit the proposal");
    };
    let expected = command_fingerprint(n.proposer.rounds().by_slot()[&slot].command());
    n.step(Message::Accepted {
        from: NodeId(1),
        ballot: camp,
        slot,
        vhash: expected ^ 1,
    });
}

#[test]
fn restart_rebuilds_state_from_hard_state() {
    // A node that had voted for slots 0..=2 and learned slots 0..=1 chosen
    // recovers ballot, next_slot, and dedup tables on construction.
    let mut accepted = BTreeMap::new();
    accepted.insert(Slot(0), (ballot(2, 0), ucmd(1, 1, 10)));
    accepted.insert(Slot(1), (ballot(2, 0), ucmd(1, 2, 20)));
    accepted.insert(Slot(2), (ballot(2, 0), ucmd(1, 3, 30)));
    let hard_state = HardState {
        max_promised_ballot: ballot(2, 0),
        chosen_index: Some(Slot(1)),
    };
    let learned = accepted
        .range(..Slot(2))
        .map(|(s, r)| (*s, r.clone()))
        .collect();
    let storage = MemStorage {
        hard_state,
        accepted,
        learned,
        ..MemStorage::for_node(1, &[0, 1, 2])
    };
    let n = ColocatedNode::new(&storage, Limits::DEFAULT);
    assert_eq!(n.ballot(), ballot(2, 0), "resumes the promised ballot");
    assert_eq!(
        n.proposer().next_slot(),
        Slot(3),
        "next_slot is past the highest accepted slot"
    );
    assert_eq!(n.role(), NodeRole::Follower);
    // The journal fold: slot 0 and 1 are folded (refused writes, since
    // nobody owns the journal), slot 2 is not.
    assert_eq!(n.replica().folded(), Slot(2));
    assert!(matches!(
        n.replica().only_outcome_at(Slot(1)),
        Some(crate::journal::Outcome::Refused(_))
    ));
    assert_eq!(n.replica().only_outcome_at(Slot(2)), None);
}

#[test]
fn a_control_request_is_leader_only() {
    let mut nodes = cluster_with_three_chosen();
    // A follower refuses to admit a control command and redirects to the leader.
    let r = nodes[1].propose_anonymous_control(Control::Truncate {
        leader: LeaderUuid(7),
        up_to: Seq(1),
        seen: Seq(u64::MAX),
    });
    assert!(
        matches!(r, ProposeResult::NotLeader(Some(NodeId(0)))),
        "a non-leader redirects the truncate to the leader"
    );
    assert_eq!(
        nodes[1].acceptor().first_slot(),
        Slot(0),
        "no truncation on a redirect"
    );
}

#[test]
fn commit_below_floor_is_not_relearned() {
    let mut nodes = cluster_with_three_chosen();
    let n = &mut nodes[0];
    n.compact(Slot(2)); // floor -> 3
    let _ = drain(n);
    let voted = n.acceptor().record(Slot(1)).cloned();

    n.step(commit(1, ballot(1, 0), 1, ucmd(7, 7, 88)));
    assert!(
        chosen_at(n, 1).is_none(),
        "a below-floor commit is not relearned"
    );
    assert!(
        !n.learned().records().contains_key(&Slot(1)),
        "a below-floor commit records nothing below the floor"
    );
    assert_eq!(
        n.acceptor().record(Slot(1)).cloned(),
        voted,
        "a commit moves no vote"
    );
}

/// The catch-up half of the same freeze: a `Commit` for a slot already in
/// `chosen` must still re-drive the contiguous walk. Pre-fix, `mark_chosen`'s
/// early return skipped it, so a node stuck one below an already-known slot
/// looped `CatchUpRequest` forever while holding the very commit it needed.
#[test]
fn a_replayed_commit_for_a_known_slot_still_advances_the_prefix() {
    let mut x = node(0, &[0, 1, 2]);
    x.step(commit(2, ballot(3, 2), 1, ucmd(1, 1, 0xBB)));
    let _ = drain(&mut x);
    assert_eq!(
        x.hard_state().chosen_index,
        None,
        "slot 1 is above the hole at 0"
    );

    // Slot 0 arrives; the prefix advances through both.
    x.step(commit(2, ballot(3, 2), 0, ucmd(1, 0, 0xCC)));
    let _ = drain(&mut x);
    assert_eq!(x.hard_state().chosen_index, Some(Slot(1)));

    // A duplicated / catch-up-replayed commit for a known slot is a no-op for
    // state but must never wedge: the early return still re-drives the walk.
    x.step(commit(2, ballot(3, 2), 1, ucmd(1, 1, 0xBB)));
    let _ = drain(&mut x);
    assert_eq!(x.hard_state().chosen_index, Some(Slot(1)));
}

/// The driver-named column (#141's sim half): `propose_in` addresses the
/// round to the column the driver named instead of the pair rule's, and
/// the decision is judged by it — while a stray
/// column is a programmer error.
#[test]
fn a_driver_named_column_is_the_round_s_column() {
    let mut nodes: Vec<ColocatedNode> = (0..6).map(grid_node).collect();
    make_leader(&mut nodes, 0);
    // Slot 0 would go to column 0 = {0, 3}; the driver names column 2 =
    // {2, 5}, of which the leader is not a member.
    assert!(matches!(
        nodes[0].propose_in(
            crate::test_support::one(entry(1, 1, 10)),
            Some(2),
            Delegation::Auto
        ),
        ProposeResult::Accepted(Slot(0))
    ));
    let first = drain(&mut nodes[0]);
    assert_eq!(sent_to(&first, "Accept"), vec![NodeId(2), NodeId(5)]);
    assert_eq!(nodes[0].proposer.rounds().column(Slot(0)), Some(Some(2)));
    assert!(
        nodes[0].proposer.rounds().by_slot()[&Slot(0)]
            .accepted_by()
            .expect("colocated")
            .is_empty(),
        "the leader is outside the named column and casts no vote"
    );
    // A vote from outside the named column decides nothing for this round.
    let ballot = nodes[0].ballot();
    nodes[0].step(accepted(3, ballot, 0, command_fingerprint(&ucmd(1, 1, 10))));
    assert_eq!(chosen_at(&nodes[0], 0), None);
    deliver_all(&mut nodes, first);
    for n in &nodes {
        assert_eq!(chosen_at(n, 0), Some(val(10)));
    }
    // `None` is exactly `propose`: slot 1 goes to column c of its ballot,
    // {c, 3 + c}, the leader (node 0) not sending to itself.
    let c = nodes[0]
        .acceptors()
        .column_of(Slot(1), ballot.round)
        .expect("a grid names a column");
    assert!(matches!(
        nodes[0].propose_in(
            crate::test_support::one(entry(1, 2, 20)),
            None,
            Delegation::Auto
        ),
        ProposeResult::Accepted(Slot(1))
    ));
    let column: Vec<NodeId> = [c, 3 + c]
        .into_iter()
        .map(|n| NodeId(u64::try_from(n).expect("a small id")))
        .filter(|n| *n != NodeId(0))
        .collect();
    assert_eq!(sent_to(&drain(&mut nodes[0]), "Accept"), column);
}

/// A stuck round heals by a new round (`node/recover.rs`): with one
/// acceptor of its column silent, the leader re-sends nothing; after one
/// election timeout with the round open it campaigns at a fresh ballot,
/// whose Phase 1 reports the vote and re-proposes the command in the next
/// column, which decides it.
#[test]
fn a_stuck_round_heals_by_a_new_round() {
    let mut nodes: Vec<ColocatedNode> = (0..6).map(grid_node).collect();
    make_leader(&mut nodes, 0);
    let first_ballot = nodes[0].ballot();
    let c = nodes[0]
        .acceptors()
        .column_of(Slot(0), first_ballot.round)
        .expect("a grid names a column");
    let silent = NodeId(u64::try_from(c + 3).expect("a small id"));
    assert!(matches!(
        nodes[0].propose_entry(entry(1, 1, 10)),
        ProposeResult::Accepted(Slot(0))
    ));
    let first = drain(&mut nodes[0]);
    deliver_filtered(&mut nodes, first, |to, _| to != silent);
    assert_eq!(chosen_at(&nodes[0], 0), None, "the column lacks one vote");
    // The beats reach every node but the silent one, and their acks keep
    // the leader's `CheckQuorum` window.
    let beat = |nodes: &mut Vec<ColocatedNode>| {
        nodes[0].tick();
        let sent = drain(&mut nodes[0]);
        assert!(
            sent.iter().all(|(_, m)| m.kind() != "Accept"),
            "the leader never re-sends an Accept"
        );
        deliver_filtered(nodes, sent, |to, _| to != silent);
    };
    nodes[0].set_election_timeout(3);
    for _ in 0..2 {
        beat(&mut nodes);
    }
    assert!(nodes[0].is_leader(), "it waits one election timeout");
    nodes[0].tick();
    assert!(!nodes[0].is_leader(), "the stalled log opens a new round");
    assert!(nodes[0].ballot() > first_ballot);
    assert_eq!(nodes[0].counters().recover_rounds, 1);
    // The new campaign wins with the silent node still silent; the slot
    // goes to another column at the new round and is chosen there.
    let campaign = drain(&mut nodes[0]);
    deliver_filtered(&mut nodes, campaign, |to, _| to != silent);
    assert!(nodes[0].is_leader());
    nodes[0].advance_recovery();
    let recovery = drain(&mut nodes[0]);
    deliver_filtered(&mut nodes, recovery, |to, _| to != silent);
    assert_eq!(chosen_at(&nodes[0], 0), Some(val(10)));
}

/// A follower with a hole under a chosen slot asks its leader for a new
/// round after one election timeout, at the slot of the hole and the
/// ballot it follows; the leader ignores a `Recover` at another ballot or
/// below its own first unchosen slot.
#[test]
fn a_hole_sends_recover_and_the_leader_judges_it() {
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);
    let leading = nodes[0].ballot();
    // Slot 0 is lost on its way to node 2; slot 1 reaches it.
    let _ = nodes[0].propose_entry(entry(1, 1, 10));
    let lost = drain(&mut nodes[0]);
    deliver_filtered(&mut nodes, lost, |to, _| to != NodeId(2));
    let _ = nodes[0].propose_entry(entry(1, 2, 20));
    pump(&mut nodes, 0);
    assert_eq!(chosen_at(&nodes[2], 0), None);
    assert_eq!(chosen_at(&nodes[2], 1), Some(val(20)));
    // Node 2 hears the leader's beats (so it does not campaign) but its
    // pulls are lost, so the hole stays.
    nodes[2].set_election_timeout(2);
    // The beats carry no floor point here: below an acceptor floor a hole
    // pulls from every replica instead
    // (`a_hole_below_the_acceptor_floor_pulls_from_every_replica`).
    let beat = |nodes: &mut [ColocatedNode; 3]| {
        nodes[0].tick();
        let sent = drain(&mut nodes[0])
            .into_iter()
            .map(|(to, mut m)| {
                if let Message::Heartbeat { floor, .. } = &mut m {
                    *floor = Slot(0);
                }
                (to, m)
            })
            .collect();
        deliver_filtered(nodes, sent, |_, m| m.kind() != "CatchUpRequest");
        nodes[2].tick();
        drain(&mut nodes[2])
    };
    assert!(beat(&mut nodes).iter().all(|(_, m)| m.kind() != "Recover"));
    let sent = beat(&mut nodes);
    assert!(
        sent.iter().any(|(to, m)| *to == NodeId(0)
            && *m
                == Message::Recover {
                    from: NodeId(2),
                    ballot: leading,
                    slot: Slot(0),
                }),
        "the hole asks the leader for a new round: {sent:?}"
    );
    assert_eq!(nodes[2].counters().recovers_sent, 1);
    // The leader knows slot 0 chosen: the learner pulls it instead.
    nodes[0].step(Message::Recover {
        from: NodeId(2),
        ballot: leading,
        slot: Slot(0),
    });
    assert!(nodes[0].is_leader(), "a chosen slot opens no new round");
    // A stale ballot opens none either.
    nodes[0].step(Message::Recover {
        from: NodeId(2),
        ballot: ballot(leading.round - 1, 1),
        slot: Slot(5),
    });
    assert!(nodes[0].is_leader(), "a stale Recover opens no new round");
    // At its ballot and above its prefix, a new round opens.
    nodes[0].step(Message::Recover {
        from: NodeId(2),
        ballot: leading,
        slot: Slot(2),
    });
    assert!(!nodes[0].is_leader(), "the Recover opens a new round");
    assert!(nodes[0].ballot() > leading);
    assert_eq!(nodes[0].counters().recover_rounds, 1);
}

/// The ticks that a node counted at a stalled slot before it won do not
/// count against the rounds of its new leadership: they get a full election
/// timeout. The node wins twice: from a hole that it knew as a follower,
/// then at the `Recover` of a learner, between two of its ticks.
#[test]
fn a_new_leader_gives_its_rounds_a_full_timeout() {
    const TIMEOUT: u64 = 6;
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);
    // Slot 0 is lost on its way to every node; slot 1 is chosen.
    let _ = nodes[0].propose_entry(entry(1, 1, 10));
    let _ = drain(&mut nodes[0]);
    let _ = nodes[0].propose_entry(entry(1, 2, 20));
    pump(&mut nodes, 0);
    assert_eq!(chosen_at(&nodes[2], 0), None);
    nodes[2].set_election_timeout(TIMEOUT);
    // Node 2 leads, and each `Accept` of its rounds is lost.
    let win = |nodes: &mut [ColocatedNode; 3]| {
        let campaign = drain(&mut nodes[2]);
        deliver_filtered(nodes, campaign, |_, m| m.kind() != "Accept");
        assert!(nodes[2].is_leader());
    };
    let beat = |nodes: &mut [ColocatedNode; 3]| {
        nodes[2].tick();
        let sent = drain(&mut nodes[2]);
        deliver_filtered(nodes, sent, |_, m| m.kind().starts_with("Heartbeat"));
    };
    for _ in 1..TIMEOUT {
        nodes[2].tick();
        let _ = drain(&mut nodes[2]);
    }
    nodes[2].campaign();
    win(&mut nodes);
    for _ in 1..TIMEOUT {
        beat(&mut nodes);
        assert_eq!(nodes[2].counters().recover_rounds, 0, "the hole counts");
    }
    let recover = Message::Recover {
        from: NodeId(1),
        ballot: nodes[2].ballot(),
        slot: Slot(0),
    };
    nodes[2].step(recover);
    win(&mut nodes);
    for _ in 1..TIMEOUT {
        beat(&mut nodes);
        assert_eq!(
            nodes[2].counters().recover_rounds,
            1,
            "the last round counts"
        );
    }
    nodes[2].tick();
    assert_eq!(
        nodes[2].counters().recover_rounds,
        2,
        "a full timeout ends it"
    );
}

/// A follower gives each new leadership a full election timeout before it
/// asks for the next one: neither the leaderships before nor the campaign,
/// which the follower promised at its start, count.
#[test]
fn a_follower_gives_each_new_leadership_a_full_timeout() {
    const TIMEOUT: u64 = 6;
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);
    // Slot 0 is lost on its way to every node; slot 1 is chosen.
    let _ = nodes[0].propose_entry(entry(1, 1, 10));
    let _ = drain(&mut nodes[0]);
    let _ = nodes[0].propose_entry(entry(1, 2, 20));
    pump(&mut nodes, 0);
    nodes[2].set_election_timeout(TIMEOUT);
    // One beat reaches node 2, then node 2 ticks.
    let beat = |nodes: &mut [ColocatedNode; 3]| {
        nodes[0].tick();
        let sent = drain(&mut nodes[0]);
        deliver_filtered(nodes, sent, |_, m| m.kind().starts_with("Heartbeat"));
        nodes[2].tick();
        let _ = drain(&mut nodes[2]);
    };
    for _ in 0..3 {
        for _ in 0..2 {
            beat(&mut nodes);
        }
        let recover = Message::Recover {
            from: NodeId(1),
            ballot: nodes[0].ballot(),
            slot: Slot(0),
        };
        nodes[0].step(recover);
        // Node 2 promises, and node 1 answers only after a while. The new
        // round wins, and each of its `Accept`s is lost.
        let campaign = drain(&mut nodes[0]);
        for (to, message) in campaign.clone() {
            if to == NodeId(2) {
                nodes[2].step(message);
            }
        }
        let _ = drain(&mut nodes[2]);
        for _ in 0..3 {
            nodes[2].tick();
            let _ = drain(&mut nodes[2]);
        }
        deliver_filtered(&mut nodes, campaign, |to, m| {
            to != NodeId(2) && m.kind() != "Accept"
        });
        assert!(nodes[0].is_leader());
    }
    for _ in 0..TIMEOUT {
        assert_eq!(nodes[2].counters().recovers_sent, 0);
        beat(&mut nodes);
    }
    assert_eq!(nodes[2].counters().recovers_sent, 1, "a full timeout");
}

/// A follower one tick before its `Recover` hears of a next leadership: by
/// the `Prepare` of its campaign, by its `Accept` alone, or by a beat of
/// another node at the same round. It sends no `Recover` in any case.
#[test]
fn a_follower_asks_no_new_round_of_a_leadership_it_just_heard_of() {
    const TIMEOUT: u64 = 6;
    for news in ["Prepare", "Accept", "Heartbeat"] {
        let mut nodes = cluster::<3>();
        make_leader(&mut nodes, 0);
        // Slot 0 is lost on its way to every node; slot 1 is chosen.
        let _ = nodes[0].propose_entry(entry(1, 1, 10));
        let _ = drain(&mut nodes[0]);
        let _ = nodes[0].propose_entry(entry(1, 2, 20));
        pump(&mut nodes, 0);
        nodes[2].set_election_timeout(TIMEOUT);
        let mut beats = Vec::new();
        for _ in 1..TIMEOUT {
            nodes[0].tick();
            beats = drain(&mut nodes[0]);
            deliver_filtered(&mut nodes, beats.clone(), |to, _| to == NodeId(2));
            nodes[2].tick();
            let _ = drain(&mut nodes[2]);
        }
        if news == "Heartbeat" {
            let (_, mut beat) = beats
                .into_iter()
                .find(|(_, m)| m.kind() == "Heartbeat")
                .expect("a beat");
            if let Message::Heartbeat { from, ballot, .. } = &mut beat {
                (*from, ballot.node) = (NodeId(1), NodeId(1));
            }
            nodes[2].step(beat);
        } else {
            let recover = Message::Recover {
                from: NodeId(1),
                ballot: nodes[0].ballot(),
                slot: Slot(0),
            };
            nodes[0].step(recover);
            let campaign = drain(&mut nodes[0]);
            for (_, message) in campaign.iter().filter(|(to, _)| *to == NodeId(2)) {
                nodes[2].step(message.clone());
            }
            let _ = drain(&mut nodes[2]);
            if news == "Accept" {
                deliver_filtered(&mut nodes, campaign, |to, m| {
                    to != NodeId(2) && m.kind() != "Accept"
                });
                assert!(nodes[0].is_leader());
                let ballot = nodes[0].ballot();
                nodes[2].step(Message::Accept {
                    column: None,
                    reply_to: Party::Node(NodeId(0)),
                    leader: NodeId(0),
                    ballot,
                    slot: Slot(0),
                    command: Command::Noop,
                    config: None,
                    chosen: Slot(0),
                });
            }
        }
        nodes[2].tick();
        assert_eq!(nodes[2].counters().recovers_sent, 0, "{news}");
    }
}

/// A hole below the acceptor floor that a floor point raised: no round can
/// recover it (the acceptors may have dropped its votes), so the stalled
/// log pulls it from every peer and replica, and the leader ignores a
/// `Recover` there.
#[test]
fn a_hole_below_the_acceptor_floor_pulls_from_every_replica() {
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);
    let leading = nodes[0].ballot();
    let _ = nodes[0].propose_entry(entry(1, 1, 10));
    let lost = drain(&mut nodes[0]);
    deliver_filtered(&mut nodes, lost, |to, _| to != NodeId(2));
    let _ = nodes[0].propose_entry(entry(1, 2, 20));
    pump(&mut nodes, 0);
    assert_eq!(chosen_at(&nodes[2], 0), None);
    nodes[2].set_election_timeout(2);
    let mut pulls = Vec::new();
    for _ in 0..3 {
        nodes[0].tick();
        let sent = drain(&mut nodes[0]);
        deliver_filtered(&mut nodes, sent, |_, m| m.kind() != "CatchUpRequest");
        // The acks reach the leader: its floor point is the watermark of
        // two members.
        let acks = drain(&mut nodes[1]);
        deliver_filtered(&mut nodes, acks, |to, m| {
            to == NodeId(0) && m.kind() == "HeartbeatAck"
        });
        nodes[2].tick();
        pulls.extend(drain(&mut nodes[2]));
    }
    assert!(
        nodes[2].acceptor().first_slot() > Slot(0),
        "the floor point raised node 2's acceptor floor over its hole"
    );
    assert!(
        pulls.iter().all(|(_, m)| m.kind() != "Recover"),
        "a hole below the acceptor floor sends no Recover: {pulls:?}"
    );
    let asked: Vec<NodeId> = pulls
        .iter()
        .filter(|(_, m)| {
            matches!(
                m,
                Message::CatchUpRequest {
                    from_slot: Slot(0),
                    ..
                }
            )
        })
        .map(|(to, _)| *to)
        .collect();
    assert!(
        asked.contains(&NodeId(0)) && asked.contains(&NodeId(1)),
        "the stalled log pulls from every peer: {asked:?}"
    );
    // Leaderships that change at each tick do not stop that pull.
    nodes[0].tick();
    let (_, beat) = drain(&mut nodes[0])
        .into_iter()
        .find(|(to, m)| *to == NodeId(2) && m.kind() == "Heartbeat")
        .expect("a beat");
    let mut asked = std::collections::BTreeSet::new();
    for round in 1..=4 {
        let mut beat = beat.clone();
        if let Message::Heartbeat { ballot, .. } = &mut beat {
            ballot.round += round;
        }
        nodes[2].step(beat);
        let _ = drain(&mut nodes[2]);
        nodes[2].tick();
        asked.extend(
            drain(&mut nodes[2])
                .into_iter()
                .filter(|(_, m)| m.kind() == "CatchUpRequest")
                .map(|(to, _)| to),
        );
    }
    assert!(asked.contains(&NodeId(1)), "every peer: {asked:?}");
    // The leader ignores a `Recover` below its acceptor floor.
    nodes[0].step(Message::Recover {
        from: NodeId(2),
        ballot: leading,
        slot: Slot(0),
    });
    assert!(
        nodes[0].is_leader(),
        "a slot below the floor opens no new round"
    );
}

/// A deployment of one acceptor wins each campaign in the call that opens
/// it. A recovery round on a stalled log (the proxies never answer) leads
/// again at once, at a higher ballot, and its rounds run at that ballot.
#[test]
fn a_one_acceptor_recovery_round_leads_again_at_once() {
    let mut storage = MemStorage::for_node(0, &[0]);
    storage.config.proxy_count = 2;
    let mut node = ColocatedNode::new(&storage, Limits::DEFAULT);
    node.set_election_timeout(5);
    for _ in 0..10 {
        node.tick();
        let _ = drain(&mut node);
    }
    assert!(node.is_leader(), "a lone acceptor elects itself");
    for n in 0..3u8 {
        let _ = node.propose_entry(entry(1, u64::from(n) + 1, 10 + n));
        // Every delegation to a proxy is lost: no proxy runs.
        let _ = drain(&mut node);
    }
    let leading = node.ballot();
    for _ in 0..40 {
        node.tick();
        let _ = drain(&mut node);
    }
    assert!(
        node.counters().recover_rounds > 0,
        "the stalled log opened a new round"
    );
    assert!(node.is_leader(), "the new round won at once");
    assert!(node.ballot() > leading);
}

/// A proxy deployment picks the proxy and the column of each slot by the
/// pair rule (`AcceptorConfig::column_of`): a new round moves a slot whose
/// proxy is silent to the next proxy.
#[test]
fn a_new_round_moves_a_slot_to_the_next_proxy() {
    let mut nodes: Vec<ColocatedNode> = (0..6)
        .map(|id| {
            let mut storage = MemStorage::for_node(id, &[0, 1, 2, 3, 4, 5]);
            storage.config.quorum_system = crate::membership::QuorumSystem::grid(2, 3);
            storage.config.proxy_count = 2;
            ColocatedNode::new(&storage, Limits::DEFAULT)
        })
        .collect();
    make_leader(&mut nodes, 0);
    let round = nodes[0].ballot().round;
    assert!(matches!(
        nodes[0].propose_entry(entry(1, 1, 10)),
        ProposeResult::Accepted(Slot(0))
    ));
    let _ = drain(&mut nodes[0]);
    let proxy = nodes[0].proposer.rounds().by_slot()[&Slot(0)]
        .proxy()
        .expect("a proxy deployment delegates");
    assert_eq!(Some(proxy), nodes[0].acceptors().proxy_of(Slot(0), round));
    assert_eq!(
        nodes[0].acceptors().proxy_of(Slot(0), round + 1),
        nodes[0].acceptors().proxy_of(Slot(1), round),
        "one more round is one more pair"
    );
    assert_ne!(
        nodes[0].acceptors().proxy_of(Slot(0), round + 1),
        Some(proxy),
        "the next round picks the other proxy"
    );
}

/// With no replica tier the leader answers the clients of a slot it
/// applied (§3.3), and a follower that applies the slot answers nobody. A
/// request of no client gets no reply.
#[test]
fn the_leader_answers_the_clients_and_a_follower_does_not() {
    use crate::journal::{ClientId, Op, Request, RequestId};
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);
    let write = |seq: u64, b: u8| Entry {
        leader: LeaderUuid(1),
        seq: Seq(seq),
        records: vec![val(b)],
    };
    let client = Request {
        client: ClientId(7),
        id: RequestId(1),
        reply_to: crate::journal::ClientAddress::default(),
        op: Op::Write(write(1, 10)),
    };
    let anonymous = Request::anonymous(Op::Write(write(2, 20)));
    let r = nodes[0].propose(vec![client, anonymous]);
    let ProposeResult::Accepted(slot) = r else {
        panic!("the leader takes it: {r:?}")
    };
    let mut replies: BTreeMap<NodeId, Vec<crate::contract::Reply>> = BTreeMap::new();
    let (mut queue, first) = drain_with(&mut nodes[0], |ready| ready.results().to_vec());
    assert!(first.is_empty(), "nothing is chosen yet");
    while let Some((to, msg)) = queue.pop() {
        let n = node_at(&mut nodes, to);
        n.step(msg);
        let (out, results) = drain_with(n, |ready| ready.results().to_vec());
        queue.extend(out);
        for batch in results {
            assert_eq!(batch.unbatcher, None, "the deployment has no unbatcher");
            replies.entry(to).or_default().extend(batch.replies);
        }
    }
    assert!(
        nodes.iter().all(|n| n.chosen_at(slot).is_some()),
        "every node applied the slot"
    );
    let leader = &replies[&NodeId(0)];
    assert_eq!(
        leader.len(),
        1,
        "one reply: the anonymous request gets none"
    );
    assert_eq!(leader[0].client, ClientId(7));
    assert_eq!(leader[0].slot, slot);
    let ran = nodes[0].replica().outcomes_at(slot).expect("folded");
    assert_eq!(
        leader[0].outcome, ran[0],
        "the reply is the request's outcome"
    );
    assert_eq!(replies.len(), 1, "no follower answers");
}

/// A driver that boots a node from a store gives it the count of
/// unbatchers that the format marker does not keep: the result batches of
/// the leader go to the unbatchers in turn (§4.2).
#[test]
fn a_boot_with_unbatchers_sends_the_results_to_them_in_turn() {
    use crate::journal::{ClientId, Op, Request, RequestId};
    use crate::membership::UnbatcherId;
    let [first, second, third] = cluster::<3>();
    let mut nodes = [first.with_unbatcher_count(2), second, third];
    make_leader(&mut nodes, 0);
    let mut unbatchers = Vec::new();
    for id in 1..=3 {
        let request = Request {
            client: ClientId(7),
            id: RequestId(id),
            reply_to: crate::journal::ClientAddress::default(),
            op: Op::Write(Entry {
                leader: LeaderUuid(1),
                seq: Seq(id),
                records: vec![val(1)],
            }),
        };
        let r = nodes[0].propose(vec![request]);
        assert!(matches!(r, ProposeResult::Accepted(_)), "{r:?}");
        let (mut queue, _) = drain_with(&mut nodes[0], |ready| ready.results().to_vec());
        while let Some((to, msg)) = queue.pop() {
            let n = node_at(&mut nodes, to);
            n.step(msg);
            let (out, results) = drain_with(n, |ready| ready.results().to_vec());
            queue.extend(out);
            unbatchers.extend(results.into_iter().map(|batch| batch.unbatcher));
        }
    }
    assert_eq!(
        unbatchers,
        [
            Some(UnbatcherId(0)),
            Some(UnbatcherId(1)),
            Some(UnbatcherId(0))
        ]
    );
}
