//! Resource bounds of the public `ColocatedNode` API (issue #96): Promise paging,
//! bounded leader recovery, bounded chosen-prefix release, Nack round
//! isolation, and Accepted fingerprints. Every scenario here is deterministic
//! and drives only public methods; the simulation campaign remains responsible
//! for emergent cluster interleavings.

use super::*;

const SUFFIX_LEN: u64 = 2 * PROMISE_BATCH as u64 + 2;

fn command(slot: u64) -> Command {
    crate::test_support::write_command(Entry {
        leader: LeaderUuid(7),
        seq: Seq(slot),
        records: vec![Value::from(slot.to_le_bytes().to_vec())],
    })
}

type ReadyOutput = (Vec<(NodeId, Message)>, Option<(usize, usize, usize)>);

fn take_ready(node: &mut ColocatedNode) -> ReadyOutput {
    drain_with(node, Ready::recovery_batch)
}

fn candidate(id: u64) -> (ColocatedNode, Ballot) {
    let mut node = node(id, &[0, 1, 2]);
    campaign(&mut node);
    let ballot = node.ballot();
    let _ = take_ready(&mut node);
    (node, ballot)
}

/// Drive a new leader's recovery one bounded `Ready` batch at a time, from
/// its `first` batch until nothing remains, and check it took several.
fn drain_paged_recovery(leader: &mut ColocatedNode, first: Option<(usize, usize, usize)>) {
    let mut recovery = first;
    let mut recovery_pages = 0_usize;
    loop {
        let Some((started, _gap_fills, remaining)) = recovery else {
            panic!("leader recovery exposes its bounded Ready chunk");
        };
        assert!(
            started <= RECOVERY_BATCH,
            "a leader starts at most one bounded recovery chunk per Ready ({started})"
        );
        recovery_pages += 1;
        if remaining == 0 {
            break;
        }
        leader.advance_recovery();
        recovery = take_ready(leader).1;
    }
    assert!(
        recovery_pages > 1,
        "a leader recovery suffix continues across bounded Ready batches"
    );
}

/// A long accepted suffix is served in `PROMISE_BATCH`-sized Promise pages,
/// each continuation is requested exactly, only the terminal page completes the
/// election, and the leader's recovery of that suffix is paged the same way.
// One linear choreography: the recovery paging depends on the election the
// promise paging completes, so splitting it would scatter the scenario.
#[test]
fn promise_suffix_and_leader_recovery_are_paged() {
    let (mut candidate, ballot) = candidate(1);

    let mut storage = MemStorage::for_node(0, &[0, 1, 2]);
    for slot in 0..SUFFIX_LEN {
        storage
            .accepted
            .insert(Slot(slot), (Ballot::zero(), command(slot)));
    }
    let mut acceptor = ColocatedNode::new(&storage, Limits::DEFAULT);
    let mut cursor = Slot(0);
    let mut pages = 0_usize;
    let mut entries_seen = 0_usize;
    let first_recovery;

    loop {
        acceptor.step(prepare(1, ballot).first_slot(cursor));
        let (messages, _) = take_ready(&mut acceptor);
        let Some(Message::Promise {
            from,
            ballot: promised,
            from_slot,
            accepted,
            next_from_slot,
            ..
        }) = messages
            .into_iter()
            .map(|(_, message)| message)
            .find(|message| matches!(message, Message::Promise { .. }))
        else {
            panic!("the bounded suffix choreography receives a Promise page");
        };
        assert!(
            accepted.len() <= PROMISE_BATCH,
            "a Promise carries at most one bounded suffix chunk ({})",
            accepted.len()
        );
        pages += 1;
        entries_seen += accepted.len();

        candidate.step(
            promise(from.0, promised)
                .first_slot(from_slot)
                .accepted(accepted)
                .next(next_from_slot),
        );
        let (candidate_messages, recovery) = take_ready(&mut candidate);
        if let Some(next) = next_from_slot {
            let Some(Message::Prepare {
                reply_to: from,
                ballot: continuation_ballot,
                from_slot,
                ..
            }) = candidate_messages
                .into_iter()
                .map(|(_, message)| message)
                .find(|message| matches!(message, Message::Prepare { .. }))
            else {
                panic!("a partial Promise page requests its exact continuation");
            };
            assert!(
                from == NodeId(1) && continuation_ballot == ballot && from_slot == next,
                "a partial Promise page requests its exact continuation"
            );
            cursor = next;
        } else {
            first_recovery = recovery;
            break;
        }
    }

    assert!(
        pages > 1 && entries_seen == usize::try_from(SUFFIX_LEN).expect("fits"),
        "a Promise suffix continues across bounded pages"
    );
    assert_eq!(
        candidate.role(),
        NodeRole::Leader,
        "only a terminal Promise page completes the election quorum"
    );

    assert_eq!(first_recovery, None, "the first beat leaves alone");
    candidate.advance_recovery();
    let first_page = take_ready(&mut candidate).1;
    drain_paged_recovery(&mut candidate, first_page);
}

/// A gap fill can unlock a long suffix the node already learned chosen out of
/// order. That contiguous release is recovery work too: it must not turn one
/// Accepted ack into an unbounded Ready write batch.
#[test]
fn gap_fill_releases_the_chosen_prefix_in_bounded_chunks() {
    let mut gapped = node(0, &[0, 1, 2]);
    let prior = Ballot {
        round: 1,
        node: NodeId(1),
        step: 0,
    };
    for slot in 1..SUFFIX_LEN {
        gapped.step(commit(1, prior, slot, command(slot)));
        let _ = take_ready(&mut gapped);
    }
    campaign(&mut gapped);
    let gap_ballot = gapped.ballot();
    let _ = take_ready(&mut gapped);
    // A learn writes no vote: the votes of the suffix are node 1's, a
    // member of each quorum that chose it, and its promise reports them in
    // bounded pages.
    let mut from = 0_u64;
    while from < SUFFIX_LEN {
        let end = (from + PROMISE_BATCH as u64).min(SUFFIX_LEN);
        let votes = (from.max(1)..end)
            .map(|slot| (Slot(slot), (prior, command(slot))))
            .collect();
        let next = (end < SUFFIX_LEN).then_some(Slot(end));
        gapped.step(
            promise(1, gap_ballot)
                .first_slot(Slot(from))
                .accepted(votes)
                .next(next),
        );
        let _ = take_ready(&mut gapped);
        from = end;
    }
    assert_eq!(gapped.role(), NodeRole::Leader, "the suffix pages elect it");
    open_recovery(&mut gapped);
    let _ = take_ready(&mut gapped);
    let noop = Command::Noop;
    gapped.step(accepted(1, gap_ballot, 0, command_fingerprint(&noop)));
    let mut prefix_pages = 0_usize;
    loop {
        let ready = gapped.ready();
        assert!(
            ready.writes().len() <= RECOVERY_BATCH + 1,
            "a gap fill releases at most one bounded chosen-prefix write chunk ({})",
            ready.writes().len()
        );
        prefix_pages += 1;
        ready.advance();
        if gapped.hard_state().chosen_index == Some(Slot(SUFFIX_LEN - 1)) {
            break;
        }
        gapped.advance_recovery();
    }
    assert!(
        prefix_pages > 1,
        "a chosen-prefix continuation drains across bounded Ready batches"
    );
}

/// An `Accepted` is credited when its fingerprint names the admitted command,
/// identity included. (A same-ballot mismatch panics: `decide_apply`.)
#[test]
fn accepted_fingerprints_include_identity() {
    let (mut proposer, proposal_ballot) = candidate(0);
    proposer.step(promise(1, proposal_ballot));
    let _ = take_ready(&mut proposer);
    let ProposeResult::Accepted(slot) = proposer.propose_entry(Entry {
        leader: LeaderUuid(9),
        seq: Seq(1),
        records: vec![Value::from(vec![1, 2, 3])],
    }) else {
        panic!("leader rejected the proposal");
    };
    let admitted = crate::test_support::write_command(Entry {
        leader: LeaderUuid(9),
        seq: Seq(1),
        records: vec![Value::from(vec![1, 2, 3])],
    });
    let admitted_hash = command_fingerprint(&admitted);
    assert_ne!(
        command_fingerprint(&command(0)),
        admitted_hash,
        "command fingerprints include identity"
    );
    proposer.step(Message::Accepted {
        from: NodeId(1),
        ballot: proposal_ballot,
        slot,
        vhash: admitted_hash,
    });
    assert_eq!(
        proposer.hard_state().chosen_index,
        Some(slot),
        "a matching Accepted fingerprint can complete its quorum"
    );
}
