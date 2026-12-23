use super::{JournalState, Outcome};
use crate::journal::{ClientId, Control, Entry, LeaderUuid, Op, Request, RequestId, Seq};
use crate::types::Value;

fn write(leader: u128, seq: u64, records: &[&[u8]]) -> Request {
    Request::anonymous(Op::Write(Entry {
        leader: LeaderUuid(leader),
        seq: Seq(seq),
        records: records.iter().map(|r| Value::from(r.to_vec())).collect(),
    }))
}

/// A truncate whose caller saw every position (`seen` never clamps).
fn truncate(leader: u128, up_to: u64) -> Request {
    truncate_seen(leader, up_to, u64::MAX)
}

fn truncate_seen(leader: u128, up_to: u64, seen: u64) -> Request {
    Request::anonymous(Op::Control(Control::Truncate {
        leader: LeaderUuid(leader),
        up_to: Seq(up_to),
        seen: Seq(seen),
    }))
}

/// `set_leader(1, ..)` claims for the uuid 1, `set_leader(None, ..)` releases.
fn set_leader(new: impl Into<Option<u128>>, old: Option<u128>) -> Request {
    Request::anonymous(Op::Control(Control::SetLeader {
        new: new.into().map(LeaderUuid),
        old: old.map(LeaderUuid),
    }))
}

/// Apply `commands` in order against a log that remembers each accepted
/// write, as the replica's positions index does.
fn fold(commands: &[Request]) -> (JournalState, Vec<Outcome>) {
    let mut state = JournalState::default();
    let mut accepted: Vec<Entry> = Vec::new();
    let mut outcomes = Vec::new();
    for command in commands {
        let outcome = state.apply(command, |seq| accepted.iter().find(|e| e.seq == seq));
        if let (Outcome::Accepted { .. }, Some(entry)) = (&outcome, command.write()) {
            accepted.push(entry.clone());
        }
        outcomes.push(outcome);
    }
    (state, outcomes)
}

#[test]
fn nobody_writes_before_the_first_set_leader() {
    let (state, outcomes) = fold(&[write(1, 0, &[b"a"])]);
    assert!(matches!(outcomes[0], Outcome::Refused(_)));
    assert_eq!(state.next_seq, Seq(0));
}

#[test]
fn a_leader_writes_dense_positions_and_a_batch_takes_one_per_record() {
    let (state, outcomes) = fold(&[
        set_leader(1, None),
        write(1, 0, &[b"a", b"b"]),
        write(1, 2, &[b"c"]),
    ]);
    assert_eq!(
        outcomes[1],
        Outcome::Accepted {
            seq: Seq(0),
            count: 2
        }
    );
    assert_eq!(
        outcomes[2],
        Outcome::Accepted {
            seq: Seq(2),
            count: 1
        }
    );
    assert_eq!(state.next_seq, Seq(3));
}

#[test]
fn a_gap_a_superseded_leader_and_a_foreign_uuid_are_refused() {
    let (_, outcomes) = fold(&[
        set_leader(1, None),
        write(1, 1, &[b"gap"]),
        write(2, 0, &[b"foreign"]),
        set_leader(2, Some(1)),
        write(1, 0, &[b"stale"]),
    ]);
    assert!(matches!(outcomes[1], Outcome::Refused(_)));
    assert!(matches!(outcomes[2], Outcome::Refused(_)));
    assert!(matches!(outcomes[4], Outcome::Refused(v) if v.leader == Some(LeaderUuid(2))));
}

#[test]
fn a_retry_is_acked_only_with_the_same_bytes() {
    let (state, outcomes) = fold(&[
        set_leader(1, None),
        write(1, 0, &[b"a"]),
        write(1, 0, &[b"a"]),
        write(1, 0, &[b"other"]),
    ]);
    assert_eq!(
        outcomes[2],
        Outcome::Duplicate {
            seq: Seq(0),
            count: 1
        }
    );
    assert!(matches!(outcomes[3], Outcome::Refused(_)));
    assert_eq!(state.next_seq, Seq(1));
}

#[test]
fn a_retry_survives_a_leadership_change_but_not_a_truncation() {
    let (_, outcomes) = fold(&[
        set_leader(1, None),
        write(1, 0, &[b"a"]),
        set_leader(2, Some(1)),
        write(1, 0, &[b"a"]),
        truncate(2, 1),
        write(1, 0, &[b"a"]),
    ]);
    assert!(matches!(outcomes[3], Outcome::Duplicate { .. }));
    assert!(matches!(outcomes[5], Outcome::Truncated(v) if v.first_seq == Seq(1)));
}

#[test]
fn set_leader_is_a_compare_and_set_and_raises_the_term() {
    let (state, outcomes) = fold(&[
        set_leader(1, None),
        set_leader(2, None),
        set_leader(2, Some(1)),
    ]);
    assert!(matches!(outcomes[0], Outcome::Leader(v) if v.leader == Some(LeaderUuid(1))));
    assert!(matches!(outcomes[1], Outcome::LeaderRefused(v) if v.leader == Some(LeaderUuid(1))));
    assert!(matches!(outcomes[2], Outcome::Leader(_)));
    assert_eq!(state.leader, Some(LeaderUuid(2)));
    assert_eq!(state.term, 2);
}

#[test]
fn the_unset_uuid_and_the_current_leader_never_win() {
    let (state, outcomes) = fold(&[
        set_leader(0, None),
        set_leader(1, None),
        set_leader(1, Some(1)),
    ]);
    assert!(matches!(outcomes[0], Outcome::LeaderRefused(v) if v.leader.is_none()));
    assert!(matches!(outcomes[2], Outcome::LeaderRefused(_)));
    assert_eq!(state.term, 1);
}

#[test]
fn truncate_is_monotone_and_clamped_to_the_next_position() {
    let (state, _) = fold(&[
        set_leader(1, None),
        write(1, 0, &[b"a", b"b"]),
        truncate(1, 9),
        truncate(1, 1),
    ]);
    assert_eq!(state.first_seq, Seq(2));
}

#[test]
fn truncate_is_fenced_like_a_write() {
    let (state, outcomes) = fold(&[
        truncate(1, 0),
        set_leader(1, None),
        write(1, 0, &[b"a", b"b"]),
        truncate(2, 1),
        set_leader(2, Some(1)),
        truncate(1, 2),
        truncate(2, 1),
    ]);
    assert!(matches!(outcomes[0], Outcome::TruncateRefused(v) if v.leader.is_none()));
    assert!(matches!(outcomes[3], Outcome::TruncateRefused(v) if v.first_seq == Seq(0)));
    assert!(matches!(outcomes[5], Outcome::TruncateRefused(v) if v.leader == Some(LeaderUuid(2))));
    assert!(matches!(outcomes[6], Outcome::Trimmed(v) if v.first_seq == Seq(1)));
    assert_eq!(state.first_seq, Seq(1));
}

#[test]
fn a_journal_with_no_leader_takes_any_write_at_the_next_position() {
    let (state, outcomes) = fold(&[
        write(0, 7, &[b"a", b"b"]),
        write(0, 0, &[b"a", b"b"]),
        write(0, 0, &[]),
    ]);
    assert_eq!(
        outcomes[0],
        Outcome::Accepted {
            seq: Seq(0),
            count: 2
        }
    );
    // No deduplication: the same bytes land again.
    assert_eq!(
        outcomes[1],
        Outcome::Accepted {
            seq: Seq(2),
            count: 2
        }
    );
    assert!(matches!(outcomes[2], Outcome::Refused(_)));
    assert_eq!(state.next_seq, Seq(4));
    assert_eq!(state.leader, None);
}

#[test]
fn a_journal_with_no_leader_lets_anyone_truncate_and_refuses_a_uuid() {
    let (state, outcomes) = fold(&[
        write(0, 0, &[b"a", b"b", b"c"]),
        truncate(0, 2),
        truncate(0, 1),
        write(1, 3, &[b"d"]),
        truncate(1, 3),
    ]);
    assert!(matches!(outcomes[1], Outcome::Trimmed(v) if v.first_seq == Seq(2)));
    assert!(matches!(outcomes[2], Outcome::Trimmed(v) if v.first_seq == Seq(2)));
    assert!(matches!(outcomes[3], Outcome::Refused(v) if v.leader.is_none()));
    assert!(matches!(outcomes[4], Outcome::TruncateRefused(v) if v.leader.is_none()));
    assert_eq!(state.first_seq, Seq(2));
    assert_eq!(state.next_seq, Seq(3));
    assert_eq!(state.term, 0);
}

#[test]
fn a_leader_shuts_out_the_calls_that_name_none() {
    let (state, outcomes) = fold(&[set_leader(1, None), write(0, 0, &[b"a"]), truncate(0, 0)]);
    assert!(matches!(outcomes[1], Outcome::Refused(v) if v.leader == Some(LeaderUuid(1))));
    assert!(matches!(outcomes[2], Outcome::TruncateRefused(_)));
    assert_eq!(state.next_seq, Seq(0));
}

/// `SetLeader(None, uuid)` releases the journal and `SetLeader(uuid, None)`
/// claims it again: each one is a won compare-and-set, and only the calls of
/// the leader in force land.
#[test]
fn a_released_journal_takes_any_writer_until_a_claim() {
    let (state, outcomes) = fold(&[
        write(0, 0, &[b"open"]),
        set_leader(1, None),
        write(1, 1, &[b"fenced"]),
        set_leader(None, Some(2)),
        set_leader(None, Some(1)),
        write(1, 2, &[b"late"]),
        truncate(1, 1),
        write(0, 0, &[b"open"]),
        set_leader(None, None),
        set_leader(2, None),
        write(0, 0, &[b"open"]),
        truncate(0, 1),
        write(2, 3, &[b"fenced"]),
    ]);
    assert!(matches!(outcomes[0], Outcome::Accepted { seq: Seq(0), .. }));
    assert!(matches!(outcomes[2], Outcome::Accepted { seq: Seq(1), .. }));
    assert!(
        matches!(outcomes[3], Outcome::LeaderRefused(_)),
        "not its uuid"
    );
    assert!(matches!(outcomes[4], Outcome::Leader(v) if v.leader.is_none()));
    assert!(matches!(outcomes[5], Outcome::Refused(_)));
    assert!(matches!(outcomes[6], Outcome::TruncateRefused(_)));
    assert!(matches!(outcomes[7], Outcome::Accepted { seq: Seq(2), .. }));
    assert!(
        matches!(outcomes[8], Outcome::LeaderRefused(_)),
        "nothing to release"
    );
    assert!(matches!(outcomes[9], Outcome::Leader(v) if v.next_seq == Seq(3)));
    assert!(matches!(outcomes[10], Outcome::Refused(_)));
    assert!(matches!(outcomes[11], Outcome::TruncateRefused(_)));
    assert!(matches!(
        outcomes[12],
        Outcome::Accepted { seq: Seq(3), .. }
    ));
    assert_eq!(state.term, 3);
    assert_eq!(state.first_seq, Seq(0));
}

/// The position of a write is judged before its fence: its writer sends it
/// again after a release, and learns that it landed, so it does not write it
/// again under the unset uuid.
#[test]
fn a_retry_across_a_release_is_answered_from_the_log() {
    let (state, outcomes) = fold(&[
        set_leader(1, None),
        write(1, 0, &[b"a"]),
        set_leader(None, Some(1)),
        write(1, 0, &[b"a"]),
        write(1, 0, &[b"other"]),
        write(1, 1, &[b"lost"]),
    ]);
    assert!(matches!(
        outcomes[3],
        Outcome::Duplicate { seq: Seq(0), .. }
    ));
    assert!(matches!(outcomes[4], Outcome::Refused(_)));
    assert!(matches!(outcomes[5], Outcome::Refused(_)));
    assert_eq!(state.next_seq, Seq(1));
}

/// A release brings `None` back, so a late copy of a claim finds its `old`
/// in force again. The client table answers the copy, also after a later
/// request of its client: the uuid does not lead again.
#[test]
fn a_late_copy_of_a_claim_does_not_take_a_released_journal() {
    let claim = from_client(7, 1, set_leader(1, None));
    let (state, outcomes) = fold(&[
        claim.clone(),
        set_leader(None, Some(1)),
        claim.clone(),
        from_client(7, 2, write(1, 0, &[b"a"])),
        claim,
    ]);
    assert!(matches!(outcomes[2], Outcome::Repeat(_)));
    assert!(matches!(outcomes[3], Outcome::Refused(_)));
    assert_eq!(outcomes[4], Outcome::Stale);
    assert_eq!(state.leader, None);
}

/// A write under the unset uuid runs once across a claim and a release: its
/// copy gets the first outcome, a refusal too.
#[test]
fn the_client_table_answers_an_append_across_a_claim() {
    let landed = from_client(7, 1, write(0, 0, &[b"a"]));
    let refused = from_client(8, 1, write(0, 0, &[b"b"]));
    let (state, outcomes) = fold(&[
        landed.clone(),
        set_leader(1, None),
        landed,
        refused.clone(),
        set_leader(None, Some(1)),
        refused,
    ]);
    assert_eq!(outcomes[2], Outcome::Repeat(Box::new(outcomes[0].clone())));
    assert!(matches!(outcomes[3], Outcome::Refused(_)));
    assert_eq!(outcomes[5], Outcome::Repeat(Box::new(outcomes[3].clone())));
    assert_eq!(state.next_seq, Seq(1));
}

#[test]
#[should_panic(expected = "a journal's first position never passes its next one")]
fn a_first_position_past_the_next_fails_the_invariants() {
    let state = JournalState {
        first_seq: Seq(3),
        next_seq: Seq(2),
        ..JournalState::default()
    };
    state.assert_invariants();
}

#[test]
#[should_panic(expected = "only a won SetLeader gives a journal a leader")]
fn a_leader_with_no_term_fails_the_invariants() {
    let state = JournalState {
        leader: Some(LeaderUuid(1)),
        ..JournalState::default()
    };
    state.assert_invariants();
}

/// The postconditions of `apply` hold against a state they did not come
/// from: a term that went back is a bug.
#[test]
#[should_panic(expected = "a journal's term never decreases")]
fn a_term_that_goes_back_is_a_bug() {
    let before = JournalState {
        term: 1,
        leader: Some(LeaderUuid(1)),
        ..JournalState::default()
    };
    JournalState::default().assert_transition(&before, &Outcome::Refused(before.view()));
}

/// A transport can deliver one call two times (#1731 (repeated client
/// call)). A copy of a truncate past the end, decided after more writes,
/// trims nothing more than the first one: both clamp to the end the caller
/// saw, so no record written after it goes.
#[test]
fn a_copy_of_a_truncate_past_the_end_trims_no_later_record() {
    let (state, outcomes) = fold(&[
        set_leader(1, None),
        write(1, 0, &[b"a", b"b"]),
        truncate_seen(1, u64::MAX, 2),
        write(1, 2, &[b"c", b"d"]),
        truncate_seen(1, u64::MAX, 2),
    ]);
    assert!(matches!(outcomes[2], Outcome::Trimmed(v) if v.first_seq == Seq(2)));
    assert!(matches!(
        outcomes[3],
        Outcome::Accepted {
            seq: Seq(2),
            count: 2
        }
    ));
    assert!(matches!(outcomes[4], Outcome::Trimmed(v) if v.first_seq == Seq(2)));
    assert_eq!(state.view().first_seq, Seq(2), "records 2 and 3 stay");
    assert_eq!(state.view().next_seq, Seq(4));
}

/// The clamp to `seen` also holds while nobody leads.
#[test]
fn an_open_truncate_stops_at_the_end_its_caller_saw() {
    let (state, _) = fold(&[write(0, 0, &[b"a", b"b", b"c"]), truncate_seen(0, 3, 1)]);
    assert_eq!(state.view().first_seq, Seq(1));
}

/// A truncate whose caller saw an end below `first_seq` trims nothing and
/// lowers nothing.
#[test]
fn a_truncate_that_saw_an_end_below_first_seq_changes_nothing() {
    let (state, outcomes) = fold(&[
        set_leader(1, None),
        write(1, 0, &[b"a", b"b", b"c"]),
        truncate(1, 2),
        truncate_seen(1, 3, 1),
    ]);
    assert!(matches!(outcomes[3], Outcome::Trimmed(v) if v.first_seq == Seq(2)));
    assert_eq!(state.view().first_seq, Seq(2));
}

/// `seen` is part of the identity of a truncate: two truncates that differ
/// only in it are two values for Paxos.
#[test]
fn the_fingerprint_of_a_truncate_folds_its_seen_end() {
    use crate::journal::command_fingerprint;
    assert_ne!(
        command_fingerprint(&crate::journal::Command::single(truncate_seen(1, 3, 3))),
        command_fingerprint(&crate::journal::Command::single(truncate_seen(1, 3, 4))),
    );
}

/// A release and a claim of the unset uuid are two values for Paxos: only the
/// first one can win.
#[test]
fn the_fingerprint_of_a_release_is_not_the_one_of_the_unset_uuid() {
    use crate::journal::{Command, command_fingerprint};
    assert_ne!(
        command_fingerprint(&Command::single(set_leader(None, Some(1)))),
        command_fingerprint(&Command::single(set_leader(0, Some(1)))),
    );
}

/// A request of client `client` with id `id`.
fn from_client(client: u64, id: u64, request: Request) -> Request {
    Request {
        client: ClientId(client),
        id: RequestId(id),
        ..request
    }
}

/// The client table runs a request once (§3.3): a copy is answered from
/// the table, an older request is dropped, and a later one runs.
#[test]
fn the_client_table_runs_a_request_once() {
    let (state, outcomes) = fold(&[
        from_client(7, 1, write(0, 0, &[b"a"])),
        from_client(7, 1, write(0, 0, &[b"a"])),
        from_client(7, 0, write(0, 0, &[b"z"])),
        from_client(7, 2, write(0, 0, &[b"b"])),
    ]);
    let first = Outcome::Accepted {
        seq: Seq(0),
        count: 1,
    };
    assert_eq!(outcomes[0], first);
    assert_eq!(outcomes[1], Outcome::Repeat(Box::new(first)));
    assert_eq!(outcomes[2], Outcome::Stale);
    assert_eq!(
        outcomes[3],
        Outcome::Accepted {
            seq: Seq(1),
            count: 1
        }
    );
    assert_eq!(
        state.next_seq,
        Seq(2),
        "the copy and the stale request move nothing"
    );
    assert_eq!(state.clients[&ClientId(7)].id, RequestId(2));
}

/// A refused request is in the table too: its copy gets the same refusal,
/// even after the journal moved.
#[test]
fn a_copy_of_a_refused_request_gets_the_same_refusal() {
    let (state, outcomes) = fold(&[
        from_client(3, 5, write(1, 0, &[b"a"])),
        set_leader(1, None),
        from_client(3, 5, write(1, 0, &[b"a"])),
    ]);
    assert!(matches!(outcomes[0], Outcome::Refused(_)));
    assert_eq!(outcomes[2], Outcome::Repeat(Box::new(outcomes[0].clone())));
    assert_eq!(state.next_seq, Seq(0));
}

/// A request of no client skips the table: two copies both run.
#[test]
fn a_request_of_no_client_skips_the_table() {
    let (state, outcomes) = fold(&[write(0, 0, &[b"a"]), write(0, 0, &[b"a"])]);
    assert!(matches!(outcomes[1], Outcome::Accepted { seq: Seq(1), .. }));
    assert!(state.clients.is_empty());
    assert_eq!(state.next_seq, Seq(2));
}
