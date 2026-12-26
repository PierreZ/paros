use std::collections::BTreeMap;

use super::LogRead;

mod held;
use crate::journal::state::{JournalState, Outcome};
use crate::journal::{Command, Control, Entry, LeaderUuid, Seq};
use crate::types::{Ballot, NodeId, Slot, Value};
use held::Held;

fn write(seq: u64, records: &[&[u8]]) -> Command {
    crate::test_support::write_command(Entry {
        leader: LeaderUuid(1),
        seq: Seq(seq),
        records: records.iter().map(|r| Value::from(r.to_vec())).collect(),
    })
}

fn claim() -> Command {
    crate::test_support::control_command(Control::SetLeader {
        new: Some(LeaderUuid(1)),
        old: None,
    })
}

fn records(commands: &[Command]) -> BTreeMap<Slot, (Ballot, Command)> {
    let ballot = Ballot {
        round: 1,
        node: NodeId(1),
        step: 0,
    };
    commands
        .iter()
        .enumerate()
        .map(|(i, c)| (Slot(i as u64), (ballot, c.clone())))
        .collect()
}

/// A replica whose chosen prefix is `commands` from slot 0.
fn replica(commands: &[Command]) -> Held {
    let ci = commands.len().checked_sub(1).map(|i| Slot(i as u64));
    Held::boot(ci, Slot(0), JournalState::default(), &records(commands))
}

fn page(read: LogRead) -> super::LogPage {
    match read {
        LogRead::Page(page) => page,
        LogRead::Truncated(_) | LogRead::NotHeld | LogRead::OnDisk(_) => {
            panic!("expected a page")
        }
    }
}

/// A trim-point jump whose base still counts a record below the floor
/// (the truncation that let the peer's floor rise lies above it, unfolded
/// here) serves a read there as not held — never a page, never
/// `Truncated` — and serves every position at or past the floor.
#[test]
fn a_jumped_fold_behind_its_truncation_does_not_hold_the_base_records() {
    let commands = [
        claim(),
        write(0, &[b"a"]),
        write(1, &[b"b"]),
        write(2, &[b"c"]),
        crate::test_support::control_command(Control::Truncate {
            leader: LeaderUuid(1),
            up_to: Seq(1),
            seen: Seq(u64::MAX),
        }),
    ];
    let mut r = replica(&commands[..1]);
    let base = JournalState {
        leader: Some(LeaderUuid(1)),
        term: 1,
        next_seq: Seq(1),
        first_seq: Seq(0),
        clients: std::collections::BTreeMap::default(),
    };
    assert_eq!(r.trim_to(Slot(2), base.clone()), base);
    r.learn(Slot(2), &commands[2]);
    r.advance(&mut Vec::new());
    assert_eq!(r.journal().first_seq, Seq(0));
    assert_eq!(r.read(Seq(0), 8, 64), LogRead::NotHeld);
    assert_eq!(bytes(&page(r.read(Seq(1), 8, 64))), vec![b"b".to_vec()]);
    // Once the fold passes the truncation, the gap is `Truncated`.
    r.learn(Slot(3), &commands[3]);
    r.learn(Slot(4), &commands[4]);
    r.advance(&mut Vec::new());
    assert_eq!(r.journal().first_seq, Seq(1));
    assert!(matches!(r.read(Seq(0), 8, 64), LogRead::Truncated(_)));
}

fn bytes(page: &super::LogPage) -> Vec<Vec<u8>> {
    page.records.iter().map(|v| v.to_vec()).collect()
}

/// A floor keeps every record a retained slot's verdict read, not only
/// the journal's first retained one: a node that refolds from the floor
/// judges a retry above it exactly as before.
#[test]
fn a_floor_keeps_every_record_a_retained_slot_compares_against() {
    let commands = [
        claim(),
        write(0, &[b"a"]),
        write(1, &[b"b"]),
        write(0, &[b"a"]), // a retry of position 0
        crate::test_support::control_command(Control::Truncate {
            leader: LeaderUuid(1),
            up_to: Seq(1),
            seen: Seq(u64::MAX),
        }),
    ];
    let mut r = replica(&commands);
    assert!(matches!(
        r.only_outcome_at(Slot(3)),
        Some(Outcome::Duplicate { .. })
    ));
    // The first retained record (position 1) sits at slot 2, but slot
    // 3's verdict read position 0 at slot 1: the floor stops at slot 1.
    assert_eq!(r.compaction_target(), Some(Slot(0)));
    let first = Slot(1);
    let sealed = r.truncate(first);
    let mut recs = records(&commands);
    recs.retain(|slot, _| *slot >= first);
    let rebooted = Held::boot(Some(Slot(4)), first, sealed, &recs);
    assert!(matches!(
        rebooted.only_outcome_at(Slot(3)),
        Some(Outcome::Duplicate { .. })
    ));
    assert_eq!(rebooted.journal(), r.journal());
}

/// The commands of a journal whose retry (slot 2, of position 0) lies
/// below the slot holding the first retained record (slot 4, position 2):
/// the target lets slots up to 3 go, but a floor between the retry's
/// record and the retry would drop the record the retry reads.
fn retry_below_the_first_record() -> [Command; 6] {
    [
        claim(),
        write(0, &[b"a"]),
        write(0, &[b"a"]), // a retry of position 0
        write(1, &[b"b"]),
        write(2, &[b"c"]),
        truncate_to(2, 1),
    ]
}

#[test]
fn a_truncation_below_the_target_keeps_the_record_a_retry_above_it_reads() {
    let commands = retry_below_the_first_record();
    let mut r = replica(&commands);
    assert_eq!(r.compaction_target(), Some(Slot(3)));
    assert!(matches!(
        r.only_outcome_at(Slot(2)),
        Some(Outcome::Duplicate { .. })
    ));
    // A caller that asks for less than the target: drop up to slot 1. The
    // retry at slot 2 reads position 0 at slot 1, so the floor stops at 1.
    assert_eq!(r.compaction_floor(Slot(1)), Some(Slot(0)));
    assert_eq!(r.compaction_floor(Slot(2)), Some(Slot(2))); // the retry goes with its record
    assert_eq!(r.compaction_floor(Slot(3)), Some(Slot(3)));
    assert_eq!(r.compaction_floor(Slot(9)), Some(Slot(3)));
    assert_eq!(r.compaction_floor(Slot(0)), Some(Slot(0)));
    let first = Slot(1);
    let sealed = r.truncate(first);
    let mut recs = records(&commands);
    recs.retain(|slot, _| *slot >= first);
    let rebooted = Held::boot(Some(Slot(5)), first, sealed, &recs);
    assert!(matches!(
        rebooted.only_outcome_at(Slot(2)),
        Some(Outcome::Duplicate { .. })
    ));
    assert_eq!(rebooted.journal(), r.journal());
}

/// The fold notes the lowest position that the retries of a slot read, and
/// nothing for a write that no slot below can hold: one that is accepted,
/// ahead of the journal, or truncated before its slot.
#[test]
fn the_fold_notes_the_lowest_retry_of_a_slot() {
    let batch = |writes: &[(u64, &[u8])]| {
        let requests = writes
            .iter()
            .flat_map(|(seq, bytes)| write(*seq, &[*bytes]).requests().to_vec());
        Command::Batch(requests.collect())
    };
    let r = replica(&[
        claim(),
        write(0, &[b"a"]),
        write(1, &[b"b"]),
        write(9, &[b"z"]),              // ahead of the journal
        batch(&[(1, b"b"), (0, b"a")]), // two retries
        batch(&[(2, b"c"), (2, b"c")]), // accepted, then again in its own slot
        truncate_to(1, 1),
        write(0, &[b"a"]), // truncated before its slot
        write(1, &[b"b"]),
    ]);
    let noted: Vec<_> = r.retries.iter().map(|(slot, seq)| (*slot, *seq)).collect();
    assert_eq!(noted, [(Slot(4), Seq(0)), (Slot(8), Seq(1))]);
}

#[test]
#[should_panic(expected = "the fold noted every retry that a truncation keeps")]
fn a_truncation_with_a_forgotten_retry_panics() {
    let mut r = replica(&retry_below_the_first_record());
    r.retries.clear();
    let _ = r.truncate(Slot(2));
}

#[test]
#[should_panic(expected = "a truncation keeps every record a retry above it reads")]
fn a_truncation_between_a_retry_and_its_record_panics() {
    let commands = retry_below_the_first_record();
    let mut r = replica(&commands);
    let _ = r.truncate(Slot(2));
}

#[test]
fn a_truncation_below_a_jumped_floor_keeps_the_floor() {
    // A node that jumped to slot 2 holds nothing below it: positions 0
    // and 1 lie in slots it never saw. A `Truncate` to position 1 folded
    // after the jump names a record that is already gone here.
    let base = JournalState {
        leader: Some(LeaderUuid(1)),
        term: 1,
        next_seq: Seq(2),
        first_seq: Seq(0),
        clients: std::collections::BTreeMap::default(),
    };
    let commands = [
        claim(),
        write(0, &[b"a"]),
        write(2, &[b"c"]),
        crate::test_support::control_command(Control::Truncate {
            leader: LeaderUuid(1),
            up_to: Seq(1),
            seen: Seq(u64::MAX),
        }),
    ];
    let mut recs = records(&commands);
    recs.retain(|slot, _| *slot >= Slot(2));
    let r = Held::boot(Some(Slot(3)), Slot(2), base, &recs);
    assert_eq!(r.journal().first_seq, Seq(1));
    assert_eq!(r.compaction_target(), Some(Slot(1)), "the floor stays");
}

#[test]
fn a_read_is_dense_by_position_and_skips_every_hole() {
    let r = replica(&[
        claim(),
        write(0, &[b"a", b"b"]),
        Command::Noop,
        write(0, &[b"a", b"b"]), // a retry: acked, no position
        write(9, &[b"gap"]),     // refused: no position
        write(2, &[b"c"]),
    ]);
    let p = page(r.read(Seq(0), 64, 1024));
    assert_eq!(bytes(&p), vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]);
    assert_eq!(p.next(), Seq(3));
    assert_eq!(p.state.next_seq, Seq(3));
    assert!(matches!(
        r.only_outcome_at(Slot(3)),
        Some(Outcome::Duplicate { .. })
    ));
    assert!(matches!(
        r.only_outcome_at(Slot(4)),
        Some(Outcome::Refused(_))
    ));
}

#[test]
fn a_read_may_start_inside_a_batch_and_is_bounded() {
    let r = replica(&[claim(), write(0, &[b"xxxx", b"yyyy", b"z"])]);
    let p = page(r.read(Seq(1), 64, 1024));
    assert_eq!(bytes(&p), vec![b"yyyy".to_vec(), b"z".to_vec()]);
    let p = page(r.read(Seq(0), 64, 1));
    assert_eq!(p.records.len(), 1, "a page always carries one record");
    let p = page(r.read(Seq(0), 2, 1024));
    assert_eq!(p.next(), Seq(2));
}

#[test]
fn a_read_at_the_end_is_empty_and_below_first_seq_is_truncated() {
    let r = replica(&[
        claim(),
        write(0, &[b"a"]),
        write(1, &[b"b"]),
        crate::test_support::control_command(Control::Truncate {
            leader: LeaderUuid(1),
            up_to: Seq(1),
            seen: Seq(u64::MAX),
        }),
    ]);
    let p = page(r.read(Seq(2), 64, 64));
    assert!(
        p.records.is_empty(),
        "a read at the end of the log returns no record"
    );
    let p = page(r.read(Seq(7), 64, 64));
    assert_eq!(p.next(), Seq(7));
    assert!(matches!(r.read(Seq(0), 64, 64), LogRead::Truncated(s) if s.first_seq == Seq(1)));
}

#[test]
fn truncation_keeps_the_write_holding_the_first_record_and_seals_its_base() {
    let mut r = replica(&[
        claim(),
        write(0, &[b"a"]),
        write(1, &[b"b", b"c"]),
        crate::test_support::control_command(Control::Truncate {
            leader: LeaderUuid(1),
            up_to: Seq(2),
            seen: Seq(u64::MAX),
        }),
    ]);
    // Slot 2 holds position 2: everything below it may go.
    assert_eq!(r.compaction_target(), Some(Slot(1)));
    let base = r.truncate(Slot(2));
    assert_eq!(base.next_seq, Seq(1));
    assert_eq!(base.term, 1);
    let p = page(r.read(Seq(2), 64, 64));
    assert_eq!(bytes(&p), vec![b"c".to_vec()]);
    // A reboot from the sealed base folds to the same head.
    let kept: Vec<Command> = r.chosen_commands();
    let mut recs = BTreeMap::new();
    for (i, c) in kept.iter().enumerate() {
        recs.insert(
            Slot(2 + i as u64),
            (
                Ballot {
                    round: 1,
                    node: NodeId(1),
                    step: 0,
                },
                c.clone(),
            ),
        );
    }
    let rebooted = Held::boot(Some(Slot(3)), Slot(2), base, &recs);
    assert_eq!(rebooted.journal(), r.journal());
}

/// A client's request, of client 7 with id `id`, that writes `records` at
/// `seq`.
fn client_write(id: u64, seq: u64, records: &[&[u8]]) -> Command {
    Command::single(crate::journal::Request {
        client: crate::journal::ClientId(7),
        id: crate::journal::RequestId(id),
        reply_to: crate::journal::ClientAddress::default(),
        op: crate::journal::Op::Write(Entry {
            leader: LeaderUuid(1),
            seq: Seq(seq),
            records: records.iter().map(|r| Value::from(r.to_vec())).collect(),
        }),
    })
}

/// The sealed base at each floor holds the client table of the slots below
/// it, row by row: a request that ran (a refused one too) sets the row of
/// its client, and a copy, an older request and a request of no client set
/// none. A replica that folded only those slots holds the same state.
#[test]
fn the_base_at_each_floor_holds_the_table_of_the_slots_below_it() {
    let of = |client: u64, command: &Command| {
        let mut request = command.requests()[0].clone();
        request.client = crate::journal::ClientId(client);
        request
    };
    let first = client_write(5, 0, &[b"a"]);
    let commands = [
        claim(),
        first.clone(),
        // One batch: another client, then a write ahead of the journal.
        Command::Batch(vec![
            of(8, &client_write(1, 1, &[b"b"])),
            of(9, &client_write(3, 7, &[b"x"])),
        ]),
        first,
        client_write(6, 2, &[b"c"]),
        client_write(5, 3, &[b"old"]),
        write(3, &[b"d"]),
    ];
    let whole = replica(&commands);
    let outcomes = |slot: u64| whole.outcomes_at(Slot(slot)).expect("a folded slot");
    assert!(matches!(outcomes(2)[1], Outcome::Refused(_)));
    assert!(matches!(outcomes(3)[..], [Outcome::Repeat(_)]));
    assert!(matches!(outcomes(5)[..], [Outcome::Stale]));
    assert_eq!(whole.journal().clients.len(), 3);
    for floor in 1..=commands.len() {
        let mut r = replica(&commands);
        let base = r.trim_to(Slot(floor as u64), JournalState::default());
        assert_eq!(base, replica(&commands[..floor]).journal(), "floor {floor}");
        assert_eq!(r.journal(), whole.journal(), "floor {floor}: the head");
    }
}

/// The client table crosses each drop of the prefix: a truncation seals
/// it, a reboot from the sealed base and a trim-point jump to it take it.
/// A copy of a request that ran below the floor then gets the first
/// outcome again on each of them, and runs no second time.
#[test]
fn the_client_table_crosses_a_truncation_a_reboot_and_a_trim_jump() {
    let ran = client_write(5, 0, &[b"a"]);
    let commands = [
        claim(),
        ran.clone(),
        write(1, &[b"b"]),
        crate::test_support::control_command(Control::Truncate {
            leader: LeaderUuid(1),
            up_to: Seq(1),
            seen: Seq(u64::MAX),
        }),
    ];
    let first = Outcome::Accepted {
        seq: Seq(0),
        count: 1,
    };
    let repeat = [Outcome::Repeat(Box::new(first.clone()))];
    let mut r = replica(&commands);
    assert_eq!(r.outcomes_at(Slot(1)), Some(vec![first]));
    assert_eq!(r.compaction_target(), Some(Slot(1)));
    let base = r.truncate(Slot(2));
    assert_eq!(base.clients.len(), 1, "the sealed base holds the table");
    // A reboot from the sealed base, and a node that jumps to it, each
    // hold only the slots at and past the floor.
    let mut kept = BTreeMap::new();
    for (i, c) in r.chosen_commands().into_iter().enumerate() {
        kept.insert(
            Slot(2 + i as u64),
            (
                Ballot {
                    round: 1,
                    node: NodeId(1),
                    step: 0,
                },
                c,
            ),
        );
    }
    let mut rebooted = Held::boot(Some(Slot(3)), Slot(2), base.clone(), &kept);
    let mut jumped = replica(&commands[..1]);
    assert_eq!(jumped.trim_to(Slot(2), base.clone()), base);
    jumped.learn(Slot(2), &commands[2]);
    jumped.learn(Slot(3), &commands[3]);
    jumped.advance(&mut Vec::new());
    for (name, party) in [
        ("truncated", &mut r),
        ("rebooted", &mut rebooted),
        ("jumped", &mut jumped),
    ] {
        party.learn(Slot(4), &ran);
        party.advance(&mut Vec::new());
        assert_eq!(party.outcomes_at(Slot(4)), Some(repeat.to_vec()), "{name}");
        assert_eq!(
            party.journal().next_seq,
            Seq(2),
            "{name}: the copy wrote nothing"
        );
    }
}

/// The result batches of a replica take the unbatchers in turn, from
/// the first; with no unbatcher they name none. A slot that answers no
/// client sends no batch and takes no turn.
#[test]
fn result_batches_take_the_unbatchers_in_turn() {
    use super::{Answers, Committed, UnbatcherTurn};
    use crate::membership::UnbatcherId;
    let answered = |slot: u64| Committed {
        slot: Slot(slot),
        ballot: Ballot {
            round: 1,
            node: NodeId(1),
            step: 0,
        },
        command: client_write(slot + 1, slot, &[b"a"]),
        outcomes: vec![Outcome::Accepted {
            seq: Seq(slot),
            count: 1,
        }],
    };
    let silent = Committed {
        command: write(0, &[b"a"]),
        ..answered(9)
    };
    let mut turn = UnbatcherTurn::default();
    let mut to = |c: &Committed, count| turn.batch(c, Answers::Every, count).map(|b| b.unbatcher);
    assert_eq!(to(&answered(0), 0), Some(None));
    assert_eq!(to(&silent, 3), None);
    let ids: Vec<_> = (0..4).map(|s| to(&answered(s), 3)).collect();
    let expected = [0, 1, 2, 0].map(|i| Some(Some(UnbatcherId(i))));
    assert_eq!(ids, expected);
}

#[test]
fn a_hole_below_the_prefix_stops_the_fold_until_it_heals() {
    let mut recs = records(&[claim(), write(0, &[b"a"]), write(1, &[b"b"])]);
    let lost = recs.remove(&Slot(1)).expect("slot 1").1;
    let mut r = Held::boot(Some(Slot(2)), Slot(0), JournalState::default(), &recs);
    assert_eq!(r.fold_hole(), Some(Slot(1)));
    assert!(!r.covers(Some(Slot(1))));
    r.learn(Slot(1), &lost);
    assert_eq!(r.fold_hole(), None);
    assert_eq!(r.journal().next_seq, Seq(2));
}

fn truncate_to(up_to: u64, leader: u128) -> Command {
    crate::test_support::control_command(Control::Truncate {
        leader: LeaderUuid(leader),
        up_to: Seq(up_to),
        seen: Seq(u64::MAX),
    })
}

/// An unfenced `Write`: no leader, and the journal picks its position.
fn append(records: &[&[u8]]) -> Command {
    crate::test_support::write_command(Entry {
        leader: LeaderUuid(0),
        seq: Seq(0),
        records: records.iter().map(|r| Value::from(r.to_vec())).collect(),
    })
}

/// An empty replica that learns `commands` from slot 0 and
/// walks them, as a live node does. Returns the replica and the walk's
/// compaction target.
fn walked(commands: &[Command]) -> (Held, Option<Slot>) {
    let mut r = Held::boot(None, Slot(0), JournalState::default(), &BTreeMap::new());
    for (i, c) in commands.iter().enumerate() {
        r.learn(Slot(i as u64), c);
    }
    let target = r.advance(&mut Vec::new());
    assert_eq!(r.committed().len(), commands.len(), "the walk applied all");
    (r, target)
}

/// A retained retry above the floor keeps the record it read. Slot 3
/// retries position 0, so slot 1 (which holds position 0) stays. A caller
/// that compacts to the walk's target passes the check.
#[test]
fn a_compaction_to_the_walk_target_passes_the_check() {
    let commands = [
        claim(),
        write(0, &[b"a"]),
        write(1, &[b"b"]),
        write(0, &[b"a"]),
        truncate_to(1, 1),
    ];
    let (mut r, target) = walked(&commands);
    assert!(matches!(
        r.only_outcome_at(Slot(3)),
        Some(Outcome::Duplicate { .. })
    ));
    assert_eq!(target, Some(Slot(0)), "only the claim at slot 0 may go");
    r.truncate(Slot(1));
    r.assert_compacted();
    // The check judges one walk once: a second call has nothing to judge.
    r.assert_compacted();
    assert_eq!(bytes(&page(r.read(Seq(1), 8, 64))), vec![b"b".to_vec()]);
}

/// A caller that does not compact after a walk that folded a `Truncate`
/// fails the check: the floor slot holds no record anyone needs.
#[test]
#[should_panic(expected = "a compaction leaves a needed slot at the floor")]
fn a_skipped_compaction_fails_the_check() {
    let commands = [
        claim(),
        write(0, &[b"a"]),
        write(1, &[b"b"]),
        write(0, &[b"a"]),
        truncate_to(1, 1),
    ];
    let (mut r, target) = walked(&commands);
    assert_eq!(target, Some(Slot(0)));
    r.assert_compacted();
}

/// A walk that folded no `Truncate` is not judged, whatever the floor.
#[test]
fn a_walk_without_a_truncate_is_not_judged() {
    let (mut r, target) = walked(&[claim(), write(0, &[b"a"]), write(1, &[b"b"])]);
    assert_eq!(target, None, "no truncation: nothing to compact");
    assert_eq!(r.compaction_target(), Some(Slot(0)));
    r.assert_compacted();
}

/// A write under the unset uuid is no retry. When it names a position
/// already in the journal, it never holds the floor down. The floor goes up to
/// the write that holds the first record. A write is found by the position
/// the journal gave it, not by the position it names.
#[test]
fn a_floor_under_appends_follows_the_first_record_only() {
    let commands = [
        append(&[b"a"]),
        append(&[b"b"]),
        append(&[b"c"]),
        truncate_to(2, 0),
    ];
    let (mut r, target) = walked(&commands);
    assert_eq!(
        r.accepted_at(Seq(1)).map(|e| e.records.clone()),
        Some(vec![Value::from(b"b".to_vec())])
    );
    assert_eq!(target, Some(Slot(1)), "slots 0 and 1 hold dropped records");
    r.truncate(Slot(2));
    r.assert_compacted();
    assert_eq!(bytes(&page(r.read(Seq(2), 8, 64))), vec![b"c".to_vec()]);
    assert!(matches!(r.read(Seq(1), 8, 64), LogRead::Truncated(s) if s.first_seq == Seq(2)));
}

/// A journal that was released holds writes of both kinds. A retry under a
/// uuid keeps the record it read, and an append never does.
#[test]
fn a_retry_keeps_its_record_across_a_release() {
    let release = crate::test_support::control_command(Control::SetLeader {
        new: None,
        old: Some(LeaderUuid(1)),
    });
    let commands = [
        claim(),
        write(0, &[b"a"]),
        write(1, &[b"b"]),
        release,
        append(&[b"c"]),
        write(1, &[b"b"]),
        truncate_to(2, 0),
    ];
    let (mut r, target) = walked(&commands);
    assert!(matches!(
        r.only_outcome_at(Slot(5)),
        Some(Outcome::Duplicate { .. })
    ));
    assert_eq!(target, Some(Slot(1)), "slot 5 read the record of slot 2");
    r.truncate(Slot(2));
    r.assert_compacted();
}

/// A trim-point jump below a fold that already passed the point keeps the
/// node's own journal state. The peer's sealed state is not used. The new
/// base is the node's own state at the point, and only the prefix below
/// the point goes.
#[test]
fn a_trim_point_below_the_fold_keeps_the_own_state() {
    let commands = [
        claim(),
        write(0, &[b"a"]),
        write(1, &[b"b"]),
        write(2, &[b"c"]),
    ];
    let mut r = replica(&commands);
    let head = r.journal();
    let peer = JournalState {
        leader: Some(LeaderUuid(9)),
        term: 7,
        next_seq: Seq(50),
        first_seq: Seq(40),
        clients: std::collections::BTreeMap::default(),
    };
    let base = r.trim_to(Slot(2), peer);
    assert_eq!(
        base,
        replica(&commands[..2]).journal(),
        "the own state at 2"
    );
    assert_eq!(r.journal_base(), base);
    assert_eq!(r.journal(), head, "the fold's head does not move");
    assert_eq!(r.folded(), Slot(4));
    assert_eq!(r.chosen_index(), Some(Slot(3)));
    assert_eq!(r.chosen().iter().next(), Some(&Slot(2)));
    assert_eq!(r.read(Seq(0), 8, 64), LogRead::NotHeld);
    assert_eq!(
        bytes(&page(r.read(Seq(1), 8, 64))),
        vec![b"b".to_vec(), b"c".to_vec()]
    );
}

/// The byte budget of a read counts across writes. The page stops before
/// the record that goes over the budget. The record limit stops a page at
/// a write boundary too.
#[test]
fn a_read_budget_spans_several_writes() {
    let r = replica(&[
        claim(),
        write(0, &[b"aa"]),
        write(1, &[b"bb"]),
        write(2, &[b"cc"]),
    ]);
    let p = page(r.read(Seq(0), 64, 4));
    assert_eq!(bytes(&p), vec![b"aa".to_vec(), b"bb".to_vec()]);
    assert_eq!(p.next(), Seq(2));
    let p = page(r.read(Seq(0), 64, 5));
    assert_eq!(p.records.len(), 2, "a third record would need 6 bytes");
    let p = page(r.read(Seq(1), 1, 64));
    assert_eq!(bytes(&p), vec![b"bb".to_vec()]);
}

/// A floor left on a slot that holds no record fails the check, even when
/// the journal's first record sits right at the base: slot 1 holds the
/// first `Truncate` and no record, and slot 2 holds position 1, the first
/// record. The floor may go up to slot 2, so slot 1 is not needed.
#[test]
#[should_panic(expected = "a compaction leaves a needed slot at the floor")]
fn a_floor_on_a_slot_without_records_fails_the_check() {
    let commands = [
        append(&[b"a"]),
        truncate_to(1, 0),
        append(&[b"b"]),
        truncate_to(1, 0),
    ];
    let (mut r, target) = walked(&commands);
    assert_eq!(target, Some(Slot(1)), "slot 2 holds the first record");
    r.truncate(Slot(1));
    r.assert_compacted();
}

/// A refused write is never a retained retry: a foreign writer's write at
/// the journal's next position reads no record, so it holds no floor down.
#[test]
fn a_refused_write_at_the_next_position_holds_no_floor() {
    let foreign = crate::test_support::write_command(Entry {
        leader: LeaderUuid(2),
        seq: Seq(2),
        records: vec![Value::from(b"x".to_vec())],
    });
    let commands = [
        claim(),
        write(0, &[b"a"]),
        write(1, &[b"b"]),
        foreign,
        truncate_to(1, 1),
    ];
    let (r, target) = walked(&commands);
    assert!(
        !matches!(r.only_outcome_at(Slot(3)), Some(Outcome::Accepted { .. })),
        "{:?}",
        r.only_outcome_at(Slot(3))
    );
    assert_eq!(target, Some(Slot(1)), "slot 2 holds the first record");
    assert_eq!(r.compaction_target(), target);
}

/// The fold never stops at a slot it holds chosen below the first unchosen
/// slot: `assert_invariants` names a fold left behind.
#[test]
#[should_panic(expected = "the journal fold stops only at a slot it does not hold")]
fn a_fold_left_behind_fails_the_invariants() {
    let mut r = replica(&[claim(), write(0, &[b"a"]), write(1, &[b"b"])]);
    r.folded = Slot(1);
    r.assert_invariants(Slot(0));
}

/// The replica reads a chosen command from the records its deployment
/// holds, and keeps no copy: a slot it does not know chosen reads as
/// nothing, even when the records hold a command there.
#[test]
fn a_chosen_command_is_read_from_the_records_and_only_at_a_chosen_slot() {
    let mut r = replica(&[claim(), write(0, &[b"a"])]);
    assert_eq!(r.chosen_at(Slot(1)), Some(&write(0, &[b"a"])));
    assert_eq!(r.chosen_at(Slot(2)), None, "slot 2 is not chosen");
    let mut log = records(&[claim(), write(0, &[b"a"])]);
    log.insert(Slot(2), (Ballot::zero(), write(1, &[b"b"])));
    assert_eq!(
        r.replica.chosen_at(&log, Slot(2)),
        None,
        "an accepted record that is not chosen is not read"
    );
    r.learn(Slot(2), &write(1, &[b"b"]));
    let _ = r.advance(&mut Vec::new());
    assert_eq!(r.chosen_at(Slot(2)), Some(&write(1, &[b"b"])));
    assert_eq!(
        r.accepted_at(Seq(1)).map(|e| e.records.clone()),
        Some(vec![Value::from(b"b")])
    );
    assert_eq!(r.chosen_commands().len(), 3);
}

/// A learn whose record the deployment did not write first breaks the
/// coupling of a chosen slot and its record.
#[test]
#[should_panic(expected = "a learned slot's record carries the learned command")]
fn a_learn_with_no_record_is_refused() {
    let mut r = replica(&[claim()]);
    let log = records(&[claim()]);
    r.replica.learn(&log, Slot(1), &write(0, &[b"a"]));
}

/// A learn whose record holds another command is refused the same way.
#[test]
#[should_panic(expected = "a learned slot's record carries the learned command")]
fn a_learn_over_another_record_is_refused() {
    let mut r = replica(&[claim()]);
    let log = records(&[claim(), write(0, &[b"x"])]);
    r.replica.learn(&log, Slot(1), &write(0, &[b"a"]));
}

/// A store that lost the record of a slot the replica knows chosen is a
/// broken deployment, never a missing value.
#[test]
#[should_panic(expected = "a slot known chosen holds its record in the chosen log")]
fn a_chosen_slot_with_no_record_fails_its_read() {
    let r = replica(&[claim(), write(0, &[b"a"])]);
    let log = records(&[claim()]);
    let _ = r.replica.chosen_at(&log, Slot(1));
}

/// #2208 (memory grows with each write): the replica stores no state and no
/// outcome for a slot that only accepted writes, and one small row for each
/// write. The reads give both again, at every slot.
#[test]
fn a_slot_of_accepted_writes_keeps_one_row_for_each_write() {
    let request = |seq, records: &[&[u8]]| write(seq, records).requests()[0].clone();
    let commands = [
        claim(),
        Command::Batch(vec![request(0, &[b"a", b"b"]), request(2, &[b"c"])]),
        Command::Noop,
        write(3, &[b"d"]),
        // A batch with a refused write keeps its outcomes.
        Command::Batch(vec![request(4, &[b"e"]), request(9, &[b"x"])]),
        write(5, &[b"f", b"g"]),
    ];
    let r = replica(&commands);
    assert_eq!(
        r.history.keys().collect::<Vec<_>>(),
        [&Slot(0)],
        "only the claim moved the leader"
    );
    assert_eq!(
        r.outcomes.keys().collect::<Vec<_>>(),
        [&Slot(0), &Slot(4)],
        "only the claim and the refused write did more than accept"
    );
    assert_eq!(r.accepted.len(), 5);
    assert!(
        std::mem::size_of::<super::Accepted>() <= 24,
        "a row stays small"
    );
    // A model that stores every state and every outcome.
    let mut model = JournalState::default();
    for (slot, command) in (0..).map(Slot).zip(&commands) {
        assert_eq!(r.state_at(slot), model.scalars(), "before {slot}");
        let outcomes: Vec<Outcome> = command
            .requests()
            .iter()
            .map(|request| model.apply(request, |_| None))
            .collect();
        let stored = r.outcomes_at(slot);
        assert_eq!(stored.is_none(), outcomes.is_empty(), "{slot}");
        assert_eq!(stored.unwrap_or_default(), outcomes, "{slot}");
    }
    assert_eq!(r.state_at(Slot(6)), model.scalars());
}

/// #2208: a truncation gives back the memory of the rows it drops.
#[test]
fn a_truncation_frees_the_rows_of_the_index() {
    let writes = (0..1_000).map(|seq| write(seq, &[b"a"]));
    let truncate = crate::test_support::control_command(Control::Truncate {
        leader: LeaderUuid(1),
        up_to: Seq(990),
        seen: Seq(1_000),
    });
    let commands: Vec<Command> = std::iter::once(claim())
        .chain(writes)
        .chain([truncate])
        .collect();
    let mut r = replica(&commands);
    assert!(r.accepted.capacity() >= 1_000);
    r.truncate(Slot(991));
    assert_eq!(r.accepted.len(), 10);
    assert!(r.accepted.capacity() < 100, "the dropped rows are freed");
}

/// A window past the chosen prefix names records that no learner holds.
#[test]
#[should_panic(expected = "the window lies between the floor and the first unchosen slot")]
fn a_window_past_the_chosen_prefix_fails_the_check() {
    let mut r = replica(&[Command::Noop]);
    r.replica.window = Slot(99);
    r.replica.assert_window_invariants();
}

/// Only a retry of a held position reads an old record. An append carries
/// position 0 and compares with nothing, and so does a write that the journal
/// answers as truncated, while its record is not dropped yet.
#[test]
fn only_a_retry_of_a_held_position_reads_an_old_record() {
    let commands = [
        claim(),
        write(0, &[b"a"]),
        write(1, &[b"b"]),
        write(2, &[b"c"]),
    ];
    let mut r = replica(&commands);
    r.replica.window = Slot(4);
    let reads = |r: &Held, command: &Command| -> Vec<Slot> {
        r.replica.reads_of(command).into_iter().collect()
    };
    assert_eq!(reads(&r, &commands[1]), [Slot(1)]);
    assert_eq!(reads(&r, &append(&[b"a"])), []);
    r.replica.state.first_seq = Seq(1);
    assert_eq!(reads(&r, &commands[1]), []);
    assert_eq!(reads(&r, &commands[2]), [Slot(2)]);
}
