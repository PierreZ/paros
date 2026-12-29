//! The window of a node ([`Replica::window`](crate::replica::Replica::window)):
//! its old learned records are only on disk.

use super::*;
use crate::contract::limits::CATCHUP_BATCH;
use crate::contract::write::MustSync;
use crate::journal::Seq;
use crate::replica::LogRead;
use crate::replica::window::OldPulls;
use crate::types::Weigh;
use std::collections::BTreeSet;

const SMALL: Limits = Limits {
    window_bytes: 0,
    ..Limits::DEFAULT
};

/// A leader with no memory for old records, two followers that keep every
/// record, and a claim and two writes chosen, folded and below the floor point.
fn small_leader() -> [ColocatedNode; 3] {
    let nodes = leader_with(SMALL);
    assert_eq!(nodes[0].replica().window(), Slot(3), "all is only on disk");
    nodes
}

/// The same three nodes, where the leader runs under `limits`.
fn leader_with(limits: Limits) -> [ColocatedNode; 3] {
    let mut nodes = cluster::<3>();
    nodes[0] = limited_node(0, &[0, 1, 2], limits);
    make_leader(&mut nodes, 0);
    let _ = nodes[0].propose_anonymous_control(Control::SetLeader {
        new: Some(LeaderUuid(1)),
        old: None,
    });
    pump(&mut nodes, 0);
    for seq in 0..2 {
        let _ = nodes[0].propose_entry(entry(1, seq, 10));
        pump(&mut nodes, 0);
    }
    // The acks of a beat carry the reports, and the next beat their floor
    // point.
    for _ in 0..3 {
        nodes[0].tick();
        pump(&mut nodes, 0);
    }
    assert_eq!(nodes[0].learned_floor(), Slot(0), "nothing is truncated");
    nodes
}

/// The newest records stay in memory, as many as the limit has room for, and
/// no more than the older ones go.
#[test]
fn the_newest_records_stay_in_memory() {
    let whole = small_leader();
    let (_, last) = whole[1].learned_record(Slot(2)).expect("a held slot");
    let limits = Limits {
        window_bytes: last.footprint(),
        ..Limits::DEFAULT
    };
    let nodes = leader_with(limits);
    assert_eq!(nodes[0].replica().window(), Slot(2), "the last write stays");
    assert_eq!(nodes[0].chosen_at(Slot(1)), None, "only on disk");
    assert!(nodes[0].chosen_at(Slot(2)).is_some(), "in memory");
}

/// A record with no client byte takes memory too: a limit bounds a log of
/// control commands, which weigh nothing.
#[test]
fn a_command_with_no_bytes_takes_memory() {
    let whole = small_leader();
    let (_, claim) = whole[1].learned_record(Slot(0)).expect("a held slot");
    assert_eq!(claim.weight(), 0, "a control command has no client byte");
    assert_eq!(claim.footprint(), 80 + 144, "a slot and one request");
    assert_eq!(Command::Noop.footprint(), 80, "a slot");
    let (_, write) = whole[1].learned_record(Slot(1)).expect("a held slot");
    assert_eq!(write.footprint(), 80 + 144 + 48 + write.weight());
    let sizes = (0..3).filter_map(|slot| whole[1].learned_record(Slot(slot)));
    let all: u64 = sizes.map(|(_, command)| command.footprint()).sum();
    for (window_bytes, window) in [(all, Slot(0)), (all - 1, Slot(1))] {
        let nodes = leader_with(Limits {
            window_bytes,
            ..Limits::DEFAULT
        });
        assert_eq!(nodes[0].replica().window(), window, "limit {window_bytes}");
    }
}

/// Many learners ask for old records at once: a bounded number of them is kept,
/// and each other one asks again.
#[test]
fn the_learners_that_wait_are_bounded() {
    let nodes = small_leader();
    let mut pulls = OldPulls::default();
    for id in 0..100 {
        let pull = (NodeId(id), Slot(1), None);
        assert!(pulls.defer(&nodes[0].replica, &nodes[0].learned, pull));
    }
}

/// A new request of a learner ends its old one, and no other learner's.
#[test]
fn a_new_request_ends_the_old_one_of_the_same_learner() {
    let nodes = small_leader();
    let (replica, log) = (&nodes[0].replica, &nodes[0].learned);
    let mut pulls = OldPulls::default();
    for (id, from) in [(1, 1), (2, 2)] {
        assert!(pulls.defer(replica, log, (NodeId(id), Slot(from), None)));
    }
    pulls.forget(NodeId(1));
    assert_eq!(pulls.recalls(replica, log), vec![Slot(2)]);
}

/// A request that waits for a slot below the floor is a broken invariant: no
/// disk holds the slot.
#[test]
#[should_panic(expected = "a request that waits names a retained slot")]
fn a_request_below_the_floor_fails_the_check() {
    let nodes = small_leader();
    let mut pulls = OldPulls::default();
    let pull = (NodeId(1), Slot(1), None);
    assert!(pulls.defer(&nodes[0].replica, &nodes[0].learned, pull));
    pulls.assert_invariants(Slot(2));
}

/// A page of no record needs nothing from the disk.
#[test]
fn a_read_of_no_record_waits_for_nothing() {
    let nodes = small_leader();
    let none = nodes[0].read_log(Seq(0), 0, 1 << 20);
    assert_eq!(none, nodes[1].read_log(Seq(0), 0, 1 << 20));
}

/// The records of `slots`, as the disk of `holder` has them.
fn on_disk(holder: &ColocatedNode, slots: &[Slot]) -> BTreeMap<Slot, (Ballot, Command)> {
    let read = |slot: &Slot| {
        let (ballot, command) = holder.learned_record(*slot)?;
        Some((*slot, (ballot, command.clone())))
    };
    slots.iter().filter_map(read).collect()
}

/// A leader whose fold waits for its own disk opens no round for the slot
/// and asks no peer, however long the disk takes. The record ends the wait.
#[test]
fn a_leader_opens_no_round_for_a_fold_that_waits() {
    let mut nodes = small_leader();
    nodes[0].set_election_timeout(3);
    let _ = nodes[0].propose_entry(entry(1, 0, 10));
    pump(&mut nodes, 0);
    assert!(nodes[0].replica().fold_waits(), "the retry reads slot 1");
    assert_eq!(nodes[0].recalls(), vec![Slot(1)]);
    for _ in 0..12 {
        nodes[0].tick();
        let sent = drain(&mut nodes[0]);
        let work = |m: &Message| {
            matches!(
                m,
                Message::Accept { .. } | Message::Prepare { .. } | Message::CatchUpRequest { .. }
            )
        };
        assert!(
            !sent.iter().any(|(_, m)| work(m)),
            "a wait for the disk opens no round and asks no peer: {sent:?}"
        );
        deliver_all(&mut nodes, sent);
    }
    let records = on_disk(&nodes[1], &[Slot(1)]);
    nodes[0].recalled(records);
    assert!(!nodes[0].replica().fold_waits());
    assert_eq!(
        nodes[0].replica().journal(),
        nodes[1].replica().journal(),
        "the verdict is the one of a node that holds every record"
    );
}

/// A chosen value that comes again for a slot below the window changes
/// nothing.
#[test]
fn a_slot_below_the_window_is_learned_again() {
    let mut nodes = small_leader();
    let (ballot, command) = nodes[1].learned_record(Slot(1)).expect("a held slot");
    nodes[0].step(Message::Commit {
        from: Party::Node(NodeId(1)),
        ballot,
        slot: Slot(1),
        command: command.clone(),
    });
    let ready = nodes[0].ready();
    assert!(ready.writes().is_empty(), "the record is on disk already");
    ready.advance();
}

/// An old record that was damaged and learned again stays in memory until a
/// batch with an fsync goes out. The batch that writes it has none.
#[test]
fn a_healed_record_waits_for_an_fsync() {
    let nodes = small_leader();
    let mut disk = MemStorage::from_node(&nodes[1]);
    disk.rot_learned(Slot(1));
    disk.keep_recent(0);
    let mut n = ColocatedNode::new(&disk, SMALL);
    drain(&mut n);
    assert!(n.replica().window() > Slot(1));
    let (ballot, command) = nodes[1].learned_record(Slot(1)).expect("a held slot");
    n.step(Message::Commit {
        from: Party::Node(NodeId(0)),
        ballot,
        slot: Slot(1),
        command: command.clone(),
    });
    let healed = BTreeSet::from([Slot(1)]);
    assert_eq!(*n.healed(), healed);
    let ready = n.ready();
    assert_eq!(MustSync::for_batch(ready.writes()), MustSync::Relaxed);
    ready.advance();
    assert_eq!(*n.healed(), healed, "no fsync covers it yet");
    // A campaign writes its promise, with an fsync.
    n.set_election_timeout(1);
    for _ in 0..3 {
        n.tick();
        drain(&mut n);
    }
    assert!(n.healed().is_empty(), "the record is durable");
}

/// The batch of a win may leave the healed record behind ([`WriteOp::is_win`]), so the
/// node keeps it in memory until the next fsync.
#[test]
fn a_win_does_not_make_a_healed_record_durable() {
    let nodes = small_leader();
    let mut disk = MemStorage::from_node(&nodes[1]);
    disk.rot_learned(Slot(1));
    disk.keep_recent(0);
    let mut n = ColocatedNode::new(&disk, SMALL);
    let (ballot, command) = nodes[1].learned_record(Slot(1)).expect("a held slot");
    drain(&mut n);
    n.step(Message::Commit {
        from: Party::Node(NodeId(0)),
        ballot,
        slot: Slot(1),
        command: command.clone(),
    });
    let healed = BTreeSet::from([Slot(1)]);
    // The win is in the batch that learns the record again.
    n.pending_writes.push(WriteOp::Phase2Opened(ballot));
    drain(&mut n);
    assert_eq!(*n.healed(), healed, "the store may write the win alone");
    // A report covers every learned record before it, also beside a win.
    n.pending_writes.push(WriteOp::Phase2Opened(ballot));
    n.pending_writes.push(WriteOp::Report(Slot(2)));
    drain(&mut n);
    assert!(n.healed().is_empty(), "the record is durable");
}

/// A read of an old record names its slot, and the same read with the record
/// gives the page.
#[test]
fn a_read_below_the_window_names_the_slots_on_disk() {
    let nodes = small_leader();
    let LogRead::OnDisk(slots) = nodes[0].read_log(Seq(0), 10, 1 << 20) else {
        panic!("the first record is only on disk");
    };
    assert_eq!(slots, vec![Slot(1), Slot(2)]);
    let whole = nodes[1].read_log(Seq(0), 10, 1 << 20);
    let recalled = on_disk(&nodes[1], &slots);
    assert_eq!(
        nodes[0].read_log_with(&recalled, Seq(0), 10, 1 << 20),
        whole
    );
    // A page is never short because a record is on disk: with one record, the
    // read names the next slot, unless the reader wants no more.
    let one = on_disk(&nodes[1], &slots[..1]);
    let next = nodes[0].read_log_with(&one, Seq(0), 10, 1 << 20);
    assert_eq!(next, LogRead::OnDisk(vec![Slot(2)]));
    let first = nodes[0].read_log_with(&one, Seq(0), 1, 1 << 20);
    assert_eq!(first, nodes[1].read_log(Seq(0), 1, 1 << 20));
    let named = nodes[0].read_log(Seq(0), 1, 1 << 20);
    assert_eq!(
        named,
        LogRead::OnDisk(vec![Slot(1)]),
        "no more than it wants"
    );
}

/// A page of small writes names every slot that it can hold, also more than one
/// catch-up answer of them: each ask costs the driver a pass over its files.
#[test]
fn a_page_of_small_writes_names_all_its_slots_at_once() {
    let mut nodes = small_leader();
    let more = CATCHUP_BATCH as u64 + 10;
    for seq in 2..2 + more {
        let _ = nodes[0].propose_entry(entry(1, seq, 10));
        pump(&mut nodes, 0);
    }
    for _ in 0..3 {
        nodes[0].tick();
        pump(&mut nodes, 0);
    }
    let end = nodes[0].replica().window();
    assert!(end > Slot(more), "the writes are only on disk");
    let all: Vec<Slot> = (1..end.0).map(Slot).collect();
    assert_eq!(
        nodes[0].read_log(Seq(0), 1000, 1 << 20),
        LogRead::OnDisk(all.clone())
    );
    let recalled = on_disk(&nodes[1], &all);
    assert_eq!(
        nodes[0].read_log_with(&recalled, Seq(0), 1000, 1 << 20),
        nodes[1].read_log(Seq(0), 1000, 1 << 20)
    );
    // No more than the reader wants.
    let named = nodes[0].read_log(Seq(0), CATCHUP_BATCH + 1, 1 << 20);
    assert_eq!(named, LogRead::OnDisk(all[..=CATCHUP_BATCH].to_vec()));
}

/// The request of a learner that waits for old records ends when a truncation
/// drops them: the answer is the trim point, and the node names no slot that its
/// disk dropped.
#[test]
fn a_truncation_answers_the_learner_that_waits() {
    let mut nodes = small_leader();
    nodes[0].step(Message::CatchUpRequest {
        from: NodeId(1),
        from_slot: Slot(1),
        table_from: None,
    });
    assert_eq!(nodes[0].recalls(), vec![Slot(1), Slot(2)]);
    let _ = nodes[0].propose_anonymous_control(Control::Truncate {
        leader: LeaderUuid(1),
        up_to: Seq(2),
        seen: Seq(u64::MAX),
    });
    // Every record below the new floor is folded and old, so the cut needs no
    // record and lands before the disk answers.
    let mut answers = Vec::new();
    for _ in 0..8 {
        let sent = drain(&mut nodes[0]);
        let to_learner = sent.iter().filter(|(to, _)| *to == NodeId(1));
        answers.extend(to_learner.filter_map(|(_, m)| match m {
            Message::TrimmedTo { point, .. } => Some(*point),
            _ => None,
        }));
        for (to, m) in sent {
            let peer = usize::try_from(to.0).expect("an index");
            nodes[peer].step(m);
            for (_, reply) in drain(&mut nodes[peer]) {
                nodes[0].step(reply);
            }
        }
    }
    let floor = nodes[0].learned_floor();
    assert_eq!(floor, nodes[0].replica().window(), "the truncation landed");
    assert_eq!(nodes[0].recalls(), vec![], "nothing waits");
    assert_eq!(answers.first(), Some(&floor), "the request has its answer");
}

/// A leader that holds a slot which its waiting fold did not reach ignores the
/// `Recover` of a follower that missed it.
#[test]
fn a_recover_for_a_held_slot_opens_no_round_while_the_fold_waits() {
    let mut nodes = small_leader();
    let _ = nodes[0].propose_entry(entry(1, 0, 10));
    pump(&mut nodes, 0);
    assert!(nodes[0].replica().fold_waits() && nodes[0].replica().is_chosen(Slot(3)));
    let ballot = nodes[0].ballot();
    nodes[0].step(Message::Recover {
        from: NodeId(1),
        ballot,
        slot: Slot(3),
    });
    assert!(nodes[0].is_leader() && nodes[0].ballot() == ballot);
    // A slot that it does not hold needs a new round, also while the fold waits.
    nodes[0].step(Message::Recover {
        from: NodeId(1),
        ballot,
        slot: Slot(4),
    });
    assert!(nodes[0].ballot() > ballot);
}

/// A fold that waits for an old record below a damaged one still reports the
/// damaged slot as its need: the node pulls it, and never counts it as held.
#[test]
fn a_fold_that_waits_names_the_hole_above_it() {
    let mut nodes = small_leader();
    // Slot 3 is one more write, slot 4 a retry of slot 1, slot 5 a write.
    for seq in [2, 0, 3] {
        let _ = nodes[0].propose_entry(entry(1, seq, 10));
        pump(&mut nodes, 0);
        let records = on_disk(&nodes[1], &nodes[0].recalls());
        if !records.is_empty() {
            nodes[0].recalled(records);
        }
    }
    for _ in 0..3 {
        nodes[0].tick();
        pump(&mut nodes, 0);
    }
    let healed = on_disk(&nodes[1], &[Slot(3)]);
    let mut disk = MemStorage::from_node(&nodes[1]);
    disk.rot_learned(Slot(3));
    disk.rot_learned(Slot(5));
    let mut n = ColocatedNode::new(&disk, SMALL);
    for _ in 0..2 {
        nodes[0].tick();
        for (to, beat) in drain(&mut nodes[0]) {
            if to == NodeId(1) {
                n.step(beat);
            }
        }
        let _ = drain(&mut n);
    }
    assert_eq!(n.replica().window(), Slot(3), "the old records are on disk");
    n.step(Message::CatchUpResponse {
        from: NodeId(0),
        entries: healed,
        ends: None,
    });
    assert!(n.replica().fold_waits(), "the retry at slot 4 reads slot 1");
    assert_eq!(n.replica().fold_hole(), Some(Slot(5)));
}

/// A crash that keeps the chosen index over a `Truncate` and loses the cut of
/// the log: the boot folds the truncation again and cuts the log.
#[test]
fn a_boot_cuts_the_log_of_a_truncation_that_lost_its_cut() {
    let mut nodes = small_leader();
    let mut disk = MemStorage::from_node(&nodes[1]);
    let _ = nodes[0].propose_anonymous_control(Control::Truncate {
        leader: LeaderUuid(1),
        up_to: Seq(1),
        seen: Seq(u64::MAX),
    });
    let sent = drain(&mut nodes[0]);
    deliver_all(&mut nodes, sent);
    pump(&mut nodes, 0);
    let cut = nodes[1].learned_floor();
    assert!(cut > Slot(0), "the truncation cut the log");
    let slot = nodes[1].replica().chosen_index().expect("a chosen slot");
    let (ballot, command) = nodes[1].learned_record(slot).expect("held");
    disk.apply(&[
        WriteOp::Learned {
            slot,
            ballot,
            command: command.clone(),
        },
        WriteOp::SetChosenIndex(slot),
    ]);
    let mut n = ColocatedNode::new(&disk, Limits::DEFAULT);
    assert_eq!(n.learned_floor(), cut);
    let writes = n.ready().writes().to_vec();
    assert!(
        writes
            .iter()
            .any(|op| matches!(op, WriteOp::Truncate { first, .. } if *first == cut)),
        "the first batch writes the cut"
    );
}

/// A beat with a low commit makes the node push slots to its sender. The push
/// leaves the sender's own request, which waits for old records, in its place.
#[test]
fn a_push_keeps_the_request_that_waits() {
    let mut nodes = small_leader();
    nodes[0].step(Message::CatchUpRequest {
        from: NodeId(1),
        from_slot: Slot(1),
        table_from: None,
    });
    let waits = nodes[0].recalls();
    assert_eq!(waits, vec![Slot(1), Slot(2)]);
    let led = nodes[0].ballot().round;
    for (round, commit) in [(led + 1, Slot(2)), (led + 2, Slot(1))] {
        let ballot = Ballot {
            round,
            node: NodeId(1),
            ..nodes[0].ballot()
        };
        nodes[0].step(beat(1, ballot).commit(Some(commit)));
        assert_eq!(nodes[0].recalls(), waits, "commit {commit}");
    }
}
