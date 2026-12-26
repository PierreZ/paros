//! The window of a node ([`Replica::window`](crate::replica::Replica::window)):
//! its old learned records are only on disk.

use super::*;
use crate::journal::Seq;
use crate::replica::LogRead;

const SMALL: Limits = Limits {
    window_bytes: 0,
    ..Limits::DEFAULT
};

/// A leader with no memory for old records, two followers that keep every
/// record, and a claim and two writes chosen, folded and below the floor point.
fn small_leader() -> [ColocatedNode; 3] {
    let mut nodes = cluster::<3>();
    nodes[0] = limited_node(0, &[0, 1, 2], SMALL);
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
    assert_eq!(nodes[0].replica().window(), Slot(3), "all is only on disk");
    assert_eq!(nodes[0].learned_floor(), Slot(0), "nothing is truncated");
    nodes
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
    // One record is enough for a page, which the next read goes on from.
    let one = on_disk(&nodes[1], &slots[..1]);
    let LogRead::Page(page) = nodes[0].read_log_with(&one, Seq(0), 10, 1 << 20) else {
        panic!("the record of the first position is there");
    };
    assert_eq!(page.records.len(), 1);
}
