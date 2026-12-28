//! The window of a replica ([`crate::replica::Replica::window`]): a replica
//! that keeps no old record in memory judges, truncates, serves and reads as
//! its twin that keeps every one.

use super::{ballot, heartbeat, plain_replica, read, sent_all};
use crate::contract::limits::Limits;
use crate::contract::mem_storage::MemStorage;
use crate::contract::message::{Audience, Message, Party, ReadAt};
use crate::contract::storage::Storage;
use crate::contract::write::WriteOp;
use crate::journal::{
    ClientAddress, ClientId, Command, Control, Entry, LeaderUuid, Op, Request, RequestId, Seq,
};
use crate::membership::{AcceptorConfig, ReplicaId};
use crate::replica::{ChosenLog, Committed, LogRead};
use crate::replica_node::ReplicaNode;
use crate::types::{Ballot, NodeId, Slot, Value};
use std::collections::{BTreeMap, BTreeSet};

const SMALL: Limits = Limits {
    window_bytes: 0,
    ..Limits::DEFAULT
};

/// A replica over its disk.
struct OnDisk {
    replica: ReplicaNode,
    disk: MemStorage,
    applied: Vec<Committed>,
    sent: Vec<Message>,
}

impl OnDisk {
    fn new(limits: Limits) -> Self {
        Self {
            replica: plain_replica(limits),
            disk: MemStorage::new(super::config(10)),
            applied: Vec::new(),
            sent: Vec::new(),
        }
    }

    /// Persist and give back every batch.
    fn drain(&mut self) {
        loop {
            let ready = self.replica.ready();
            if ready.is_empty() {
                ready.advance();
                return;
            }
            self.disk.apply(ready.writes());
            self.applied.extend(ready.committed().iter().cloned());
            let messages = ready.messages().iter();
            self.sent
                .extend(messages.map(|(_, message)| message.clone()));
            ready.advance();
            self.replica.advance_recovery();
        }
    }

    /// Stop, and start again on the disk with only the newest records in
    /// memory.
    fn reboot(&mut self, limits: Limits) {
        self.disk.keep_recent(limits.window_bytes);
        self.replica = ReplicaNode::new(ReplicaId(0), &self.disk, limits);
        self.drain();
    }

    fn step(&mut self, message: Message) {
        self.replica.step(message);
        self.drain();
    }

    fn records(&self, slots: &[Slot]) -> BTreeMap<Slot, (Ballot, Command)> {
        let read = |slot: &Slot| {
            (
                *slot,
                self.disk.learned(*slot).expect("an old slot is durable"),
            )
        };
        slots.iter().map(read).collect()
    }

    /// Learn the first record that the replica lacks again from `log`: a
    /// damaged one, or one above the chosen index, where a boot reports no
    /// damage. Whether it was below the window, or `None` when it lacks none.
    fn heal(&mut self, log: &[Command]) -> Option<bool> {
        let faulty = self.replica.log.faulty().first().copied();
        let held = self.replica.replica().chosen();
        let end = self.replica.replica().first_unchosen();
        let mut above = (end.0..log.len() as u64).map(Slot);
        let slot = faulty.or_else(|| above.find(|slot| !held.contains(slot)))?;
        let old = slot < self.replica.replica().window();
        let at = usize::try_from(slot.0).expect("an index");
        self.step(commit(slot.0, &log[at]));
        Some(old)
    }

    /// Answer at most `page` of the slots that the replica waits for. Whether
    /// it waited.
    fn recall(&mut self, page: usize) -> bool {
        let slots = self.replica.recalls();
        let window = self.replica.replica().window();
        assert!(
            slots
                .iter()
                .all(|slot| *slot < window && *slot >= self.replica.first_slot())
        );
        let records = self.records(&slots[..page.min(slots.len())]);
        if !records.is_empty() {
            self.replica.recalled(records);
            self.drain();
        }
        !slots.is_empty()
    }

    fn recall_all(&mut self, page: usize) {
        for _ in 0..10_000 {
            if !self.recall(page) {
                return;
            }
        }
        panic!("a replica that waits goes on with each record");
    }

    /// Every record of the journal, from its first position.
    fn read_all(&self) -> Vec<Value> {
        let mut from = self.replica.replica().journal_view().first_seq;
        let mut all = Vec::new();
        let mut recalled = BTreeMap::new();
        loop {
            match self.replica.read_log_with(&recalled, from, 7, 1 << 20) {
                LogRead::Page(page) if page.records.is_empty() => return all,
                LogRead::Page(page) => {
                    from = Seq(from.0 + page.records.len() as u64);
                    all.extend(page.records);
                }
                LogRead::OnDisk(slots) => recalled.extend(self.records(&slots[..1])),
                other => panic!("a read of a retained position, not {other:?}"),
            }
        }
    }
}

/// The next value of a small generator, below `bound`.
fn draw(state: &mut u64, bound: u64) -> u64 {
    *state = state
        .wrapping_mul(6_364_136_223_846_793_005)
        .wrapping_add(1_442_695_040_888_963_407);
    (*state >> 33) % bound
}

fn write_at(seq: u64, fill: u64) -> Op {
    let records =
        (0..=fill % 3).map(|i| Value::from(vec![u8::try_from((fill + i) % 256).expect("a byte")]));
    Op::Write(Entry {
        leader: LeaderUuid(1),
        seq: Seq(seq),
        records: records.collect(),
    })
}

fn request(client: u64, id: u64, op: Op) -> Request {
    if client == 0 {
        return Request::anonymous(op);
    }
    Request {
        client: ClientId(client),
        id: RequestId(id),
        reply_to: ClientAddress::default(),
        op,
    }
}

fn truncate(up_to: u64) -> Op {
    Op::Control(Control::Truncate {
        leader: LeaderUuid(1),
        up_to: Seq(up_to),
        seen: Seq(u64::MAX),
    })
}

fn claim() -> Command {
    crate::test_support::control_command(Control::SetLeader {
        new: Some(LeaderUuid(1)),
        old: None,
    })
}

fn commit(slot: u64, command: &Command) -> Message {
    Message::Commit {
        from: Party::Node(NodeId(0)),
        ballot: ballot(1),
        slot: Slot(slot),
        command: command.clone(),
    }
}

/// The next command: new writes, retries of old ones, writes over a position
/// that is taken, and truncations.
fn next_command(rng: &mut u64, slot: u64, (first, next): (u64, u64), old: &[Command]) -> Command {
    let mut requests = Vec::new();
    for place in 0..=draw(rng, 2) {
        let id = slot * 2 + place;
        let client = draw(rng, 4);
        let any = usize::try_from(draw(rng, old.len() as u64)).expect("an index");
        let held = first + draw(rng, next - first + 1);
        requests.push(match draw(rng, 21) {
            0..=10 => request(client, id, write_at(next, id)),
            11..=14 => old[any].requests()[0].clone(),
            15 => request(client, id, write_at(held, id)),
            16..=18 => {
                let mut again = old[any].requests()[0].clone();
                again.client = ClientId(0);
                again
            }
            19 => request(client, id, truncate(held)),
            // An append names position 0 and compares with no record.
            _ => {
                let mut append = write_at(0, id);
                if let Op::Write(entry) = &mut append {
                    entry.leader = LeaderUuid::UNSET;
                }
                request(client, id, append)
            }
        });
    }
    Command::Batch(requests)
}

/// Over random logs, a replica with little memory for old records, whose driver
/// answers late and a few records at a time, ends with the same verdicts,
/// base, client table and records as its twin, and so does its reboot.
#[test]
fn a_replica_with_little_memory_agrees_with_its_twin() {
    agrees_with_its_twin(false);
}

/// The same, where the replica also restarts at any time, with damaged records
/// that a peer sends again later. A boot reads only the newest records into
/// memory, and folds the older ones from its disk.
#[test]
fn a_replica_that_restarts_with_little_memory_agrees_with_its_twin() {
    agrees_with_its_twin(true);
}

fn agrees_with_its_twin(restarts: bool) {
    let mut old_heals = 0;
    let (mut fold_waits, mut cuts, mut same_floor) = (0, 0, 0);
    for seed in 0..200 {
        let mut rng = seed;
        // No memory for old records, or a few bytes.
        let limits = Limits {
            window_bytes: [0, 300, 1100, 3000][usize::try_from(seed % 4).expect("an index")],
            ..Limits::DEFAULT
        };
        let (mut whole, mut small) = (OnDisk::new(Limits::DEFAULT), OnDisk::new(limits));
        let mut log = vec![claim()];
        for slot in 0..80 {
            let command = log[usize::try_from(slot).expect("an index")].clone();
            for twin in [&mut whole, &mut small] {
                twin.step(commit(slot, &command));
                twin.step(heartbeat(0, 1, Some(Slot(slot)), None, None));
            }
            fold_waits += u64::from(small.replica.replica().fold_waits());
            cuts += u64::from(small.replica.first_slot() < whole.replica.first_slot());
            if draw(&mut rng, 3) == 0 {
                small.recall(1 + usize::try_from(draw(&mut rng, 3)).expect("a page"));
            }
            if restarts && draw(&mut rng, 8) == 0 {
                let floor = small.disk.learned_first().0;
                let slot = Slot(floor + draw(&mut rng, (slot + 1 - floor).max(1)));
                if draw(&mut rng, 2) == 0 && small.disk.learned(slot).is_some() {
                    small.disk.rot_learned(slot);
                }
                small.reboot(limits);
            }
            if draw(&mut rng, 4) == 0 {
                old_heals += u64::from(small.heal(&log) == Some(true));
            }
            let view = whole.replica.replica().journal_view();
            log.push(next_command(
                &mut rng,
                slot + 1,
                (view.first_seq.0, view.next_seq.0),
                &log,
            ));
        }
        while small.recall(2) || small.heal(&log[..80]).is_some() {}
        small.step(heartbeat(0, 1, Some(Slot(79)), None, None));
        let slots = |twin: &OnDisk| -> Vec<Slot> { twin.applied.iter().map(|c| c.slot).collect() };
        assert_eq!(slots(&small), slots(&whole), "seed {seed}: one walk");
        for (one, other) in small.applied.iter().zip(&whole.applied) {
            assert_eq!(one, other, "seed {seed}: one verdict for each slot");
        }
        assert_eq!(
            small.replica.replica().journal(),
            whole.replica.replica().journal(),
            "seed {seed}"
        );
        // A cut that waited lands at a later fold. With no record left in the
        // journal its floor is the fold's head then, so it can be higher.
        let floors = (small.replica.first_slot(), whole.replica.first_slot());
        assert!(floors.0 >= floors.1, "seed {seed}: no cut is left out");
        if floors.0 == floors.1 {
            same_floor += 1;
            assert_eq!(
                small.disk.sealed_state(),
                whole.disk.sealed_state(),
                "seed {seed}: one base"
            );
        }
        assert_eq!(
            small.read_all(),
            whole.read_all(),
            "seed {seed}: one journal"
        );
        for reboot in [false, true] {
            assert!(
                small.replica.retained_bytes() <= limits.window_bytes,
                "seed {seed}: the memory is inside its limit"
            );
            if !reboot {
                small.reboot(limits);
            }
        }
        small.recall_all(2);
        assert_eq!(
            small.replica.replica().journal(),
            whole.replica.replica().journal(),
            "seed {seed}"
        );
    }
    assert_eq!(old_heals > 0, restarts, "a peer heals an old record");
    assert!(fold_waits > 0, "a fold waits for an old record");
    assert!(cuts > 0, "a truncation waits for an old record");
    assert!(same_floor > 150, "most cuts land at one floor");
}

/// A log of a claim, `appends` writes and a retry of the first write.
fn with_a_retry(appends: u64) -> OnDisk {
    let mut small = OnDisk::new(SMALL);
    small.step(commit(0, &claim()));
    for slot in 1..=appends {
        small.step(commit(
            slot,
            &Command::single(Request::anonymous(write_at(slot - 1, 0))),
        ));
        small.step(heartbeat(0, 1, Some(Slot(slot)), None, None));
    }
    assert_eq!(
        small.replica.replica().window(),
        Slot(appends + 1),
        "every slot is only on disk"
    );
    small.step(commit(
        appends + 1,
        &Command::single(Request::anonymous(write_at(0, 0))),
    ));
    small
}

/// A fold that waits is no hole: it asks no peer, reports what it holds, and
/// goes on with the record from its own disk.
#[test]
fn a_fold_waits_for_a_record_on_its_own_disk() {
    let mut small = with_a_retry(4);
    assert_eq!(
        small.replica.recalls(),
        vec![Slot(1)],
        "the retry is judged against slot 1"
    );
    assert_eq!(
        small.replica.replica().chosen_index(),
        Some(Slot(4)),
        "the slot is not walked yet"
    );
    small.replica.tick();
    let pulls = sent_all(&mut small.replica);
    assert!(pulls.is_empty(), "no peer is asked: {pulls:?}");
    small.recall_all(1);
    assert_eq!(small.replica.replica().chosen_index(), Some(Slot(5)));
    assert_eq!(small.replica.replica().journal_view().next_seq, Seq(4));
}

/// A learner that asks for a slot below the window gets its answer once the
/// driver read the record, and no answer that leaves out the slot.
#[test]
fn a_learner_that_is_behind_waits_for_the_disk() {
    let mut small = with_a_retry(4);
    small.recall_all(1);
    small.sent.clear();
    small.step(Message::CatchUpRequest {
        from: NodeId(1),
        from_slot: Slot(1),
        table_from: None,
    });
    assert!(small.sent.is_empty(), "the record is only on disk");
    assert_eq!(small.replica.recalls()[..3], [Slot(1), Slot(2), Slot(3)]);
    small.recall(2);
    let [Message::CatchUpResponse { entries, .. }] = &small.sent[..] else {
        panic!(
            "one page of the slots that the driver read: {:?}",
            small.sent
        );
    };
    assert_eq!(
        entries.keys().copied().collect::<Vec<_>>(),
        vec![Slot(1), Slot(2)]
    );
    assert!(
        small.replica.recalls().is_empty(),
        "one answer for one request"
    );
}

/// A record leaves the memory only once a durable report covers it.
#[test]
fn a_record_stays_in_memory_until_a_report_covers_it() {
    let mut replica = plain_replica(SMALL);
    replica.step(commit(0, &claim()));
    replica.step(commit(
        1,
        &Command::single(Request::anonymous(write_at(0, 0))),
    ));
    let ready = replica.ready();
    assert!(
        !ready
            .writes()
            .iter()
            .any(|op| matches!(op, WriteOp::Report(_)))
    );
    ready.advance();
    assert_eq!(
        replica.replica().window(),
        Slot(0),
        "no sync covers the record"
    );
    replica.step(heartbeat(0, 1, Some(Slot(1)), None, None));
    assert_eq!(
        replica.replica().window(),
        Slot(0),
        "the report is not durable"
    );
    let ready = replica.ready();
    assert!(
        ready
            .messages()
            .iter()
            .all(|(to, _)| matches!(to, Audience::Node(_)))
    );
    ready.advance();
    assert_eq!(replica.replica().window(), Slot(2));
    assert_eq!(
        replica.chosen_at(Slot(1)),
        None,
        "the record is only on disk"
    );
}

/// The record that ends the wait of the fold also ends the wait of a read at the
/// slot: it is served at once, and not at the next input.
#[test]
fn a_recalled_record_serves_the_read_that_waits() {
    let mut small = OnDisk::new(SMALL);
    let write = Command::single(Request::anonymous(write_at(0, 0)));
    for (slot, command) in (0..).zip([claim(), write.clone()]) {
        small.step(commit(slot, &command));
        small.step(heartbeat(0, 1, Some(Slot(slot)), None, None));
    }
    small.step(commit(2, &write));
    assert!(
        small.replica.replica().fold_waits(),
        "the retry reads slot 1"
    );
    small.step(read(&[7], ReadAt::AtLeast(Some(Slot(2)))));
    let records = small.records(&small.replica.recalls());
    small.replica.recalled(records);
    let ready = small.replica.ready();
    assert_eq!(ready.read_states().len(), 1);
    ready.advance();
}

/// A batch with two retries waits for two records. The disk gives one of them
/// first, and the fold asks only for the other one.
#[test]
fn a_fold_keeps_the_part_that_the_disk_gave() {
    let mut small = OnDisk::new(SMALL);
    let writes = [0, 1].map(|seq| Request::anonymous(write_at(seq, 0)));
    let single = writes.clone().map(Command::single);
    for (slot, command) in (0..).zip([claim()].iter().chain(&single)) {
        small.step(commit(slot, command));
        small.step(heartbeat(0, 1, Some(Slot(slot)), None, None));
    }
    small.step(commit(3, &Command::Batch(writes.to_vec())));
    assert_eq!(small.replica.recalls(), vec![Slot(1), Slot(2)]);
    small.recall_all(1);
    assert_eq!(
        small.replica.replica().chosen_index(),
        Some(Slot(3)),
        "two reads of one record end the wait"
    );
    // The same with each step seen.
    small.step(commit(4, &Command::Batch(writes.to_vec())));
    let first = small.records(&[Slot(1)]);
    small.replica.recalled(first);
    assert_eq!(small.replica.recalls(), vec![Slot(2)], "slot 1 stays");
    let second = small.records(&[Slot(2)]);
    small.replica.recalled(second);
    assert_eq!(small.replica.replica().chosen_index(), Some(Slot(4)));
    let kept = small.replica.log.record(Slot(1));
    assert!(kept.is_none(), "a record that nothing waits for goes");
}

/// While the fold waits, the window stays, also when newer records pass the
/// limit: the set of records that the fold waits for does not change.
#[test]
fn the_window_stays_while_the_fold_waits() {
    let write = |seq| Command::single(Request::anonymous(write_at(seq, 0)));
    let mut small = OnDisk::new(Limits {
        window_bytes: 2 * write(0).footprint(),
        ..Limits::DEFAULT
    });
    small.step(commit(0, &claim()));
    for slot in 1..=5 {
        small.step(commit(slot, &write(slot - 1)));
        small.step(heartbeat(0, 1, Some(Slot(slot)), None, None));
    }
    let window = small.replica.replica().window();
    assert_eq!(window, Slot(4), "two writes stay in memory");
    assert_eq!(small.replica.chosen_at(Slot(3)), None, "only on disk");
    assert_eq!(small.replica.chosen_at(window), Some(&write(3)));
    small.step(commit(6, &write(0)));
    for slot in 7..=9 {
        small.step(commit(slot, &write(slot - 2)));
        small.step(heartbeat(0, 1, Some(Slot(slot)), None, None));
    }
    assert!(small.replica.replica().fold_waits());
    assert_eq!(small.replica.replica().window(), window);
    small.recall_all(1);
    assert!(small.replica.replica().window() > window);
}

/// A slot below the window that comes again is counted, and nothing waits or
/// moves for it.
#[test]
fn a_replica_learns_a_slot_below_the_window_again() {
    let mut small = with_a_retry(2);
    let before = small.replica.counters().relearned;
    let (window, waits) = (small.replica.replica().window(), small.replica.recalls());
    small.step(commit(
        1,
        &Command::single(Request::anonymous(write_at(0, 0))),
    ));
    assert_eq!(small.replica.counters().relearned, before + 1);
    assert_eq!(small.replica.replica().window(), window);
    assert_eq!(small.replica.recalls(), waits);
}

/// A replica with no memory for old records, after a restart on a disk where
/// the record of slot 4 of 8 is damaged. Its fold stops there.
fn stopped_at_a_damaged_slot() -> OnDisk {
    let mut small = OnDisk::new(SMALL);
    small.step(commit(0, &claim()));
    for slot in 1..=8 {
        let write = Command::single(Request::anonymous(write_at(slot - 1, 0)));
        small.step(commit(slot, &write));
        small.step(heartbeat(0, 1, Some(Slot(slot)), None, None));
    }
    small.disk.rot_learned(Slot(4));
    small.reboot(SMALL);
    small.recall_all(64);
    assert!(small.replica.log.faulty().contains(&Slot(4)));
    small
}

/// No step asks the disk for a record that the replica knows damaged: the
/// store would fail the read, and stop the process each time a peer asks.
#[test]
fn a_peer_makes_no_replica_read_a_damaged_record() {
    let pull = |slot| Message::CatchUpRequest {
        from: NodeId(1),
        from_slot: Slot(slot),
        table_from: None,
    };
    let mut small = stopped_at_a_damaged_slot();
    small.step(pull(2));
    assert_eq!(small.replica.recalls(), [Slot(2), Slot(3)]);
    small.recall_all(64);
    small.step(pull(4));
    assert_eq!(small.replica.recalls(), [], "a peer has the record");
}

/// A record learned again is in memory until its write is durable, so no
/// journal read asks the disk for it.
#[test]
fn a_read_takes_a_healed_record_from_memory() {
    let mut small = stopped_at_a_damaged_slot();
    let write = Command::single(Request::anonymous(write_at(3, 0)));
    small.replica.step(commit(4, &write));
    assert_eq!(
        *small.replica.healed(),
        BTreeSet::from([Slot(4)]),
        "no fsync covers it yet"
    );
    while !small.replica.recalls().is_empty() {
        let records = small.records(&small.replica.recalls());
        small.replica.recalled(records);
    }
    let page = small.replica.read_log(Seq(0), 100, 1 << 20);
    let LogRead::OnDisk(slots) = page else {
        panic!("the first records are on disk: {page:?}");
    };
    assert_eq!(slots, [1, 2, 3].map(Slot), "up to the record in memory");
    // The driver already has slot 2, and the first record is still to read.
    let recalled = small.records(&[Slot(2)]);
    let page = small.replica.read_log_with(&recalled, Seq(0), 100, 1 << 20);
    assert_eq!(page, LogRead::OnDisk(vec![Slot(1)]), "slot 2 is there");
}

/// The same for a truncation that waits: its range holds the record that was
/// learned again, which is in memory, so the disk is asked for the slots
/// before it, and then for the ones after it.
#[test]
fn a_truncation_takes_a_healed_record_from_memory() {
    let mut small = stopped_at_a_damaged_slot();
    let write = Command::single(Request::anonymous(write_at(3, 0)));
    small.replica.step(commit(4, &write));
    let give = |small: &mut OnDisk| {
        let records = small.records(&small.replica.recalls());
        small.replica.recalled(records);
    };
    while !small.replica.recalls().is_empty() {
        give(&mut small);
    }
    let cut = Command::single(Request::anonymous(truncate(6)));
    small.replica.step(commit(9, &cut));
    small
        .replica
        .step(heartbeat(0, 1, Some(Slot(9)), None, None));
    assert_eq!(
        *small.replica.healed(),
        BTreeSet::from([Slot(4)]),
        "no fsync covers it yet"
    );
    assert_eq!(small.replica.recalls(), [0, 1, 2, 3].map(Slot));
    give(&mut small);
    assert_eq!(small.replica.recalls(), [5, 6].map(Slot));
    give(&mut small);
    assert_eq!(small.replica.recalls(), [], "the truncation is done");
    assert_eq!(small.replica.first_slot(), Slot(7));
}

/// An old record learned again stays in memory until a batch with an fsync
/// goes out. The batch that writes it has none, and a report has one.
#[test]
fn a_healed_record_waits_for_an_fsync() {
    let mut small = stopped_at_a_damaged_slot();
    let write = Command::single(Request::anonymous(write_at(3, 0)));
    small.step(commit(4, &write));
    let healed = BTreeSet::from([Slot(4)]);
    assert_eq!(*small.replica.healed(), healed, "no fsync covers it yet");
    small.recall_all(64);
    small.step(heartbeat(0, 1, Some(Slot(8)), None, None));
    assert!(small.replica.healed().is_empty(), "the record is durable");
}

/// What the replica reports on `beat`, and whether the report is a new one.
fn reports(on: &mut OnDisk, beat: u64, config: Option<AcceptorConfig>) -> (Slot, bool) {
    let mut message = heartbeat(1, 1, None, config, None);
    if let Message::Heartbeat { beat: number, .. } = &mut message {
        *number = beat;
    }
    on.replica.step(message);
    let ready = on.replica.ready();
    let synced = (ready.writes().iter()).any(|write| matches!(write, WriteOp::Report(_)));
    let said = ready.messages().iter().find_map(|(_, m)| match m {
        Message::ChosenWatermark { watermark, .. } => Some(*watermark),
        _ => None,
    });
    on.disk.apply(ready.writes());
    ready.advance();
    (said.expect("a report answers each beat"), synced)
}

/// A replica repeats its last synced report. The next one comes on a reporting
/// beat, or sooner for a page of slots, a GC that waits or a full memory.
#[test]
fn a_replica_reports_on_a_reporting_beat_or_for_a_reason() {
    let limits = Limits {
        report_beats: 10,
        promise_page: 3,
        ..Limits::DEFAULT
    };
    let mut on = OnDisk::new(limits);
    let learn = |on: &mut OnDisk, slot| on.step(commit(slot, &Command::Noop));
    learn(&mut on, 0);
    assert_eq!(reports(&mut on, 1, None), (Slot(0), false), "one slot");
    assert_eq!(reports(&mut on, 10, None), (Slot(1), true), "its beat");
    for slot in 1..4 {
        assert_eq!(reports(&mut on, 10 + slot, None), (Slot(1), false));
        learn(&mut on, slot);
    }
    assert_eq!(reports(&mut on, 15, None), (Slot(4), true), "a page");
    learn(&mut on, 4);
    let gc = Some(super::majority(&[1, 2, 3]));
    assert_eq!(reports(&mut on, 16, gc), (Slot(5), true), "the GC waits");
    learn(&mut on, 5);
    assert_eq!(reports(&mut on, 17, None), (Slot(5), false));
    on.replica.limits.window_bytes = 0;
    assert_eq!(reports(&mut on, 18, None), (Slot(6), true), "a full memory");
}
