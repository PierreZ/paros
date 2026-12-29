use std::path::PathBuf;

use moonpool_core::TokioStorageProvider;
use moonpool_journal::{Batch, COPY_FLIP, Journal, JournalConfig};
use paros_consensus::contract::{AcceptorWrite, MemStorage, RetireMark};
use paros_consensus::journal::state::JournalState;
use paros_consensus::journal::{
    Command, Entry, JournalId as ParosJournal, LeaderUuid, Op, Request, Seq,
};
use paros_consensus::membership::MatchmakerId;
use paros_consensus::{Ballot, Config, NodeId, Slot, Storage as CoreStorage, Value, WriteOp};
use paros_journal::ports::{LearnedStorage, Records, Scrub, Scrubbed, Storage};

use super::recent::Recent;
use super::{NodeImage, NodeRecord, NodeStore, PART_BYTES, ballot_id, id_ballot, learned_key};
use crate::storage::{MERGE_BUDGET, SCRUB_BUDGET, SCRUB_EVERY, SharedDisk, StoreKind, journal_id};

mod full_disk;
mod sealed;

/// A directory of its own for each test, removed at the end.
struct Dir(PathBuf);

impl Dir {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "paros-journal-moonpool-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        Self(path)
    }

    fn path(&self) -> &str {
        self.0.to_str().expect("a temp path is UTF-8")
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn run<F: std::future::Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime")
        .block_on(future)
}

const ID: moonpool_journal::JournalId = moonpool_journal::JournalId(0x6e6f_6465);

fn config() -> Config {
    Config::new(NodeId(1), ParosJournal(1))
}

fn ballot(round: u64, node: u64) -> Ballot {
    Ballot {
        round,
        node: NodeId(node),
        step: 0,
    }
}

fn write(seq: u64, bytes: &[u8]) -> Command {
    Command::single(Request::anonymous(Op::Write(Entry {
        leader: LeaderUuid(7),
        seq: Seq(seq),
        records: vec![Value::from(bytes.to_vec())],
    })))
}

fn accept(slot: u64, at: Ballot, command: Command) -> WriteOp {
    WriteOp::Acceptor(AcceptorWrite::AppendAccepted {
        slot: Slot(slot),
        ballot: at,
        value: command,
    })
}

fn learn(slot: u64, at: Ballot, command: Command) -> WriteOp {
    WriteOp::Learned {
        slot: Slot(slot),
        ballot: at,
        command,
    }
}

async fn formatted(dir: &Dir, journal: JournalConfig) -> NodeStore<TokioStorageProvider> {
    let provider = TokioStorageProvider::new();
    NodeStore::format(provider.clone(), dir.path(), ID, journal.clone(), config())
        .await
        .expect("format");
    NodeStore::new(provider, dir.path(), ID, journal, &SharedDisk::default())
}

/// Every read of the core port, compared with the reference store.
fn same_as(image: &NodeImage, reference: &MemStorage) {
    assert_eq!(image.initial_state(), reference.initial_state());
    assert_eq!(image.first_slot(), reference.first_slot());
    assert_eq!(image.last_slot(), reference.last_slot());
    assert_eq!(image.sealed_state(), reference.sealed_state());
    assert_eq!(image.faulty_entries(), reference.faulty_entries());
    assert_eq!(image.learned_first(), reference.learned_first());
    assert_eq!(image.learned_last(), reference.learned_last());
    assert_eq!(image.learned_faulty(), reference.learned_faulty());
    assert_eq!(image.registration_fence(), reference.registration_fence());
    assert_eq!(image.phase2_opened(), reference.phase2_opened());
    assert_eq!(image.retire_mark(), reference.retire_mark());
    if let Some(last) = reference.last_slot() {
        for slot in 0..=last.0 + 1 {
            assert_eq!(
                image.accepted(Slot(slot)),
                reference.accepted(Slot(slot)),
                "slot {slot}"
            );
        }
    }
    if let Some(last) = reference.learned_last() {
        for slot in 0..=last.0 + 1 {
            assert_eq!(
                image.learned(Slot(slot)),
                reference.learned(Slot(slot)),
                "learned slot {slot}"
            );
        }
    }
}

#[test]
fn a_ballot_survives_its_entry_id() {
    let step = Ballot {
        round: 3,
        node: NodeId(2),
        step: 1,
    };
    let last = Ballot {
        round: u64::MAX,
        node: NodeId(u64::MAX),
        step: u64::MAX,
    };
    for at in [ballot(0, 0), ballot(3, 2), step, last] {
        assert_eq!(id_ballot(&ballot_id(at)), at);
    }
    assert_ne!(
        ballot_id(ballot(3, 2)),
        ballot_id(step),
        "the step of a move has its own id"
    );
}

#[test]
fn a_formatted_store_holds_its_mark_and_nothing_else() {
    let dir = Dir::new("node-format");
    run(async {
        let mut store = formatted(&dir, JournalConfig::small()).await;
        let image = store.load().await.expect("load").expect("a mark");
        same_as(&image, &MemStorage::new(config()));
    });
}

#[test]
fn a_store_with_no_journal_loads_as_no_mark() {
    let dir = Dir::new("node-blank");
    run(async {
        let provider = TokioStorageProvider::new();
        let mut store = NodeStore::new(
            provider,
            dir.path(),
            ID,
            JournalConfig::small(),
            &SharedDisk::default(),
        );
        assert_eq!(store.load().await.expect("load"), None);
    });
}

#[test]
fn a_format_starts_again_from_nothing() {
    let dir = Dir::new("node-reformat");
    run(async {
        let mut store = formatted(&dir, JournalConfig::small()).await;
        store.load().await.expect("load");
        store
            .persist(&[accept(0, ballot(1, 1), write(0, b"a"))])
            .await
            .expect("persist");
        drop(store);
        let mut store = formatted(&dir, JournalConfig::small()).await;
        let image = store.load().await.expect("load").expect("a mark");
        same_as(&image, &MemStorage::new(config()));
    });
}

/// Batches of every kind of write, each followed by a load: the store reads
/// back what the reference store holds after the same batches.
#[test]
fn every_write_reads_back_as_the_reference_store_holds_it() {
    let dir = Dir::new("node-writes");
    let sealed = JournalState {
        next_seq: Seq(4),
        ..JournalState::default()
    };
    let batches = vec![
        vec![
            WriteOp::Acceptor(AcceptorWrite::SetPromise(ballot(1, 2))),
            accept(0, ballot(1, 2), write(0, b"zero")),
            accept(2, ballot(1, 2), write(2, b"two")),
        ],
        vec![
            accept(1, ballot(1, 2), Command::Noop),
            learn(0, ballot(1, 2), write(0, b"zero")),
            learn(1, ballot(1, 2), Command::Noop),
            WriteOp::SetChosenIndex(Slot(1)),
        ],
        // An overwrite of a slot, a fence and a won ballot.
        vec![
            WriteOp::Acceptor(AcceptorWrite::SetPromise(ballot(2, 3))),
            accept(2, ballot(2, 3), write(2, b"two again")),
            WriteOp::RegistrationFence(ballot(2, 3)),
            WriteOp::Phase2Opened(ballot(2, 3)),
        ],
        // A floor that drops a record of its own batch: the replica's floor,
        // then the acceptor's, each over its own log.
        vec![
            accept(3, ballot(2, 3), write(3, b"three")),
            accept(5, ballot(2, 3), write(5, b"five")),
            learn(2, ballot(2, 3), write(2, b"two again")),
            learn(3, ballot(2, 3), write(3, b"three")),
            learn(4, ballot(2, 3), Command::Noop),
            WriteOp::SetChosenIndex(Slot(3)),
            WriteOp::Truncate {
                first: Slot(4),
                sealed: sealed.clone(),
            },
        ],
        vec![WriteOp::AcceptorFloor(Slot(3))],
        // A jump below a trim point, then the retire mark.
        vec![
            WriteOp::TrimmedTo {
                point: Slot(5),
                state: sealed,
            },
            WriteOp::AcceptorFloor(Slot(5)),
        ],
        vec![WriteOp::RetireMark(RetireMark { checked: true })],
    ];
    run(async {
        let mut store = formatted(&dir, JournalConfig::small()).await;
        store.load().await.expect("load");
        let mut reference = MemStorage::new(config());
        for batch in &batches {
            store.persist(batch).await.expect("persist");
            reference.apply(batch);
            let image = store.load().await.expect("load").expect("a mark");
            same_as(&image, &reference);
        }
        // The same batches with no load between them: the scalars that
        // each batch leaves alone ride from batch to batch in the store.
        let carried = Dir::new("node-writes-carried");
        let mut store = formatted(&carried, JournalConfig::small()).await;
        store.load().await.expect("load");
        for batch in &batches {
            store.persist(batch).await.expect("persist");
        }
        let image = store.load().await.expect("load").expect("a mark");
        same_as(&image, &reference);
    });
}

/// Flips one byte of the first file under `dir` that holds `marker`.
fn damage(dir: &Dir, marker: &[u8]) {
    for file in std::fs::read_dir(&dir.0).expect("a store dir") {
        let path = file.expect("an entry").path();
        let mut bytes = std::fs::read(&path).expect("a file");
        if let Some(at) = bytes.windows(marker.len()).position(|w| w == marker) {
            bytes[at] ^= 0xff;
            std::fs::write(&path, bytes).expect("write back");
            return;
        }
    }
    panic!("no file holds the marker");
}

/// A record whose bytes rot reads back as a faulty entry at its ballot,
/// as the core expects, and a later write at its slot makes it whole.
#[test]
fn a_damaged_record_reads_as_faulty_until_a_write_repairs_it() {
    let dir = Dir::new("node-damaged");
    run(async {
        let mut store = formatted(&dir, JournalConfig::small()).await;
        store.load().await.expect("load");
        let promise = WriteOp::Acceptor(AcceptorWrite::SetPromise(ballot(1, 2)));
        let rotten = accept(0, ballot(1, 2), write(0, b"rotten-record-bytes"));
        let kept = accept(1, ballot(1, 2), write(1, b"kept"));
        let first = vec![promise, rotten, kept];
        store.persist(&first).await.expect("persist");
        drop(store);
        damage(&dir, b"rotten-record-bytes");
        let mut store = NodeStore::new(
            TokioStorageProvider::new(),
            dir.path(),
            ID,
            JournalConfig::small(),
            &SharedDisk::default(),
        );
        let image = store.load().await.expect("load").expect("a mark");
        assert_eq!(image.faulty_entries(), vec![(Slot(0), ballot(1, 2))]);
        assert_eq!(image.last_slot(), Some(Slot(1)));
        let repair = vec![accept(0, ballot(1, 2), write(0, b"whole again"))];
        store.persist(&repair).await.expect("persist");
        let image = store.load().await.expect("load").expect("a mark");
        let mut reference = MemStorage::new(config());
        reference.apply(&first);
        reference.apply(&repair);
        same_as(&image, &reference);
    });
}

/// A learned record whose bytes rot reads back as a faulty learned slot,
/// apart from the vote of the same slot, and a later learn makes it whole.
#[test]
fn a_damaged_learned_record_reads_as_faulty_until_a_learn_repairs_it() {
    let dir = Dir::new("node-damaged-learned");
    run(async {
        let mut store = formatted(&dir, JournalConfig::small()).await;
        store.load().await.expect("load");
        let first = vec![
            WriteOp::Acceptor(AcceptorWrite::SetPromise(ballot(1, 2))),
            accept(0, ballot(1, 2), write(0, b"the vote")),
            learn(0, ballot(1, 2), write(0, b"rotten-learned-bytes")),
            WriteOp::SetChosenIndex(Slot(0)),
        ];
        store.persist(&first).await.expect("persist");
        drop(store);
        damage(&dir, b"rotten-learned-bytes");
        let mut store = NodeStore::new(
            TokioStorageProvider::new(),
            dir.path(),
            ID,
            JournalConfig::small(),
            &SharedDisk::default(),
        );
        let image = store.load().await.expect("load").expect("a mark");
        assert_eq!(image.learned_faulty(), vec![Slot(0)]);
        assert_eq!(image.learned_last(), Some(Slot(0)));
        assert!(image.faulty_entries().is_empty(), "the vote is whole");
        let repair = vec![learn(0, ballot(1, 2), write(0, b"whole again"))];
        store.persist(&repair).await.expect("persist");
        let image = store.load().await.expect("load").expect("a mark");
        let mut reference = MemStorage::new(config());
        reference.apply(&first);
        reference.apply(&repair);
        same_as(&image, &reference);
    });
}

/// Old records of consecutive slots come back in a few disk calls, not in one for
/// each record: on a disk that is slow on each call, a page would take seconds.
/// Each call counts for one block of progress at least.
#[test]
fn a_page_of_old_records_takes_few_disk_calls() {
    const SLOTS: u64 = 100;
    let dir = Dir::new("node-recall-calls");
    run(async {
        let mut store = formatted(&dir, JournalConfig::small()).await;
        store.load().await.expect("load");
        let learned = (0..SLOTS).map(|slot| learn(slot, ballot(1, 1), write(slot, b"old")));
        let batch: Vec<WriteOp> = learned.collect();
        store.persist(&batch).await.expect("persist");
        let slots: Vec<Slot> = (0..SLOTS).map(Slot).collect();

        let before = store.progress().bytes();
        let page = store.recall(&slots, u64::MAX).await.expect("it reads");
        let moved = store.progress().bytes() - before;
        assert_eq!(page.len(), slots.len());

        let before = store.progress().bytes();
        for slot in &slots {
            store.recall(&[*slot], u64::MAX).await.expect("it reads");
        }
        let one_by_one = store.progress().bytes() - before;
        assert!(
            moved * 10 < one_by_one,
            "a page moved {moved} bytes, and its records one by one {one_by_one}"
        );
    });
}

/// The core reads an old learned record back from the store, and a budget of
/// bytes ends the answer after one record at least. A record that rotted since
/// the load fails the read, and does not refuse the store: the next load finds
/// the damage, so the core pulls the slot from a peer.
#[test]
fn an_old_record_is_read_back_and_its_damage_is_found() {
    let dir = Dir::new("node-recall");
    run(async {
        let mut store = formatted(&dir, JournalConfig::small()).await;
        store.load().await.expect("load");
        let at = ballot(1, 2);
        let command = |slot: u64| write(slot, format!("old-record-{slot}").as_bytes());
        let batch = [0, 1, 2].map(|slot| learn(slot, at, command(slot)));
        store.persist(&batch).await.expect("persist");
        let slots = [0, 1, 2].map(Slot);
        let records = |slots: &[u64]| -> Records {
            let record = |slot: &u64| (Slot(*slot), (at, command(*slot)));
            slots.iter().map(record).collect()
        };
        let all = store.recall(&slots, u64::MAX).await.expect("it reads");
        assert_eq!(all, records(&[0, 1, 2]));
        let one = store.recall(&slots, 0).await.expect("it reads");
        assert_eq!(one, records(&[0]));

        damage(&dir, b"old-record-1");
        let failed = store.recall(&slots, u64::MAX).await.expect_err("damage");
        assert!(!crate::storage::refuses(&failed), "{failed}");
        let image = store.load().await.expect("load").expect("a store");
        assert_eq!(image.learned_faulty(), [Slot(1)]);
        assert_eq!(image.learned(Slot(2)), Some((at, command(2))));
    });
}

/// A load with a limit leaves the oldest learned records on the disk, up to
/// the same slot as the reference store does, and still finds the damage of
/// each. It leaves no slot there whose vote is kept or that is not chosen.
#[test]
fn a_load_leaves_old_records_on_the_disk() {
    const SLOTS: u64 = 5000;
    let dir = Dir::new("node-recent");
    run(async {
        let at = ballot(1, 1);
        let command = |slot: u64| write(slot, format!("old-record-{slot}.").as_bytes());
        let node = config().with_peers([NodeId(1)]);
        let provider = TokioStorageProvider::new();
        let files = JournalConfig::small();
        NodeStore::format(
            provider.clone(),
            dir.path(),
            ID,
            files.clone(),
            node.clone(),
        )
        .await
        .expect("format");
        let mut store = NodeStore::new(provider, dir.path(), ID, files, &SharedDisk::default());
        let mut reference = MemStorage::new(node);
        store.load().await.expect("load");
        let slots: Vec<u64> = (0..SLOTS).collect();
        let learned = slots.chunks(500).map(|part| {
            let learned = part.iter().map(|slot| learn(*slot, at, command(*slot)));
            learned.collect::<Vec<_>>()
        });
        let scalars = [
            WriteOp::SetChosenIndex(Slot(SLOTS - 3)),
            WriteOp::AcceptorFloor(Slot(SLOTS - 10)),
        ];
        for batch in learned.chain([scalars.to_vec()]) {
            store.persist(&batch).await.expect("persist");
            reference.apply(&batch);
        }
        damage(&dir, b"old-record-77.");
        reference.rot_learned(Slot(77));

        let size = command(SLOTS - 1).footprint();
        let mut windows = Vec::new();
        for limit in [u64::MAX, 100 * size, 0] {
            store.keep_recent(limit);
            reference.keep_recent(limit);
            let image = store.load().await.expect("load").expect("a mark");
            let window = image.learned_window();
            assert_eq!(window, reference.learned_window(), "limit {limit}");
            assert_eq!(image.learned_faulty(), [Slot(77)], "limit {limit}");
            assert_eq!(image.learned_last(), Some(Slot(SLOTS - 1)));
            for slot in slots.iter().copied().map(Slot) {
                let kept = reference.learned(slot).filter(|_| slot >= window);
                assert_eq!(image.learned(slot), kept, "slot {slot}");
            }
            if window > Slot(0) {
                let old = [Slot(0), Slot(window.0 - 1)];
                let records = store.recall(&old, u64::MAX).await.expect("they read");
                let held = old.map(|slot| (slot, reference.learned(slot).expect("held")));
                assert_eq!(records, Records::from(held));
            }
            windows.push(window.0);
        }
        assert_eq!(windows, [0, SLOTS - 100, SLOTS - 10]);
    });
}

/// A load gives the same in parts of any size, also with a damaged record on
/// each side of the end of a part.
#[test]
fn a_load_in_parts_misses_no_record() {
    const SLOTS: u64 = 20;
    let dir = Dir::new("node-recent-parts");
    run(async {
        let mut store = formatted(&dir, JournalConfig::small()).await;
        store.load().await.expect("load");
        let command = |slot: u64| write(slot, format!("part-record-{slot}.").as_bytes());
        let learned = (0..SLOTS).map(|slot| learn(slot, ballot(1, 1), command(slot)));
        let mut batch: Vec<WriteOp> = learned.collect();
        batch.push(WriteOp::SetChosenIndex(Slot(SLOTS - 1)));
        store.persist(&batch).await.expect("persist");
        damage(&dir, b"part-record-9.");
        damage(&dir, b"part-record-10.");
        store.load().await.expect("load").expect("a mark");
        let (journal, _) = store.open.as_mut().expect("the load opened it");
        let size = command(0).footprint();
        for limit in [u64::MAX, 3 * size, 0] {
            let end = (Slot(0), Slot(SLOTS));
            let mut whole = None;
            // A part of one byte holds one entry.
            for part in [u64::MAX, 1, 250, 1000] {
                let recent = Recent::load(journal, end, limit, part)
                    .await
                    .expect("they read");
                assert_eq!(recent.faulty, [Slot(9), Slot(10)]);
                assert_eq!(recent.records.contains_key(&Slot(SLOTS - 1)), limit > 0);
                let whole = whole.get_or_insert_with(|| recent.clone());
                assert_eq!(recent, *whole, "limit {limit}, part {part}");
            }
        }
    });
}

/// A load reads the votes in parts: votes that take more bytes than one part
/// all come back.
#[test]
fn a_load_reads_more_votes_than_one_part_holds() {
    const VOTES: u64 = 30;
    const BYTES: usize = 100_000;
    let dir = Dir::new("node-votes-parts");
    assert!(VOTES * BYTES as u64 > 2 * PART_BYTES);
    run(async {
        let mut store = formatted(&dir, JournalConfig::small()).await;
        store.load().await.expect("load");
        let mut reference = MemStorage::new(config());
        for slot in 0..VOTES {
            let vote = accept(slot, ballot(1, 1), write(slot, &vec![7; BYTES]));
            let batch = [vote];
            store.persist(&batch).await.expect("persist");
            reference.apply(&batch);
        }
        let image = store.load().await.expect("load").expect("a mark");
        assert_eq!(image.last_slot(), Some(Slot(VOTES - 1)));
        for slot in (0..VOTES).map(Slot) {
            assert_eq!(image.accepted(slot), reference.accepted(slot), "{slot:?}");
        }
    });
}

/// A slot that the log misses below the chosen index is no damage of a
/// record: the window stays at it, so the core sees the hole at its boot.
#[test]
fn a_load_keeps_a_hole_in_memory() {
    let dir = Dir::new("node-recent-hole");
    run(async {
        let mut store = formatted(&dir, JournalConfig::small()).await;
        store.load().await.expect("load");
        let learned = [0, 1, 3, 4].map(|slot| learn(slot, ballot(1, 1), write(slot, b"it")));
        let mut batch = learned.to_vec();
        batch.push(WriteOp::SetChosenIndex(Slot(4)));
        store.persist(&batch).await.expect("persist");
        store.keep_recent(0);
        let image = store.load().await.expect("load").expect("a mark");
        assert_eq!(image.learned_window(), Slot(2));
        assert!(image.learned(Slot(3)).is_some());
    });
}

/// Flips one byte of every copy of `marker` in every file under `dir`.
fn damage_everywhere(dir: &Dir, marker: &[u8]) -> usize {
    let mut flipped = 0;
    for file in std::fs::read_dir(&dir.0).expect("a store dir") {
        let path = file.expect("an entry").path();
        let mut bytes = std::fs::read(&path).expect("a file");
        let mut changed = false;
        let mut from = 0;
        while let Some(at) = bytes[from..]
            .windows(marker.len())
            .position(|w| w == marker)
        {
            bytes[from + at] ^= 0xff;
            from += at + marker.len();
            changed = true;
            flipped += 1;
        }
        if changed {
            std::fs::write(&path, bytes).expect("write back");
        }
    }
    flipped
}

/// The last batch of votes under an unchanged promise is witnessed by the
/// metainfo: when its hint and its entry both rot, the store refuses on
/// damage at the load, and it never returns an image without a vote that
/// `persist` returned for.
#[test]
fn a_double_fault_of_the_last_batch_refuses_as_damage() {
    let dir = Dir::new("node-double-fault");
    run(async {
        let mut store = formatted(&dir, JournalConfig::small()).await;
        store.load().await.expect("load");
        let promise = WriteOp::Acceptor(AcceptorWrite::SetPromise(ballot(1, 2)));
        let first = vec![promise, accept(0, ballot(1, 2), write(0, b"first"))];
        store.persist(&first).await.expect("persist");
        // Only votes, under the same promise: the scalars do not change.
        let last_ballot = ballot(0x0123_4567_89ab_cdef, 2);
        let last = vec![accept(1, last_ballot, write(1, b"last"))];
        store.persist(&last).await.expect("persist");
        drop(store);
        // The id of the last vote is in its entry header and in its hint
        // record, and nowhere else.
        assert_eq!(damage_everywhere(&dir, &ballot_id(last_ballot)), 2);
        let mut store = NodeStore::new(
            TokioStorageProvider::new(),
            dir.path(),
            ID,
            JournalConfig::small(),
            &SharedDisk::default(),
        );
        let refused = store.load().await.expect_err("a double fault refuses");
        assert!(crate::storage::is_damage(&refused), "{refused}");
    });
}

/// A store that runs, with each record of 5 slots in a batch of its own, whose
/// record of slot 1 then lost its entry and its hint record.
async fn lost_under_a_run(dir: &Dir) -> NodeStore<TokioStorageProvider> {
    let mut store = formatted(dir, JournalConfig::small()).await;
    store.load().await.expect("load");
    for slot in 0..5 {
        let batch = [learn(slot, lost_ballot(slot), write(slot, b"a record"))];
        store.persist(&batch).await.expect("persist");
    }
    assert_eq!(damage_everywhere(dir, &ballot_id(lost_ballot(1))), 2);
    store
}

/// A ballot of slot `slot` whose bytes are nowhere else in the store.
fn lost_ballot(slot: u64) -> Ballot {
    ballot(0x0123_4567_89ab_cd00 + slot, 2)
}

/// A record that lost both of its copies while the store runs refuses the
/// store as damage at the read that needs it, and not only at the next load.
/// A record beside it still reads.
#[test]
fn a_double_fault_under_a_run_refuses_the_read_as_damage() {
    let dir = Dir::new("node-double-fault-read");
    run(async {
        let mut store = lost_under_a_run(&dir).await;
        let beside = store.recall(&[Slot(0), Slot(2)], u64::MAX).await;
        assert_eq!(beside.expect("they read").len(), 2);
        let refused = store.recall(&[Slot(1)], u64::MAX).await;
        let refused = refused.expect_err("a double fault refuses");
        assert!(crate::storage::is_damage(&refused), "{refused}");
        let again = store.load().await.expect_err("the load refuses too");
        assert!(crate::storage::is_damage(&again), "{again}");
    });
}

/// The same for a commit that needs the lost record: a floor that takes a
/// part of the run of slots where it is.
#[test]
fn a_double_fault_under_a_run_refuses_the_commit_as_damage() {
    let dir = Dir::new("node-double-fault-commit");
    run(async {
        let mut store = formatted(&dir, JournalConfig::small()).await;
        store.load().await.expect("load");
        // One batch, so one stretch holds the slots, and more batches close it.
        let slots = 0..20;
        let batch: Vec<_> = slots
            .map(|slot| learn(slot, lost_ballot(slot), write(slot, b"a record")))
            .collect();
        store.persist(&batch).await.expect("persist");
        for slot in 20..25 {
            let batch = [learn(slot, lost_ballot(slot), write(slot, b"later"))];
            store.persist(&batch).await.expect("persist");
        }
        assert_eq!(damage_everywhere(&dir, &ballot_id(lost_ballot(8))), 2);
        // Slot 5 is written again: the commit needs what is beside it.
        let batch = [learn(5, lost_ballot(5), write(5, b"again"))];
        let refused = store.persist(&batch).await;
        let refused = refused.expect_err("a double fault refuses");
        assert!(crate::storage::is_damage(&refused), "{refused}");
    });
}

/// The same for the load itself, when the damage lands after the journal
/// opened: a lost record is no faulty record that a peer heals.
#[test]
fn a_double_fault_after_the_open_refuses_the_load_as_damage() {
    let dir = Dir::new("node-double-fault-load");
    run(async {
        let mut store = lost_under_a_run(&dir).await;
        let (journal, _) = store.open.as_mut().expect("the load opened it");
        let refused = Recent::load(journal, (Slot(0), Slot(5)), u64::MAX, 1).await;
        let refused = refused.expect_err("a double fault refuses");
        assert!(crate::storage::is_damage(&refused), "{refused}");
    });
}

/// moonpool writes the metainfo after the entries of a batch, so a crash
/// can keep a vote and lose its promise: the boot promise covers the vote.
#[test]
fn a_vote_whose_promise_was_lost_raises_the_promise() {
    let dir = Dir::new("node-lost-promise");
    run(async {
        let mut store = formatted(&dir, JournalConfig::small()).await;
        store.load().await.expect("load");
        store
            .persist(&[WriteOp::Acceptor(AcceptorWrite::SetPromise(ballot(1, 1)))])
            .await
            .expect("persist");
        drop(store);
        // The entries of the batch, without its metainfo: what a crash
        // between the two leaves.
        let provider = TokioStorageProvider::new();
        let (mut journal, _) =
            Journal::open(provider.clone(), dir.path(), ID, JournalConfig::small())
                .await
                .expect("open")
                .expect("a journal");
        let payload = postcard::to_allocvec(&write(0, b"vote")).expect("encode");
        let mut batch = Batch::new();
        batch.put(0, 4, ballot_id(ballot(4, 2)), payload);
        journal.commit(batch).await.expect("commit");
        drop(journal);
        let mut store = NodeStore::new(
            provider,
            dir.path(),
            ID,
            JournalConfig::small(),
            &SharedDisk::default(),
        );
        let image = store.load().await.expect("load").expect("a mark");
        let (hard, _) = image.initial_state();
        assert_eq!(hard.max_promised_ballot, ballot(4, 2));
        assert_eq!(
            image.accepted(Slot(0)),
            Some((ballot(4, 2), write(0, b"vote")))
        );
    });
}

/// The same crash at a leader: its vote says that it won its ballot, so the
/// owner testimony covers it. The vote of another leader says nothing of what
/// this node won.
#[test]
fn a_vote_whose_testimony_was_lost_raises_the_testimony() {
    let dir = Dir::new("node-lost-testimony");
    run(async {
        let provider = TokioStorageProvider::new();
        let mut deployed = config();
        deployed.matchmakers = vec![MatchmakerId(0)];
        let small = JournalConfig::small;
        NodeStore::format(provider.clone(), dir.path(), ID, small(), deployed)
            .await
            .expect("format");
        for (slot, vote, won) in [
            (0, ballot(3, 1), ballot(3, 1)),
            (1, ballot(4, 2), ballot(3, 1)),
            (2, ballot(5, 1), ballot(5, 1)),
        ] {
            // The entries of the batch, without its metainfo.
            let journal = Journal::open(provider.clone(), dir.path(), ID, small()).await;
            let (mut journal, _) = journal.expect("open").expect("a journal");
            let payload = postcard::to_allocvec(&write(slot, b"vote")).expect("encode");
            let mut batch = Batch::new();
            batch.put(slot, 4, ballot_id(vote), payload);
            journal.commit(batch).await.expect("commit");
            drop(journal);
            let mut store = NodeStore::new(
                provider.clone(),
                dir.path(),
                ID,
                small(),
                &SharedDisk::default(),
            );
            let image = store.load().await.expect("load").expect("a mark");
            assert_eq!(image.phase2_opened(), won, "after the vote at slot {slot}");
            let (hard, _) = image.initial_state();
            assert_eq!(hard.max_promised_ballot, vote);
        }
    });
}

/// A batch that holds a vote below its promise leaves the promise where
/// it is.
#[test]
fn a_vote_below_the_promise_keeps_the_promise() {
    let dir = Dir::new("node-low-vote");
    run(async {
        let mut store = formatted(&dir, JournalConfig::small()).await;
        store.load().await.expect("load");
        let batch = [
            WriteOp::Acceptor(AcceptorWrite::SetPromise(ballot(5, 1))),
            accept(0, ballot(2, 3), write(0, b"chosen")),
        ];
        store.persist(&batch).await.expect("persist");
        let mut reference = MemStorage::new(config());
        reference.apply(&batch);
        same_as(
            &store.load().await.expect("load").expect("a mark"),
            &reference,
        );
    });
}

/// Many batches on small files: the store merges what is dead, stays small,
/// and reads back what the reference holds. A batch of a small record is
/// nearly all padding, which is dead too.
#[test]
fn a_busy_store_stays_small() {
    for (name, len) in [("node-merge", 2_000), ("node-merge-padding", 10)] {
        stays_small(name, len);
    }
}

fn stays_small(name: &str, len: usize) {
    let dir = Dir::new(name);
    run(async {
        // Files so large that their number says nothing about the dead bytes.
        let small = JournalConfig {
            max_file_size: 64 << 20,
            ..JournalConfig::small()
        };
        // Where a merge is due, and what a merge writes before it frees.
        let most = small.merge_from + 2 * MERGE_BUDGET;
        let mut store = formatted(&dir, small).await;
        store.load().await.expect("load");
        let mut reference = MemStorage::new(config());
        let big = vec![7_u8; len];
        for round in 1..400_u64 {
            // The same few slots again and again: most entries die.
            let batch = [
                WriteOp::Acceptor(AcceptorWrite::SetPromise(ballot(round, 1))),
                accept(round % 8, ballot(round, 1), write(round, &big)),
            ];
            store.persist(&batch).await.expect("persist");
            reference.apply(&batch);
        }
        let written = store.open.as_ref().map(|(j, _)| j.written_bytes());
        assert!(
            written.is_some_and(|bytes| bytes <= most),
            "the store takes {written:?} bytes, more than {most}"
        );
        same_as(
            &store.load().await.expect("load").expect("a mark"),
            &reference,
        );
    });
}

/// Large batches beside live entries that nobody writes again: a merge copies
/// as much as the batch before it took, so the store takes a few times its
/// live bytes, and not the bytes of all the batches that a merge of the
/// least budget needs to pass the live entries.
#[test]
fn a_merge_keeps_up_with_large_batches() {
    let dir = Dir::new("node-merge-large");
    run(async {
        let mut store = formatted(&dir, JournalConfig::small()).await;
        store.load().await.expect("load");
        let cold = vec![7_u8; 20_000];
        for slot in 1..=100 {
            let batch = [accept(slot, ballot(1, 1), write(slot, &cold))];
            store.persist(&batch).await.expect("persist");
        }
        let large = vec![8_u8; 500_000];
        let mut most = 0;
        for round in 1..=100 {
            let batch = [
                WriteOp::Acceptor(AcceptorWrite::SetPromise(ballot(round, 1))),
                accept(0, ballot(round, 1), write(round, &large)),
            ];
            store.persist(&batch).await.expect("persist");
            let (journal, _) = store.open.as_ref().expect("open");
            most = most.max(journal.written_bytes() / journal.live_bytes());
        }
        assert!(most <= 5, "{most} times the live bytes");
    });
}

/// A merge reads each live entry that it copies, so it can find a rot
/// first. It reports the rot as a scrub does: the task stops, and the load
/// hands the record to the core as faulty. Later merges that meet the known
/// damage stop no task, and a learn makes the record whole.
#[test]
fn a_merge_reports_the_damage_that_it_finds_first() {
    merge_finds_damage("node-merge-damage");
}

/// A merge that a copy changed in memory refuses reports the damage too: it
/// marked the entry, so no later scrub or merge would.
#[test]
fn a_refused_merge_reports_the_damage_that_it_found() {
    // One bit of one copy of each merge changes before its commit.
    moonpool_buggify::set_random_source(|| 0.0);
    moonpool_buggify::buggify_init(0.0);
    moonpool_buggify::set_activation(COPY_FLIP, true);
    merge_finds_damage("node-refused-merge-damage");
    moonpool_buggify::buggify_reset();
    moonpool_buggify::clear_random_source();
}

fn merge_finds_damage(name: &str) {
    let dir = Dir::new(name);
    run(async {
        let mut store = formatted(&dir, JournalConfig::small()).await;
        store.load().await.expect("load");
        let first = vec![
            WriteOp::Acceptor(AcceptorWrite::SetPromise(ballot(1, 1))),
            accept(0, ballot(1, 1), write(0, b"the vote")),
            learn(0, ballot(1, 1), write(0, b"rotten-before-a-merge")),
            WriteOp::SetChosenIndex(Slot(0)),
        ];
        store.persist(&first).await.expect("persist");
        let mut reference = MemStorage::new(config());
        reference.apply(&first);
        // The rot comes after the load: only a scrub or a merge can find it.
        damage(&dir, b"rotten-before-a-merge");
        let big = vec![7_u8; 2_000];
        let mut round = 1;
        let mut busy = async |store: &mut NodeStore<TokioStorageProvider>,
                              reference: &mut MemStorage,
                              batches: u64| {
            for _ in 0..batches {
                round += 1;
                // Other slots again and again: their entries die, and the
                // merges copy the learned record.
                let batch = [
                    WriteOp::Acceptor(AcceptorWrite::SetPromise(ballot(round, 1))),
                    accept(1 + round % 8, ballot(round, 1), write(round, &big)),
                ];
                reference.apply(&batch);
                store.persist(&batch).await?;
            }
            Ok::<(), std::io::Error>(())
        };
        let error = busy(&mut store, &mut reference, 400)
            .await
            .expect_err("a merge finds the rot");
        let learned = learned_key(Slot(0));
        assert!(
            error
                .to_string()
                .contains(&format!("positions [{learned}]")),
            "{error}"
        );
        let image = store.load().await.expect("load").expect("a mark");
        assert_eq!(image.learned_faulty(), vec![Slot(0)]);
        busy(&mut store, &mut reference, 400)
            .await
            .expect("known damage stops no task");
        let repair = vec![learn(0, ballot(1, 1), write(0, b"whole again"))];
        store.persist(&repair).await.expect("persist");
        reference.apply(&repair);
        same_as(
            &store.load().await.expect("load").expect("a mark"),
            &reference,
        );
    });
}

#[test]
fn the_stores_of_a_task_have_distinct_ids() {
    let journal = ParosJournal(9);
    let node = journal_id(journal, StoreKind::Node, 1);
    assert_ne!(node, journal_id(journal, StoreKind::Matchmaker, 1));
    assert_ne!(node, journal_id(journal, StoreKind::Node, 2));
    assert_ne!(node, journal_id(ParosJournal(8), StoreKind::Node, 1));
}

/// The beats of a node scrub its store with no write: damage in the
/// metainfo file, where no read of a load or a commit looks, is repaired
/// at the scrub of the [`SCRUB_EVERY`](crate::storage::SCRUB_EVERY)-th beat.
#[test]
fn the_beats_repair_a_store_that_takes_no_write() {
    let dir = Dir::new("node-beat-scrub");
    run(async {
        let mut store = formatted(&dir, JournalConfig::small()).await;
        store.load().await.expect("load");
        let promise = WriteOp::Acceptor(AcceptorWrite::SetPromise(ballot(1, 2)));
        store.persist(&[promise]).await.expect("persist");
        // A byte between the two metainfo copies: nothing reads it, and a
        // simulator that keys no byte there counts the copy lost.
        let meta = dir.0.join("meta");
        let at = 3 * 4096;
        let mut bytes = std::fs::read(&meta).expect("the metainfo file");
        let filler = bytes[at];
        let damaged = !filler;
        bytes[at] = damaged;
        std::fs::write(&meta, &bytes).expect("write back");
        let gap = || std::fs::read(&meta).expect("the metainfo file")[at];
        for _ in 1..SCRUB_EVERY {
            store.scrub(false).await.expect("a beat");
        }
        assert_eq!(gap(), damaged, "no scrub before its beat");
        store.scrub(false).await.expect("a beat");
        assert_eq!(gap(), filler, "the scrub of the beat repairs the gap");
    });
}

/// The scrubs of an idle store write nothing (#1953 (idle disk writes)): no
/// file of it is touched, at the pace of a member and at the pace of a spare.
#[test]
fn the_scrubs_of_an_idle_store_write_nothing() {
    let dir = Dir::new("node-scrub-idle");
    run(async {
        let mut store = formatted(&dir, JournalConfig::small()).await;
        store.load().await.expect("load");
        let writes = [
            WriteOp::Acceptor(AcceptorWrite::SetPromise(ballot(1, 2))),
            accept(0, ballot(1, 2), write(0, b"a")),
        ];
        store.persist(&writes).await.expect("persist");
        // An old time on each file: a write moves it.
        let old = std::time::UNIX_EPOCH + std::time::Duration::from_hours(1);
        let files: Vec<PathBuf> = std::fs::read_dir(&dir.0)
            .expect("the directory of the store")
            .map(|entry| entry.expect("a file").path())
            .collect();
        assert!(files.len() >= 3, "the metainfo and a file pair: {files:?}");
        for file in &files {
            let opened = std::fs::File::options().write(true).open(file);
            let aged = opened.and_then(|file| file.set_modified(old));
            aged.expect("an old time on a file");
        }
        for soon in [true, false] {
            let mut passes = 0;
            for _ in 0..2 * SCRUB_EVERY {
                let scrubbed = store.scrub(soon).await.expect("a beat").found;
                passes += u32::from(scrubbed == Scrubbed::Pass);
            }
            assert!(passes >= 2, "each pace ends a pass over the whole store");
        }
        for file in &files {
            let modified = std::fs::metadata(file).and_then(|meta| meta.modified());
            assert_eq!(modified.expect("a time"), old, "a scrub wrote {file:?}");
        }
    });
}

/// A scrub reports the end of a pass over the whole store: never before
/// the scrub of its beat, and at that beat on a small store.
#[test]
fn a_scrub_reports_a_pass_over_the_whole_store() {
    let dir = Dir::new("node-scrub-pass");
    run(async {
        let mut store = formatted(&dir, JournalConfig::small()).await;
        store.load().await.expect("load");
        let promise = WriteOp::Acceptor(AcceptorWrite::SetPromise(ballot(1, 2)));
        store.persist(&[promise]).await.expect("persist");
        let read_all = Scrub {
            read: true,
            found: Scrubbed::Pass,
            stores: 1,
        };
        for _ in 1..SCRUB_EVERY {
            assert_eq!(
                store.scrub(false).await.expect("a beat"),
                Scrub {
                    read: false,
                    found: Scrubbed::Part,
                    stores: 1,
                },
                "no scrub before its beat"
            );
        }
        assert_eq!(
            store.scrub(false).await.expect("a beat"),
            read_all,
            "the scrub of the beat reads all of a small store"
        );
        // The store of a spare that still owes a pass scrubs at every beat.
        assert_eq!(
            store.scrub(true).await.expect("a beat"),
            read_all,
            "a spare scrubs at once"
        );
        // It says how many stores its disk has, for the rest that follows.
        let disk = SharedDisk::default();
        store.disk = disk.place();
        let _other = disk.place();
        let scrub = store.scrub(true).await.expect("a beat");
        assert_eq!(
            scrub,
            Scrub {
                stores: 2,
                ..read_all
            }
        );
    });
}

/// A damaged vote and a damaged learned record that the load handed to the
/// core as faulty are no news to a scrub: the scrubs of the beats after the
/// load pass, so a node with known damage stays up and votes until its
/// peers repair it. A crash at each scrub would keep it from an election.
/// A rot that comes after the load still stops the task.
#[test]
fn a_scrub_does_not_report_again_the_damage_that_the_load_handed_over() {
    let dir = Dir::new("node-known-damage");
    run(async {
        let mut store = formatted(&dir, JournalConfig::small()).await;
        store.load().await.expect("load");
        let first = vec![
            WriteOp::Acceptor(AcceptorWrite::SetPromise(ballot(1, 2))),
            accept(0, ballot(1, 2), write(0, b"rotten-vote-bytes")),
            learn(0, ballot(1, 2), write(0, b"rotten-learned-bytes")),
            accept(1, ballot(1, 2), write(1, b"later-rotten-vote")),
        ];
        store.persist(&first).await.expect("persist");
        // A later batch: the open checks the entries of the last batch only,
        // so the damage before it is found by a read.
        let last = vec![accept(2, ballot(1, 2), write(2, b"the last batch"))];
        store.persist(&last).await.expect("persist");
        drop(store);
        damage(&dir, b"rotten-vote-bytes");
        damage(&dir, b"rotten-learned-bytes");
        let mut store = NodeStore::new(
            TokioStorageProvider::new(),
            dir.path(),
            ID,
            JournalConfig::small(),
            &SharedDisk::default(),
        );
        let image = store.load().await.expect("load").expect("a mark");
        assert_eq!(image.faulty_entries(), vec![(Slot(0), ballot(1, 2))]);
        assert_eq!(image.learned_faulty(), vec![Slot(0)]);
        for _ in 0..4 * SCRUB_EVERY {
            store
                .scrub(false)
                .await
                .expect("known damage stops no task");
        }
        // New damage is news.
        damage(&dir, b"later-rotten-vote");
        let mut found = None;
        for _ in 0..4 * SCRUB_EVERY {
            if let Err(error) = store.scrub(false).await {
                found = Some(error);
                break;
            }
        }
        let error = found.expect("a scrub reports the new damage");
        assert!(error.to_string().contains("positions [1]"), "{error}");
    });
}

/// A scrub reports a pass over a whole store only once each record that the
/// load handed over as damaged is written again: a vote, a learned record
/// and the sealed state. The scrub itself reports known damage no more, and
/// a move counts on that report (departure M12).
#[test]
fn a_store_with_known_damage_is_not_whole_before_its_repair() {
    let dir = Dir::new("node-known-damage-not-whole");
    run(async {
        let mut store = formatted(&dir, JournalConfig::small()).await;
        store.load().await.expect("load");
        let sealed = || JournalState {
            term: 77_777_777,
            ..JournalState::default()
        };
        let truncate = || WriteOp::Truncate {
            first: Slot(2),
            sealed: sealed(),
        };
        let vote = |bytes: &'static [u8]| accept(2, ballot(1, 2), write(2, bytes));
        let learned = |bytes: &'static [u8]| learn(2, ballot(1, 2), write(2, bytes));
        let first = vec![
            WriteOp::Acceptor(AcceptorWrite::SetPromise(ballot(1, 2))),
            vote(b"rotten-vote-bytes"),
            learned(b"rotten-learned-bytes"),
            WriteOp::SetChosenIndex(Slot(2)),
            truncate(),
        ];
        store.persist(&first).await.expect("persist");
        let last = vec![accept(3, ballot(1, 2), write(3, b"the last batch"))];
        store.persist(&last).await.expect("persist");
        assert_eq!(
            store.scrub(true).await.expect("a scrub").found,
            Scrubbed::Pass
        );
        drop(store);
        damage(&dir, b"rotten-vote-bytes");
        damage(&dir, b"rotten-learned-bytes");
        damage(
            &dir,
            &postcard::to_allocvec(&(Slot(0), Slot(2), &sealed())).expect("encode"),
        );
        let mut store = NodeStore::new(
            TokioStorageProvider::new(),
            dir.path(),
            ID,
            JournalConfig::small(),
            &SharedDisk::default(),
        );
        let image = store.load().await.expect("load").expect("a mark");
        assert_eq!(image.faulty_entries(), vec![(Slot(2), ballot(1, 2))]);
        assert_eq!(image.learned_faulty(), vec![Slot(2)]);
        assert!(image.sealed_damaged());
        for repair in [vote(b"whole again"), learned(b"whole again"), truncate()] {
            for _ in 0..4 {
                let scrubbed = store.scrub(true).await.expect("known damage").found;
                assert_eq!(scrubbed, Scrubbed::Damage, "before {repair:?}");
            }
            store.persist(&[repair]).await.expect("persist");
        }
        let mut whole = false;
        for _ in 0..4 {
            whole |= store.scrub(true).await.expect("a scrub").found == Scrubbed::Pass;
        }
        assert!(whole, "each damaged record is written again");
    });
}

/// A spare can hold a damaged vote that nothing writes again while its journal
/// is idle. It asks for the end of a pass at every beat, and no pass counts:
/// the store then reads its disk at the pace of a member, and at full pace
/// again once the record is written.
#[test]
fn a_store_that_waits_for_a_write_scrubs_at_the_pace_of_a_member() {
    let dir = Dir::new("node-known-damage-pace");
    run(async {
        let mut store = formatted(&dir, JournalConfig::small()).await;
        store.load().await.expect("load");
        let vote = |slot, bytes: &'static [u8]| accept(slot, ballot(1, 2), write(slot, bytes));
        for (slot, bytes) in [
            (0, &b"rotten-first"[..]),
            (1, b"rotten-later"),
            (2, b"the last batch"),
        ] {
            store.persist(&[vote(slot, bytes)]).await.expect("persist");
        }
        drop(store);
        damage(&dir, b"rotten-first");
        let mut store = NodeStore::new(
            TokioStorageProvider::new(),
            dir.path(),
            ID,
            JournalConfig::small(),
            &SharedDisk::default(),
        );
        store.load().await.expect("load").expect("a mark");
        assert_eq!(
            store.scrub(true).await.expect("beat 1").found,
            Scrubbed::Damage
        );
        // Every call that reads the disk finds this one: a pass over so small
        // a store is one call.
        damage(&dir, b"rotten-later");
        for beat in 2..SCRUB_EVERY {
            let scrubbed = store
                .scrub(true)
                .await
                .expect("the beat reads no disk")
                .found;
            assert_eq!(scrubbed, Scrubbed::Damage, "beat {beat}");
        }
        store.persist(&[vote(0, b"whole")]).await.expect("persist");
        // The beats of a member read at each multiple of `SCRUB_EVERY`: the
        // store read at beat 1 only.
        store.scrubbing.calls = 1;
        store
            .scrub(true)
            .await
            .expect_err("full pace after the repair");
    });
}

/// Damage in the padding after the last entry of a batch has no repair but a
/// merge: a scrub reports a whole store only once the merge is done. Answers how
/// many scrubs that read said "damage" before that, each called with `soon`.
fn scrubs_until_the_merge_ends(name: &str, soon: bool) -> usize {
    let dir = Dir::new(name);
    run(async {
        let mut store = formatted(&dir, JournalConfig::default()).await;
        store.load().await.expect("load");
        let marker = b"the-entry-before-the-padding";
        let batch = vec![accept(0, ballot(1, 2), write(0, marker))];
        store.persist(&batch).await.expect("persist");
        // More live bytes than one merge of a spare copies.
        let big = vec![7_u8; 20_000];
        for slot in 1..=2 * SCRUB_EVERY * MERGE_BUDGET / 20_000 {
            let batch = vec![accept(slot, ballot(1, 2), write(slot, &big))];
            store.persist(&batch).await.expect("persist");
        }
        drop(store);
        // The first batch ends in the block of the first marker.
        let padding = std::fs::read_dir(&dir.0)
            .expect("a store dir")
            .find_map(|file| {
                let path = file.expect("an entry").path();
                let bytes = std::fs::read(&path).expect("a file");
                let at = bytes.windows(marker.len()).position(|w| w == marker)?;
                Some((path, bytes, at.next_multiple_of(4096) - 1))
            });
        let (path, mut bytes, at) = padding.expect("a file holds the marker");
        assert_eq!(bytes[at], 0, "the padding of the block");
        bytes[at] ^= 0xff;
        std::fs::write(&path, bytes).expect("write back");
        let mut store = NodeStore::new(
            TokioStorageProvider::new(),
            dir.path(),
            ID,
            JournalConfig::default(),
            &SharedDisk::default(),
        );
        let image = store.load().await.expect("load").expect("a mark");
        assert!(image.faulty_entries().is_empty(), "each entry is whole");
        let mut scrubs = 0;
        let mut damaged = 0;
        loop {
            let scrub = store.scrub(soon).await.expect("a scrub");
            match scrub.found {
                Scrubbed::Pass => break,
                Scrubbed::Damage => damaged += usize::from(scrub.read),
                Scrubbed::Part => {}
            }
            scrubs += 1;
            assert!(scrubs < 1000, "the merge ends");
        }
        assert!(damaged > 0, "the store says that it waits for a merge");
        // The last read of the damaged pair was before the whole report.
        let bytes = std::fs::read(&path).unwrap_or_default();
        assert!(
            bytes.get(at).is_none_or(|byte| *byte == 0),
            "whole over damaged padding, after {scrubs} scrubs"
        );
        damaged
    })
}

/// A move waits for the merge of a spare that owes a pass, so the merge has the
/// pace of its scrub. The votes wait behind the merge of a member, so that one
/// copies a small part at a time.
#[test]
fn a_store_with_damage_for_a_merge_is_not_whole_before_the_merge() {
    let spare = scrubs_until_the_merge_ends("node-merge-spare", true);
    assert!(spare <= 3, "a slow merge of a spare: {spare} scrubs");
    let member = scrubs_until_the_merge_ends("node-merge-member", false);
    assert!(member >= 8, "a large merge of a member: {member} scrubs");
}

/// A scrub skips the hints and the paddings of a batch while an entry of it is
/// damaged. A repair in the middle of a pass does not make that pass count:
/// once a pass ended, no later one finds damage that was there before.
#[test]
fn a_pass_with_a_repair_in_the_middle_does_not_count() {
    let dir = Dir::new("node-repair-mid-pass");
    run(async {
        let mut store = formatted(&dir, JournalConfig::default()).await;
        store.load().await.expect("load");
        let repair = accept(1, ballot(1, 2), write(1, b"rotten-beside-a-vote"));
        let batch = [accept(0, ballot(1, 2), write(0, b"a vote")), repair.clone()];
        store.persist(&batch).await.expect("persist");
        // A pass over these takes more than one call.
        let big = vec![7_u8; 20_000];
        for slot in 2..2 + 2 * SCRUB_BUDGET * SCRUB_EVERY / 20_000 {
            let batch = [accept(slot, ballot(1, 2), write(slot, &big))];
            store.persist(&batch).await.expect("persist");
        }
        drop(store);
        damage(&dir, b"rotten-beside-a-vote");
        let mut store = NodeStore::new(
            TokioStorageProvider::new(),
            dir.path(),
            ID,
            JournalConfig::default(),
            &SharedDisk::default(),
        );
        let image = store.load().await.expect("load").expect("a mark");
        assert_eq!(image.faulty_entries().len(), 1);
        let first = store.scrub(true).await.expect("a scrub").found;
        assert_eq!(first, Scrubbed::Damage, "the vote is not repaired yet");
        store.persist(&[repair]).await.expect("persist");
        let mut passes = 0;
        for _ in 0..100 {
            match store.scrub(true).await.expect("a scrub").found {
                Scrubbed::Pass => passes += 1,
                Scrubbed::Damage => assert_eq!(passes, 0, "a pass missed the damage"),
                Scrubbed::Part => {}
            }
        }
        assert!(passes > 0, "the store is whole in the end");
    });
}

/// A raised floor of the replica clears the learned keys below it only once
/// the metainfo that raised it is durable: a batch may land without its
/// metainfo. Until then the keys stay in the journal, a load never reads
/// them, and the scrub of an idle store clears them before it reads, so a
/// rot there is no damage of the store.
#[test]
fn learned_keys_below_a_durable_floor_are_cleared_before_a_scrub() {
    let dir = Dir::new("node-learned-below-floor");
    run(async {
        let mut store = formatted(&dir, JournalConfig::small()).await;
        store.load().await.expect("load");
        let first = vec![
            WriteOp::Acceptor(AcceptorWrite::SetPromise(ballot(1, 2))),
            accept(0, ballot(1, 2), write(0, b"the vote")),
            learn(0, ballot(1, 2), write(0, b"rotten-below-the-floor")),
            WriteOp::SetChosenIndex(Slot(0)),
        ];
        let floor = vec![WriteOp::Truncate {
            first: Slot(1),
            sealed: JournalState::default(),
        }];
        store.persist(&first).await.expect("persist");
        store.persist(&floor).await.expect("persist");
        drop(store);
        let mut store = NodeStore::new(
            TokioStorageProvider::new(),
            dir.path(),
            ID,
            JournalConfig::small(),
            &SharedDisk::default(),
        );
        let image = store.load().await.expect("load").expect("a mark");
        assert_eq!(image.learned_first(), Slot(1));
        // The key below the floor rots while the idle store runs.
        damage(&dir, b"rotten-below-the-floor");
        for _ in 0..SCRUB_EVERY {
            store
                .scrub(false)
                .await
                .expect("a beat clears the keys below the floor");
        }
        let image = store.load().await.expect("load").expect("a mark");
        let mut reference = MemStorage::new(config());
        reference.apply(&first);
        reference.apply(&floor);
        same_as(&image, &reference);
    });
}

#[test]
fn a_record_id_names_its_record() {
    assert_eq!(NodeRecord::of(0), NodeRecord::Vote(Slot(0)));
    assert_eq!(NodeRecord::of(42), NodeRecord::Vote(Slot(42)));
    assert_eq!(
        NodeRecord::of(learned_key(Slot(0))),
        NodeRecord::Learned(Slot(0))
    );
    assert_eq!(
        NodeRecord::of(learned_key(Slot(42))),
        NodeRecord::Learned(Slot(42))
    );
    assert_eq!(NodeRecord::of(u64::MAX), NodeRecord::Sealed);
    assert_eq!(NodeRecord::of(u64::MAX - 1), NodeRecord::Interim);
    let last = learned_key(Slot((1 << 63) - 3));
    assert_eq!(
        last,
        u64::MAX - 2,
        "the last slot is below the two sealed states"
    );
    for id in [
        0,
        42,
        learned_key(Slot(0)),
        learned_key(Slot(42)),
        last,
        u64::MAX - 1,
        u64::MAX,
    ] {
        assert_eq!(NodeRecord::of(id).id(), id, "id is the inverse of of");
    }
}

/// An I/O past its time limit ([`Bounded`](crate::Bounded)) leaves the
/// store as [`std::io::ErrorKind::TimedOut`], from a load and from a
/// persist: the caller sees a hung device, not a failed one.
#[test]
fn a_storage_io_past_its_limit_leaves_the_store_as_timed_out() {
    use crate::storage::bounded::tests::Clock;
    let dir = Dir::new("node-timed-out");
    run(async {
        drop(formatted(&dir, JournalConfig::small()).await);
        let clock = Clock::default();
        let bounded = crate::Bounded::new(
            TokioStorageProvider::new(),
            clock.clone(),
            std::time::Duration::from_secs(30),
        );
        let mut store = NodeStore::new(
            bounded,
            dir.path(),
            ID,
            JournalConfig::small(),
            &SharedDisk::default(),
        );
        store.load().await.expect("an I/O on time answers");
        clock.set_late(true);
        let error = store
            .persist(&[accept(0, ballot(1, 1), write(0, b"a"))])
            .await
            .expect_err("the persist passes its limit");
        assert_eq!(error.kind(), std::io::ErrorKind::TimedOut, "{error}");
        let error = store.load().await.expect_err("the load passes its limit");
        assert_eq!(error.kind(), std::io::ErrorKind::TimedOut, "{error}");
    });
}
