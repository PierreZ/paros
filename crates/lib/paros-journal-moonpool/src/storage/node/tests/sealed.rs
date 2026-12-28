//! The sealed state of a node store: an entry with no bound on its client
//! table, and what a load makes of a damaged, a missing or an older one.

use moonpool_core::TokioStorageProvider;
use moonpool_journal::{Batch, Journal, JournalConfig};
use paros_consensus::contract::{AcceptorWrite, MemStorage};
use paros_consensus::journal::state::{Executed, JournalState};
use paros_consensus::journal::{
    ClientAddress, ClientId, Control, Entry, JournalId as ParosJournal, LeaderUuid, Op, Outcome,
    Request, RequestId, Seq,
};
use paros_consensus::{
    ColocatedNode, Config, Limits, Message, NodeId, Slot, Storage as CoreStorage, Value, WriteOp,
};
use paros_journal::ports::{ReplicaImage, Scrubbed, Storage};

use super::super::{INTERIM, NodeMeta, NodeRecord, SEALED, load_sealed, restate};
use super::{Dir, ID, accept, ballot, ballot_id, config, damage, formatted, learn, run, write};
use super::{NodeImage, NodeStore, SharedDisk, damage_everywhere, learned_key, same_as};

type Store = NodeStore<TokioStorageProvider>;

/// More rows than the metainfo of a moonpool journal has room for.
const CROWD: u64 = 1_500;

/// A journal state whose table holds `clients` rows, up to position `next`.
fn state(clients: u64, next: u64) -> JournalState {
    let row = |n: u64| Executed {
        id: RequestId(n),
        outcome: Outcome::Accepted {
            seq: Seq(n),
            count: 1,
        },
    };
    JournalState {
        next_seq: Seq(next),
        clients: (1..=clients)
            .map(|n| (ClientId(u64::MAX - n), row(n)))
            .collect(),
        ..JournalState::default()
    }
}

fn reopened(dir: &Dir) -> Store {
    let provider = TokioStorageProvider::new();
    NodeStore::new(
        provider,
        dir.path(),
        ID,
        JournalConfig::small(),
        &SharedDisk::default(),
    )
}

async fn loaded(store: &mut Store) -> NodeImage {
    store.load().await.expect("load").expect("a mark")
}

/// Commits `batch` to the journal in `dir`, apart from the store.
async fn commit(dir: &Dir, batch: Batch) {
    let provider = TokioStorageProvider::new();
    let (mut journal, _) = Journal::open(provider, dir.path(), ID, JournalConfig::small())
        .await
        .expect("open")
        .expect("a journal");
    journal.commit(batch).await.expect("commit");
}

/// A truncation and a trim jump each seal a table larger than a metainfo
/// block, and a load reads it back.
#[test]
fn a_sealed_state_has_no_bound_on_its_clients() {
    let dir = Dir::new("node-sealed-crowd");
    run(async {
        let mut store = formatted(&dir, JournalConfig::small()).await;
        loaded(&mut store).await;
        let mut reference = MemStorage::new(config());
        for batch in [
            vec![
                learn(0, ballot(1, 1), write(0, b"zero")),
                WriteOp::SetChosenIndex(Slot(0)),
                WriteOp::Truncate {
                    first: Slot(1),
                    sealed: state(CROWD, 1),
                },
            ],
            vec![WriteOp::TrimmedTo {
                point: Slot(7),
                state: state(2 * CROWD, 7),
            }],
        ] {
            store.persist(&batch).await.expect("persist");
            reference.apply(&batch);
            same_as(&loaded(&mut store).await, &reference);
        }
    });
}

/// A damaged sealed state loses the base of the replica: the node boots
/// with no floor and no chosen index. It keeps its promise, its votes and
/// its learned records, and the next trim jump writes the state again.
#[test]
fn a_damaged_sealed_state_loses_the_base_and_no_vote() {
    let dir = Dir::new("node-sealed-damaged");
    run(async {
        let mut store = formatted(&dir, JournalConfig::small()).await;
        loaded(&mut store).await;
        let sealed = state(CROWD, 2);
        let batch = [
            WriteOp::Acceptor(AcceptorWrite::SetPromise(ballot(3, 1))),
            accept(2, ballot(3, 1), write(2, b"vote")),
            learn(2, ballot(3, 1), write(2, b"learned")),
            WriteOp::SetChosenIndex(Slot(2)),
            WriteOp::Truncate {
                first: Slot(2),
                sealed: sealed.clone(),
            },
            WriteOp::AcceptorFloor(Slot(2)),
        ];
        store.persist(&batch).await.expect("persist");
        drop(store);
        let payload = postcard::to_allocvec(&(Slot(2), Slot(2), &sealed)).expect("encode");
        damage(&dir, &payload);
        let mut store = reopened(&dir);
        let image = loaded(&mut store).await;
        assert!(image.sealed_damaged());
        assert_eq!(image.sealed_state(), JournalState::default());
        assert_eq!(image.learned_first(), Slot(0));
        let (hard, _) = image.initial_state();
        assert_eq!(hard.chosen_index, None);
        assert_eq!(hard.max_promised_ballot, ballot(3, 1));
        assert_eq!(image.first_slot(), Slot(2));
        let held = Some((ballot(3, 1), write(2, b"vote")));
        assert_eq!(image.accepted(Slot(2)), held);
        let held = Some((ballot(3, 1), write(2, b"learned")));
        assert_eq!(image.learned(Slot(2)), held);
        // A write that is no sealed state leaves the damage in place.
        let vote = accept(3, ballot(3, 1), write(3, b"next"));
        store.persist(&[vote]).await.expect("persist");
        assert!(loaded(&mut store).await.sealed_damaged());
        let jump = WriteOp::TrimmedTo {
            point: Slot(2),
            state: sealed.clone(),
        };
        store.persist(&[jump]).await.expect("persist");
        let image = loaded(&mut store).await;
        assert!(!image.sealed_damaged());
        assert_eq!(image.sealed_state(), sealed);
        assert_eq!(image.learned_first(), Slot(2));
        assert_eq!(image.initial_state().0.chosen_index, Some(Slot(1)));
    });
}

/// A replica that trimmed its whole log and then lost its sealed state to
/// damage shows no record and no floor, as a new store does. Its image still
/// says that the store is not new.
#[test]
fn a_trimmed_log_with_a_damaged_sealed_state_is_not_a_new_store() {
    let dir = Dir::new("node-sealed-not-new");
    run(async {
        let mut store = formatted(&dir, JournalConfig::small()).await;
        assert!(loaded(&mut store).await.is_new());
        let sealed = state(CROWD, 2);
        let jump = WriteOp::TrimmedTo {
            point: Slot(2),
            state: sealed.clone(),
        };
        store.persist(&[jump]).await.expect("persist");
        assert!(!loaded(&mut store).await.is_new());
        drop(store);
        let payload = postcard::to_allocvec(&(Slot(0), Slot(2), &sealed)).expect("encode");
        damage(&dir, &payload);
        let image = loaded(&mut reopened(&dir)).await;
        assert_eq!(
            (image.learned_first(), image.learned_last()),
            (Slot(0), None)
        );
        assert!(!image.is_new());
    });
}

/// A trim jump to `point`, with the state at that point.
fn jump(point: u64) -> WriteOp {
    WriteOp::TrimmedTo {
        point: Slot(point),
        state: state(3, point),
    }
}

/// A store whose sealed state at slot 9 is damaged on the disk.
async fn lost_at_nine(dir: &Dir) -> Store {
    let mut store = formatted(dir, JournalConfig::small()).await;
    loaded(&mut store).await;
    store.persist(&[jump(9)]).await.expect("persist");
    drop(store);
    let payload = postcard::to_allocvec(&(Slot(0), Slot(9), state(3, 9))).expect("encode");
    damage(dir, &payload);
    reopened(dir)
}

/// A node with a damaged sealed state learns an older one from a peer that
/// lags. The node boots from it, but the damaged entry stays on the disk,
/// and the store is not whole: slots below the lost floor still have one copy
/// less. The first state at or above the lost floor ends the damage.
#[test]
fn an_older_sealed_state_does_not_end_the_damage() {
    for healed in [9, 12] {
        let dir = Dir::new(&format!("node-sealed-older-{healed}"));
        run(async {
            let mut store = lost_at_nine(&dir).await;
            let image = loaded(&mut store).await;
            assert!(image.sealed_damaged());
            assert_eq!(image.sealed_unread(), [NodeRecord::Sealed]);
            // The lost floor outlives a batch with no sealed state.
            let vote = accept(20, ballot(1, 1), write(20, b"vote"));
            store.persist(&[vote]).await.expect("persist");
            for older in [4, 6] {
                let mut store = reopened(&dir);
                loaded(&mut store).await;
                store.persist(&[jump(older)]).await.expect("persist");
                for _ in 0..4 * crate::storage::SCRUB_EVERY {
                    let found = store.scrub(true).await.expect("scrub").found;
                    assert_ne!(found, Scrubbed::Pass, "the lost floor is not back");
                }
                let image = loaded(&mut store).await;
                assert!(!image.sealed_damaged());
                assert_eq!(image.sealed_unread(), [NodeRecord::Sealed]);
                assert_eq!(image.sealed_state(), state(3, older));
                assert_eq!(image.learned_first(), Slot(older));
                let chosen = image.initial_state().0.chosen_index;
                assert_eq!(chosen, Some(Slot(older - 1)));
            }
            let mut store = reopened(&dir);
            loaded(&mut store).await;
            store.persist(&[jump(healed)]).await.expect("persist");
            let image = loaded(&mut store).await;
            assert_eq!(image.sealed_unread(), []);
            assert_eq!(image.sealed_state(), state(3, healed));
            assert_eq!(image.learned_first(), Slot(healed));
            let (journal, _) = store.open.as_mut().expect("an open store");
            let entries = journal.replay(INTERIM.., u64::MAX).await;
            let entries = entries.expect("replay").entries;
            assert_eq!(entries.len(), 1, "the interim state is cleared");
        });
    }
}

/// Runs a whole pass of the scrub of `store`: what its last call found.
async fn scrubbed(store: &mut NodeStore<TokioStorageProvider>) -> Scrubbed {
    let mut found = Scrubbed::Part;
    for _ in 0..4 * crate::storage::SCRUB_EVERY {
        found = store.scrub(true).await.expect("scrub").found;
        if found == Scrubbed::Pass {
            break;
        }
    }
    found
}

/// A node that lost its sealed state at 9 learns it again from a peer with
/// the floor `base`, and learns the slots from there on as records. The
/// store is whole once it holds every slot below 9, with no new truncate.
/// A slot that is missing keeps it waiting. With the base 0 no peer ever
/// truncated, and no state comes.
#[test]
fn an_older_state_and_the_slots_up_to_the_lost_floor_end_the_damage() {
    for base in [0, 4] {
        let dir = Dir::new(&format!("node-sealed-rebased-{base}"));
        run(async {
            let mut store = lost_at_nine(&dir).await;
            loaded(&mut store).await;
            if base > 0 {
                store.persist(&[jump(base)]).await.expect("persist");
            }
            let record = |slot| learn(slot, ballot(1, 1), write(slot, b"again"));
            let most: Vec<WriteOp> = (base..12).filter(|slot| *slot != 8).map(record).collect();
            store.persist(&most).await.expect("persist");
            assert_ne!(scrubbed(&mut store).await, Scrubbed::Pass, "slot 8");
            store.persist(&[record(8)]).await.expect("persist");
            assert_eq!(scrubbed(&mut store).await, Scrubbed::Pass);
            drop(store);
            let mut store = reopened(&dir);
            let image = loaded(&mut store).await;
            assert!(!image.sealed_damaged());
            assert_eq!(image.sealed_unread(), []);
            assert_eq!(image.learned_first(), Slot(base));
            for slot in base..12 {
                assert!(image.learned(Slot(slot)).is_some(), "slot {slot}");
            }
            if base > 0 {
                assert_eq!(image.sealed_state(), state(3, base));
            }
            let (journal, _) = store.open.as_mut().expect("an open store");
            let entries = journal.replay(INTERIM.., u64::MAX).await;
            let entries = entries.expect("replay").entries;
            assert_eq!(entries.len(), 1, "one state is left");
        });
    }
}

/// A node that lost its sealed state at 9 and holds an older one at 4, with
/// the slots from there up to 12.
async fn older_at_four(dir: &Dir) -> Store {
    let mut store = lost_at_nine(dir).await;
    loaded(&mut store).await;
    let mut writes = vec![jump(4)];
    let marker = |slot: u64| format!("learned-again-{slot}-");
    writes.extend(
        (4..=12).map(|slot| learn(slot, ballot(1, 1), write(slot, marker(slot).as_bytes()))),
    );
    writes.push(WriteOp::SetChosenIndex(Slot(12)));
    store.persist(&writes).await.expect("persist");
    store
}

/// A slot below the lost floor that reads damaged is not held: the damage of
/// the sealed state stands until the node writes that slot again.
#[test]
fn a_damaged_slot_below_the_lost_floor_keeps_the_damage() {
    let dir = Dir::new("node-sealed-rebase-damaged-slot");
    run(async {
        drop(older_at_four(&dir).await);
        damage(&dir, b"learned-again-6-");
        let mut store = reopened(&dir);
        assert_eq!(loaded(&mut store).await.learned_faulty(), [Slot(6)]);
        assert_eq!(scrubbed(&mut store).await, Scrubbed::Damage);
        let image = loaded(&mut store).await;
        assert_eq!(image.sealed_unread(), [NodeRecord::Sealed]);
        let again = learn(6, ballot(1, 1), write(6, b"once more"));
        store.persist(&[again]).await.expect("persist");
        assert_eq!(scrubbed(&mut store).await, Scrubbed::Pass);
        assert_eq!(loaded(&mut store).await.sealed_unread(), []);
    });
}

/// The interim state rots under a running node, and the scrub is the first
/// to read it. The task stops, so its next load learns the base again: a
/// node that ran on would never know that its base is gone.
#[test]
fn an_interim_state_that_rots_before_the_rebase_stops_the_task() {
    let dir = Dir::new("node-sealed-rebase-interim-rots");
    run(async {
        let mut store = older_at_four(&dir).await;
        let payload = postcard::to_allocvec(&(Slot(0), Slot(4), state(3, 4))).expect("encode");
        damage(&dir, &payload);
        let mut stopped = None;
        for _ in 0..4 * crate::storage::SCRUB_EVERY {
            stopped = store.scrub(true).await.err();
            if stopped.is_some() {
                break;
            }
        }
        let error = stopped.expect("the scrub finds the damage");
        assert!(!crate::storage::refuses(&error), "{error}");
        let mut store = reopened(&dir);
        let image = loaded(&mut store).await;
        assert_eq!(image.learned_first(), Slot(0));
        store.persist(&[jump(4)]).await.expect("persist");
        assert_eq!(scrubbed(&mut store).await, Scrubbed::Pass);
    });
}

/// A crash keeps the base that the scrub wrote and loses the metainfo of
/// its batch, which still holds the lost floor. The node boots from the
/// base with every slot above it, and says so until a batch restates the
/// metainfo. A node that goes on from an interim state did not lose a rebase.
#[test]
fn a_rebase_that_lost_its_metainfo_boots() {
    let dir = Dir::new("node-sealed-rebase-ahead");
    run(async {
        let mut store = older_at_four(&dir).await;
        assert!(!loaded(&mut store).await.sealed_rebased(), "interim");
        drop(store);
        let base = (Slot(0), Slot(4), state(3, 4));
        let mut batch = Batch::new();
        let payload = postcard::to_allocvec(&base).expect("encode");
        batch.put(SEALED, 1, ballot_id(ballot(1, 1)), payload);
        batch.clear(INTERIM..SEALED, 1);
        commit(&dir, batch).await;
        assert_eq!(on_disk(&dir).await.1, Slot(9), "the metainfo of before");
        let mut store = reopened(&dir);
        let image = loaded(&mut store).await;
        assert_eq!(image.sealed_unread(), []);
        assert_eq!(image.sealed_state(), state(3, 4));
        assert_eq!(image.learned_first(), Slot(4));
        assert_eq!(image.initial_state().0.chosen_index, Some(Slot(12)));
        assert!((4..=12).all(|slot| image.learned(Slot(slot)).is_some()));
        assert!(image.sealed_rebased() && !image.sealed_ahead());
        assert!(!image.sealed_outrun());
        assert_eq!(scrubbed(&mut store).await, Scrubbed::Pass);
        votes(&mut store).await;
        assert_eq!(on_disk(&dir).await.1, Slot(4), "restated");
        assert!(!loaded(&mut store).await.sealed_rebased());
    });
}

/// The bytes of a sealed state at `floor`.
fn sealed_at(floor: u64) -> Vec<u8> {
    postcard::to_allocvec(&(Slot(0), Slot(floor), state(3, floor))).expect("encode")
}

/// A scrub wrote the base at 4, a crash lost the metainfo of its batch, and
/// the base read damaged. The node went on from a state at 6 and cleared the
/// slots below it.
async fn went_on_from_six(dir: &Dir) {
    let mut store = takes_six(dir).await;
    votes(&mut store).await;
}

/// The same, before the batch that clears the slots.
async fn takes_six(dir: &Dir) -> Store {
    drop(older_at_four(dir).await);
    let mut batch = Batch::new();
    batch.put(SEALED, 1, ballot_id(ballot(1, 1)), sealed_at(4));
    batch.clear(INTERIM..SEALED, 1);
    commit(dir, batch).await;
    assert!(damage_everywhere(dir, &sealed_at(4)) > 0);
    damage(dir, b"learned-again-5-");
    let mut store = reopened(dir);
    let image = loaded(&mut store).await;
    assert!(image.sealed_damaged());
    assert_eq!(image.lost_floor(), Some(Slot(9)));
    store.persist(&[jump(6)]).await.expect("persist");
    store
}

/// A batch with one vote: it clears the slots below the floor.
async fn votes(store: &mut Store) {
    let vote = accept(20, ballot(1, 1), write(20, b"vote"));
    store.persist(&[vote]).await.expect("persist");
}

/// The damage of the base at 4 goes away.
fn base_heals(dir: &Dir) {
    let mut flipped = sealed_at(4);
    flipped[0] ^= 0xff;
    assert!(damage_everywhere(dir, &flipped) > 0);
}

/// An old base reads well again, and the slots from 4 to 6 are gone: the node
/// goes on from the state at 6. The store waits for the lost floor, also over
/// more batches, until a scrub writes the state at 6 as the base.
#[test]
fn an_old_base_that_reads_well_again_does_not_come_back() {
    let dir = Dir::new("node-sealed-old-base");
    run(async {
        went_on_from_six(&dir).await;
        base_heals(&dir);
        let mut store = reopened(&dir);
        for _ in 0..2 {
            let image = loaded(&mut store).await;
            assert_eq!(image.sealed_state(), state(3, 6));
            assert_eq!(image.learned_first(), Slot(6));
            assert_eq!(image.lost_floor(), Some(Slot(9)));
            assert!((6..=12).all(|slot| image.learned(Slot(slot)).is_some()));
            assert!(image.sealed_outrun());
            votes(&mut store).await;
        }
        assert_eq!(scrubbed(&mut store).await, Scrubbed::Pass);
        let image = loaded(&mut store).await;
        assert_eq!(image.sealed_state(), state(3, 6));
        assert_eq!(image.lost_floor(), None);
        assert!(!image.sealed_outrun());
    });
}

/// A crash comes before the batch that clears the slots from 4 to 6: the old
/// base misses no slot.
#[test]
fn an_old_base_with_every_slot_above_it_is_not_outrun() {
    let dir = Dir::new("node-sealed-old-base-whole");
    run(async {
        drop(takes_six(&dir).await);
        base_heals(&dir);
        let mut store = reopened(&dir);
        let image = loaded(&mut store).await;
        assert_eq!(image.sealed_state(), state(3, 6));
        assert!((4..6).all(|slot| image.learned(Slot(slot)).is_none()));
        assert!(!image.sealed_outrun());
    });
}

/// The same, and the state at 6 reads damaged: the node boots with no base
/// and no chosen index, which would be above slots that it does not hold.
#[test]
fn an_old_base_does_not_stand_in_for_a_damaged_interim_state() {
    let dir = Dir::new("node-sealed-old-base-no-interim");
    run(async {
        went_on_from_six(&dir).await;
        base_heals(&dir);
        assert!(damage_everywhere(&dir, &sealed_at(6)) > 0);
        let mut store = reopened(&dir);
        let image = loaded(&mut store).await;
        assert!(image.sealed_damaged());
        assert_eq!(image.learned_first(), Slot(0));
        assert_eq!(image.lost_floor(), Some(Slot(9)));
        assert_eq!(image.initial_state().0.chosen_index, None);
        assert_ne!(scrubbed(&mut store).await, Scrubbed::Pass);
    });
}

/// The state at 6 was lost too, and a peer that lags gave one at 3 or 4: the
/// slots from there to 6 are gone, and the store waits for them.
#[test]
fn an_old_base_does_not_hide_the_slots_that_are_gone() {
    for floor in [3, 4] {
        let dir = Dir::new(&format!("node-sealed-old-base-lags-{floor}"));
        run(async {
            went_on_from_six(&dir).await;
            assert!(damage_everywhere(&dir, &sealed_at(6)) > 0);
            let mut store = reopened(&dir);
            assert_eq!(loaded(&mut store).await.lost_floor(), Some(Slot(9)));
            store.persist(&[jump(floor)]).await.expect("persist");
            drop(store);
            base_heals(&dir);
            let mut store = reopened(&dir);
            let image = loaded(&mut store).await;
            assert_eq!(image.learned_first(), Slot(floor));
            assert_eq!(image.lost_floor(), Some(Slot(9)));
            assert_ne!(scrubbed(&mut store).await, Scrubbed::Pass, "gone slots");
            let record = |slot| learn(slot, ballot(1, 1), write(slot, b"again"));
            let gone: Vec<WriteOp> = (floor..6).map(record).collect();
            store.persist(&gone).await.expect("persist");
            assert_eq!(scrubbed(&mut store).await, Scrubbed::Pass);
        });
    }
}

/// Both sealed states are damaged: the node boots with no base again, and
/// still waits for the floor that it lost first.
#[test]
fn a_damaged_interim_state_loses_the_base_again() {
    let dir = Dir::new("node-sealed-interim-damaged");
    run(async {
        let mut store = lost_at_nine(&dir).await;
        loaded(&mut store).await;
        store.persist(&[jump(4)]).await.expect("persist");
        drop(store);
        let payload = postcard::to_allocvec(&(Slot(0), Slot(4), state(3, 4))).expect("encode");
        damage(&dir, &payload);
        let mut store = reopened(&dir);
        let image = loaded(&mut store).await;
        assert!(image.sealed_damaged());
        assert_eq!(image.learned_first(), Slot(0));
        let both = [NodeRecord::Interim, NodeRecord::Sealed];
        assert_eq!(image.sealed_unread(), both);
        assert!(!image.is_new());
        store.persist(&[jump(6)]).await.expect("persist");
        let image = loaded(&mut store).await;
        assert_eq!(image.sealed_unread(), [NodeRecord::Sealed]);
        assert_eq!(image.learned_first(), Slot(6));
    });
}

/// The scalars of the metainfo in `dir`: the chosen index and the floor of
/// the replica.
async fn on_disk(dir: &Dir) -> (Option<Slot>, Slot) {
    let provider = TokioStorageProvider::new();
    let (journal, _) = Journal::<_, u64>::open(provider, dir.path(), ID, JournalConfig::small())
        .await
        .expect("open")
        .expect("a journal");
    let meta = NodeMeta::decode(journal.meta()).expect("a metainfo");
    (meta.hard.chosen_index, meta.learned_first)
}

/// A node with a damaged sealed state restates its scalars before its first
/// batch. So a crash that keeps the interim state and loses the metainfo of
/// its batch leaves no chosen index above slots that only the lost state
/// held, and the node boots.
#[test]
fn an_interim_state_that_lost_its_metainfo_boots() {
    let dir = Dir::new("node-sealed-interim-ahead");
    run(async {
        let provider = TokioStorageProvider::new();
        let member = config().with_peers(NODES);
        NodeStore::format(provider, dir.path(), ID, JournalConfig::small(), member)
            .await
            .expect("format");
        let mut store = reopened(&dir);
        loaded(&mut store).await;
        let mut writes = vec![jump(9)];
        writes.extend((9..=12).map(|slot| learn(slot, ballot(1, 1), write(slot, b"record"))));
        writes.push(WriteOp::SetChosenIndex(Slot(12)));
        store.persist(&writes).await.expect("persist");
        drop(store);
        let payload = postcard::to_allocvec(&(Slot(0), Slot(9), state(3, 9))).expect("encode");
        damage(&dir, &payload);
        let mut store = reopened(&dir);
        loaded(&mut store).await;
        assert_eq!(on_disk(&dir).await, (Some(Slot(12)), Slot(9)));
        // A report alone writes nothing, and it leaves after this persist.
        let report = [WriteOp::Report(Slot(1))];
        store.persist(&report).await.expect("persist");
        drop(store);
        assert_eq!(on_disk(&dir).await, (None, Slot(9)));

        commit(&dir, interim(4)).await;
        let image = loaded(&mut reopened(&dir)).await;
        assert_eq!(image.learned_first(), Slot(4));
        assert_eq!(image.initial_state().0.chosen_index, Some(Slot(3)));
        assert_eq!(image.learned_last(), Some(Slot(12)));
        let node = ColocatedNode::new(&image, Limits::DEFAULT);
        assert_eq!(node.replica().journal(), state(3, 4));
    });
}

/// A crash keeps a sealed state and loses the metainfo of its batch, then
/// damage takes that state. The node ran on its floor, so a state below it
/// does not end the damage.
#[test]
fn a_floor_that_only_the_entry_proved_is_not_forgotten() {
    let dir = Dir::new("node-sealed-floor-ahead");
    run(async {
        let mut store = formatted(&dir, JournalConfig::small()).await;
        loaded(&mut store).await;
        store.persist(&[jump(4)]).await.expect("persist");
        drop(store);
        let sealed = postcard::to_allocvec(&(Slot(0), Slot(9), state(3, 9))).expect("encode");
        let mut batch = Batch::new();
        batch.put(SEALED, 0, ballot_id(ballot(0, 0)), sealed.clone());
        commit(&dir, batch).await;
        let mut store = reopened(&dir);
        assert_eq!(loaded(&mut store).await.learned_first(), Slot(9));
        store
            .persist(&[WriteOp::Report(Slot(9))])
            .await
            .expect("persist");
        drop(store);
        damage(&dir, &sealed);
        let mut store = reopened(&dir);
        loaded(&mut store).await;
        store.persist(&[jump(6)]).await.expect("persist");
        let image = loaded(&mut store).await;
        assert_eq!(image.learned_first(), Slot(6));
        assert_eq!(image.sealed_unread(), [NodeRecord::Sealed]);
    });
}

/// The damage of the state at 9 goes away for one boot, beside an interim
/// state at 4. The node restates its scalars, with the chosen index that the
/// state at 9 proves, and crashes. Then the state at 9 is damaged again: the
/// node does not boot from the state at 4 with a chosen index above slots
/// that it does not hold.
#[test]
fn an_interim_state_does_not_outlive_the_restated_scalars() {
    // The crash keeps the whole batch, or its clear only.
    for whole in [true, false] {
        let dir = Dir::new(&format!("node-sealed-interim-restated-{whole}"));
        run(async {
            let mut store = lost_at_nine(&dir).await;
            loaded(&mut store).await;
            store.persist(&[jump(4)]).await.expect("persist");
            drop(store);
            let mut flipped = sealed_at(9);
            flipped[0] ^= 0xff;
            damage(&dir, &flipped);
            let mut store = reopened(&dir);
            let image = loaded(&mut store).await;
            assert_eq!(image.sealed_state(), state(3, 9));
            let (lost, interim) = (store.lost, store.interim);
            assert_eq!((lost, interim), (None, true));
            if whole {
                let (journal, meta) = store.open.as_mut().expect("an open store");
                let restated = restate(journal, meta, lost, interim).await;
                restated.expect("restate");
                assert_eq!(on_disk(&dir).await, (Some(Slot(8)), Slot(9)));
            } else {
                let mut batch = Batch::new();
                batch.clear(INTERIM..SEALED, 1);
                commit(&dir, batch).await;
            }
            drop(store);
            damage(&dir, &sealed_at(9));
            let image = loaded(&mut reopened(&dir)).await;
            assert!(image.sealed_damaged());
            assert_eq!(image.learned_first(), Slot(0));
            assert_eq!(image.lost_floor(), Some(Slot(9)));
            assert_eq!(image.initial_state().0.chosen_index, None);
        });
    }
}

/// A batch with the interim state at `floor` and nothing else.
fn interim(floor: u64) -> Batch {
    let sealed = (Slot(0), Slot(floor), state(3, floor));
    let payload = postcard::to_allocvec(&sealed).expect("encode");
    let mut batch = Batch::new();
    batch.put(INTERIM, 5, ballot_id(ballot(5, 1)), payload);
    batch
}

/// An entry at `SEALED` that read damaged at one boot can read well at the
/// next one, so an interim state can stand beside a good entry. The load
/// takes the entry at `SEALED`, with the promise that the interim state
/// proves. The next batch clears the interim state, and the scrub of an idle
/// store does too.
#[test]
fn a_left_interim_state_is_cleared() {
    for idle in [false, true] {
        let dir = Dir::new(&format!("node-sealed-interim-left-{idle}"));
        run(async {
            let mut store = formatted(&dir, JournalConfig::small()).await;
            loaded(&mut store).await;
            store.persist(&[jump(9)]).await.expect("persist");
            drop(store);
            commit(&dir, interim(4)).await;
            let mut store = reopened(&dir);
            let image = loaded(&mut store).await;
            assert_eq!(image.sealed_state(), state(3, 9));
            assert_eq!(image.learned_first(), Slot(9));
            let promise = image.initial_state().0.max_promised_ballot;
            assert_eq!(promise, ballot(5, 1));
            if idle {
                store.scrub(true).await.expect("scrub");
            } else {
                let vote = accept(20, ballot(5, 1), write(20, b"vote"));
                store.persist(&[vote]).await.expect("persist");
            }
            let (journal, _) = store.open.as_mut().expect("an open store");
            let entries = journal.replay(INTERIM.., u64::MAX).await;
            let entries = entries.expect("replay").entries;
            assert_eq!(entries.len(), 1, "the interim state is cleared");
            assert_eq!(loaded(&mut store).await.sealed_state(), state(3, 9));
        });
    }
}

/// An interim state that lost both of its copies after the open is a lost
/// store, also beside a good entry at `SEALED`: the load never goes on from
/// that entry as if the interim state were not there.
#[test]
fn a_double_fault_of_the_interim_state_refuses_beside_a_good_base() {
    let dir = Dir::new("node-sealed-interim-double-fault");
    run(async {
        let mut store = formatted(&dir, JournalConfig::small()).await;
        loaded(&mut store).await;
        store.persist(&[jump(9)]).await.expect("persist");
        let (journal, meta) = store.open.as_mut().expect("an open store");
        let lost = ballot(0x0123_4567_89ab_cdef, 1);
        let mut batch = Batch::new();
        batch.put(INTERIM, 5, ballot_id(lost), sealed_at(4));
        journal.commit(batch).await.expect("commit");
        // Later batches close the stretch of the interim state, so a read
        // of it needs its hint record.
        for slot in 20..25 {
            let mut batch = Batch::new();
            batch.put(slot, 1, ballot_id(ballot(1, 1)), b"later".to_vec());
            journal.commit(batch).await.expect("commit");
        }
        assert_eq!(damage_everywhere(&dir, &ballot_id(lost)), 2);
        let refused = load_sealed(journal, meta).await;
        let refused = refused.expect_err("a double fault refuses");
        assert!(crate::storage::is_damage(&refused), "{refused}");
    });
}

/// moonpool writes the metainfo after the entries of a batch, so a crash
/// can keep a sealed state and lose the floors and the chosen index of its
/// batch: the entry proves them, and a node boots from the image.
#[test]
fn a_sealed_state_proves_its_floors_and_the_chosen_prefix() {
    let dir = Dir::new("node-sealed-lost-metainfo");
    run(async {
        let provider = TokioStorageProvider::new();
        let member = config().with_peers(NODES);
        NodeStore::format(provider, dir.path(), ID, JournalConfig::small(), member)
            .await
            .expect("format");
        let mut store = reopened(&dir);
        loaded(&mut store).await;
        let learned = [
            learn(0, ballot(1, 1), write(0, b"zero")),
            WriteOp::SetChosenIndex(Slot(0)),
        ];
        store.persist(&learned).await.expect("persist");
        drop(store);
        let sealed = state(3, 5);
        let mut batch = Batch::new();
        let payload = postcard::to_allocvec(&(Slot(6), Slot(5), &sealed)).expect("encode");
        batch.put(SEALED, 1, ballot_id(ballot(1, 1)), payload);
        commit(&dir, batch).await;
        let image = loaded(&mut reopened(&dir)).await;
        assert_eq!(image.sealed_state(), sealed);
        assert_eq!(image.learned_first(), Slot(5));
        assert_eq!(image.learned_last(), None, "slot 0 is below the floor");
        assert_eq!(image.initial_state().0.chosen_index, Some(Slot(4)));
        assert_eq!(image.first_slot(), Slot(6));
        let node = ColocatedNode::new(&image, Limits::DEFAULT);
        assert_eq!(node.replica().journal(), sealed);
    });
}

/// Two crashes, each of which loses the metainfo of a batch. After the first
/// one only a vote proves the promise of round 5. The second batch is a trim
/// jump over that vote, with a promise of its own or with none. The promise
/// does not go back, with a readable sealed state and with a damaged one.
#[test]
fn a_sealed_state_keeps_the_promise_of_the_votes_it_drops() {
    let promise = |ballot| WriteOp::Acceptor(AcceptorWrite::SetPromise(ballot));
    let voted = async |dir: &Dir| {
        let mut store = formatted(dir, JournalConfig::small()).await;
        loaded(&mut store).await;
        let first = [promise(ballot(1, 1))];
        store.persist(&first).await.expect("persist");
        drop(store);
        let mut batch = Batch::new();
        let vote = postcard::to_allocvec(&write(1, b"vote")).expect("encode");
        batch.put(1, 5, ballot_id(ballot(5, 1)), vote);
        commit(dir, batch).await;
    };
    run(async {
        for raised in [None, Some(ballot(7, 1))] {
            let name = format!("node-sealed-promise-{}", raised.is_some());
            let (dir, twin) = (Dir::new(&name), Dir::new(&format!("{name}-twin")));
            voted(&dir).await;
            voted(&twin).await;
            // The twin lands the whole batch of the jump, and `dir` its
            // entry alone.
            let mut store = reopened(&twin);
            let held = loaded(&mut store).await.initial_state().0;
            assert_eq!(held.max_promised_ballot, ballot(5, 1));
            let mut jump: Vec<WriteOp> = raised.into_iter().map(promise).collect();
            jump.push(WriteOp::TrimmedTo {
                point: Slot(2),
                state: state(3, 2),
            });
            jump.push(WriteOp::AcceptorFloor(Slot(2)));
            store.persist(&jump).await.expect("persist");
            let (journal, _) = store.open.as_mut().expect("an open store");
            let replay = journal.replay(SEALED.., u64::MAX).await;
            let entry = replay.expect("replay").entries.remove(0).1;
            let entry = entry.expect("a readable entry");
            let mut batch = Batch::new();
            batch.put(SEALED, 5, entry.id, entry.payload.clone());
            commit(&dir, batch).await;

            let expected = raised.unwrap_or(ballot(5, 1));
            for damaged in [false, true] {
                if damaged {
                    damage(&dir, &entry.payload);
                }
                let image = loaded(&mut reopened(&dir)).await;
                assert_eq!(image.sealed_damaged(), damaged);
                assert_eq!(image.initial_state().0.max_promised_ballot, expected);
            }
        }
    });
}

/// The votes below a floor that only the entry proves are gone before a scrub
/// reads the journal, on an idle store and on one that writes: a load never
/// reads them, so a rot there is no damage of the store.
#[test]
fn votes_below_a_floor_that_the_entry_proves_are_dropped() {
    run(async {
        for idle in [true, false] {
            let dir = Dir::new(&format!("node-sealed-drops-{idle}"));
            let mut store = formatted(&dir, JournalConfig::small()).await;
            loaded(&mut store).await;
            let votes = [
                accept(0, ballot(1, 1), write(0, b"zero")),
                accept(1, ballot(1, 1), write(1, b"rotten-below-the-floor")),
            ];
            store.persist(&votes).await.expect("persist");
            drop(store);
            let mut batch = Batch::new();
            let payload = postcard::to_allocvec(&(Slot(2), Slot(2), &state(3, 2)));
            let payload = payload.expect("encode");
            batch.put(SEALED, 1, ballot_id(ballot(1, 1)), payload);
            commit(&dir, batch).await;
            let mut store = reopened(&dir);
            assert_eq!(loaded(&mut store).await.first_slot(), Slot(2));
            if !idle {
                let vote = accept(2, ballot(1, 1), write(2, b"next"));
                store.persist(&[vote]).await.expect("persist");
                let (journal, _) = store.open.as_ref().expect("an open store");
                assert_eq!(*journal.floor(), 2);
                continue;
            }
            damage(&dir, b"rotten-below-the-floor");
            for _ in 0..crate::storage::SCRUB_EVERY {
                let scrubbed = store.scrub(false).await;
                scrubbed.expect("a beat drops the votes below the floor");
            }
            assert_eq!(loaded(&mut store).await.faulty_entries(), []);
        }
    });
}

/// A store that keeps its sealed state in the metainfo loads, and its
/// first batch moves the state to its entry.
#[test]
fn a_sealed_state_in_the_metainfo_moves_to_its_entry() {
    let dir = Dir::new("node-sealed-moves");
    run(async {
        drop(formatted(&dir, JournalConfig::small()).await);
        let sealed = state(200, 4);
        let mut meta = NodeMeta::formatted(config());
        meta.learned_first = Slot(4);
        meta.sealed = sealed.clone();
        meta.hard.chosen_index = Some(Slot(4));
        let kept = write(4, b"kept");
        let mut batch = Batch::new();
        let payload = postcard::to_allocvec(&kept).expect("encode");
        batch.put(learned_key(Slot(4)), 1, ballot_id(ballot(1, 1)), payload);
        batch.set_meta(meta.encode().expect("a small state fits"));
        commit(&dir, batch).await;

        let mut store = reopened(&dir);
        let before = loaded(&mut store).await;
        assert_eq!(before.sealed_state(), sealed);
        let vote = accept(5, ballot(1, 1), write(5, b"vote"));
        store.persist(&[vote]).await.expect("persist");
        let (_, held) = store.open.as_ref().expect("an open store");
        assert_eq!(held.sealed, JournalState::default());
        let after = loaded(&mut store).await;
        assert_eq!(after.sealed_state(), sealed);
        assert_eq!(after.learned_first(), Slot(4));
        assert_eq!(after.learned(Slot(4)), Some((ballot(1, 1), kept)));
        assert_eq!(after.initial_state().0, {
            let mut hard = before.initial_state().0;
            hard.max_promised_ballot = ballot(1, 1);
            hard
        });
        // The state is now an entry, so it has room to grow.
        let more = WriteOp::Truncate {
            first: Slot(5),
            sealed: state(CROWD, 5),
        };
        store.persist(&[more]).await.expect("persist");
        assert_eq!(loaded(&mut store).await.sealed_state(), state(CROWD, 5));
    });
}

/// Three nodes, each on a store of its own, and every message between them
/// delivered.
struct Cell {
    /// Kept so that the directories live as long as the cell.
    dirs: Vec<Dir>,
    stores: Vec<Store>,
    nodes: Vec<ColocatedNode>,
}

const LEADER: LeaderUuid = LeaderUuid(u128::MAX);
const NODES: [NodeId; 3] = [NodeId(1), NodeId(2), NodeId(3)];

/// A write of one record at `seq`.
fn entry(seq: u64) -> Entry {
    Entry {
        leader: LEADER,
        seq: Seq(seq),
        records: vec![Value::from(b"x".to_vec())],
    }
}

impl Cell {
    async fn new(name: &str) -> Self {
        let mut cell = Self {
            dirs: Vec::new(),
            stores: Vec::new(),
            nodes: Vec::new(),
        };
        for id in NODES {
            let dir = Dir::new(&format!("{name}-{}", id.0));
            let provider = TokioStorageProvider::new();
            let config = Config::new(id, ParosJournal(1)).with_peers(NODES);
            NodeStore::format(provider, dir.path(), ID, JournalConfig::small(), config)
                .await
                .expect("format");
            let mut store = reopened(&dir);
            cell.nodes.push(boot(&mut store).await);
            cell.stores.push(store);
            cell.dirs.push(dir);
        }
        cell
    }

    /// Persists and delivers until no node sends a message.
    async fn pump(&mut self) {
        loop {
            let mut queue: Vec<(NodeId, Message)> = Vec::new();
            for (id, (node, store)) in NODES
                .into_iter()
                .zip(self.nodes.iter_mut().zip(&mut self.stores))
            {
                let ready = node.ready();
                let writes = ready.writes().to_vec();
                let messages = ready.messages().to_vec();
                ready.advance();
                store.persist(&writes).await.expect("a node persists");
                node.advance_recovery();
                for (audience, message) in messages {
                    let to = audience.resolve(&NODES, id);
                    queue.extend(to.into_iter().map(|to| (to, message.clone())));
                }
            }
            if queue.is_empty() {
                return;
            }
            for (to, message) in queue {
                let at = NODES.iter().position(|id| *id == to).expect("a member");
                self.nodes[at].step(message);
            }
        }
    }

    /// `client` asks the node at `leader` for `op`.
    async fn ask(&mut self, leader: usize, client: u64, op: Op) {
        self.nodes[leader].propose(vec![Request {
            client: ClientId(u64::MAX - client),
            id: RequestId(1),
            reply_to: ClientAddress::default(),
            op,
        }]);
        self.pump().await;
    }

    /// The node at `leader` campaigns, then beats, so that each member
    /// catches up.
    async fn lead(&mut self, leader: usize) {
        self.nodes[leader].campaign();
        self.pump().await;
        for _ in 0..12 {
            self.nodes[leader].tick();
            self.pump().await;
        }
    }

    /// `clients` clients each write one record through the first node, then
    /// one truncate lets every record but the last go.
    async fn crowded(&mut self, clients: u64) {
        self.lead(0).await;
        let set = Control::SetLeader {
            new: Some(LEADER),
            old: None,
        };
        self.ask(0, 0, Op::Control(set)).await;
        for client in 1..=clients {
            self.ask(0, client, Op::Write(entry(client - 1))).await;
        }
        let truncate = Control::Truncate {
            leader: LEADER,
            up_to: Seq(clients - 1),
            seen: Seq(clients),
        };
        self.ask(0, clients + 1, Op::Control(truncate)).await;
    }
}

/// Boots a node from what `store` holds.
async fn boot(store: &mut Store) -> ColocatedNode {
    ColocatedNode::new(&loaded(store).await, Limits::DEFAULT)
}

/// More clients than a metainfo block has room for write to a journal, then
/// one truncates it: every node keeps running, another node takes over, and
/// each node boots again with the same journal.
#[test]
fn a_truncate_after_many_clients_stops_no_node() {
    run(async {
        let mut cell = Cell::new("node-sealed-cell").await;
        cell.crowded(400).await;
        let truncated = cell.nodes[0].replica().journal();
        assert_eq!(truncated.first_seq, Seq(399));
        assert_eq!(truncated.clients.len(), 402);
        for (store, node) in cell.stores.iter_mut().zip(&mut cell.nodes) {
            assert_eq!(loaded(store).await.sealed_state().clients.len(), 400);
            *node = boot(store).await;
        }
        cell.lead(1).await;
        for node in &cell.nodes {
            assert_eq!(node.replica().journal(), truncated);
        }
    });
}

/// A node that loses its sealed state to rot learns it again from the trim
/// point of a peer, and boots from it after.
#[test]
fn a_node_heals_its_damaged_sealed_state_from_a_peer() {
    run(async {
        let mut cell = Cell::new("node-sealed-heals").await;
        cell.crowded(20).await;
        // The batch after a truncation clears the learned records below its
        // floor: a node that still has them folds them again by itself.
        cell.ask(0, 30, Op::Write(entry(20))).await;
        let journal = cell.nodes[0].replica().journal();
        let image = loaded(&mut cell.stores[2]).await;
        let sealed = (
            image.first_slot(),
            image.learned_first(),
            image.sealed_state(),
        );
        assert!(sealed.1 > Slot(0), "the truncation raised the floor");
        damage(
            &cell.dirs[2],
            &postcard::to_allocvec(&sealed).expect("encode"),
        );
        assert!(loaded(&mut cell.stores[2]).await.sealed_damaged());
        cell.nodes[2] = boot(&mut cell.stores[2]).await;
        assert_ne!(cell.nodes[2].replica().journal(), journal);
        for _ in 0..12 {
            cell.nodes[0].tick();
            cell.pump().await;
        }
        assert_eq!(cell.nodes[2].replica().journal(), journal);
        let image = loaded(&mut cell.stores[2]).await;
        assert!(!image.sealed_damaged());
        assert_eq!(image.learned_first(), sealed.1);
        assert_eq!(image.sealed_state(), sealed.2);
    });
}
