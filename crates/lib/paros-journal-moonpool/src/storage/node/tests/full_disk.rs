//! A node store on a disk with no free space, on the storage of moonpool-sim:
//! what a scrub says when the disk refuses a repair.

use std::future::Future;
use std::net::{IpAddr, Ipv4Addr};
use std::pin::pin;
use std::task::Poll;

use moonpool_core::{OpenOptions, StorageFile, StorageProvider};
use moonpool_journal::{Batch, Journal, JournalConfig};
use moonpool_sim::{DiskCapacity, SimStorageProvider, SimWorld, StorageConfiguration};
use paros_consensus::Slot;
use paros_consensus::journal::state::JournalState;
use paros_journal::ports::{Scrubbed, Storage};

use super::super::{NodeMeta, SEALED};
use super::{ID, NodeStore, SharedDisk, accept, ballot, ballot_id, config, run, write};

const DIR: &str = "node";
const IP: IpAddr = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1));

/// Drives `future` to its end, and the disks of `sim` with it.
async fn on<F: Future>(sim: &mut SimWorld, future: F) -> F::Output {
    let mut future = pin!(future);
    loop {
        if let Poll::Ready(output) = futures::poll!(&mut future) {
            return output;
        }
        while sim.pending_event_count() > 0 {
            sim.step();
        }
        tokio::task::yield_now().await;
    }
}

/// Takes all the free space of the disk.
fn fill(sim: &SimWorld) {
    sim.set_disk_capacity(IP, Some(DiskCapacity::new(u64::MAX)));
    let space = sim.disk_space(IP).expect("a disk with a limit");
    let used = space.total_bytes - space.free_bytes;
    sim.set_disk_capacity(IP, Some(DiskCapacity::new(used)));
}

/// Empties the hint file of the newest pair, which holds no batch: a crash
/// leaves this when it lands between the two files of a new pair.
async fn half_make_the_newest_pair(disk: &SimStorageProvider) {
    let (journal, _) = Journal::<_, u64>::open(disk.clone(), DIR, ID, JournalConfig::small())
        .await
        .expect("open")
        .expect("a journal");
    let newest = *journal.pairs().last().expect("a pair");
    drop(journal);
    let hints = format!("{DIR}/{newest:020}.hint");
    let file = disk.open(&hints, OpenOptions::read_write()).await;
    let file = file.expect("the hint file");
    file.set_len(0).await.expect("empty the file");
    file.sync_all().await.expect("sync");
}

/// Scrubs until a call ends a pass or knows of damage.
async fn verdict(sim: &mut SimWorld, store: &mut NodeStore<SimStorageProvider>) -> Scrubbed {
    for _ in 0..100 {
        let scrub = on(sim, store.scrub(true)).await.expect("scrub");
        if scrub.found != Scrubbed::Part {
            return scrub.found;
        }
    }
    panic!("no pass ended");
}

/// A file header with one good copy is damage that waits for its repair. So a
/// store whose full disk refuses the other copy is not whole, at any pass,
/// until the disk has room and a pass writes the copy.
#[test]
fn a_header_that_a_full_disk_refuses_keeps_the_store_from_whole() {
    run(async {
        let mut sim = SimWorld::new_with_seed(1);
        sim.set_storage_config(StorageConfiguration::fast_local());
        let disk = sim.storage_provider(IP);
        let small = JournalConfig::small;
        let made = Box::pin(async {
            NodeStore::format(disk.clone(), DIR, ID, small(), config())
                .await
                .expect("format");
            let mut store = NodeStore::new(disk.clone(), DIR, ID, small(), &SharedDisk::default());
            store.load().await.expect("load").expect("a mark");
            let vote = accept(0, ballot(1, 1), write(0, b"vote"));
            store.persist(&[vote]).await.expect("persist");
            drop(store);
            half_make_the_newest_pair(&disk).await;
        });
        on(&mut sim, made).await;
        fill(&sim);

        let mut store = NodeStore::new(disk, DIR, ID, small(), &SharedDisk::default());
        let image = on(&mut sim, Box::pin(store.load())).await;
        image.expect("load on the full disk").expect("a mark");
        for pass in 0..3 {
            let found = verdict(&mut sim, &mut store).await;
            assert_eq!(found, Scrubbed::Damage, "pass {pass} on the full disk");
        }

        sim.set_disk_capacity(IP, None);
        let mut found = verdict(&mut sim, &mut store).await;
        if found == Scrubbed::Damage {
            found = verdict(&mut sim, &mut store).await;
        }
        assert_eq!(found, Scrubbed::Pass, "a pass wrote the copy");
    });
}

/// The floor of the replica in the metainfo on `disk`.
async fn floor_on(disk: &SimStorageProvider) -> Slot {
    let (journal, _) = Journal::<_, u64>::open(disk.clone(), DIR, ID, JournalConfig::small())
        .await
        .expect("open")
        .expect("a journal");
    let meta = NodeMeta::decode(journal.meta()).expect("a metainfo");
    meta.learned_first
}

/// A load that finds a sealed state newer than the metainfo restates the
/// scalars, and they are durable before the batch that builds on them, of a
/// persist or of a scrub: the full disk refuses that batch, and the scalars
/// are there.
#[test]
fn the_scalars_are_restated_before_the_batch() {
    for scrubs in [false, true] {
        restated_on_a_full_disk(scrubs);
    }
}

fn restated_on_a_full_disk(scrubs: bool) {
    run(async {
        let mut sim = SimWorld::new_with_seed(1);
        sim.set_storage_config(StorageConfiguration::fast_local());
        let disk = sim.storage_provider(IP);
        let small = JournalConfig::small;
        let made = Box::pin(async {
            NodeStore::format(disk.clone(), DIR, ID, small(), config())
                .await
                .expect("format");
            let (mut journal, _) = Journal::open(disk.clone(), DIR, ID, small())
                .await
                .expect("open")
                .expect("a journal");
            let sealed = (Slot(0), Slot(9), JournalState::default());
            let payload = postcard::to_allocvec(&sealed).expect("encode");
            let mut batch = Batch::new();
            batch.put(SEALED, 1, ballot_id(ballot(1, 1)), payload);
            journal.commit(batch).await.expect("commit");
        });
        on(&mut sim, made).await;
        assert_eq!(on(&mut sim, floor_on(&disk)).await, Slot(0));
        fill(&sim);

        let mut store = NodeStore::new(disk.clone(), DIR, ID, small(), &SharedDisk::default());
        let image = on(&mut sim, Box::pin(store.load())).await;
        image.expect("load on the full disk").expect("a mark");
        if scrubs {
            let refused = on(&mut sim, store.scrub(true)).await;
            refused.expect_err("no room for the clear");
        } else {
            let vote = [accept(20, ballot(1, 1), write(20, &vec![0; 1 << 20]))];
            let refused = on(&mut sim, store.persist(&vote)).await;
            refused.expect_err("no room for the vote");
        }
        drop(store);
        assert_eq!(on(&mut sim, floor_on(&disk)).await, Slot(9));
    });
}

/// A merge that the disk has no room for stops no task: the store goes on
/// until a batch of its own does not fit, and after a restart it scrubs.
#[test]
fn a_merge_on_a_full_disk_stops_no_task() {
    let mut due = 0;
    for room in (0..=160_u64).step_by(16) {
        due += u32::from(merges_on_a_full_disk(room << 10));
    }
    assert!(due > 0, "no merge was due on a full disk");
}

/// Persists votes on a disk with `room` free bytes until one does not fit.
/// Returns whether the store then needs a merge.
fn merges_on_a_full_disk(room: u64) -> bool {
    run(async {
        let mut sim = SimWorld::new_with_seed(1);
        sim.set_storage_config(StorageConfiguration::fast_local());
        let disk = sim.storage_provider(IP);
        let small = JournalConfig::small;
        let vote = |round: u64| accept(round % 10, ballot(round, 1), write(round, &[7; 2_000]));
        let made = Box::pin(async {
            NodeStore::format(disk.clone(), DIR, ID, small(), config())
                .await
                .expect("format");
            let mut store = NodeStore::new(disk.clone(), DIR, ID, small(), &SharedDisk::default());
            store.load().await.expect("load").expect("a mark");
            for round in 1..=10 {
                store.persist(&[vote(round)]).await.expect("persist");
            }
            store
        });
        let mut store = on(&mut sim, made).await;
        fill(&sim);
        let space = sim.disk_space(IP).expect("a disk with a limit");
        let capacity = DiskCapacity::new(space.total_bytes + room);
        sim.set_disk_capacity(IP, Some(capacity));

        let mut refused = None;
        for round in 11..200 {
            if let Err(error) = on(&mut sim, store.persist(&[vote(round)])).await {
                refused = Some(error);
                break;
            }
        }
        // With enough room for the copies, the merges keep the store going.
        if let Some(error) = refused {
            assert!(error.to_string().contains("did not commit"), "{error}");
        }

        let mut store = NodeStore::new(disk.clone(), DIR, ID, small(), &SharedDisk::default());
        let image = on(&mut sim, Box::pin(store.load())).await;
        image.expect("load on the full disk").expect("a mark");
        fill(&sim);
        let due = store.open.as_ref().expect("open").0.needs_merge();
        verdict(&mut sim, &mut store).await;
        due
    })
}
