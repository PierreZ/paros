use std::collections::BTreeMap;
use std::path::PathBuf;

use moonpool_core::TokioStorageProvider;
use moonpool_journal::JournalConfig;
use paros_consensus::matchmaker::{
    MatchmakerHardState, MatchmakerWriteOp, MemRegistry, Registration, RegistrationKind,
    RegistryStorage,
};
use paros_consensus::membership::{AcceptorConfig, MatchmakerGeneration, QuorumSystem};
use paros_consensus::{Ballot, NodeId};
use paros_journal::ports::Storage;

use super::{MatchmakerStore, PART_BYTES};
use crate::storage::{is_damage, is_gone, refuses};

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

const ID: moonpool_journal::JournalId = moonpool_journal::JournalId(0x6d6d);

fn ballot(round: u64) -> Ballot {
    Ballot {
        round,
        node: NodeId(1),
        step: 0,
    }
}

fn registration(members: &[u64]) -> Registration {
    Registration {
        config: AcceptorConfig::new(
            members.iter().copied().map(NodeId).collect(),
            QuorumSystem::Majority,
        ),
        kind: RegistrationKind::Belief,
    }
}

async fn formatted(dir: &Dir) -> MatchmakerStore<TokioStorageProvider> {
    let provider = TokioStorageProvider::new();
    MatchmakerStore::format(provider.clone(), dir.path(), ID, JournalConfig::small())
        .await
        .expect("format");
    MatchmakerStore::new(provider, dir.path(), ID, JournalConfig::small())
}

fn same_as(image: &MemRegistry, reference: &MemRegistry) {
    assert_eq!(image.initial_state(), reference.initial_state());
    assert_eq!(
        RegistryStorage::registrations(image),
        RegistryStorage::registrations(reference)
    );
}

#[test]
fn every_new_store_holds_the_identity_mark() {
    let store = Dir::new("mm-new");
    run(async {
        let image = formatted(&store).await.load().await.expect("load");
        same_as(&image, &MemRegistry::formatted());
    });
}

#[test]
fn a_store_never_formatted_does_not_load() {
    let dir = Dir::new("mm-blank");
    run(async {
        let provider = TokioStorageProvider::new();
        let mut store = MatchmakerStore::new(provider, dir.path(), ID, JournalConfig::small());
        assert!(is_gone(&store.load().await.expect_err("no store")));
    });
}

/// A stop can cut a [`clear`] after each file. What is left says that the
/// store is lost, so the next start clears the rest.
#[test]
fn a_store_that_is_deleted_in_part_is_lost() {
    let dir = Dir::new("mm-cut");
    run(async {
        let mut store = formatted(&dir).await;
        store.load().await.expect("load");
        let files = || {
            let files = std::fs::read_dir(dir.path()).expect("the directory of the store");
            files.map(|file| file.expect("a file").path())
        };
        // `clear` deletes the metainfo first, then the rest in any order.
        std::fs::remove_file(dir.0.join("meta")).expect("the metainfo");
        let mut cuts = 0;
        loop {
            let error = store.load().await.expect_err("a lost store");
            assert!(refuses(&error));
            // A file pair with no metainfo is damage. Without a pair there is
            // no journal, also while its reserve is left.
            let pairs = files().filter(|file| file.extension().is_some()).count();
            assert_eq!(
                (is_damage(&error), is_gone(&error)),
                (pairs > 0, pairs == 0)
            );
            let Some(next) = files().min() else {
                break;
            };
            std::fs::remove_file(next).expect("delete");
            cuts += 1;
        }
        assert!(cuts > 2, "the store has a file pair and a reserve");
    });
}

/// Registrations, a raised watermark, new scalars and an installed
/// registry, each followed by a load: the store reads back what the
/// reference holds after the same batches.
#[test]
fn every_write_reads_back_as_the_reference_holds_it() {
    let dir = Dir::new("mm-writes");
    let mut later = MatchmakerHardState::formatted();
    later.generation = MatchmakerGeneration(1);
    let batches = vec![
        vec![
            MatchmakerWriteOp::Register {
                ballot: ballot(1),
                registration: registration(&[1, 2, 3]),
            },
            MatchmakerWriteOp::Register {
                ballot: ballot(2),
                registration: registration(&[1, 2, 4]),
            },
        ],
        vec![
            MatchmakerWriteOp::Register {
                ballot: ballot(4),
                registration: registration(&[2, 3, 4]),
            },
            MatchmakerWriteOp::SetGcWatermark {
                watermark: ballot(2),
            },
        ],
        vec![MatchmakerWriteOp::SetScalars(later.clone())],
        vec![MatchmakerWriteOp::InstallRegistry {
            scalars: later,
            registrations: BTreeMap::from([
                (ballot(2), registration(&[1, 2, 3])),
                (ballot(5), registration(&[3, 4, 5])),
                (ballot(6), registration(&[1, 4, 5])),
            ]),
        }],
        vec![MatchmakerWriteOp::Register {
            ballot: ballot(7),
            registration: registration(&[1, 2, 5]),
        }],
        // A watermark above every registration drops them all.
        vec![MatchmakerWriteOp::SetGcWatermark {
            watermark: ballot(8),
        }],
    ];
    run(async {
        let mut store = formatted(&dir).await;
        store.load().await.expect("load");
        let mut reference = MemRegistry::formatted();
        for batch in &batches {
            store.persist(batch).await.expect("persist");
            for write in batch {
                reference.apply(write);
            }
            same_as(&store.load().await.expect("load"), &reference);
        }
        // The same batches with no load between them: the registry and the
        // positions ride from batch to batch in the store, so no record
        // lands on a position another record holds.
        let carried = Dir::new("mm-writes-carried");
        let mut store = formatted(&carried).await;
        store.load().await.expect("load");
        for batch in &batches {
            store.persist(batch).await.expect("persist");
        }
        same_as(&store.load().await.expect("load"), &reference);
    });
}

/// A load reads the registrations in parts: more of them than one part holds
/// all come back.
#[test]
fn a_load_reads_more_registrations_than_one_part_holds() {
    let dir = Dir::new("mm-parts");
    run(async {
        let mut store = formatted(&dir).await;
        store.load().await.expect("load");
        let mut reference = MemRegistry::formatted();
        // Ids that take ten bytes each on the disk.
        let members: Vec<u64> = (0..10_000).map(|n| u64::MAX - n).collect();
        let batches = 2 * PART_BYTES / (10 * 10_000) + 1;
        for round in 1..=batches {
            let write = MatchmakerWriteOp::Register {
                ballot: ballot(round),
                registration: registration(&members),
            };
            store.persist(&[write.clone()]).await.expect("persist");
            reference.apply(&write);
        }
        same_as(&store.load().await.expect("load"), &reference);
    });
}

/// The last batch of a matchmaker is witnessed by the metainfo: when its
/// hint and its entry both rot, the store refuses on damage at the load,
/// and it never returns a registry without a registration that `persist`
/// returned for.
#[test]
fn a_double_fault_of_the_last_batch_refuses_as_damage() {
    let dir = Dir::new("mm-double-fault");
    run(async {
        let mut store = formatted(&dir).await;
        store.load().await.expect("load");
        let last = ballot(0x0123_4567_89ab_cdef);
        store
            .persist(&[MatchmakerWriteOp::Register {
                ballot: last,
                registration: registration(&[1, 2, 3]),
            }])
            .await
            .expect("persist");
        drop(store);
        // The id of the registration is in its entry header and in its
        // hint record, and nowhere else.
        let id = crate::storage::node::ballot_id(last);
        let mut flipped = 0;
        for file in std::fs::read_dir(&dir.0).expect("a store dir") {
            let path = file.expect("an entry").path();
            let mut bytes = std::fs::read(&path).expect("a file");
            let mut from = 0;
            while let Some(at) = bytes[from..].windows(id.len()).position(|w| w == id) {
                bytes[from + at] ^= 0xff;
                from += at + id.len();
                flipped += 1;
            }
            std::fs::write(&path, bytes).expect("write back");
        }
        assert_eq!(flipped, 2);
        let mut store = MatchmakerStore::new(
            TokioStorageProvider::new(),
            dir.path(),
            ID,
            JournalConfig::small(),
        );
        let refused = store.load().await.expect_err("a double fault refuses");
        assert!(crate::storage::is_damage(&refused), "{refused}");
    });
}

/// An I/O past its time limit ([`Bounded`](crate::Bounded)) leaves the
/// store as [`std::io::ErrorKind::TimedOut`], from a format and from a
/// load: the caller sees a hung device, not a failed one.
#[test]
fn a_storage_io_past_its_limit_leaves_the_store_as_timed_out() {
    use crate::storage::bounded::tests::Clock;
    let dir = Dir::new("mm-timed-out");
    run(async {
        let clock = Clock::late();
        let bounded = crate::Bounded::new(
            TokioStorageProvider::new(),
            clock.clone(),
            std::time::Duration::from_secs(30),
        );
        let error =
            MatchmakerStore::format(bounded.clone(), dir.path(), ID, JournalConfig::small())
                .await
                .expect_err("the format passes its limit");
        assert_eq!(error.kind(), std::io::ErrorKind::TimedOut, "{error}");
        drop(formatted(&dir).await);
        let mut store = MatchmakerStore::new(bounded, dir.path(), ID, JournalConfig::small());
        let error = store.load().await.expect_err("the load passes its limit");
        assert_eq!(error.kind(), std::io::ErrorKind::TimedOut, "{error}");
    });
}
