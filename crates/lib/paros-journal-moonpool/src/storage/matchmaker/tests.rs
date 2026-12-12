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

use super::MatchmakerStore;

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

async fn formatted(dir: &Dir, member: bool) -> MatchmakerStore<TokioStorageProvider> {
    let provider = TokioStorageProvider::new();
    MatchmakerStore::format(
        provider.clone(),
        dir.path(),
        ID,
        JournalConfig::small(),
        member,
    )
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
fn a_member_boots_formatted_and_a_spare_does_not() {
    let member = Dir::new("mm-member");
    let spare = Dir::new("mm-spare");
    run(async {
        let image = formatted(&member, true).await.load().await.expect("load");
        same_as(&image, &MemRegistry::formatted());
        let image = formatted(&spare, false).await.load().await.expect("load");
        same_as(&image, &MemRegistry::default());
    });
}

#[test]
fn a_store_never_formatted_does_not_load() {
    let dir = Dir::new("mm-blank");
    run(async {
        let provider = TokioStorageProvider::new();
        let mut store = MatchmakerStore::new(provider, dir.path(), ID, JournalConfig::small());
        assert!(store.load().await.is_err());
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
        let mut store = formatted(&dir, true).await;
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
        let mut store = formatted(&carried, true).await;
        store.load().await.expect("load");
        for batch in &batches {
            store.persist(batch).await.expect("persist");
        }
        same_as(&store.load().await.expect("load"), &reference);
    });
}
