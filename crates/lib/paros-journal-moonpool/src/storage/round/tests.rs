use moonpool_core::TokioStorageProvider;
use moonpool_journal::JournalConfig;
use paros_journal::ports::Storage;
use paros_journal::task::HandoverRound;

use super::RoundStore;

const ID: moonpool_journal::JournalId = moonpool_journal::JournalId(0x726f);

#[test]
fn the_round_reads_back_after_each_write() {
    let path = std::env::temp_dir().join(format!(
        "paros-journal-moonpool-round-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&path);
    let dir = path.to_str().expect("a temp path is UTF-8").to_string();
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime")
        .block_on(async {
            let provider = TokioStorageProvider::new();
            RoundStore::format(provider.clone(), &dir, ID, JournalConfig::small())
                .await
                .expect("format");
            let mut store = RoundStore::new(provider, &dir, ID, JournalConfig::small());
            assert_eq!(store.load().await.expect("load"), HandoverRound(0));
            store
                .persist(&[HandoverRound(3), HandoverRound(5)])
                .await
                .expect("persist");
            assert_eq!(store.load().await.expect("load"), HandoverRound(5));
            store.persist(&[]).await.expect("an empty batch");
            assert_eq!(store.load().await.expect("load"), HandoverRound(5));
        });
    let _ = std::fs::remove_dir_all(&path);
}
