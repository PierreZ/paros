use std::path::PathBuf;

use moonpool_core::TokioStorageProvider;
use moonpool_journal::{Batch, ID_SIZE, Journal, JournalConfig};

use super::{EntryList, LIST};
use crate::storage::is_damage;

struct Dir(PathBuf);

impl Dir {
    fn new(name: &str) -> Self {
        let name = format!("paros-list-{name}-{}", std::process::id());
        let path = std::env::temp_dir().join(name);
        let _ = std::fs::remove_dir_all(&path);
        Self(path)
    }

    fn path(&self) -> &str {
        self.0.to_str().expect("a temp path is UTF-8")
    }

    async fn open(&self) -> std::io::Result<Option<EntryList<TokioStorageProvider>>> {
        EntryList::open(TokioStorageProvider, self.path(), JournalConfig::small()).await
    }

    async fn format(&self, first: &str) -> EntryList<TokioStorageProvider> {
        let config = JournalConfig::small();
        let list = EntryList::format(TokioStorageProvider, self.path(), config, first.into());
        list.await.expect("the disk works")
    }

    /// Commits `batch` on the moonpool journal of the list.
    async fn commit(&self, batch: Batch) {
        let config = JournalConfig::small();
        let opened = Journal::open(TokioStorageProvider, self.path(), LIST, config).await;
        let (mut journal, _) = opened.expect("the disk works").expect("a list");
        journal.commit(batch).await.expect("the disk works");
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn run<F: Future>(future: F) -> F::Output {
    let runtime = tokio::runtime::Builder::new_current_thread().build();
    runtime.expect("a runtime").block_on(future)
}

fn texts(list: &EntryList<TokioStorageProvider>) -> Vec<&str> {
    let texts = list
        .entries()
        .iter()
        .map(|entry| std::str::from_utf8(entry));
    texts.collect::<Result<_, _>>().expect("texts")
}

#[test]
fn a_list_comes_back_in_its_order() {
    run(async {
        let dir = Dir::new("order");
        assert!(dir.open().await.expect("the disk works").is_none());
        dir.format("a").await;
        // Each open starts a new pair of files, which the appends merge.
        for entry in ["b", "c", "d", "e", "f", "g", "h", "i"] {
            let mut list = dir.open().await.expect("the disk works").expect("a list");
            list.append(entry.into()).await.expect("the disk works");
            list.scrub().await.expect("nothing is damaged");
        }
        let list = dir.open().await.expect("the disk works").expect("a list");
        assert_eq!(texts(&list), ["a", "b", "c", "d", "e", "f", "g", "h", "i"]);
        // A format starts from nothing.
        assert_eq!(texts(&dir.format("z").await), ["z"]);
    });
}

#[test]
fn a_list_without_its_last_entry_is_lost() {
    run(async {
        let dir = Dir::new("short");
        let mut list = dir.format("a").await;
        list.append("b".into()).await.expect("the disk works");
        drop(list);
        let mut batch = Batch::new();
        batch.clear(1.., 9);
        dir.commit(batch).await;
        let error = dir.open().await.err().expect("an entry is gone");
        assert!(is_damage(&error), "{error}");
    });
}

#[test]
fn a_crash_between_an_entry_and_the_count_keeps_the_entry() {
    run(async {
        let dir = Dir::new("ahead");
        dir.format("a").await;
        let mut batch = Batch::new();
        batch.put(1, 9, [0; ID_SIZE], "b");
        dir.commit(batch).await;
        let list = dir.open().await.expect("the disk works").expect("a list");
        assert_eq!(texts(&list), ["a", "b"]);
    });
}

#[test]
fn a_format_that_stopped_leaves_no_list() {
    run(async {
        let dir = Dir::new("stopped");
        let none = 0_u64.to_le_bytes();
        let config = JournalConfig::small();
        let made = Journal::<_, u64>::create(TokioStorageProvider, dir.path(), LIST, config, &none);
        made.await.expect("the disk works");
        assert!(dir.open().await.expect("the disk works").is_none());
    });
}
