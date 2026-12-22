//! The breaks of the format rule. Each one changes the manifest of a machine
//! before it starts, as a wrong machine would leave it. The machine itself
//! runs unchanged, so a judge must turn red.

use std::io;

use moonpool_sim::SimContext;
use paros_control::cell::Entry;
use paros_journal::config::Role;
use paros_journal_moonpool::storage::{EntryList, JournalConfig};

use crate::machine::{DIR, store};
use crate::record::Record;
use crate::socket;

/// A break of the format rule.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Break {
    /// A machine that lost its disk takes its old id again. Its manifest
    /// names no formatted store, so it formats every store again.
    FormatAgain,
    /// A machine that restarts lost the last record of a store in its
    /// manifest, and kept the records before it. It formats that store
    /// again.
    OlderManifest,
}

impl Break {
    /// Changes the disk of the machine of `ctx` before it starts.
    ///
    /// # Errors
    ///
    /// The disk failed.
    ///
    /// # Panics
    ///
    /// When the plan names no machine at the address of `ctx`.
    pub async fn before_start(self, ctx: &SimContext, record: &Record) -> io::Result<()> {
        let dir = format!("{DIR}/manifest");
        let open = EntryList::open(ctx.storage().clone(), &dir, store()).await;
        let kept = match open {
            Ok(kept) => kept,
            Err(error) if paros_journal_moonpool::storage::is_damage(&error) => None,
            Err(error) => return Err(error),
        };
        match (self, kept) {
            (Self::FormatAgain, None) => {
                let Some(plan) = record.plan() else {
                    return Ok(());
                };
                let me = socket(ctx.my_ip());
                let id = plan.machines().iter().find(|(_, at)| **at == me);
                let (machine, _) = id.expect("the plan names every machine");
                let new = Entry::New {
                    machine: *machine,
                    socket: me,
                };
                let entries = [new.to_bytes(), Entry::Plan(plan.clone()).to_bytes()];
                write(ctx, &dir, store(), &entries).await?;
                record.count("planted break");
            }
            (Self::OlderManifest, Some(list)) => {
                let entries = list.entries();
                let is_store = |bytes: &Vec<u8>| {
                    matches!(
                        Entry::from_bytes(bytes),
                        Some(Entry::Formatted {
                            role: Role::Node(_) | Role::Matchmaker(_),
                            ..
                        })
                    )
                };
                if let Some(last) = entries.iter().rposition(is_store) {
                    write(ctx, &dir, store(), &entries[..last]).await?;
                    record.count("planted break");
                }
            }
            _ => {}
        }
        Ok(())
    }
}

/// Writes a new list of `entries` in `dir`.
async fn write(
    ctx: &SimContext,
    dir: &str,
    config: JournalConfig,
    entries: &[Vec<u8>],
) -> io::Result<()> {
    let storage = ctx.storage().clone();
    let mut list = EntryList::format(storage, dir, config, entries[0].clone()).await?;
    for entry in &entries[1..] {
        list.append(entry.clone()).await?;
    }
    Ok(())
}
