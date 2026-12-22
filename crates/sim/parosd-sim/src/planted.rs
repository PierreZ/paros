//! The breaks of the format rule. Each one changes the manifest of a machine
//! before it starts, as a wrong machine would leave it. The machine itself
//! runs unchanged, so a judge must turn red.

use std::io;

use moonpool_sim::{RandomProvider, SimContext};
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
    /// A machine that restarts lost the last "formatted" record of its
    /// manifest, or every record from the last one of a node, and kept the
    /// records before. It formats those stores again.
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
        // A kill can stop the change in the middle: the next start ends it.
        let entries = match record.planting(ctx) {
            Some(entries) => entries,
            None => match self.change(ctx, &dir, record).await? {
                Some(entries) => entries,
                None => return Ok(()),
            },
        };
        record.plants(ctx, Some(entries.clone()));
        write(ctx, &dir, store(), &entries).await?;
        record.plants(ctx, None);
        record.count("planted break");
        Ok(())
    }

    /// What the manifest in `dir` becomes, if this start breaks it.
    async fn change(
        self,
        ctx: &SimContext,
        dir: &str,
        record: &Record,
    ) -> io::Result<Option<Vec<Vec<u8>>>> {
        let open = EntryList::open(ctx.storage().clone(), dir, store()).await;
        let kept = match open {
            Ok(kept) => kept,
            Err(error) if paros_journal_moonpool::storage::is_damage(&error) => None,
            Err(error) => return Err(error),
        };
        Ok(match (self, kept) {
            (Self::FormatAgain, None) => record.plan().map(|plan| {
                let me = socket(ctx.my_ip());
                let id = plan.machines().iter().find(|(_, at)| **at == me);
                let (machine, _) = id.expect("the plan names every machine");
                let new = Entry::New {
                    machine: *machine,
                    socket: me,
                };
                vec![new.to_bytes(), Entry::Plan(plan).to_bytes()]
            }),
            (Self::OlderManifest, Some(list)) => {
                // The last store is the one of a matchmaker.
                let nodes_only = ctx.random().random_bool(0.5);
                let is_store = |bytes: &Vec<u8>| match Entry::from_bytes(bytes) {
                    Some(Entry::Formatted { role, .. }) => match role {
                        Role::Node(_) => true,
                        Role::Matchmaker(_) => !nodes_only,
                        _ => false,
                    },
                    _ => false,
                };
                let entries = list.entries();
                let end = entries.iter().rposition(is_store);
                end.map(|end| entries[..end].to_vec())
            }
            _ => None,
        })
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
