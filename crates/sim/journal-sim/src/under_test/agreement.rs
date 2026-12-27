//! The agreement between a store and moonpool's fault engine.
//!
//! The fault engine places each storage fault only where every declared
//! shard keeps what its rule needs, so it must know the price of each
//! fault: a damaged record, or the whole copy of a store. When the store
//! sees more damage than the engine priced, the engine can take a shard
//! below its rule with no check failing. This judge catches that where the
//! store sees the damage, not later as a stall.
//!
//! - A store that refuses on evidence of damage (at its open, a read, a commit or a scrub)
//!   loses its whole copy. In each declared shard that the store is a copy
//!   of and that names its machine, the engine must count the copy as lost.
//! - A node store that opens with damaged records (a faulty vote, a faulty
//!   learned record) lost those records. The disk view of the engine must
//!   show each one damaged, or the whole copy of the shard of the nodes
//!   lost.
//! - The other way, a store that opens clean, with every record, while the
//!   disk view of the engine priced its whole copy lost before the open is
//!   damage priced too high: the run counts each such open
//!   ([`Recorder::priced_too_high`]).

use std::collections::BTreeSet;
use std::io;
use std::net::IpAddr;

use moonpool_sim::runner::replica_ip;
use moonpool_sim::{SimContext, assert_always, assert_sometimes};
use paros_consensus::journal::JournalId;
use paros_journal_moonpool::storage::{self, NodeRecord};

use crate::runner::Recorder;

/// The judge of one store of one boot.
pub struct Agreement {
    /// The shards and the disks of the simulation.
    ctx: SimContext,
    /// The machine of the store.
    ip: IpAddr,
    /// The store, as the red names it.
    store: &'static str,
    /// The shard whose records the store names, if any.
    shard: Option<String>,
    /// The prefixes of the shards that the store is one whole copy of.
    families: Vec<String>,
    /// Did the disk view of the engine price a whole copy of the store lost
    /// before the open?
    priced_lost: bool,
    /// Where the count of damage priced too high goes.
    recorder: Recorder,
}

impl Agreement {
    /// The judge of the store of a node of `journal`.
    ///
    /// # Panics
    ///
    /// When the process of the task has no ip: moonpool gives each one.
    #[must_use]
    pub fn node(ctx: &SimContext, recorder: &Recorder) -> Self {
        let journal = JournalId(recorder.journal().0);
        Self::new(
            ctx,
            recorder,
            "node",
            Some(paros_journal::shard::nodes(journal)),
            paros_journal::shard::node_families(journal),
        )
    }

    /// The judge of the store of a matchmaker of `journal`.
    ///
    /// # Panics
    ///
    /// When the process of the task has no ip: moonpool gives each one.
    #[must_use]
    pub fn matchmaker(ctx: &SimContext, recorder: &Recorder) -> Self {
        let journal = JournalId(recorder.journal().0);
        Self::new(
            ctx,
            recorder,
            "matchmaker",
            None,
            vec![paros_journal::shard::matchmaker_family(journal)],
        )
    }

    fn new(
        ctx: &SimContext,
        recorder: &Recorder,
        store: &'static str,
        shard: Option<String>,
        families: Vec<String>,
    ) -> Self {
        Self {
            ctx: ctx.clone(),
            ip: ctx
                .my_ip()
                .parse()
                .expect("moonpool gives each process an ip"),
            store,
            shard,
            families,
            priced_lost: false,
            recorder: recorder.clone(),
        }
    }

    /// The declared shards that the store is a copy of and that name its
    /// machine, in any of their sets.
    fn shards_of_machine(&self) -> Vec<String> {
        let shards = self.ctx.shards();
        shards
            .names()
            .into_iter()
            .filter(|name| {
                self.shard.as_deref() == Some(name.as_str())
                    || self.families.iter().any(|family| name.starts_with(family))
            })
            .filter(|name| {
                shards.get(name).is_some_and(|state| {
                    state
                        .replicas()
                        .iter()
                        .any(|replica| replica_ip(replica) == Some(self.ip))
                })
            })
            .collect()
    }

    /// Reads the price that the disk view of the engine gives the store,
    /// before it opens.
    pub fn before_open(&mut self) {
        self.priced_lost = false;
        let Ok(damage) = self.ctx.storage().record_damage() else {
            return;
        };
        self.priced_lost = self
            .shards_of_machine()
            .iter()
            .any(|name| damage.costs_copy_of(name));
    }

    /// The store opened and read every record: count the open when the
    /// engine priced its copy lost.
    pub fn opened_clean(&self) {
        if self.priced_lost {
            self.recorder.priced_too_high();
        }
    }

    /// The node store opened and reports `records` damaged: the disk view
    /// of the engine shows each one damaged, or the whole copy of the
    /// shard of the nodes lost. Read after the open, so that damage that
    /// the open itself drew (a latent read error) counts.
    pub fn opened_damaged(&self, records: &BTreeSet<u64>) {
        let Some(shard) = &self.shard else {
            return;
        };
        let Ok(damage) = self.ctx.storage().record_damage() else {
            return;
        };
        if damage.costs_copy_of(shard) {
            return;
        }
        let unpriced: Vec<NodeRecord> = records
            .iter()
            .filter(|id| !damage.damaged.contains(&(shard.clone(), **id)))
            .map(|id| NodeRecord::of(*id))
            .collect();
        assert_always!(
            unpriced.is_empty(),
            "journal-sim: a store reports a record damaged only when the fault engine sees it damaged",
            { "store" => self.store, "machine" => self.ip, "records" => format!("{unpriced:?}") }
        );
    }

    /// Judges the result of a call of the store: a refusal on damage must
    /// cost the copy of the store in the view of the engine.
    ///
    /// # Errors
    ///
    /// The error of `result`, unchanged.
    pub fn judge<T>(&self, result: io::Result<T>) -> io::Result<T> {
        if let Err(error) = &result
            && storage::is_damage(error)
        {
            self.refused(error);
        }
        result
    }

    /// Judges a read or a commit of a store that runs, as [`Self::judge`]
    /// does: it finds a record that lost both of its copies since the load.
    ///
    /// # Errors
    ///
    /// The error of `result`, unchanged.
    pub fn judge_running<T>(&self, result: io::Result<T>) -> io::Result<T> {
        let refused = result.as_ref().is_err_and(storage::is_damage);
        assert_sometimes!(
            refused,
            "journal-sim: a read or a commit of a store refuses on damage"
        );
        self.judge(result)
    }

    /// The store refused on damage: in each declared shard that it is a
    /// copy of and that names its machine, the engine counts the copy as
    /// lost.
    fn refused(&self, error: &io::Error) {
        let shards = self.ctx.shards();
        let kept: Vec<String> = self
            .shards_of_machine()
            .into_iter()
            .filter(|name| !shards.lost(name).contains(&self.ip))
            .collect();
        assert_always!(
            kept.is_empty(),
            "journal-sim: a store refuses on damage only when the fault engine counts its copy lost",
            { "store" => self.store, "machine" => self.ip, "kept in" => format!("{kept:?}"), "error" => error }
        );
    }
}
