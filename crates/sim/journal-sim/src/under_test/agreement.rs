//! The agreement between a store and moonpool's fault engine.
//!
//! The fault engine places each storage fault only where every declared
//! shard keeps what its rule needs, so it must know the price of each
//! fault: a damaged record, or the whole copy of a store. A store that
//! refuses on evidence of damage loses its whole copy. When the engine
//! still counts that copy as kept, it priced the damage too low, and it
//! can take the shard below its rule with no check failing. This judge
//! catches that at the refusal, not later as a stall.
//!
//! The judge reads the engine at each refusal on damage of a node store or
//! a matchmaker store (at the open, a persist or a scrub): in each declared
//! shard that the store is a copy of and that names its machine, the
//! engine must count the copy as lost. The other way, an open that reads
//! the store clean while the disk view of the engine priced its whole copy
//! lost before the open is damage priced too high: the run counts it
//! ([`Recorder::priced_too_high`]).

use std::io;
use std::net::{IpAddr, SocketAddr};

use moonpool_sim::{SimContext, assert_always};
use paros_journal_moonpool::storage;

use super::JOURNAL;
use crate::runner::Recorder;

/// The judge of one store of one boot.
pub struct Agreement {
    /// The shards and the disks of the simulation.
    ctx: SimContext,
    /// The machine of the store.
    ip: Option<IpAddr>,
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
    /// The judge of the store of a node.
    #[must_use]
    pub fn node(ctx: &SimContext, recorder: &Recorder) -> Self {
        Self::new(
            ctx,
            recorder,
            "node",
            Some(paros_journal::shard::nodes(JOURNAL)),
            paros_journal::shard::node_families(JOURNAL),
        )
    }

    /// The judge of the store of a matchmaker.
    #[must_use]
    pub fn matchmaker(ctx: &SimContext, recorder: &Recorder) -> Self {
        Self::new(
            ctx,
            recorder,
            "matchmaker",
            None,
            vec![paros_journal::shard::matchmaker_family(JOURNAL)],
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
            ip: ctx.my_ip().parse().ok(),
            store,
            shard,
            families,
            priced_lost: false,
            recorder: recorder.clone(),
        }
    }

    /// Is `name` a shard that the store is a copy of?
    fn covers(&self, name: &str) -> bool {
        self.shard.as_deref() == Some(name)
            || self.families.iter().any(|family| name.starts_with(family))
    }

    /// Reads the price that the disk view of the engine gives the store,
    /// before it opens.
    pub fn before_open(&mut self) {
        let Ok(damage) = self.ctx.storage().record_damage() else {
            return;
        };
        let names = self.ctx.shards().names();
        self.priced_lost = names
            .iter()
            .filter(|name| self.covers(name))
            .any(|name| damage.costs_copy_of(name));
    }

    /// The store opened and read its state.
    pub fn opened(&self) {
        if self.priced_lost {
            self.recorder.priced_too_high();
        }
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

    /// The store refused on damage: in each declared shard that it is a
    /// copy of and that names its machine, the engine counts the copy as
    /// lost.
    fn refused(&self, error: &io::Error) {
        let Some(ip) = self.ip else {
            return;
        };
        let shards = self.ctx.shards();
        let kept: Vec<String> = shards
            .names()
            .into_iter()
            .filter(|name| self.covers(name))
            .filter(|name| {
                shards.get(name).is_some_and(|state| {
                    state
                        .replicas()
                        .iter()
                        .any(|replica| machine(&replica.0) == Some(ip))
                })
            })
            .filter(|name| !shards.lost(name).contains(&ip))
            .collect();
        assert_always!(
            kept.is_empty(),
            "journal-sim: a store refuses on damage only when the fault engine counts its copy lost",
            { "store" => self.store, "machine" => ip, "kept in" => format!("{kept:?}"), "error" => error }
        );
    }
}

/// The machine that a replica of a declaration names: `ip:port`, or a
/// bare ip.
fn machine(replica: &str) -> Option<IpAddr> {
    replica
        .parse::<SocketAddr>()
        .map(|socket| socket.ip())
        .or_else(|_| replica.parse::<IpAddr>())
        .ok()
}
