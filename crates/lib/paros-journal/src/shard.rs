//! What the journal declares to a simulation with `shard!`: which nodes
//! hold its data, and what it needs from them.
//!
//! A simulation keeps every fault that it draws survivable: its fault
//! engine allows a reboot, a wipe or a storage fault only when each
//! declared shard still keeps what its rule needs (moonpool-buggify,
//! `shard`). Each call is the whole truth for its shard: the last call
//! wins. So each shard has one caller, the party that decides its members.
//! The journal declares two shards, each with the rule "keep a majority":
//!
//! - its nodes ([`nodes`]): the leader declares them, because only the
//!   leader knows which configurations are in force: the one it leads
//!   with, and, while the garbage collection of a move is not effective,
//!   the one before it (`next`: the simulation holds on both). A node that
//!   starts a move declares it at once, `members` the configuration it
//!   leaves and `next` the target, before the registration of the target
//!   leaves: the registration can make the target effective while the
//!   node is still a candidate, and a candidate declares nothing else. A
//!   leader declares again when its view changes, and every
//!   [`RENEW_BEATS`] beats, so that a late call of a deposed leader stands
//!   only for a short time.
//!
//!   A declaration names every member of each configuration. A member
//!   that holds nothing yet (a spare whose disk was wiped before a move
//!   named it) is no copy for the simulation until a record of the
//!   journal lands on its disk: the journal names its records
//!   (`JournalConfig::shard` of moonpool-journal), and the fault engine
//!   counts a copy that a call adds only once its disk holds one. The rule
//!   counts the largest configuration ([`keep_for`]): keep at least a
//!   majority of it.
//! - its matchmakers ([`matchmakers`]): the owner of the matchmaker set,
//!   a journal controller, declares it when its handover chose a set: the
//!   members that hold the bootstrap of the new set (each one holds a
//!   whole copy), then every member once each one serves it. A set is
//!   chosen once, so two owners declare the same one, and an owner that
//!   sees a later generation declares nothing.
//!
//! The program declares the first configuration and the first matchmaker
//! set once with [`declare_first`], before it starts a task. Outside a
//! simulation, every declaration is inert: nothing is evaluated and
//! nothing is recorded.
//!
//! A leader with more than one prior configuration declares only the last
//! one, and the configurations that only the registry of a matchmaker
//! holds (the belief of a stale campaign) are not declared: the `shard!`
//! of the simulation names at most two sets (#1764 (adopt the fault
//! engine)).

use moonpool_buggify::shard;
use moonpool_buggify::shard::Keep;

use paros_consensus::NodeId;
use paros_consensus::journal::JournalId;
use paros_consensus::membership::MatchmakerId;

use crate::config::{Address, JournalConfig};

/// A leader declares its view again every this many beats, also when it
/// did not change: a deposed leader that declared late is then replaced
/// within these beats.
pub const RENEW_BEATS: u64 = 16;

/// The name of the shard of the nodes of `journal`.
#[must_use]
pub fn nodes(journal: JournalId) -> String {
    format!("journal {} nodes", journal.0)
}

/// The name of the shard of the matchmakers of `journal`.
#[must_use]
pub fn matchmakers(journal: JournalId) -> String {
    format!("journal {} matchmakers", journal.0)
}

/// Declares the nodes of the journal of `config`: `members`, and `next`
/// during a move (the hosts of the nodes of each configuration that hold
/// its log). Each set must keep `keep` of them: a majority of its
/// configuration ([`keep_for`]).
pub(crate) fn declare_nodes(
    config: &JournalConfig,
    keep: Keep,
    members: &[String],
    next: Option<&[String]>,
) {
    let name = nodes(config.journal);
    match next {
        None => shard!(name, keep = keep, members = members),
        Some(next) => shard!(name, keep = keep, members = members, next = next),
    }
}

/// The rule of a declaration of the configurations of `sizes` members: keep
/// at least a majority of the largest. A declaration names only the
/// members that hold the log, which can be fewer than a configuration, so
/// the rule counts the configuration, not the names: a majority of the
/// names would let a fault take the last node of a majority of the
/// configuration. A smaller set must then keep all of its names, which
/// asks for more than its own majority, never less.
pub(crate) fn keep_for(sizes: impl IntoIterator<Item = usize>) -> Keep {
    Keep::AtLeast(
        sizes
            .into_iter()
            .map(|size| size / 2 + 1)
            .max()
            .unwrap_or(0),
    )
}

/// Declares the matchmakers of the journal of `config`: `members`, the
/// hosts of the set in force, which must keep a majority.
pub(crate) fn declare_matchmakers(config: &JournalConfig, members: &[String]) {
    shard!(
        matchmakers(config.journal),
        keep = Keep::Majority,
        members = members
    );
}

/// The hosts of `members`, in the order of the members.
pub(crate) fn hosts(
    config: &JournalConfig,
    members: &[NodeId],
    host: &impl Fn(&Address) -> String,
) -> Vec<String> {
    members
        .iter()
        .filter_map(|id| config.nodes.get(id))
        .map(host)
        .collect()
}

/// The hosts of the matchmakers `members`, in their order.
pub(crate) fn matchmaker_hosts(
    config: &JournalConfig,
    members: &[MatchmakerId],
    host: &impl Fn(&Address) -> String,
) -> Vec<String> {
    members
        .iter()
        .filter_map(|id| config.matchmakers.get(id))
        .map(host)
        .collect()
}

/// Declares the first configuration of the journal of `config` and its
/// first matchmaker set. `host` names the process of an address, as
/// [`crate::ports::Network::host`] does. A program calls it once, before it
/// starts a task: a later call could replace the declaration of a leader.
pub fn declare_first(config: &JournalConfig, host: impl Fn(&Address) -> String) {
    let members = hosts(config, &config.members, &host);
    declare_nodes(config, keep_for([config.members.len()]), &members, None);
    let set = matchmaker_hosts(config, &config.matchmaker_members, &host);
    declare_matchmakers(config, &set);
}
