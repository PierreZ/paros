//! What the journal declares to a simulation with `shard!`: which nodes
//! hold its data, and what it needs from them.
//!
//! A simulation keeps every fault that it draws survivable: before it stops
//! or cuts a process, it checks that each declared shard still has what it
//! needs (moonpool-buggify, `shard`). The journal declares two shards:
//!
//! - its nodes ([`nodes`]): a majority of each configuration in force
//!   keeps the journal working and keeps its data. The leader declares
//!   them, because only the leader knows which configurations are in force:
//!   the one it leads with, and, while the garbage collection of a move is
//!   not effective, the ones before it. During a move the declaration has
//!   a `next`: the journal must hold on the old configurations **and** on
//!   the new one, until the move is done. The leader that starts a move
//!   declares it at once, before the registration of the new configuration
//!   leaves: the registration can make it effective while the node is
//!   still a candidate, and a candidate declares nothing.
//!
//! Each node declares in its own name ([`declarer`]): a simulation keeps one
//! view for each node, also when one process runs several nodes, and only
//! the node that declared a move aborts it. A stale leader that still
//! declares the old configuration adds its view and leaves the move in
//! place: the target of the move can still become the effective
//! configuration (#1719 (a move that another declarer aborts)). A move ends
//! for every view when a leader declares its target as the configuration in
//! force.
//!
//! Each active matchmaker also declares the nodes, in its own name
//! ([`matchmaker_declarer`]): a majority of each configuration that its
//! registry holds at or above its garbage-collection watermark. A
//! candidate's Phase 1 needs a majority of each configuration of `H_b`,
//! the union of what a matchmaker quorum holds, so these configurations
//! are in force too, also one that no leader knows: a stale campaign
//! registers its belief above the watermark, and every later leader needs
//! a majority of it (or the promise of the campaign's owner) until a
//! leader raises the watermark above it. A matchmaker declares again when
//! its registry changes. It also declares the registry of each bootstrap
//! that it holds for a proposed successor set, before it answers the
//! bootstrap: the decree starts only once a majority of the target
//! answered, so a majority of a chosen set declared the registry before
//! the set is chosen, and each member declares it before it activates. A stopped matchmaker registers
//! nothing and declares its frozen registry, which a stop reports into a
//! reconstruction, until it learns a successor that it is not a member of:
//! the successor's members then hold the registry in their views, and the
//! stopped one withdraws its view (`withdraw_registry`), unless it holds
//! a bootstrap of a later set. A matchmaker that holds a bootstrap of a
//! set that the decree never chooses keeps that view: a stricter
//! simulation, never a looser one.
//! - its matchmakers ([`matchmakers`]): a majority of the set in force.
//!   Only the owner of the matchmaker set, a journal controller, declares
//!   it ([`OWNER`]), when its handover chose a set: the members that hold
//!   the bootstrap of the new set (each one holds a whole copy), then every
//!   member once each one serves it. A set is chosen once, so two owners
//!   declare the same one. Until a set is chosen, the declaration of the
//!   set before it stands: a majority of a stopped set can always finish a
//!   handover toward a new target, so a target that loses its majority
//!   costs a handover that the owner gives up, never the journal.
//!
//! The program declares the first configuration once with [`declare_first`],
//! early in the run: until it does, the simulation bounds no fault by the
//! journal. Outside a simulation, every declaration is
//! inert: nothing is evaluated and nothing is recorded.

use moonpool_buggify::shard;
use moonpool_buggify::shard::{Need, Replica, Replication};

use paros_consensus::NodeId;
use paros_consensus::journal::JournalId;
use paros_consensus::membership::MatchmakerId;

use crate::config::{Address, JournalConfig};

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

/// The name under which the node `id` declares: one view for each node in
/// the book of a simulation.
#[must_use]
pub fn declarer(id: NodeId) -> String {
    format!("node {}", id.0)
}

/// The name under which the owner of the matchmaker set declares the
/// shard of the matchmakers: one name for every journal controller, so the
/// last declaration of a chosen set stands, whichever controller made it.
pub const OWNER: &str = "matchmaker owner";

/// The name under which matchmaker `id` declares the nodes: one view for
/// each matchmaker in the book of a simulation.
#[must_use]
pub fn matchmaker_declarer(id: MatchmakerId) -> String {
    format!("matchmaker {}", id.0)
}

/// Declares, in the name of matchmaker `id`, the nodes of the journal of
/// `config` that the configurations of its registry need: `configurations`
/// holds the hosts of each one. An empty registry declares nothing.
pub(crate) fn declare_registry(
    config: &JournalConfig,
    id: MatchmakerId,
    configurations: &[Vec<String>],
) {
    if configurations.is_empty() {
        return;
    }
    shard!(
        nodes(config.journal),
        by = matchmaker_declarer(id),
        current = replication(configurations)
    );
}

/// Withdraws the view of the nodes of the journal of `config` that
/// matchmaker `id` declared ([`declare_registry`]): its generation has a
/// chosen successor that it is not a member of, and the members of that
/// successor declared the registry before the decree chose them. A
/// withdraw of a matchmaker that has no view changes nothing.
pub(crate) fn withdraw_registry(config: &JournalConfig, id: MatchmakerId) {
    shard!(
        nodes(config.journal),
        by = matchmaker_declarer(id),
        withdraw
    );
}

/// Says that the copy of the shard of the nodes of the journal of `config`
/// that this process holds opened intact: the store of a node and the store
/// of its handover round both loaded, with their own checks. A simulation
/// counts a whole copy whose last batch a crash tore as lost until this
/// call (`moonpool_buggify::shard::intact`). A store that refuses never
/// gets here, so its copy stays lost.
pub(crate) fn nodes_intact(config: &JournalConfig) {
    shard::intact(&nodes(config.journal));
}

/// The replication of a set of configurations: each one needs a majority of
/// its hosts, to work and to keep the data. `configurations` holds the
/// hosts of each configuration.
///
/// # Panics
///
/// When `configurations` is empty, or one of them is: a programmer error.
#[must_use]
pub fn replication(configurations: &[Vec<String>]) -> Replication {
    assert!(!configurations.is_empty(), "a shard has a configuration");
    let majorities: Vec<Need> = configurations
        .iter()
        .map(|hosts| {
            assert!(!hosts.is_empty(), "a configuration has a member");
            Need::majority(hosts.iter().map(Replica::new).collect())
        })
        .collect();
    let mut replicas: Vec<Replica> = configurations.iter().flatten().map(Replica::new).collect();
    replicas.sort();
    replicas.dedup();
    let need = if let [one] = majorities.as_slice() {
        one.clone()
    } else {
        Need::All(majorities)
    };
    Replication {
        replicas,
        progress: need.clone(),
        durable: need,
    }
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
/// [`crate::ports::Network::host`] does. A program calls it once, as early
/// as it can: before the call, the simulation bounds no fault by the
/// journal; after it, and until a leader declares, it keeps the first
/// configuration whole.
pub fn declare_first(config: &JournalConfig, host: impl Fn(&Address) -> String) {
    let members = hosts(config, &config.members, &host);
    shard!(nodes(config.journal), current = replication(&[members]));
    let set = matchmaker_hosts(config, &config.matchmaker_members, &host);
    shard!(matchmakers(config.journal), current = replication(&[set]));
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hosts(names: &[&str]) -> Vec<String> {
        names.iter().map(|name| (*name).to_owned()).collect()
    }

    #[test]
    fn one_configuration_needs_its_majority() {
        let replication = replication(&[hosts(&["a", "b", "c"])]);
        let up = |names: &'static [&'static str]| move |r: &Replica| names.contains(&r.address());
        assert!(replication.progress.holds(&up(&["a", "b"])));
        assert!(!replication.progress.holds(&up(&["a"])));
        assert_eq!(replication.replicas.len(), 3);
    }

    #[test]
    fn a_move_needs_a_majority_of_each_configuration() {
        let replication = replication(&[hosts(&["a", "b", "c"]), hosts(&["c", "d", "e"])]);
        let up = |names: &'static [&'static str]| move |r: &Replica| names.contains(&r.address());
        assert!(replication.progress.holds(&up(&["a", "c", "d"])));
        assert!(!replication.progress.holds(&up(&["a", "b", "d"])));
        assert!(!replication.durable.holds(&up(&["d", "e", "a"])));
        assert_eq!(replication.replicas.len(), 5);
    }
}
