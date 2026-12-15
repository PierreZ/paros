//! What the journal declares to a simulation with `shard!`: which nodes
//! hold its data, and what it needs from them.
//!
//! A simulation keeps every fault that it draws survivable: its fault
//! engine allows a reboot, a wipe or a storage fault only when each
//! declared shard still keeps what its rule needs (moonpool-buggify,
//! `shard`). Each call is the whole truth for its shard: the last call
//! wins. So each shard has one caller, the party that decides its members.
//! The journal declares its shards with the rule "keep a majority" of each
//! set:
//!
//! - its nodes ([`nodes`]): the leader declares them, because only the
//!   leader knows which configurations are in force: the one it leads
//!   with, and, while the garbage collection of a move is not effective,
//!   the one before it (`next`: the simulation holds on both). A `shard!`
//!   names at most two sets, so each older prior configuration in force
//!   has a shard of its own ([`older`], [`OLDER`] of them, empty when the
//!   leader has no such prior): Phase 1 needs a quorum of every
//!   configuration in force, so each one keeps a majority. A node that
//!   starts a move declares it at once, `members` the configuration it
//!   leaves and `next` the target, before the registration of the target
//!   leaves: the registration can make the target effective while the
//!   node is still a candidate. Each node also declares each configuration that it registers at the
//!   matchmakers (a campaign, a move) in a shard of its own
//!   ([`registration`]), which it ends only once a garbage-collection floor
//!   above the highest ballot that registered it is effective: the
//!   registration can reach only some matchmakers, and a later leader whose
//!   campaign met none of them declares its own view in the shard of the
//!   nodes, while every later campaign that meets one of them needs a
//!   majority of the configuration (MMP §3.2). Each node also declares
//!   its stored configuration ([`stored`]), the one it campaigns with,
//!   from the moment it stores it: a node outside the configuration in
//!   force can campaign with an old one long after a floor passed it. A
//!   leader declares again
//!   when its view changes, and every [`RENEW_BEATS`] beats, so that a late
//!   call of a deposed leader stands only for a short time.
//!
//!   A declaration names the host of every member of each configuration.
//!   A member that holds nothing yet (a spare whose disk was wiped before
//!   a move named it) is no copy for the simulation until a record of the
//!   journal lands on its disk: the journal names its records
//!   (`JournalConfig::shard` of moonpool-journal), and the fault engine
//!   counts a copy that a call adds only once its disk holds one.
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
//! A deposed leader that does not know it yet can declare its view for up
//! to [`RENEW_BEATS`] beats, the shard of a registration that a restarted
//! node made stays declared, and a floor can end the shard of a
//! registration while
//! a matchmaker still holds its target as the effective configuration:
//! these are entries of
//! `docs/architecture/12-known-limits-v1.md`.

use std::collections::BTreeMap;

use moonpool_buggify::shard;
use moonpool_buggify::shard::Keep;

use paros_consensus::journal::JournalId;
use paros_consensus::membership::MatchmakerId;
use paros_consensus::{Ballot, NodeId};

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

/// How many older prior configurations a leader declares, each in a shard
/// of its own ([`older`]). A leader with more prior configurations than
/// `OLDER + 1` leaves the oldest undeclared, and the declared check of
/// journal-sim turns the seed red.
pub const OLDER: usize = 3;

/// The name of the shard of the `index`-th older prior configuration of
/// `journal`, counted from the one before the last prior configuration.
#[must_use]
pub fn older(journal: JournalId, index: usize) -> String {
    format!("journal {} nodes older {index}", journal.0)
}

/// The name of the shard of the matchmakers of `journal`.
#[must_use]
pub fn matchmakers(journal: JournalId) -> String {
    format!("journal {} matchmakers", journal.0)
}

/// The name of the shard of the configuration `members` that `node` of
/// `journal` registered at the matchmakers: one shard for each node and
/// each configuration it registered.
#[must_use]
pub fn registration(journal: JournalId, node: NodeId, members: &[NodeId]) -> String {
    let named: Vec<String> = members.iter().map(|id| id.0.to_string()).collect();
    format!(
        "journal {} registration of node {} naming {}",
        journal.0,
        node.0,
        named.join(" ")
    )
}

/// The name of the shard of the stored configuration of `node` of
/// `journal`: the configuration that the node campaigns with.
#[must_use]
pub fn stored(journal: JournalId, node: NodeId) -> String {
    format!(
        "journal {} stored configuration of node {}",
        journal.0, node.0
    )
}

/// Declares the stored configuration of `node`: its hosts `hosts`, which
/// must keep a majority.
pub(crate) fn declare_stored(config: &JournalConfig, node: NodeId, hosts: &[String]) {
    shard!(
        stored(config.journal, node),
        keep = Keep::Majority,
        members = hosts
    );
}

/// Ends the shard of the stored configuration of `node`: the node never
/// campaigns again (it retired, or its disk was lost).
pub(crate) fn end_stored(config: &JournalConfig, node: NodeId) {
    shard!(stored(config.journal, node), gone);
}

/// Declares the configuration `members` that `node` registered: its hosts
/// `hosts`, which must keep a majority.
pub(crate) fn declare_registration(
    config: &JournalConfig,
    node: NodeId,
    members: &[NodeId],
    hosts: &[String],
) {
    shard!(
        registration(config.journal, node, members),
        keep = Keep::Majority,
        members = hosts
    );
}

/// Ends the shard of the configuration `members` that `node` registered.
pub(crate) fn end_registration(config: &JournalConfig, node: NodeId, members: &[NodeId]) {
    shard!(registration(config.journal, node, members), gone);
}

/// The configurations of `registered` (each with the highest ballot that
/// registered it) that the garbage-collection floor `floor` passed: each
/// highest ballot is below it. A floor that a matchmaker quorum took
/// durably hides every registration below it from each later campaign
/// (MMP §3.4), also one that reaches a matchmaker after the floor: the
/// campaign takes the highest watermark of its quorum.
pub(crate) fn passed(
    registered: &BTreeMap<Vec<NodeId>, Ballot>,
    floor: Option<Ballot>,
) -> Vec<Vec<NodeId>> {
    let Some(floor) = floor else {
        return Vec::new();
    };
    registered
        .iter()
        .filter(|(_, ballot)| **ballot < floor)
        .map(|(members, _)| members.clone())
        .collect()
}

/// Declares the nodes of the journal of `config`: the hosts `members`, and
/// `next` during a move. Each set must keep a majority.
pub(crate) fn declare_nodes(config: &JournalConfig, members: &[String], next: Option<&[String]>) {
    let name = nodes(config.journal);
    match next {
        None => shard!(name, keep = Keep::Majority, members = members),
        Some(next) => shard!(name, keep = Keep::Majority, members = members, next = next),
    }
}

/// Declares the older prior configurations `older` of the journal of
/// `config` (the hosts of each, oldest first), one shard each, and empties
/// the shards of [`OLDER`] that no prior fills: an empty set keeps nothing.
pub(crate) fn declare_older(config: &JournalConfig, older: &[Vec<String>]) {
    let none: Vec<String> = Vec::new();
    for index in 0..OLDER {
        let members = older.get(index).unwrap_or(&none);
        shard!(
            self::older(config.journal, index),
            keep = Keep::Majority,
            members = members
        );
    }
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
    declare_nodes(config, &members, None);
    declare_older(config, &[]);
    let set = matchmaker_hosts(config, &config.matchmaker_members, &host);
    declare_matchmakers(config, &set);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ballot(round: u64, node: u64) -> Ballot {
        Ballot {
            round,
            node: NodeId(node),
        }
    }

    #[test]
    fn a_floor_passes_only_the_registrations_below_it() {
        let registered: BTreeMap<Vec<NodeId>, Ballot> = [
            (vec![NodeId(1), NodeId(2)], ballot(3, 5)),
            (vec![NodeId(1), NodeId(3)], ballot(7, 5)),
            (vec![NodeId(2), NodeId(3)], ballot(9, 5)),
        ]
        .into();
        let none: [Vec<NodeId>; 0] = [];
        assert_eq!(passed(&registered, None), none, "no floor passes nothing");
        assert_eq!(passed(&registered, Some(ballot(3, 1))), none);
        // A registration at the floor stays in the registry: only one
        // below it is passed.
        assert_eq!(
            passed(&registered, Some(ballot(7, 5))),
            [vec![NodeId(1), NodeId(2)]]
        );
        assert_eq!(
            passed(&registered, Some(ballot(8, 3))),
            [vec![NodeId(1), NodeId(2)], vec![NodeId(1), NodeId(3)]]
        );
    }

    #[test]
    fn each_configuration_a_node_registers_has_a_shard_of_its_own() {
        let journal = JournalId(1);
        let first = registration(journal, NodeId(5), &[NodeId(1), NodeId(3), NodeId(4)]);
        assert_eq!(first, "journal 1 registration of node 5 naming 1 3 4");
        assert_ne!(
            first,
            registration(journal, NodeId(5), &[NodeId(1), NodeId(3)])
        );
        assert_ne!(
            first,
            registration(journal, NodeId(4), &[NodeId(1), NodeId(3), NodeId(4)])
        );
        assert_ne!(
            first,
            nodes(journal),
            "a later leader's view replaces no registration"
        );
    }
}
