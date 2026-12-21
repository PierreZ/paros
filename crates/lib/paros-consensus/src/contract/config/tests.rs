use super::Config;
use crate::journal::JournalId;
use crate::journal::state::WriterMode;
use crate::membership::{MatchmakerId, QuorumSystem};
use crate::types::NodeId;

fn nodes(ids: impl IntoIterator<Item = u64>) -> Vec<NodeId> {
    ids.into_iter().map(NodeId).collect()
}

fn three_peers() -> Config {
    let mut config = Config::new(NodeId(1), JournalId::UNSET);
    config.peers = nodes([3, 1, 2]);
    config
}

/// A plain bootstrap is the peers under the quorum system, sorted, with
/// the role counts of the configuration.
#[test]
fn a_plain_bootstrap_carries_the_peers_and_counts() {
    let mut config = three_peers();
    config.peers = nodes([3, 1, 2, 4]);
    config.quorum_system = QuorumSystem::grid(2, 2);
    config.proxy_count = 2;
    config.replica_count = 3;
    let bootstrap = config.bootstrap();
    assert_eq!(bootstrap.members(), nodes([1, 2, 3, 4]));
    assert_eq!(bootstrap.quorum_system(), QuorumSystem::grid(2, 2));
    assert_eq!(bootstrap.proxy_count(), 2);
    assert_eq!(bootstrap.replica_count(), 3);
}

/// The format marker records no role count. All other fields stay the
/// same, so that a change of a count does not refuse a restart.
#[test]
fn the_recorded_configuration_drops_only_the_counts() {
    let mut config = Config::new(NodeId(2), JournalId(6));
    config.peers = nodes([1, 2, 3]);
    config.nodes = nodes([1, 2, 3, 4]);
    config.writer_mode = WriterMode::Multi;
    config.proxy_count = 3;
    config.replica_count = 2;

    let recorded = config.recorded();
    assert_eq!(recorded.proxy_count, 0);
    assert_eq!(recorded.replica_count, 0);
    assert!(!recorded.bootstrap().has_proxies());
    assert_eq!(
        recorded,
        Config {
            proxy_count: 0,
            replica_count: 0,
            ..config.clone()
        }
    );
    // Two configurations that differ only in their counts record the same.
    let mut other = config.clone();
    other.proxy_count = 2;
    other.replica_count = 0;
    assert_eq!(other.recorded(), recorded);
}

/// `with_peers` sorts and deduplicates, and changes no other field.
#[test]
fn with_peers_sorts_and_deduplicates() {
    let mut expected = Config::new(NodeId(1), JournalId::UNSET);
    expected.peers = nodes([1, 2, 3]);
    let config = Config::new(NodeId(1), JournalId::UNSET).with_peers(nodes([3, 1, 2, 3, 1]));
    assert_eq!(config, expected);
    // A second call replaces the membership.
    assert_eq!(config.with_peers(nodes([9])).peers, nodes([9]));
}

/// Proxies and replicas are opt-in counts: none by default, any count
/// above zero runs the tier (a count of one is refused when the bootstrap
/// configuration is built).
#[test]
fn proxies_and_replicas_run_from_a_count_above_zero() {
    let mut config = three_peers();
    assert!(!config.has_proxies());
    assert!(!config.has_replicas());
    config.proxy_count = 1;
    config.replica_count = 1;
    assert!(config.has_proxies());
    assert!(config.has_replicas());
}

/// A configuration that `Config::with_peers` built is valid; each broken
/// shape is refused by the assertion that names its field.
#[test]
fn assert_valid_accepts_a_built_configuration() {
    Config::new(NodeId(1), JournalId::UNSET)
        .with_peers([3, 1, 2].map(NodeId))
        .assert_valid();
    let mut grid = Config::new(NodeId(1), JournalId::UNSET).with_peers((1..=6).map(NodeId));
    grid.quorum_system = QuorumSystem::grid(2, 3);
    grid.assert_valid();
}

#[test]
#[should_panic(expected = "Config::peers is empty")]
fn assert_valid_refuses_a_configuration_with_no_peer() {
    Config::new(NodeId(1), JournalId::UNSET).assert_valid();
}

#[test]
#[should_panic(expected = "Config::peers is not sorted and deduplicated")]
fn assert_valid_refuses_unsorted_peers() {
    three_peers().assert_valid();
}

#[test]
#[should_panic(expected = "Config::nodes is not sorted and deduplicated")]
fn assert_valid_refuses_an_unsorted_pool() {
    let mut config = Config::new(NodeId(1), JournalId::UNSET).with_peers([1].map(NodeId));
    config.nodes = nodes([2, 1]);
    config.assert_valid();
}

#[test]
#[should_panic(expected = "the bootstrap membership is drawn from the node pool")]
fn assert_valid_refuses_peers_outside_the_pool() {
    let mut config = Config::new(NodeId(1), JournalId::UNSET).with_peers([1, 9].map(NodeId));
    config.nodes = nodes([1, 2]);
    config.assert_valid();
}

#[test]
#[should_panic(expected = "Config::quorum_system does not admit Config::peers")]
fn assert_valid_refuses_a_grid_that_does_not_tile() {
    let mut config = Config::new(NodeId(1), JournalId::UNSET).with_peers((1..=5).map(NodeId));
    config.quorum_system = QuorumSystem::grid(2, 3);
    config.assert_valid();
}

#[test]
#[should_panic(expected = "Config::matchmakers is not sorted and deduplicated")]
fn assert_valid_refuses_unsorted_matchmakers() {
    let mut config = Config::new(NodeId(1), JournalId::UNSET).with_peers([1].map(NodeId));
    config.matchmakers = vec![MatchmakerId(2), MatchmakerId(1)];
    config.assert_valid();
}

#[test]
#[should_panic(expected = "Config::matchmaker_pool is not sorted and deduplicated")]
fn assert_valid_refuses_an_unsorted_matchmaker_pool() {
    let mut config = Config::new(NodeId(1), JournalId::UNSET).with_peers([1].map(NodeId));
    config.matchmakers = vec![MatchmakerId(1)];
    config.matchmaker_pool = vec![MatchmakerId(2), MatchmakerId(1)];
    config.assert_valid();
}

#[test]
#[should_panic(expected = "the bootstrap matchmaker set is drawn from the matchmaker pool")]
fn assert_valid_refuses_matchmakers_outside_their_pool() {
    let mut config = Config::new(NodeId(1), JournalId::UNSET).with_peers([1].map(NodeId));
    config.matchmakers = vec![MatchmakerId(3)];
    config.matchmaker_pool = vec![MatchmakerId(1), MatchmakerId(2)];
    config.assert_valid();
}

/// The bootstrap configuration carries the endpoints of `Config`, and a
/// `Config` whose endpoints do not name exactly its peers is invalid.
#[test]
fn the_bootstrap_configuration_carries_the_endpoints() {
    use std::collections::BTreeMap;

    use crate::membership::Endpoint;

    let mut config =
        Config::new(NodeId(1), JournalId::UNSET).with_peers([NodeId(1), NodeId(2), NodeId(3)]);
    assert_eq!(config.bootstrap().endpoints().count(), 0);
    config.endpoints = (1..=3)
        .map(|n| (NodeId(n), Endpoint::from("host")))
        .collect();
    config.assert_valid();
    assert_eq!(
        config.bootstrap().endpoint(NodeId(2)),
        Some(&Endpoint::from("host"))
    );
    assert_eq!(config.recorded().endpoints, config.endpoints);
    config.endpoints = BTreeMap::from([(NodeId(1), Endpoint::from("host"))]);
    let invalid = std::panic::catch_unwind(|| config.assert_valid());
    assert!(invalid.is_err(), "endpoints of only some peers are invalid");
}
