use std::collections::{BTreeMap, BTreeSet};

use super::{AcceptorConfig, Endpoint, MAX_ROLE_COUNT, ProxyId, QuorumSystem, ShapeError};
use crate::types::{NodeId, Slot};

fn nodes(ids: impl IntoIterator<Item = u64>) -> Vec<NodeId> {
    ids.into_iter().map(NodeId).collect()
}

fn voters(ids: impl IntoIterator<Item = u64>) -> BTreeSet<NodeId> {
    ids.into_iter().map(NodeId).collect()
}

/// The `2 × 3` grid of Compartmentalized Paxos §3.2 over six acceptors:
/// row `{1, 2, 3}` and `{4, 5, 6}`, columns `{1, 4}`, `{2, 5}`, `{3, 6}`.
fn grid() -> AcceptorConfig {
    AcceptorConfig::new(nodes(1..=6), QuorumSystem::grid(2, 3))
}

/// The point of the variant: a full row is a Phase-1 quorum and a full
/// column a Phase-2 quorum — set membership, not a count.
#[test]
fn a_row_elects_and_a_column_decides() {
    let grid = grid();
    assert!(grid.has_phase1_quorum(&voters([1, 2, 3])));
    assert!(grid.has_phase1_quorum(&voters([4, 5, 6])));
    assert!(grid.has_phase1_quorum(&voters([4, 5, 6, 1])));
    assert!(grid.has_phase2_quorum(&voters([1, 4])));
    assert!(grid.has_phase2_quorum(&voters([3, 6])));
    assert!(grid.has_phase2_quorum_in(&voters([2, 5]), Some(1)));
    assert_eq!(grid.quorum_system().phase1_quorum_size(6), 3);
    assert_eq!(grid.quorum_system().phase2_quorum_size(6), 2);
}

/// The negative space: a row is not a Phase-2 quorum, a column not a
/// Phase-1 quorum, and a majority-sized set that is neither is nothing.
#[test]
fn a_row_does_not_decide_and_a_column_does_not_elect() {
    let grid = grid();
    assert!(!grid.has_phase2_quorum(&voters([1, 2, 3])));
    assert!(!grid.has_phase1_quorum(&voters([1, 4])));
    // Four of six, a majority anywhere else, but no full row.
    assert!(!grid.has_phase1_quorum(&voters([1, 2, 4, 5])));
    // Three of six with a member of every column and no full column.
    assert!(!grid.has_phase2_quorum(&voters([1, 2, 6])));
    // Any four of six do contain a full column (a two-node complement
    // can break at most two of three columns): the grid's Phase-2
    // quorums are small, and that is the point.
    assert!(grid.has_phase2_quorum(&voters([1, 2, 5, 6])));
    // A full column that is not the round's column does not decide the
    // round; the round's own column does.
    assert!(!grid.has_phase2_quorum_in(&voters([1, 4]), Some(1)));
    assert!(grid.has_phase2_quorum_in(&voters([1, 4]), Some(0)));
    // A column index past the grid is no column.
    assert!(!grid.has_phase2_quorum_in(&voters([1, 2, 3, 4, 5, 6]), Some(3)));
    // Strangers never count.
    assert!(!grid.has_phase1_quorum(&voters([1, 2, 9])));
}

/// The pair rule with proxies: pair `k = slot + round`, proxy `k % p`,
/// column `(k / p) % cols`, so `p * cols` rounds of one slot meet every
/// pair of a proxy and a column once.
#[test]
fn proxies_and_columns_walk_every_pair() {
    let proxied = grid().with_counts(2, 0);
    assert_eq!(proxied.proxy_of(Slot(0), 0), Some(ProxyId(0)));
    assert_eq!(proxied.column_of(Slot(0), 0), Some(0));
    assert_eq!(proxied.proxy_of(Slot(0), 1), Some(ProxyId(1)));
    assert_eq!(proxied.column_of(Slot(0), 1), Some(0));
    assert_eq!(proxied.proxy_of(Slot(0), 2), Some(ProxyId(0)));
    assert_eq!(proxied.column_of(Slot(0), 2), Some(1));
    let pairs: BTreeSet<_> = (0..6)
        .map(|round| {
            (
                proxied.proxy_of(Slot(7), round),
                proxied.column_of(Slot(7), round),
            )
        })
        .collect();
    assert_eq!(pairs.len(), 6, "six rounds meet the six pairs");
    assert_eq!(
        grid().proxy_of(Slot(0), 0),
        None,
        "no proxy without proxies"
    );
}

/// Column addressing: `(slot + round) % cols` is the column, the addressees are
/// exactly that column in membership order, and an acceptor outside it
/// is not an addressee even though it is a member.
#[test]
fn a_slot_is_addressed_to_its_column() {
    let grid = grid();
    assert_eq!(grid.column_of(Slot(0), 0), Some(0));
    assert_eq!(grid.column_of(Slot(1), 0), Some(1));
    assert_eq!(grid.column_of(Slot(2), 0), Some(2));
    assert_eq!(grid.column_of(Slot(3), 0), Some(0));
    assert_eq!(grid.column_of(Slot(u64::MAX), 0), Some(0));
    // A new round moves each slot to the next column.
    assert_eq!(grid.column_of(Slot(0), 1), Some(1));
    assert_eq!(grid.column_of(Slot(2), 1), Some(0));
    assert_eq!(grid.column_of(Slot(2), 5), Some(1));
    assert_eq!(grid.phase2_addressees(Some(0)), nodes([1, 4]));
    assert_eq!(grid.phase2_addressees(Some(2)), nodes([3, 6]));
    assert_eq!(grid.phase2_addressees(None), nodes(1..=6));
    assert!(grid.is_phase2_addressee(NodeId(4), Some(0)));
    assert!(!grid.is_phase2_addressee(NodeId(5), Some(0)));
    assert!(grid.is_phase2_addressee(NodeId(5), None));
    assert!(!grid.is_phase2_addressee(NodeId(9), None));
    let majority = AcceptorConfig::new(nodes(1..=3), QuorumSystem::Majority);
    assert!(majority.is_phase2_addressee(NodeId(2), None));
    assert!(!majority.is_phase2_addressee(NodeId(9), None));
}

/// The read side of the grid (#143): a row is addressed by `ctx % rows`,
/// judged by set membership, and a row that is *not* a column still
/// completes a Phase-1 quorum — while a column never does.
#[test]
fn a_grid_row_is_addressed_by_the_read_token_and_judged_as_a_row() {
    let grid = QuorumSystem::grid(2, 3);
    let config = AcceptorConfig::new(nodes(1..=6), grid);
    assert_eq!(config.row_of(0), Some(0));
    assert_eq!(config.row_of(1), Some(1));
    assert_eq!(config.row_of(7), Some(1));
    assert_eq!(config.phase1_addressees(Some(0)), nodes([1, 2, 3]));
    assert_eq!(config.phase1_addressees(Some(1)), nodes([4, 5, 6]));
    assert_eq!(config.phase1_addressees(None), nodes(1..=6));
    assert!(config.is_phase1_addressee(NodeId(5), Some(1)));
    assert!(!config.is_phase1_addressee(NodeId(5), Some(0)));
    assert!(config.is_phase1_addressee(NodeId(5), None));
    assert!(!config.is_phase1_addressee(NodeId(9), None));
    // Row 1 is whole: a Phase-1 quorum in row 1, not in row 0.
    assert!(config.has_phase1_quorum_in(&voters([4, 5, 6]), Some(1)));
    assert!(!config.has_phase1_quorum_in(&voters([4, 5, 6]), Some(0)));
    assert!(config.has_phase1_quorum_in(&voters([4, 5, 6]), None));
    // Negative space: a full column is not a row, and a row is not a
    // column — the two phases' quorums differ by shape, not by count.
    assert!(!config.has_phase1_quorum_in(&voters([1, 4]), Some(0)));
    assert!(!config.has_phase1_quorum_in(&voters([1, 4]), None));
    assert!(!config.has_phase2_quorum(&voters([4, 5, 6])));
    // A row index past the grid is never a quorum.
    assert!(!config.has_phase1_quorum_in(&voters(1..=6), Some(2)));
    // A majority names no row: the whole membership is the row.
    let majority = AcceptorConfig::new(nodes(0..3), QuorumSystem::Majority);
    assert_eq!(majority.row_of(5), None);
    assert_eq!(majority.phase1_addressees(None), nodes(0..3));
    assert!(majority.has_phase1_quorum_in(&voters([0, 1]), None));
}

#[test]
#[should_panic(expected = "only a grid names a row")]
fn naming_a_row_under_a_majority_is_a_programmer_error() {
    let majority = AcceptorConfig::new(nodes(0..3), QuorumSystem::Majority);
    let _ = majority.has_phase1_quorum_in(&voters([0, 1]), Some(0));
}

#[test]
#[should_panic(expected = "an acceptor configuration admits its quorum system")]
fn a_grid_that_does_not_tile_is_unconstructible() {
    let _ = AcceptorConfig::new(nodes(1..=5), QuorumSystem::grid(2, 3));
}

/// A column is a grid notion: naming one under a majority is a
/// programmer error, asserted.
#[test]
#[should_panic(expected = "only a grid names a column for a Phase-2 quorum")]
fn a_majority_refuses_a_column() {
    let majority = AcceptorConfig::new(nodes(1..=3), QuorumSystem::Majority);
    let _ = majority.has_phase2_quorum_in(&voters([1, 2]), Some(0));
}

/// A voter outside the membership never counts, under either system.
#[test]
fn strangers_never_count() {
    let grid = AcceptorConfig::new(nodes(1..=4), QuorumSystem::grid(2, 2));
    assert!(!grid.has_phase2_quorum(&voters([1, 9])));
    assert!(!grid.has_phase1_quorum(&voters([1, 9])));
    let majority = AcceptorConfig::new(nodes(1..=3), QuorumSystem::Majority);
    assert!(!majority.has_phase2_quorum(&voters([1, 9])));
}

/// The constructor is the only site, and it refuses a grid that does not
/// tile the membership.
#[test]
#[should_panic(expected = "an acceptor configuration admits its quorum system")]
fn an_untiled_grid_is_unconstructible() {
    let _ = AcceptorConfig::new(nodes(1..=3), QuorumSystem::grid(2, 2));
}

/// Normalization happens before the arm: duplicates collapse, so a
/// grid that tiles the *deduplicated* size is what counts.
#[test]
fn well_formedness_is_judged_over_the_deduplicated_membership() {
    let config = AcceptorConfig::new(nodes([4, 2, 1, 3, 2, 1]), QuorumSystem::grid(2, 2));
    assert_eq!(config.members(), nodes([1, 2, 3, 4]));
    assert!(config.is_well_formed());
}

/// The role counts are part of the configuration. Two configurations that
/// differ only in a count are not equal, so a change of a count is a change
/// of round.
#[test]
fn the_counts_are_part_of_the_configuration() {
    let plain = AcceptorConfig::new(nodes(1..=3), QuorumSystem::Majority);
    assert!(!plain.has_proxies());
    assert!(!plain.has_replicas());

    let counted = plain.clone().with_counts(2, 3);
    assert!(counted.has_proxies());
    assert!(counted.has_replicas());
    assert_eq!(counted.proxy_count(), 2);
    assert_eq!(counted.replica_count(), 3);
    assert_eq!(counted.members(), plain.members());
    assert_ne!(counted, plain);

    let proxies_only = plain.clone().with_counts(2, 0);
    assert!(proxies_only.has_proxies());
    assert!(!proxies_only.has_replicas());
}

/// A role count of one is refused: Compartmentalized Paxos deploys at
/// least `f + 1` proxy leaders (§3.1) and replicas (§2.3). Zero stays legal.
#[test]
fn a_role_count_of_one_is_refused() {
    let plain = AcceptorConfig::new(nodes(1..=3), QuorumSystem::Majority);
    assert_eq!(
        plain.clone().try_with_counts(1, 0),
        Err(ShapeError::RoleCountOfOne)
    );
    assert_eq!(
        plain.clone().try_with_counts(0, 1),
        Err(ShapeError::RoleCountOfOne)
    );
    assert!(plain.clone().try_with_counts(0, 0).is_ok());
    assert!(plain.try_with_counts(2, 2).is_ok());
}

/// `f` (Compartmentalized Paxos §3.1, §3.2): by default what the quorum
/// system tolerates; a grid needs `rows, cols >= f + 1`,
/// a majority `2f + 1` members, and each tier `f + 1` members or none. Two
/// configurations that differ only in `f` are two configurations.
#[test]
fn f_bounds_the_grid_the_majority_and_the_tiers() {
    let one = AcceptorConfig::new(nodes(1..=1), QuorumSystem::Majority);
    assert_eq!(one.failures(), 0, "one acceptor survives no failure");
    let five = AcceptorConfig::new(nodes(1..=5), QuorumSystem::Majority);
    assert_eq!(five.failures(), 2, "the default is what the size tolerates");
    let less = five.clone().with_failures(1);
    assert_eq!(less.failures(), 1);
    assert_ne!(less, five);
    assert_eq!(
        five.clone().try_with_failures(3),
        Err(ShapeError::FailuresNotTolerated),
        "five acceptors survive two failures, not three"
    );
    // A 3 x 3 grid survives two failures, a 2 x 3 grid one.
    let wide = AcceptorConfig::new(nodes(1..=9), QuorumSystem::grid(3, 3));
    assert_eq!(wide.failures(), 2);
    assert_eq!(
        AcceptorConfig::new(nodes(1..=6), QuorumSystem::grid(2, 3)).try_with_failures(2),
        Err(ShapeError::FailuresNotTolerated)
    );
    // A tier of f members is refused, in either order of the calls.
    assert_eq!(
        five.clone().try_with_counts(2, 0),
        Err(ShapeError::RoleCountBelowFailures)
    );
    assert_eq!(
        less.with_counts(2, 2).try_with_failures(2),
        Err(ShapeError::RoleCountBelowFailures)
    );
    assert!(five.try_with_counts(3, 0).is_ok());
}

/// The panicking form names the rule.
#[test]
#[should_panic(expected = "a configuration deploys no role alone")]
fn a_role_count_of_one_panics_when_the_program_builds_it() {
    let _ = AcceptorConfig::new(nodes(1..=3), QuorumSystem::Majority).with_counts(0, 1);
}

/// A role count above the cap is refused.
#[test]
#[should_panic(expected = "a configuration's role counts are at most the cap")]
fn a_role_count_above_the_cap_is_refused() {
    let _ = AcceptorConfig::new(nodes(1..=3), QuorumSystem::Majority)
        .with_counts(MAX_ROLE_COUNT + 1, 0);
}

/// A configuration read from the wire goes through the constructor. Its
/// members are sorted and deduplicated, and the counts stay.
#[cfg(feature = "serde")]
#[test]
fn a_wire_configuration_is_normalized_like_a_built_one() {
    use super::SerdeAcceptorConfig;

    let counted = AcceptorConfig::try_from(SerdeAcceptorConfig {
        members: nodes([3, 1, 2]),
        quorum_system: QuorumSystem::Majority,
        proxies: 2,
        replicas: 3,
        failures: super::NO_FAILURES_FIELD,
        endpoints: Vec::new(),
    })
    .expect("a well-formed wire configuration decodes");
    assert_eq!(
        counted,
        AcceptorConfig::new(nodes(1..=3), QuorumSystem::Majority).with_counts(2, 3)
    );

    let plain = AcceptorConfig::try_from(SerdeAcceptorConfig {
        members: nodes([2, 1, 2]),
        quorum_system: QuorumSystem::Majority,
        proxies: 0,
        replicas: 0,
        failures: super::NO_FAILURES_FIELD,
        endpoints: Vec::new(),
    })
    .expect("a well-formed wire configuration decodes");
    assert_eq!(
        plain,
        AcceptorConfig::new(nodes([1, 2]), QuorumSystem::Majority)
    );
}

/// Only a sorted, deduplicated membership that the quorum system admits is
/// well formed. The constructor normalizes, so the bad shapes are built by
/// hand here.
#[test]
fn only_a_normalized_configuration_is_well_formed() {
    let raw = |members: &[u64]| AcceptorConfig {
        members: nodes(members.iter().copied()),
        quorum_system: QuorumSystem::Majority,
        proxies: 0,
        replicas: 0,
        failures: 0,
        endpoints: Vec::new(),
    };
    assert!(raw(&[1, 2, 3]).is_well_formed());
    assert!(!raw(&[1, 1, 2]).is_well_formed(), "duplicated");
    assert!(!raw(&[2, 1, 3]).is_well_formed(), "unsorted");
    assert!(!raw(&[]).is_well_formed(), "empty");
}

/// A proxy or replica tier is well formed only with zero members, or with
/// at least two and more than `f` (Compartmentalized Paxos §2.3). The
/// setters refuse the other shapes, so they are built by hand here.
#[test]
fn a_tier_needs_two_members_and_more_than_f() {
    let raw = |members: u64, proxies: usize, replicas: usize, failures: usize| AcceptorConfig {
        members: nodes(1..=members),
        quorum_system: QuorumSystem::Majority,
        proxies,
        replicas,
        failures,
        endpoints: Vec::new(),
    };
    assert!(raw(3, 0, 0, 0).is_well_formed(), "no tier");
    assert!(
        !raw(3, 1, 0, 0).is_well_formed(),
        "a proxy tier of one, f = 0"
    );
    assert!(
        !raw(3, 0, 1, 0).is_well_formed(),
        "a replica tier of one, f = 0"
    );
    assert!(raw(5, 3, 3, 2).is_well_formed(), "f + 1 in each tier");
    assert!(!raw(5, 2, 0, 2).is_well_formed(), "a proxy tier of f");
    assert!(!raw(5, 0, 2, 2).is_well_formed(), "a replica tier of f");
}

/// A wire configuration with no `failures` field gets the default `f`,
/// what the quorum system tolerates: two for five members, one for three,
/// zero for one member.
#[cfg(feature = "serde")]
#[test]
fn a_wire_configuration_with_no_f_gets_the_default_f() {
    use super::SerdeAcceptorConfig;

    let wire = |members: u64| {
        AcceptorConfig::try_from(SerdeAcceptorConfig {
            members: nodes(1..=members),
            quorum_system: QuorumSystem::Majority,
            proxies: 0,
            replicas: 0,
            failures: super::no_failures_field(),
            endpoints: Vec::new(),
        })
        .map(|config| config.failures())
    };
    assert_eq!(wire(5), Ok(2));
    assert_eq!(wire(3), Ok(1));
    assert_eq!(wire(1), Ok(0));
}

/// A malformed configuration from the wire is refused with the rule it
/// breaks, never a panic (decision 30: a peer's input is a result).
#[cfg(feature = "serde")]
#[test]
fn a_malformed_wire_configuration_is_refused() {
    use super::SerdeAcceptorConfig;

    let wire = |members: Vec<NodeId>, quorum_system, proxies| {
        AcceptorConfig::try_from(SerdeAcceptorConfig {
            members,
            quorum_system,
            proxies,
            replicas: 0,
            failures: super::NO_FAILURES_FIELD,
            endpoints: Vec::new(),
        })
    };
    assert_eq!(
        wire(Vec::new(), QuorumSystem::Majority, 0),
        Err(ShapeError::NoMember)
    );
    assert_eq!(
        wire(nodes(1..=5), QuorumSystem::grid(2, 3), 0),
        Err(ShapeError::QuorumNotAdmitted)
    );
    assert_eq!(
        wire(nodes(1..=3), QuorumSystem::Majority, MAX_ROLE_COUNT + 1),
        Err(ShapeError::RoleCountOverCap)
    );
}

/// The fallible constructors refuse what the panicking ones panic on, and
/// build the same value otherwise.
#[test]
fn the_fallible_constructors_match_the_panicking_ones() {
    assert_eq!(
        AcceptorConfig::<NodeId>::try_new(Vec::new(), QuorumSystem::Majority),
        Err(ShapeError::NoMember)
    );
    assert_eq!(
        AcceptorConfig::try_new(nodes(1..=3), QuorumSystem::grid(2, 2)),
        Err(ShapeError::QuorumNotAdmitted)
    );
    assert_eq!(
        AcceptorConfig::try_new(nodes([3, 1, 2, 1]), QuorumSystem::Majority),
        Ok(AcceptorConfig::new(nodes(1..=3), QuorumSystem::Majority))
    );
    let base = AcceptorConfig::new(nodes(1..=3), QuorumSystem::Majority);
    assert_eq!(
        base.clone().try_with_counts(MAX_ROLE_COUNT + 1, 0),
        Err(ShapeError::RoleCountOverCap)
    );
    assert_eq!(
        base.clone().try_with_counts(0, MAX_ROLE_COUNT + 1),
        Err(ShapeError::RoleCountOverCap)
    );
    assert_eq!(
        base.clone().try_with_counts(MAX_ROLE_COUNT, MAX_ROLE_COUNT),
        Ok(base.with_counts(MAX_ROLE_COUNT, MAX_ROLE_COUNT))
    );
}

/// The floor point is the `f + 1`-th highest report: `f` learners may lose
/// what they reported and one that holds each slot below the point remains.
#[test]
fn the_floor_point_is_the_f_plus_one_th_highest_report() {
    let reports = [Slot(9), Slot(4), Slot(7)];
    let five = AcceptorConfig::new(nodes(1..=5), QuorumSystem::Majority);
    assert_eq!(five.floor_point(reports), Slot(4), "f = 2 keeps three");
    assert_eq!(five.with_failures(1).floor_point(reports), Slot(7));
    let one = AcceptorConfig::new(nodes(1..=1), QuorumSystem::Majority);
    assert_eq!(one.floor_point(reports), Slot(9), "f = 0 keeps one");
}

/// Fewer than `f + 1` reports give no point.
#[test]
fn fewer_than_f_plus_one_reports_give_no_floor_point() {
    let five = AcceptorConfig::new(nodes(1..=5), QuorumSystem::Majority);
    assert_eq!(five.floor_point([Slot(9), Slot(8)]), Slot(0));
    assert_eq!(five.floor_point([]), Slot(0));
}

fn endpoints(ids: impl IntoIterator<Item = u64>) -> BTreeMap<NodeId, Endpoint> {
    ids.into_iter()
        .map(|id| (NodeId(id), Endpoint::from(format!("host-{id}").as_str())))
        .collect()
}

/// A configuration names one endpoint for each member, or none. The
/// endpoints are part of the configuration: two configurations that differ
/// only in an endpoint differ.
#[test]
fn a_configuration_names_one_endpoint_for_each_member_or_none() {
    let plain = AcceptorConfig::new(nodes(1..=3), QuorumSystem::Majority);
    assert_eq!(plain.endpoint(NodeId(1)), None);
    assert_eq!(plain.endpoints().count(), 0);
    assert_eq!(
        plain.clone().try_with_endpoints(BTreeMap::new()),
        Ok(plain.clone())
    );

    let named = plain.clone().with_endpoints(endpoints(1..=3));
    assert!(named.is_well_formed());
    assert_eq!(named.endpoint(NodeId(2)), Some(&Endpoint::from("host-2")));
    assert_eq!(
        named.endpoint(NodeId(4)),
        None,
        "a stranger has no endpoint"
    );
    assert_eq!(
        named.endpoints().map(|(id, _)| id).collect::<Vec<_>>(),
        nodes(1..=3)
    );
    assert_ne!(named, plain);
    let mut moved = endpoints(1..=3);
    moved.insert(NodeId(3), Endpoint::from("elsewhere"));
    assert_ne!(named, plain.clone().with_endpoints(moved));

    for wrong in [endpoints(1..=2), endpoints(1..=4), endpoints([1, 2, 4])] {
        assert_eq!(
            plain.clone().try_with_endpoints(wrong),
            Err(ShapeError::EndpointsNotOnePerMember)
        );
    }
}

/// A wire configuration pairs each endpoint with the member at the same
/// place, before the constructor sorts the members, and refuses a count
/// that is not one for each member.
#[cfg(feature = "serde")]
#[test]
fn a_wire_configuration_pairs_its_endpoints_with_its_members() {
    use super::SerdeAcceptorConfig;

    let wire = |members: Vec<NodeId>, endpoints: Vec<Endpoint>| {
        AcceptorConfig::try_from(SerdeAcceptorConfig {
            members,
            quorum_system: QuorumSystem::Majority,
            proxies: 0,
            replicas: 0,
            failures: super::NO_FAILURES_FIELD,
            endpoints,
        })
    };
    let host = |id: u64| Endpoint::from(format!("host-{id}").as_str());
    assert_eq!(
        wire(nodes([3, 1, 2]), vec![host(3), host(1), host(2)]),
        Ok(AcceptorConfig::new(nodes(1..=3), QuorumSystem::Majority)
            .with_endpoints(endpoints(1..=3)))
    );
    assert_eq!(
        wire(nodes(1..=3), vec![host(1), host(2)]),
        Err(ShapeError::EndpointsNotOnePerMember)
    );
    assert_eq!(
        wire(nodes(1..=3), Vec::new()),
        Ok(AcceptorConfig::new(nodes(1..=3), QuorumSystem::Majority))
    );
}

#[test]
fn the_rest_may_be_silent_only_up_to_the_failures_the_configuration_tolerates() {
    let ids = |list: &[u64]| -> BTreeSet<NodeId> { list.iter().copied().map(NodeId).collect() };
    let members = |list: &[u64]| -> Vec<NodeId> { list.iter().copied().map(NodeId).collect() };
    let majority = AcceptorConfig::new(members(&[1, 2, 3]), QuorumSystem::Majority);
    assert!(majority.tolerates_silence_of_the_rest(&ids(&[1, 2])));
    assert!(!majority.tolerates_silence_of_the_rest(&ids(&[1])));
    // On a 2x3 grid the row 1 2 3 is a Phase-1 quorum, but two silent
    // members are more than the one failure the grid tolerates: if 4 and
    // 6 were lost, the loss of 2 or 3 would leave no whole row.
    let grid = AcceptorConfig::new(
        members(&[1, 2, 3, 4, 5, 6]),
        QuorumSystem::Grid { rows: 2, cols: 3 },
    );
    assert!(grid.has_phase1_quorum(&ids(&[1, 2, 3, 5])));
    assert!(!grid.tolerates_silence_of_the_rest(&ids(&[1, 2, 3, 5])));
    assert!(grid.tolerates_silence_of_the_rest(&ids(&[1, 2, 3, 4, 5])));
    // A 3x2 grid: one silent member is tolerated, two are not.
    let tall = AcceptorConfig::new(
        members(&[1, 2, 3, 4, 5, 6]),
        QuorumSystem::Grid { rows: 3, cols: 2 },
    );
    assert!(tall.tolerates_silence_of_the_rest(&ids(&[1, 2, 3, 4, 5])));
    assert!(!tall.tolerates_silence_of_the_rest(&ids(&[1, 2, 3, 4])));
    // A voter outside the membership does not count.
    assert!(!majority.tolerates_silence_of_the_rest(&ids(&[1, 9])));
}
