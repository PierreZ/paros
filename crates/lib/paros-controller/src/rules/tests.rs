//! One table test for each rule and its negative, on a majority and on a
//! grid.

use super::*;
use crate::Kind;
use paros_consensus::contract::feedback::{
    LeaderFeedback, MatchmakerFeedback, NodeFeedback, ProxyFeedback,
};
use paros_consensus::contract::write::{Bound, RetireMark};
use paros_consensus::membership::{
    AcceptorConfig, MatchmakerGeneration, MatchmakerId, MatchmakerSet, ProxyId, QuorumSystem,
};
use paros_consensus::{Ballot, NodeId};

const POLICY: Policy = Policy {
    max_age: 3,
    silent_windows: 2,
    install_ticks: 6,
};

/// The caller offers the spare nodes `spares` and no spare matchmaker.
fn nodes(spares: &[NodeId]) -> Spares {
    Spares {
        nodes: spares.to_vec(),
        waiting: Vec::new(),
        leaving: BTreeSet::new(),
        matchmakers_leaving: BTreeSet::new(),
        matchmakers: Vec::new(),
    }
}

fn ballot(round: u64, node: u64) -> Ballot {
    Ballot {
        round,
        node: NodeId(node),
        step: 0,
    }
}

fn ids(members: &[u64]) -> Vec<NodeId> {
    members.iter().copied().map(NodeId).collect()
}

fn majority(members: &[u64]) -> AcceptorConfig {
    AcceptorConfig::new(ids(members), QuorumSystem::Majority)
}

/// Two rows of two: columns `{1, 3}` and
/// `{2, 4}`, rows `{1, 2}` and `{3, 4}`.
fn grid() -> AcceptorConfig {
    AcceptorConfig::new(ids(&[1, 2, 3, 4]), QuorumSystem::grid(2, 2))
}

/// The leader's ballot in every test.
const LEADS: Ballot = Ballot {
    round: 5,
    node: NodeId(1),
    step: 0,
};
/// The ballot its configuration is bound to.
const SINCE: Ballot = Ballot {
    round: 4,
    node: NodeId(1),
    step: 0,
};

fn follower(id: u64, config: &AcceptorConfig) -> NodeFeedback {
    NodeFeedback {
        id: NodeId(id),
        ballot: LEADS,
        acceptors: config.clone(),
        since: SINCE,
        next_member: config.contains(NodeId(id)),
        pool: ids(&[1, 2, 3, 4, 5, 6, 7]),
        campaign: config.clone(),
        campaign_bound: Bound::Heard(SINCE),
        retire_mark: RetireMark::default(),
        retirement_unchecked: None,
        // No belief: item M3 tells a node only in the tests that name one.
        matchmakers: None,
        leading: None,
    }
}

/// Node 1, leading `config` at [`LEADS`], with `missed` windows.
fn leader(config: &AcceptorConfig, missed: &[(u64, u64)]) -> NodeFeedback {
    NodeFeedback {
        leading: Some(LeaderFeedback {
            settled: true,
            prior: Vec::new(),
            prior_cut: 0,
            gc_effective: None,
            missed: missed.iter().map(|(id, w)| (NodeId(*id), *w)).collect(),
        }),
        ..follower(1, config)
    }
}

fn matchmaker(id: u64, config: &AcceptorConfig) -> MatchmakerFeedback {
    MatchmakerFeedback {
        id: MatchmakerId(id),
        set: MatchmakerSet::new(
            MatchmakerGeneration(0),
            vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(2)],
        ),
        active: true,
        stopped: false,
        successor: None,
        lost: false,
        retired: Vec::new(),
        reconfigured: Some((SINCE, config.clone())),
        registered: Some((SINCE, config.clone())),
        unretired: Some((SINCE, config.clone())),
    }
}

/// A view where node 1 leads `config`, every other member in `fresh`
/// reports, and the three matchmakers report.
fn view_of(config: &AcceptorConfig, missed: &[(u64, u64)], fresh: &[u64]) -> View {
    let mut view = View::new();
    view.observe_node(leader(config, missed));
    for &id in fresh {
        if id != 1 {
            view.observe_node(follower(id, config));
        }
    }
    for id in 0..3 {
        view.observe_matchmaker(matchmaker(id, config));
    }
    view
}

fn decide(view: &View) -> Decision {
    evaluate(view, &nodes(&[]), &POLICY)
}

/// The hold of rule 3 on the set of [`matchmaker`], whose members `missing` do not
/// serve it.
fn lacks(missing: &[u64]) -> Decision {
    Decision::Hold(HoldReason::Matchmakers {
        set: Some(matchmaker(0, &majority(&[1])).set),
        missing: missing.iter().copied().map(MatchmakerId).collect(),
    })
}

/// The hold of rule 3 when the set of [`matchmaker`] is in force and the leader does
/// not know its newest configuration.
fn behind() -> Decision {
    Decision::Hold(HoldReason::LeaderBehind {
        set: matchmaker(0, &majority(&[1])).set,
    })
}

/// The hold of rule 4 on `config`, whose members `missing` are not fresh.
fn lost(config: &AcceptorConfig, missing: &[u64]) -> Decision {
    Decision::Hold(HoldReason::Phase1Lost {
        config: config.clone(),
        missing: ids(missing),
    })
}

// ---- rule 1 ---------------------------------------------------------------

#[test]
fn rule_1_holds_without_a_fresh_leader() {
    assert_eq!(decide(&View::new()), Decision::Hold(HoldReason::NoLeader));
    let config = majority(&[1, 2, 3]);
    let mut view = view_of(&config, &[], &[1, 2, 3]);
    for _ in 0..=POLICY.max_age {
        view.tick();
    }
    assert_eq!(
        decide(&view),
        Decision::Hold(HoldReason::NoLeader),
        "a leader feedback past max_age is not fresh"
    );
}

#[test]
fn rule_1_passes_with_a_fresh_leader() {
    let config = majority(&[1, 2, 3]);
    let mut view = view_of(&config, &[], &[1, 2, 3]);
    for _ in 0..POLICY.max_age {
        view.tick();
    }
    assert_eq!(
        decide(&view),
        Decision::Steady,
        "age max_age is still fresh"
    );
}

// ---- rule 2 ---------------------------------------------------------------

#[test]
fn rule_2_holds_when_a_node_or_a_proxy_reports_a_higher_ballot() {
    let config = majority(&[1, 2, 3]);
    let mut view = view_of(&config, &[], &[1, 2, 3]);
    view.observe_node(NodeFeedback {
        ballot: ballot(6, 2),
        ..follower(2, &config)
    });
    assert_eq!(decide(&view), Decision::Hold(HoldReason::LeadershipMoves));

    let mut view = view_of(&config, &[], &[1, 2, 3]);
    view.observe_proxy(ProxyFeedback {
        id: ProxyId(0),
        ballot: ballot(6, 2),
    });
    assert_eq!(decide(&view), Decision::Hold(HoldReason::LeadershipMoves));
}

#[test]
fn rule_2_passes_when_the_higher_ballot_is_stale() {
    let config = majority(&[1, 2, 3]);
    let mut view = View::new();
    view.observe_node(NodeFeedback {
        ballot: ballot(6, 2),
        ..follower(2, &config)
    });
    for _ in 0..=POLICY.max_age {
        view.tick();
    }
    for id in 0..3 {
        view.observe_matchmaker(matchmaker(id, &config));
    }
    view.observe_node(leader(&config, &[]));
    view.observe_node(follower(3, &config));
    assert_eq!(decide(&view), Decision::Steady);
}

/// Node `id`, removed from `config` before it heard of it: it campaigned at
/// `above`, abandoned, and now believes `config`, which leaves it outside.
/// (A member of `config` can be stranded too: see
/// `rule_2_orders_the_leader_down_when_a_member_is_stranded_above_it`.)
fn stranded(id: u64, config: &AcceptorConfig, above: Ballot) -> NodeFeedback {
    assert!(!config.contains(NodeId(id)), "a stranded node is outside");
    NodeFeedback {
        ballot: above,
        ..follower(id, config)
    }
}

#[test]
fn rule_2_keeps_the_leader_while_no_matchmaker_majority_answers() {
    let config = majority(&[1, 2, 3]);
    // Only matchmaker 0 of {0, 1, 2} reports: no set is in force, so no
    // election can follow a step-down.
    let mut view = View::new();
    view.observe_node(leader(&config, &[]));
    view.observe_node(follower(2, &config));
    view.observe_node(follower(3, &config));
    view.observe_matchmaker(matchmaker(0, &config));
    view.observe_node(stranded(5, &config, ballot(6, 5)));
    assert_eq!(
        decide(&view),
        lacks(&[1, 2]),
        "the leader stays while most matchmakers are away"
    );
    // Matchmaker 1 reports: {0, 1} is a quorum of the set in force.
    view.observe_matchmaker(matchmaker(1, &config));
    assert_eq!(
        decide(&view),
        Decision::Order(Order::StepDown {
            leader: NodeId(1),
            ballot: LEADS,
            above: None,
        }),
        "the stranded node gives the order once a majority answers"
    );
}

#[test]
fn rule_2_orders_the_leader_down_when_only_stranded_nodes_are_above_it() {
    let config = majority(&[1, 2, 3]);
    let mut view = view_of(&config, &[], &[1, 2, 3]);
    view.observe_node(stranded(5, &config, ballot(6, 5)));
    assert_eq!(
        decide(&view),
        Decision::Order(Order::StepDown {
            leader: NodeId(1),
            ballot: LEADS,
            above: None,
        })
    );
    view.observe_node(stranded(4, &config, ballot(7, 4)));
    assert_eq!(
        decide(&view),
        Decision::Order(Order::StepDown {
            leader: NodeId(1),
            ballot: LEADS,
            above: None,
        }),
        "two stranded nodes give the same order"
    );
}

#[test]
fn rule_2_keeps_the_leader_while_a_reconfiguration_above_it_has_no_quorum() {
    let config = majority(&[1, 2, 3]);
    let target = majority(&[1, 4, 5]);
    let mut view = view_of(&config, &[], &[1, 2, 3]);
    view.observe_node(stranded(6, &config, ballot(6, 6)));
    // A member of the set in force reports a reconfiguration onto
    // {1, 4, 5} above the leader, and only node 1 of it reports: a
    // campaign above the stranded node cannot win.
    view.observe_matchmaker(MatchmakerFeedback {
        reconfigured: Some((ballot(7, 3), target.clone())),
        ..matchmaker(0, &config)
    });
    assert_eq!(
        decide(&view),
        behind(),
        "the leader stays: rule 3 holds for the reconfiguration"
    );
}

/// Matchmaker `id`, keeping a registration at `registered` as well.
fn registers(id: u64, config: &AcceptorConfig, registered: Ballot) -> MatchmakerFeedback {
    MatchmakerFeedback {
        registered: Some((registered, config.clone())),
        ..matchmaker(id, config)
    }
}

#[test]
fn rule_2_orders_the_leader_down_when_a_registration_above_it_has_no_live_node() {
    let config = majority(&[1, 2, 3]);
    // Node 5 registered at round 7 and lost its store: no node reports a
    // ballot above the leader, one matchmaker keeps the registration.
    let mut view = view_of(&config, &[], &[1, 2, 3]);
    view.observe_matchmaker(registers(2, &config, ballot(7, 5)));
    assert_eq!(
        decide(&view),
        Decision::Order(Order::StepDown {
            leader: NodeId(1),
            ballot: LEADS,
            above: Some(ballot(7, 5)),
        }),
        "the order names the registration, so the node campaigns above it"
    );
    // While node 5 still campaigns, it reports its ballot: rule 2 holds.
    view.observe_node(NodeFeedback {
        ballot: ballot(7, 5),
        ..follower(5, &majority(&[1, 2, 5]))
    });
    assert_eq!(decide(&view), Decision::Hold(HoldReason::LeadershipMoves));
}

#[test]
fn rule_2_keeps_the_leader_while_a_campaign_above_a_registration_cannot_win() {
    let config = majority(&[1, 2, 3]);
    // A reconfiguration onto {2, 3, 4} registered above the leader, then
    // nodes 3 and 4 went silent: a campaign must cover {2, 3, 4} and finds
    // no Phase 1 quorum of it.
    let target = majority(&[2, 3, 4]);
    let mut view = view_of(&config, &[], &[1, 2]);
    view.observe_matchmaker(MatchmakerFeedback {
        reconfigured: Some((ballot(7, 3), target.clone())),
        ..registers(2, &config, ballot(7, 3))
    });
    assert_eq!(
        decide(&view),
        behind(),
        "the leader that works stays: rule 3 holds for the registration"
    );
    // Node 4 reports again: {2, 4} is a quorum of the target, and the
    // leader's {1, 2} a quorum of its own configuration.
    view.observe_node(follower(4, &target));
    assert_eq!(
        decide(&view),
        Decision::Order(Order::StepDown {
            leader: NodeId(1),
            ballot: LEADS,
            above: Some(ballot(7, 3)),
        }),
        "the campaign above the registration can win"
    );
}

#[test]
fn rule_2_keeps_the_leader_while_no_campaign_can_win() {
    let config = majority(&[1, 2, 3]);
    // A campaign above the registration must cover {1, 2, 3}, and only the
    // leader reports: no Phase 1 quorum of it.
    let mut view = view_of(&config, &[], &[1]);
    view.observe_matchmaker(registers(2, &config, ballot(7, 5)));
    assert!(
        !matches!(decide(&view), Decision::Order(Order::StepDown { .. })),
        "the campaign cannot win, so the leader stays"
    );
    // A stranded node above the leader does not give the order either: no
    // election can follow the step-down.
    view.observe_node(stranded(4, &config, ballot(6, 4)));
    assert_eq!(
        decide(&view),
        lost(&config, &[2, 3]),
        "no campaign can win, so the leader stays beside a stranded node"
    );
    // Node 2 reports: {1, 2} is a quorum, and the stranded node gives the
    // order, with the registration as its hint.
    view.observe_node(follower(2, &config));
    assert_eq!(
        decide(&view),
        Decision::Order(Order::StepDown {
            leader: NodeId(1),
            ballot: LEADS,
            above: Some(ballot(7, 5)),
        }),
        "the stranded node gives the order once a campaign can win"
    );
}

#[test]
fn rule_2_passes_a_registration_of_the_leaders_own_move() {
    let config = majority(&[1, 2, 3]);
    let mut view = view_of(&config, &[], &[1, 2, 3]);
    // A Phase 1 bypass of the leader registers its next step first.
    view.observe_matchmaker(registers(2, &config, Ballot { step: 1, ..LEADS }));
    assert_eq!(decide(&view), Decision::Steady);
    // A matchmaker outside the set in force (a member of a stopped older
    // set, or a spare) collects nothing and refuses no campaign.
    let mut view = view_of(&config, &[], &[1, 2, 3]);
    view.observe_matchmaker(MatchmakerFeedback {
        active: false,
        ..registers(2, &config, ballot(7, 5))
    });
    assert_eq!(decide(&view), Decision::Steady);
    // A stale matchmaker report names no live registration.
    let mut view = view_of(&config, &[], &[1, 2, 3]);
    view.observe_matchmaker(registers(2, &config, ballot(7, 5)));
    for _ in 0..=POLICY.max_age {
        view.tick();
    }
    view.observe_node(leader(&config, &[]));
    for id in [2, 3] {
        view.observe_node(follower(id, &config));
    }
    for id in 0..2 {
        view.observe_matchmaker(matchmaker(id, &config));
    }
    assert_eq!(decide(&view), Decision::Steady);
}

#[test]
fn rule_2_takes_a_node_with_an_old_belief_and_a_refused_campaign_as_stranded() {
    let config = majority(&[1, 2, 3]);
    // Node 5 still believes the configuration that named it. A matchmaker
    // refused its campaign and named the configuration in use, so its next
    // campaign leaves it outside.
    let mut view = view_of(&config, &[], &[1, 2, 3]);
    view.observe_node(NodeFeedback {
        acceptors: majority(&[1, 2, 5]),
        ..stranded(5, &config, ballot(6, 5))
    });
    assert_eq!(
        decide(&view),
        Decision::Order(Order::StepDown {
            leader: NodeId(1),
            ballot: LEADS,
            above: None,
        })
    );
}

#[test]
fn rule_2_holds_when_a_node_above_may_still_campaign() {
    let config = majority(&[1, 2, 3]);
    // A removed node that has not heard of its removal: its next campaign
    // names it, so it may campaign soon.
    let mut view = view_of(&config, &[], &[1, 2, 3]);
    view.observe_node(NodeFeedback {
        acceptors: majority(&[1, 2, 5]),
        next_member: true,
        ..stranded(5, &config, ballot(6, 5))
    });
    assert_eq!(decide(&view), Decision::Hold(HoldReason::LeadershipMoves));

    // A node that believes a configuration without it, and stores an order
    // of the owner that names it: it campaigns with the order.
    let mut view = view_of(&config, &[], &[1, 2, 3]);
    view.observe_node(NodeFeedback {
        next_member: true,
        ..stranded(5, &config, ballot(6, 5))
    });
    assert_eq!(decide(&view), Decision::Hold(HoldReason::LeadershipMoves));

    // A member above the leader whose next campaign names it, beside a stranded
    // node: it may still campaign.
    let mut view = view_of(&config, &[], &[1, 2, 3]);
    view.observe_node(stranded(5, &config, ballot(6, 5)));
    view.observe_node(NodeFeedback {
        ballot: ballot(6, 2),
        ..follower(2, &config)
    });
    assert_eq!(decide(&view), Decision::Hold(HoldReason::LeadershipMoves));

    // A proxy above the leader, beside a stranded node.
    let mut view = view_of(&config, &[], &[1, 2, 3]);
    view.observe_node(stranded(5, &config, ballot(6, 5)));
    view.observe_proxy(proxy(ballot(6, 2)));
    assert_eq!(decide(&view), Decision::Hold(HoldReason::LeadershipMoves));
}

#[test]
fn rule_2_reads_no_stale_stranded_node() {
    let config = majority(&[1, 2, 3]);
    let mut view = View::new();
    view.observe_node(stranded(5, &config, ballot(6, 5)));
    for _ in 0..=POLICY.max_age {
        view.tick();
    }
    for id in 0..3 {
        view.observe_matchmaker(matchmaker(id, &config));
    }
    view.observe_node(leader(&config, &[]));
    view.observe_node(follower(2, &config));
    view.observe_node(follower(3, &config));
    assert_eq!(decide(&view), Decision::Steady);
}

fn proxy(ballot: Ballot) -> ProxyFeedback {
    ProxyFeedback {
        id: ProxyId(0),
        ballot,
    }
}

#[test]
fn rule_2_passes_on_a_proxy_at_the_leaders_ballot_or_a_stale_one_above() {
    let config = majority(&[1, 2, 3]);
    let mut view = view_of(&config, &[], &[1, 2, 3]);
    view.observe_proxy(proxy(LEADS));
    assert_eq!(
        decide(&view),
        Decision::Steady,
        "a fresh proxy that runs the leader's ballot is no move"
    );

    let mut view = View::new();
    view.observe_proxy(proxy(ballot(6, 2)));
    for _ in 0..=POLICY.max_age {
        view.tick();
    }
    for id in 0..3 {
        view.observe_matchmaker(matchmaker(id, &config));
    }
    view.observe_node(leader(&config, &[]));
    view.observe_node(follower(2, &config));
    assert_eq!(
        decide(&view),
        Decision::Steady,
        "a stale proxy above the leader is no move"
    );
}

// ---- rule 3 ---------------------------------------------------------------

#[test]
fn rule_3_holds_without_a_fresh_matchmaker_majority() {
    let config = majority(&[1, 2, 3]);
    let mut view = View::new();
    view.observe_node(leader(&config, &[]));
    view.observe_node(follower(2, &config));
    assert_eq!(
        decide(&view),
        Decision::Hold(HoldReason::Matchmakers {
            set: None,
            missing: Vec::new(),
        }),
        "no matchmaker reports"
    );
    view.observe_matchmaker(matchmaker(0, &config));
    assert_eq!(decide(&view), lacks(&[1, 2]));
    view.observe_matchmaker(MatchmakerFeedback {
        active: false,
        ..matchmaker(1, &config)
    });
    assert_eq!(
        decide(&view),
        lacks(&[1, 2]),
        "an inactive matchmaker does not count"
    );
    view.observe_matchmaker(matchmaker(2, &config));
    assert_eq!(
        decide(&view),
        Decision::Steady,
        "two of three are a majority"
    );
}

#[test]
fn rule_3_names_the_silent_matchmakers_of_the_last_set_that_it_heard() {
    let config = majority(&[1, 2, 3]);
    let mut view = view_of(&config, &[], &[1, 2, 3]);
    for _ in 0..=POLICY.max_age {
        view.tick();
    }
    view.observe_node(leader(&config, &[]));
    assert_eq!(
        decide(&view),
        lacks(&[0, 1, 2]),
        "every matchmaker is silent"
    );
    view.observe_matchmaker(matchmaker(1, &config));
    assert_eq!(decide(&view), lacks(&[0, 2]));
}

#[test]
fn rule_3_holds_when_a_matchmaker_holds_a_later_configuration() {
    let config = majority(&[1, 2, 3]);
    let mut view = view_of(&config, &[], &[1, 2, 3]);
    view.observe_matchmaker(MatchmakerFeedback {
        // Above the configuration the leader believes, below its ballot:
        // a registration above the ballot is rule 2's.
        reconfigured: Some((ballot(4, 2), majority(&[1, 2, 4]))),
        registered: Some((ballot(4, 2), majority(&[1, 2, 4]))),
        ..matchmaker(2, &config)
    });
    assert_eq!(decide(&view), behind());
    // Above the leader's ballot, rule 2 comes first.
    view.observe_matchmaker(MatchmakerFeedback {
        reconfigured: Some((ballot(5, 2), majority(&[1, 2, 4]))),
        registered: Some((ballot(5, 2), majority(&[1, 2, 4]))),
        ..matchmaker(2, &config)
    });
    assert_eq!(
        decide(&view),
        Decision::Order(Order::StepDown {
            leader: NodeId(1),
            ballot: LEADS,
            above: Some(ballot(5, 2)),
        })
    );
}

#[test]
fn rule_3_holds_a_plain_journal_with_no_matchmaker() {
    let config = majority(&[1, 2, 3]);
    let mut view = View::new();
    view.observe_node(leader(&config, &[(3, 9)]));
    view.observe_node(follower(2, &config));
    assert_eq!(
        decide(&view),
        Decision::Hold(HoldReason::Matchmakers {
            set: None,
            missing: Vec::new(),
        }),
        "a plain journal refuses every reconfiguration, so it gets no order"
    );
}

#[test]
fn rule_3_counts_no_matchmaker_of_another_set() {
    let config = majority(&[1, 2, 3]);
    let mut view = view_of(&config, &[], &[1, 2, 3]);
    let other = MatchmakerFeedback {
        id: MatchmakerId(7),
        set: MatchmakerSet::new(
            MatchmakerGeneration(0),
            vec![MatchmakerId(7), MatchmakerId(8), MatchmakerId(9)],
        ),
        ..matchmaker(7, &config)
    };
    view.observe_matchmaker(other);
    assert_eq!(
        decide(&view),
        Decision::Steady,
        "a matchmaker of another set at the same generation does not panic the controller"
    );
    let mut view = View::new();
    view.observe_node(leader(&config, &[]));
    view.observe_node(follower(2, &config));
    view.observe_matchmaker(matchmaker(0, &config));
    for id in [7, 8] {
        view.observe_matchmaker(MatchmakerFeedback {
            id: MatchmakerId(id),
            ..matchmaker(0, &config)
        });
    }
    assert_eq!(
        decide(&view),
        lacks(&[1, 2]),
        "outsiders that claim the set are not a majority of it"
    );
}

#[test]
fn rule_3_counts_no_member_that_reports_another_set_of_its_generation() {
    let config = majority(&[1, 2, 3]);
    let mut view = View::new();
    view.observe_node(leader(&config, &[]));
    view.observe_node(follower(2, &config));
    view.observe_node(follower(3, &config));
    view.observe_matchmaker(matchmaker(0, &config));
    // Members 1 and 2 of the set {0, 1, 2} report another set of the same
    // generation: their feedback is not of the set, so the set has one voter.
    let other = MatchmakerSet::new(
        MatchmakerGeneration(0),
        vec![
            MatchmakerId(1),
            MatchmakerId(2),
            MatchmakerId(4),
            MatchmakerId(5),
            MatchmakerId(6),
        ],
    );
    for id in [1, 2] {
        view.observe_matchmaker(MatchmakerFeedback {
            set: other.clone(),
            ..matchmaker(id, &config)
        });
    }
    assert_eq!(
        decide(&view),
        lacks(&[1, 2]),
        "a member counts for a set only when it reports that set"
    );
}

#[test]
fn rule_3_an_inactive_matchmaker_of_a_later_generation_does_not_count() {
    let config = majority(&[1, 2, 3]);
    let mut view = view_of(&config, &[], &[1, 2, 3]);
    view.observe_matchmaker(MatchmakerFeedback {
        id: MatchmakerId(4),
        set: MatchmakerSet::new(
            MatchmakerGeneration(1),
            vec![MatchmakerId(4), MatchmakerId(5), MatchmakerId(6)],
        ),
        active: false,
        ..matchmaker(4, &config)
    });
    assert_eq!(
        decide(&view),
        Decision::Steady,
        "an inactive member of a set to come does not move the set in force"
    );
}

// ---- item M2 --------------------------------------------------------------

fn set(generation: u64, members: &[u64]) -> MatchmakerSet {
    MatchmakerSet::new(
        MatchmakerGeneration(generation),
        members.iter().copied().map(MatchmakerId).collect(),
    )
}

/// What matchmaker `id` reports while it serves `set`, or, when `active`
/// is false, while it does not serve the set it last knew.
fn in_set(
    id: u64,
    set: &MatchmakerSet,
    active: bool,
    config: &AcceptorConfig,
) -> MatchmakerFeedback {
    MatchmakerFeedback {
        set: set.clone(),
        active,
        ..matchmaker(id, config)
    }
}

/// `ticks` ticks of the controller, each followed by the feedback of every
/// node of `config` that `nodes` names (node 1 leads) and of `matchmakers`.
fn beats(
    view: &mut View,
    ticks: u64,
    config: &AcceptorConfig,
    nodes: &[NodeFeedback],
    matchmakers: &[MatchmakerFeedback],
) {
    for _ in 0..ticks {
        view.tick();
        view.observe_node(leader(config, &[]));
        for node in nodes {
            view.observe_node(node.clone());
        }
        for feedback in matchmakers {
            view.observe_matchmaker(feedback.clone());
        }
    }
}

fn offer(nodes: &[u64], matchmakers: &[u64]) -> Spares {
    Spares {
        nodes: ids(nodes),
        waiting: Vec::new(),
        leaving: BTreeSet::new(),
        matchmakers_leaving: BTreeSet::new(),
        matchmakers: matchmakers.iter().copied().map(MatchmakerId).collect(),
    }
}

/// Matchmaker 2 of `{0, 1, 2}` boots inactive; matchmaker 3 is outside.
fn stuck_two(config: &AcceptorConfig) -> Vec<MatchmakerFeedback> {
    let first = set(0, &[0, 1, 2]);
    vec![
        in_set(0, &first, true, config),
        in_set(1, &first, true, config),
        in_set(2, &first, false, config),
        in_set(3, &first, false, config),
    ]
}

#[test]
fn item_m2_hands_the_set_over_off_a_member_that_stays_inactive() {
    let config = majority(&[1, 2, 3]);
    let followers = [follower(2, &config), follower(3, &config)];
    let mut view = View::new();
    beats(
        &mut view,
        POLICY.install_ticks + 1,
        &config,
        &followers,
        &stuck_two(&config),
    );
    assert_eq!(
        evaluate(&view, &offer(&[], &[3]), &POLICY),
        Decision::Order(Order::RunHandover {
            set: set(0, &[0, 1, 2]),
            target: vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(3)],
        })
    );
    // The caller's order: the first spare outside the set that answers.
    assert_eq!(
        evaluate(&view, &offer(&[], &[1, 9, 3]), &POLICY),
        Decision::Order(Order::RunHandover {
            set: set(0, &[0, 1, 2]),
            target: vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(3)],
        }),
        "a member and a matchmaker with no feedback are no spare"
    );
}

/// The followers 1, 2 and 3 of `config`, which believe the matchmaker set of
/// `generation`, and the feedback of `matchmakers`, for `ticks` beats.
fn leaderless_beats(
    view: &mut View,
    ticks: u64,
    config: &AcceptorConfig,
    generation: u64,
    matchmakers: &[MatchmakerFeedback],
) {
    for _ in 0..ticks {
        view.tick();
        for id in 1..4 {
            view.observe_node(NodeFeedback {
                matchmakers: Some(MatchmakerGeneration(generation)),
                ..follower(id, config)
            });
        }
        for feedback in matchmakers {
            view.observe_matchmaker(feedback.clone());
        }
    }
}

/// Matchmaker 2 lost its disk and says nothing. The campaigns may need it
/// (another member can hold a node of the configuration retired), so the
/// controller does not wait for a leader.
#[test]
fn item_m2_hands_the_set_over_with_no_leader() {
    let config = majority(&[1, 2, 3]);
    let first = set(0, &[0, 1, 2]);
    let heard = [
        in_set(0, &first, true, &config),
        in_set(1, &first, true, &config),
        in_set(3, &first, false, &config),
    ];
    let mut view = View::new();
    leaderless_beats(&mut view, POLICY.install_ticks, &config, 0, &heard);
    assert_eq!(
        evaluate(&view, &offer(&[], &[3]), &POLICY),
        Decision::Hold(HoldReason::NoLeader),
        "the member may only restart"
    );
    leaderless_beats(&mut view, 1, &config, 0, &heard);
    assert_eq!(
        evaluate(&view, &offer(&[], &[3]), &POLICY),
        Decision::Order(Order::RunHandover {
            set: first,
            target: vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(3)],
        })
    );
    assert_eq!(
        evaluate(&view, &offer(&[], &[]), &POLICY),
        Decision::Hold(HoldReason::NoLeader),
        "with no spare the reason is the missing leader"
    );
}

/// With no leader, a member that answers and never activates is handed
/// over, and item M3 does not tell it for ever.
#[test]
fn item_m2_comes_before_item_m3_with_no_leader() {
    let config = majority(&[1, 2, 3]);
    let next = set(1, &[0, 1, 2]);
    let heard = [
        in_set(0, &next, true, &config),
        in_set(1, &next, true, &config),
        in_set(2, &next, false, &config),
        in_set(3, &next, false, &config),
    ];
    let mut view = View::new();
    for _ in 0..POLICY.install_ticks {
        leaderless_beats(&mut view, 1, &config, 1, &heard);
        assert_eq!(
            evaluate(&view, &offer(&[], &[3]), &POLICY),
            Decision::Order(Order::Publish {
                set: next.clone(),
                to: Learner::Matchmaker(MatchmakerId(2)),
            }),
            "it may wait for its Chosen"
        );
    }
    leaderless_beats(&mut view, 1, &config, 1, &heard);
    assert_eq!(
        evaluate(&view, &offer(&[], &[3]), &POLICY),
        Decision::Order(Order::RunHandover {
            set: next,
            target: vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(3)],
        })
    );
}

/// With no leader, item M2 can move the set in force on while the frozen
/// members of a set before know no successor: item M3 tells such a member only
/// the next set. The nodes that ask them learn the later set from item M3
/// itself, each one in turn.
#[test]
fn item_m3_with_no_leader_tells_each_node_a_later_set() {
    let config = majority(&[1, 2, 3]);
    let before = set(0, &[0, 1, 2]);
    let later = set(2, &[3, 4, 6]);
    let mut heard = [3, 4, 6]
        .map(|id| in_set(id, &later, true, &config))
        .to_vec();
    heard.extend([0, 1, 2].map(|id| MatchmakerFeedback {
        stopped: true,
        ..in_set(id, &before, false, &config)
    }));
    let mut view = View::new();
    leaderless_beats(&mut view, 1, &config, 0, &heard);
    for id in 1..4 {
        assert_eq!(
            decide(&view),
            Decision::Order(Order::Publish {
                set: later.clone(),
                to: Learner::Node(NodeId(id)),
            })
        );
        view.observe_node(NodeFeedback {
            matchmakers: Some(later.generation),
            ..follower(id, &config)
        });
    }
    assert_eq!(decide(&view), Decision::Hold(HoldReason::NoLeader));
}

/// Node 3, which campaigns above the leader.
fn above_the_leader(config: &AcceptorConfig) -> NodeFeedback {
    NodeFeedback {
        ballot: Ballot {
            round: LEADS.round + 2,
            node: NodeId(3),
            step: 0,
        },
        ..follower(3, config)
    }
}

/// A campaign above the leader needs a majority of the matchmakers, and the
/// stuck member can be the one that it waits for. Rule 2 holds for as long
/// as that campaign lasts, so item M2 gives its order there too.
#[test]
fn item_m2_replaces_a_stuck_member_under_a_campaign_above_the_leader() {
    let config = majority(&[1, 2, 3]);
    let nodes = [follower(2, &config), above_the_leader(&config)];
    let mut view = View::new();
    beats(
        &mut view,
        POLICY.install_ticks,
        &config,
        &nodes,
        &stuck_two(&config),
    );
    assert_eq!(
        evaluate(&view, &offer(&[], &[3]), &POLICY),
        Decision::Hold(HoldReason::LeadershipMoves),
        "a member that may only wait for its Chosen stays"
    );
    beats(&mut view, 1, &config, &nodes, &stuck_two(&config));
    assert_eq!(evaluate(&view, &offer(&[], &[3]), &POLICY), off_two());
}

/// The state of #2222: five matchmakers, two of them silent for good, and a
/// campaign above the leader. The first handover replaces the lowest of them.
#[test]
fn item_m2_replaces_two_silent_members_of_five_under_a_campaign() {
    let config = majority(&[1, 2, 3]);
    let nodes = [follower(2, &config), above_the_leader(&config)];
    let five = set(0, &[0, 1, 2, 3, 4]);
    let heard = [0, 1, 3]
        .map(|id| in_set(id, &five, true, &config))
        .into_iter()
        .chain([5, 6].map(|id| in_set(id, &five, false, &config)))
        .collect::<Vec<_>>();
    let mut view = View::new();
    beats(&mut view, POLICY.install_ticks + 1, &config, &nodes, &heard);
    assert_eq!(
        evaluate(&view, &offer(&[], &[5, 6]), &POLICY),
        Decision::Order(Order::RunHandover {
            set: five,
            target: [0, 1, 3, 4, 5].into_iter().map(MatchmakerId).collect(),
        })
    );
}

/// A node above the leader refuses its beats, so it learns a later
/// matchmaker set from item M3 alone, as with no leader.
#[test]
fn item_m3_tells_a_node_above_the_leader_a_later_set() {
    let config = majority(&[1, 2, 3]);
    let before = set(0, &[0, 1, 2]);
    let later = set(2, &[3, 4, 6]);
    let mut view = View::new();
    for id in [3, 4, 6] {
        view.observe_matchmaker(in_set(id, &later, true, &config));
    }
    for id in [0, 1, 2] {
        view.observe_matchmaker(MatchmakerFeedback {
            stopped: true,
            ..in_set(id, &before, false, &config)
        });
    }
    let knows = |node: NodeFeedback, generation| NodeFeedback {
        matchmakers: Some(generation),
        ..node
    };
    view.observe_node(knows(leader(&config, &[]), later.generation));
    view.observe_node(knows(follower(2, &config), later.generation));
    view.observe_node(knows(above_the_leader(&config), before.generation));
    assert_eq!(
        decide(&view),
        Decision::Order(Order::Publish {
            set: later.clone(),
            to: Learner::Node(NodeId(3)),
        })
    );
    view.observe_node(knows(above_the_leader(&config), later.generation));
    assert_eq!(decide(&view), Decision::Hold(HoldReason::LeadershipMoves));
}

/// Under a campaign above the leader, item M2 comes before rule 1b, as in
/// rule 1: the stuck member may be what the adopted campaign needs too.
#[test]
fn item_m2_comes_before_rule_1b_under_a_campaign_above_the_leader() {
    let live = majority(&[2, 3, 4]);
    let kept = Some((ballot(3, 2), live.clone()));
    let first = set(0, &[0, 1, 2]);
    let mut heard = [0, 1]
        .map(|id| MatchmakerFeedback {
            set: first.clone(),
            ..keeps_unretired(id, &[1], kept.clone())
        })
        .to_vec();
    heard.push(in_set(3, &first, false, &live));
    let mut view = View::new();
    for _ in 0..=POLICY.install_ticks {
        view.tick();
        view.observe_node(NodeFeedback {
            leading: leader(&live, &[]).leading,
            ..follower(2, &live)
        });
        view.observe_node(follower(4, &live));
        view.observe_node(NodeFeedback {
            campaign: majority(&[1, 2, 3]),
            ..above_the_leader(&live)
        });
        for feedback in &heard {
            view.observe_matchmaker(feedback.clone());
        }
    }
    assert_eq!(evaluate(&view, &offer(&[], &[3]), &POLICY), off_two());
    assert!(
        matches!(decide(&view), Decision::Order(Order::Adopt { .. })),
        "with no spare matchmaker, rule 1b gives its order"
    );
}

/// The hold of item M2 (no spare, and the stuck member is silent) does not
/// take the place of the hold of rule 2.
#[test]
fn item_m2_gives_no_hold_under_a_campaign_above_the_leader() {
    let config = majority(&[1, 2, 3]);
    let mut view = View::new();
    beats(
        &mut view,
        POLICY.install_ticks + 1,
        &config,
        &[follower(2, &config), above_the_leader(&config)],
        &stuck_two(&config)[..2],
    );
    assert_eq!(
        evaluate(&view, &offer(&[], &[]), &POLICY),
        Decision::Hold(HoldReason::LeadershipMoves)
    );
}

#[test]
fn item_m2_waits_until_the_set_served_for_the_install_ticks() {
    let config = majority(&[1, 2, 3]);
    let followers = [follower(2, &config), follower(3, &config)];
    let mut view = View::new();
    beats(
        &mut view,
        POLICY.install_ticks,
        &config,
        &followers,
        &stuck_two(&config),
    );
    assert_eq!(
        evaluate(&view, &offer(&[], &[3]), &POLICY),
        Decision::Steady,
        "a member of a set that serves for a short time may wait for its Chosen"
    );
    beats(&mut view, 1, &config, &followers, &stuck_two(&config));
    assert!(matches!(
        evaluate(&view, &offer(&[], &[3]), &POLICY),
        Decision::Order(Order::RunHandover { .. })
    ));
}

#[test]
fn item_m2_replaces_a_member_that_knows_only_an_older_set() {
    // Generation 1 is {0, 1, 4}; matchmaker 4 missed its install and still
    // reports generation 0, where it was no member.
    let config = majority(&[1, 2, 3]);
    let followers = [follower(2, &config), follower(3, &config)];
    let later = set(1, &[0, 1, 4]);
    let feedback = [
        in_set(0, &later, true, &config),
        in_set(1, &later, true, &config),
        MatchmakerFeedback {
            id: MatchmakerId(4),
            ..in_set(4, &set(0, &[0, 1, 2]), false, &config)
        },
        MatchmakerFeedback {
            id: MatchmakerId(2),
            ..in_set(2, &set(0, &[0, 1, 2]), false, &config)
        },
    ];
    let mut view = View::new();
    beats(
        &mut view,
        POLICY.install_ticks + 1,
        &config,
        &followers,
        &feedback,
    );
    assert_eq!(
        evaluate(&view, &offer(&[], &[0, 1, 2, 3, 4]), &POLICY),
        Decision::Order(Order::RunHandover {
            set: set(1, &[0, 1, 4]),
            target: vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(2)],
        }),
        "a matchmaker that left an earlier set is a spare"
    );
}

#[test]
fn item_m2_hands_the_set_over_to_itself_when_no_spare_matchmaker_answers() {
    let config = majority(&[1, 2, 3]);
    let followers = [follower(2, &config), follower(3, &config)];
    let mut view = View::new();
    beats(
        &mut view,
        POLICY.install_ticks + 1,
        &config,
        &followers,
        &stuck_two(&config),
    );
    let itself = Decision::Order(Order::RunHandover {
        set: set(0, &[0, 1, 2]),
        target: vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(2)],
    });
    assert_eq!(evaluate(&view, &offer(&[], &[]), &POLICY), itself, "none");
    assert_eq!(
        evaluate(&view, &offer(&[], &[0, 2, 8]), &POLICY),
        itself,
        "members and silent matchmakers"
    );
    // A spare whose feedback is stale does not answer.
    let mut view = View::new();
    view.observe_matchmaker(stuck_two(&config)[3].clone());
    beats(
        &mut view,
        POLICY.install_ticks + 1,
        &config,
        &followers,
        &stuck_two(&config)[..3],
    );
    assert_eq!(evaluate(&view, &offer(&[], &[3]), &POLICY), itself, "stale");
}

#[test]
fn item_m2_holds_when_no_spare_answers_and_the_stuck_member_is_silent() {
    let config = majority(&[1, 2, 3]);
    let followers = [follower(2, &config), follower(3, &config)];
    let first = set(0, &[0, 1, 2]);
    let heard = [
        in_set(0, &first, true, &config),
        in_set(1, &first, true, &config),
    ];
    let mut view = View::new();
    beats(
        &mut view,
        POLICY.install_ticks + 1,
        &config,
        &followers,
        &heard,
    );
    let hold = Decision::Hold(HoldReason::NoSpareMatchmaker {
        matchmaker: MatchmakerId(2),
    });
    assert_eq!(evaluate(&view, &offer(&[], &[]), &POLICY), hold);
    assert_eq!(
        HoldReason::NoSpareMatchmaker {
            matchmaker: MatchmakerId(2)
        }
        .node(),
        None,
        "the hold names no node"
    );
}

/// The order of item M2 that hands `{0, 1, 2}` over off matchmaker 2.
fn off_two() -> Decision {
    Decision::Order(Order::RunHandover {
        set: set(0, &[0, 1, 2]),
        target: [0, 1, 3].into_iter().map(MatchmakerId).collect(),
    })
}

#[test]
fn item_m2_replaces_a_member_silent_past_the_install_ticks() {
    let config = majority(&[1, 2, 3]);
    let followers = [follower(2, &config), follower(3, &config)];
    let first = set(0, &[0, 1, 2]);
    let whole = [
        in_set(0, &first, true, &config),
        in_set(1, &first, true, &config),
        in_set(2, &first, true, &config),
        in_set(3, &first, false, &config),
    ];
    let mut view = View::new();
    beats(
        &mut view,
        POLICY.install_ticks + 1,
        &config,
        &followers,
        &whole,
    );
    assert_eq!(
        evaluate(&view, &offer(&[], &[3]), &POLICY),
        Decision::Steady,
        "the set is whole"
    );
    // Matchmaker 2 stops sending: a restart is shorter than the wait.
    let without = [whole[0].clone(), whole[1].clone(), whole[3].clone()];
    beats(
        &mut view,
        POLICY.install_ticks,
        &config,
        &followers,
        &without,
    );
    assert_eq!(
        evaluate(&view, &offer(&[], &[3]), &POLICY),
        Decision::Steady,
        "a member silent for the install ticks only is not stuck"
    );
    beats(&mut view, 1, &config, &followers, &without);
    assert_eq!(evaluate(&view, &offer(&[], &[3]), &POLICY), off_two());
    // Matchmaker 2 serves again: the set is whole.
    beats(&mut view, 1, &config, &followers, &whole);
    assert_eq!(
        evaluate(&view, &offer(&[], &[3]), &POLICY),
        Decision::Steady
    );
}

#[test]
fn item_m2_replaces_a_member_never_heard_once_the_set_served() {
    let config = majority(&[1, 2, 3]);
    let followers = [follower(2, &config), follower(3, &config)];
    let first = set(0, &[0, 1, 2]);
    let heard = [
        in_set(0, &first, true, &config),
        in_set(1, &first, true, &config),
        in_set(3, &first, false, &config),
    ];
    let mut view = View::new();
    beats(&mut view, POLICY.install_ticks, &config, &followers, &heard);
    assert_eq!(
        evaluate(&view, &offer(&[], &[3]), &POLICY),
        Decision::Steady,
        "the set did not serve for the install ticks yet"
    );
    beats(&mut view, 1, &config, &followers, &heard);
    assert_eq!(evaluate(&view, &offer(&[], &[3]), &POLICY), off_two());
}

#[test]
fn item_m2_comes_after_a_reconfiguration_and_before_a_retirement() {
    let config = majority(&[1, 2, 3]);
    let first = set(0, &[0, 1, 2]);
    // Node 3 is silent and node 4 is a spare: the reconfiguration first.
    let mut view = View::new();
    for _ in 0..=POLICY.install_ticks {
        view.tick();
        view.observe_node(leader(&config, &[(3, 2)]));
        view.observe_node(follower(2, &config));
        view.observe_node(follower(4, &config));
        for feedback in stuck_two(&config) {
            view.observe_matchmaker(feedback);
        }
    }
    assert!(matches!(
        evaluate(&view, &offer(&[4], &[3]), &POLICY),
        Decision::Order(Order::Configure { .. })
    ));
    // Node 4 waits for a retirement at an effective floor: the handover
    // first, since the check needs every member of the set.
    let floor = ballot(4, 1);
    let mut view = View::new();
    for _ in 0..=POLICY.install_ticks {
        view.tick();
        let mut lead = leader(&config, &[]);
        if let Some(leading) = &mut lead.leading {
            leading.gc_effective = Some(floor);
        }
        view.observe_node(lead);
        view.observe_node(follower(2, &config));
        view.observe_node(follower(3, &config));
        view.observe_node(outside(4, &config, Some(floor)));
        for feedback in stuck_two(&config) {
            view.observe_matchmaker(feedback);
        }
    }
    assert!(matches!(
        evaluate(&view, &offer(&[], &[3]), &POLICY),
        Decision::Order(Order::RunHandover { .. })
    ));
    // With no spare matchmaker, the handover of the set to itself: the
    // check of the retirement would meet the stuck member for ever.
    assert_eq!(
        evaluate(&view, &offer(&[], &[]), &POLICY),
        Decision::Order(Order::RunHandover {
            set: set(0, &[0, 1, 2]),
            target: vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(2)],
        })
    );
    // With the set whole, the retirement.
    view.observe_matchmaker(in_set(2, &first, true, &config));
    assert!(matches!(
        evaluate(&view, &offer(&[], &[3]), &POLICY),
        Decision::Order(Order::Retire { .. })
    ));
}

#[test]
fn the_view_counts_the_service_of_the_latest_generation_only() {
    let config = majority(&[1, 2, 3]);
    let mut view = View::new();
    assert_eq!(
        view.serving_for(MatchmakerGeneration(0)),
        None,
        "no report yet"
    );
    view.observe_matchmaker(in_set(3, &set(0, &[0, 1, 2]), false, &config));
    assert_eq!(
        view.serving_for(MatchmakerGeneration(0)),
        None,
        "an inactive report"
    );
    view.observe_matchmaker(in_set(9, &set(0, &[0, 1, 2]), true, &config));
    assert_eq!(
        view.serving_for(MatchmakerGeneration(0)),
        None,
        "a report of a non-member"
    );
    view.observe_matchmaker(in_set(0, &set(0, &[0, 1, 2]), true, &config));
    view.tick();
    view.tick();
    view.observe_matchmaker(in_set(1, &set(0, &[0, 1, 2]), true, &config));
    assert_eq!(
        view.serving_for(MatchmakerGeneration(0)),
        Some(2),
        "a later report keeps the first"
    );
    view.observe_matchmaker(in_set(4, &set(1, &[0, 1, 4]), true, &config));
    assert_eq!(
        view.serving_for(MatchmakerGeneration(1)),
        Some(0),
        "a later generation starts over"
    );
    assert_eq!(
        view.serving_for(MatchmakerGeneration(0)),
        None,
        "an older generation is forgotten"
    );
    view.tick();
    view.observe_matchmaker(in_set(2, &set(0, &[0, 1, 2]), true, &config));
    assert_eq!(
        view.serving_for(MatchmakerGeneration(1)),
        Some(1),
        "a late report of an older set"
    );
}

// ---- two leaders ----------------------------------------------------------

#[test]
fn item_m1_orders_the_finish_of_a_stopped_set_toward_its_own_target() {
    let config = majority(&[1, 2, 3]);
    let stopped = |id| MatchmakerFeedback {
        active: false,
        stopped: true,
        lost: false,
        ..matchmaker(id, &config)
    };
    // Every member still holds the stopped set: the controller finishes it
    // toward the set itself, since the stop names no target.
    let mut view = view_of(&config, &[], &[1, 2, 3]);
    for id in 0..3 {
        view.observe_matchmaker(stopped(id));
    }
    assert_eq!(
        decide(&view),
        Decision::Order(Order::RunHandover {
            set: set(0, &[0, 1, 2]),
            target: vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(2)],
        })
    );
    // Member 2 lost its store (it reports the set, inactive and not
    // stopped): a fresh spare takes its place, and the size stays.
    view.observe_matchmaker(MatchmakerFeedback {
        active: false,
        ..matchmaker(2, &config)
    });
    view.observe_matchmaker(MatchmakerFeedback {
        id: MatchmakerId(4),
        active: false,
        ..matchmaker(4, &config)
    });
    let spares = Spares {
        nodes: Vec::new(),
        waiting: Vec::new(),
        leaving: BTreeSet::new(),
        matchmakers_leaving: BTreeSet::new(),
        matchmakers: vec![MatchmakerId(4)],
    };
    assert_eq!(
        evaluate(&view, &spares, &POLICY),
        Decision::Order(Order::RunHandover {
            set: set(0, &[0, 1, 2]),
            target: vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(4)],
        })
    );
    // With no spare, the member stays in the target: a handover of the set
    // to itself gives it a new bootstrap.
    assert_eq!(
        decide(&view),
        Decision::Order(Order::RunHandover {
            set: set(0, &[0, 1, 2]),
            target: vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(2)],
        })
    );
}

#[test]
fn item_m1_needs_no_leader_and_no_node() {
    let config = majority(&[1, 2, 3]);
    // No leader stands: a stopped set refuses every campaign. The
    // controller runs the finish itself, whatever the nodes believe.
    let stopped = |id| MatchmakerFeedback {
        active: false,
        stopped: true,
        lost: false,
        ..matchmaker(id, &config)
    };
    let finish = Decision::Order(Order::RunHandover {
        set: set(0, &[0, 1, 2]),
        target: vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(2)],
    });
    let mut view = View::new();
    view.observe_node(follower(2, &config));
    view.observe_node(NodeFeedback {
        matchmakers: Some(MatchmakerGeneration(1)),
        ..follower(1, &config)
    });
    for id in 0..3 {
        view.observe_matchmaker(stopped(id));
    }
    assert_eq!(decide(&view), finish);
    // No node answers at all.
    let mut view = View::new();
    for id in 0..3 {
        view.observe_matchmaker(stopped(id));
    }
    assert_eq!(decide(&view), finish);
}

#[test]
fn item_m1_reads_no_stopped_set_of_an_older_generation_or_of_a_stale_feedback() {
    let config = majority(&[1, 2, 3]);
    // The set of generation 0 stopped, and generation 1 serves: item M1
    // finishes nothing, and item M3 tells the frozen member its successor.
    let next = MatchmakerSet::new(
        MatchmakerGeneration(1),
        vec![MatchmakerId(4), MatchmakerId(5), MatchmakerId(6)],
    );
    let mut view = view_of(&config, &[], &[1, 2, 3]);
    view.observe_matchmaker(MatchmakerFeedback {
        active: false,
        stopped: true,
        lost: false,
        ..matchmaker(0, &config)
    });
    for id in 4..7 {
        view.observe_matchmaker(MatchmakerFeedback {
            id: MatchmakerId(id),
            set: next.clone(),
            ..matchmaker(id, &config)
        });
    }
    assert_eq!(
        decide(&view),
        Decision::Order(Order::Publish {
            set: next,
            to: Learner::Matchmaker(MatchmakerId(0)),
        })
    );

    // A stale feedback of a stopped member.
    let mut view = View::new();
    view.observe_matchmaker(MatchmakerFeedback {
        active: false,
        stopped: true,
        lost: false,
        ..matchmaker(0, &config)
    });
    for _ in 0..=POLICY.max_age {
        view.tick();
    }
    view.observe_node(leader(&config, &[]));
    for id in 1..3 {
        view.observe_matchmaker(matchmaker(id, &config));
    }
    view.observe_node(follower(2, &config));
    view.observe_node(follower(3, &config));
    assert_eq!(decide(&view), Decision::Steady);
}

/// The view of #1841 (a later owner cannot bootstrap a chosen set again):
/// the set `{0, 1, 2}` of generation 0 stopped and recorded its successor
/// `{3, 4, 5}`, member 3 serves the successor, member 4 lost its store and
/// member 5 holds no bootstrap (it reports the set it knew, inactive). The
/// members of `serving` serve the successor too. Each beat repeats the
/// feedback, `beats` beats long.
fn unserved_view(serving: &[u64], beats: u64) -> View {
    let config = majority(&[1, 2, 3]);
    let next = set(1, &[3, 4, 5]);
    let mut view = View::new();
    for beat in 0..=beats {
        for id in 0..3 {
            view.observe_matchmaker(MatchmakerFeedback {
                active: false,
                successor: Some(next.clone()),
                ..matchmaker(id, &config)
            });
        }
        for id in [3].iter().chain(serving) {
            view.observe_matchmaker(MatchmakerFeedback {
                id: MatchmakerId(*id),
                set: next.clone(),
                ..matchmaker(*id, &config)
            });
        }
        if !serving.contains(&4) {
            view.observe_matchmaker(MatchmakerFeedback {
                id: MatchmakerId(4),
                active: false,
                lost: true,
                ..matchmaker(4, &config)
            });
        }
        if !serving.contains(&5) {
            view.observe_matchmaker(MatchmakerFeedback {
                id: MatchmakerId(5),
                active: false,
                ..matchmaker(5, &config)
            });
        }
        if beat < beats {
            view.tick();
        }
    }
    view
}

#[test]
fn item_m1b_hands_the_set_before_over_to_a_chosen_set_that_no_majority_serves() {
    let rebuild = Decision::Order(Order::RunHandover {
        set: set(0, &[0, 1, 2]),
        target: vec![MatchmakerId(3), MatchmakerId(4), MatchmakerId(5)],
    });
    // Once the set was known for the install wait, with no leader at all.
    assert_eq!(decide(&unserved_view(&[], POLICY.install_ticks)), rebuild);
    // Not before: the owner that chose the set may still publish it, and
    // item M3 tells a member that lags meanwhile.
    assert!(matches!(
        decide(&unserved_view(&[], POLICY.install_ticks - 1)),
        Decision::Order(Order::Publish { .. })
    ));
    // A majority serves: item M2 replaces the member that does not.
    assert_ne!(decide(&unserved_view(&[5], POLICY.install_ticks)), rebuild);

    // The majority may be one member that recorded the set and one that did
    // not learn it yet, or one that still serves the set before: the stop
    // freezes it.
    let config = majority(&[1, 2, 3]);
    let mut view = unserved_view(&[], POLICY.install_ticks);
    for active in [true, false] {
        for id in 0..3 {
            view.observe_matchmaker(MatchmakerFeedback {
                active: active && id == 0,
                lost: id == 2,
                stopped: !active && id == 0,
                successor: (id == 1).then(|| set(1, &[3, 4, 5])),
                ..matchmaker(id, &config)
            });
        }
        assert_eq!(decide(&view), rebuild);
    }
    // A lost store froze nothing that it still holds, and one frozen member
    // is no majority: the stop could never close.
    view.observe_matchmaker(MatchmakerFeedback {
        active: false,
        lost: true,
        stopped: true,
        ..matchmaker(0, &config)
    });
    assert_ne!(decide(&view), rebuild);
}

/// A member of the chosen set takes the bootstrap only if it runs and its
/// store is whole. With none, the item starts no handover, which would keep
/// the controller busy until it gives it up.
#[test]
fn item_m1b_needs_a_member_of_the_chosen_set_that_can_take_the_bootstrap() {
    let config = majority(&[1, 2, 3]);
    let mut view = unserved_view(&[], POLICY.install_ticks);
    view.observe_matchmaker(MatchmakerFeedback {
        id: MatchmakerId(5),
        active: false,
        lost: true,
        ..matchmaker(5, &config)
    });
    assert!(
        !matches!(decide(&view), Decision::Order(Order::RunHandover { .. })),
        "a lost store takes no bootstrap"
    );
}

#[test]
fn item_m1b_needs_a_fresh_member_of_the_set_before_that_stopped() {
    let config = majority(&[1, 2, 3]);
    let next = set(1, &[3, 4, 5]);
    let mut view = View::new();
    for beat in 0..=POLICY.install_ticks {
        // The set before reported once, then aged: no frozen member is
        // left to rebuild the bootstrap from.
        if beat == 0 {
            for id in 0..3 {
                view.observe_matchmaker(MatchmakerFeedback {
                    active: false,
                    successor: Some(next.clone()),
                    ..matchmaker(id, &config)
                });
            }
        }
        view.observe_matchmaker(MatchmakerFeedback {
            id: MatchmakerId(3),
            set: next.clone(),
            ..matchmaker(3, &config)
        });
        view.tick();
    }
    assert!(
        !matches!(decide(&view), Decision::Order(Order::RunHandover { .. })),
        "no handover without a fresh frozen member of the set before"
    );
}

#[test]
fn the_leader_with_the_lower_ballot_is_ignored() {
    let config = majority(&[1, 2, 3]);
    let mut view = view_of(&config, &[], &[1, 2, 3]);
    let stale = NodeFeedback {
        id: NodeId(2),
        ballot: ballot(1, 2),
        ..leader(&config, &[(3, 9)])
    };
    view.observe_node(stale);
    assert_eq!(
        decide(&view),
        Decision::Steady,
        "node 1 leads at the higher ballot and misses no member"
    );
}

// ---- rule 4 ---------------------------------------------------------------

#[test]
fn rule_4_holds_without_a_fresh_phase1_quorum_on_a_majority() {
    let config = majority(&[1, 2, 3]);
    let view = view_of(&config, &[(2, 9), (3, 9)], &[1]);
    assert_eq!(decide(&view), lost(&config, &[2, 3]));
    let view = view_of(&config, &[(3, 9)], &[1, 2]);
    assert_ne!(decide(&view).kind(), Kind::Phase1Lost);
}

#[test]
fn rule_4_holds_without_a_fresh_member_in_a_column_of_a_grid() {
    // Phase 1 on the full grid needs one member of each column.
    let config = grid();
    let view = view_of(&config, &[], &[1, 3]);
    assert_eq!(
        decide(&view),
        lost(&config, &[2, 4]),
        "column {{2, 4}} has no fresh member"
    );
    let view = view_of(&config, &[], &[1, 2]);
    assert_eq!(
        decide(&view),
        Decision::Steady,
        "a full row is a Phase-1 quorum"
    );
}

// ---- rule 5 ---------------------------------------------------------------

#[test]
fn rule_5_a_lost_column_alone_does_not_hold() {
    // On the full grid one silent member blocks its column; Phase 1 still
    // holds, so the controller goes on to the silent member.
    let config = grid();
    let view = view_of(&config, &[(4, 2)], &[1, 2, 3]);
    assert_eq!(
        decide(&view),
        Decision::Hold(HoldReason::NoSpare { node: NodeId(4) })
    );
}

// ---- rule 6 ---------------------------------------------------------------

fn with_floor(view: &mut View, config: &AcceptorConfig, floor: Ballot) {
    let mut leader = leader(config, &[]);
    leader.leading.as_mut().expect("a leader").gc_effective = Some(floor);
    view.observe_node(leader);
}

/// Node `id` outside `config`, which reports the floor it may retire at
/// once the matchmakers check it.
fn outside(id: u64, config: &AcceptorConfig, unchecked: Option<Ballot>) -> NodeFeedback {
    NodeFeedback {
        retirement_unchecked: unchecked,
        ..follower(id, config)
    }
}

#[test]
fn rule_6_orders_the_retirement_of_a_node_outside_at_the_effective_floor() {
    let config = majority(&[1, 2, 3]);
    let mut view = view_of(&config, &[], &[1, 2, 3]);
    with_floor(&mut view, &config, LEADS);
    view.observe_node(outside(4, &config, Some(LEADS)));
    assert_eq!(
        decide(&view),
        Decision::Order(Order::Retire {
            node: NodeId(4),
            watermark: LEADS,
        })
    );
}

#[test]
fn rule_6_orders_a_new_check_of_a_node_checked_on_an_earlier_floor() {
    // The matchmakers checked node 4 on an earlier floor, and a new
    // leadership moved its belief to the floor in force before it retired:
    // its durable mark is checked, but it waits for a check at this floor.
    let config = majority(&[1, 2, 3]);
    let mut view = view_of(&config, &[], &[1, 2, 3]);
    with_floor(&mut view, &config, LEADS);
    view.observe_node(NodeFeedback {
        retire_mark: RetireMark { checked: true },
        ..outside(4, &config, Some(LEADS))
    });
    assert_eq!(
        decide(&view),
        Decision::Order(Order::Retire {
            node: NodeId(4),
            watermark: LEADS,
        }),
        "a check on an earlier floor does not let the node retire at this one"
    );
}

#[test]
fn rule_6_orders_nothing_without_an_effective_floor_or_on_another_floor() {
    let config = majority(&[1, 2, 3]);
    let unchecked = Some(LEADS);
    // No effective floor.
    let mut view = view_of(&config, &[], &[1, 2, 3]);
    view.observe_node(outside(4, &config, unchecked));
    assert_eq!(decide(&view), Decision::Steady);
    // The node heard another floor.
    let mut view = view_of(&config, &[], &[1, 2, 3]);
    with_floor(&mut view, &config, ballot(6, 1));
    view.observe_node(outside(4, &config, unchecked));
    assert_eq!(decide(&view), Decision::Steady);
    // The node is checked at the floor already: its driver reads
    // `may_retire`.
    let mut view = view_of(&config, &[], &[1, 2, 3]);
    with_floor(&mut view, &config, LEADS);
    view.observe_node(NodeFeedback {
        retire_mark: RetireMark { checked: true },
        ..outside(4, &config, None)
    });
    assert_eq!(decide(&view), Decision::Steady);
    // The node is stale.
    let mut view = View::new();
    view.observe_node(outside(4, &config, unchecked));
    for _ in 0..=POLICY.max_age {
        view.tick();
    }
    let fresh = view_of(&config, &[], &[1, 2, 3]);
    for aged in fresh.nodes().values() {
        view.observe_node(aged.feedback.clone());
    }
    for aged in fresh.matchmakers().values() {
        view.observe_matchmaker(aged.feedback.clone());
    }
    with_floor(&mut view, &config, LEADS);
    assert_eq!(decide(&view), Decision::Steady);
}

/// The view of [`silent_three`] with the floor [`LEADS`] effective and node
/// 5 outside, waiting for the matchmakers' check at that floor: a check
/// that never ends while a matchmaker of the set does not answer.
fn silent_three_and_unchecked(spares: &[u64]) -> (AcceptorConfig, View) {
    let (config, mut view) = silent_three(spares);
    relead(&mut view, &config, |leading| {
        leading.gc_effective = Some(LEADS);
    });
    view.observe_node(outside(5, &config, Some(LEADS)));
    (config, view)
}

#[test]
fn rule_6_yields_to_the_replacement_of_a_silent_member() {
    // A check that never ends keeps rule 6 true in each round; rule 14
    // still replaces the silent member.
    let (_, view) = silent_three_and_unchecked(&[4]);
    assert_eq!(
        evaluate(&view, &nodes(&[spare(4)]), &POLICY),
        reconfigure_to(majority(&[1, 2, 4])),
        "a replacement does not wait for a retirement"
    );
}

#[test]
fn rule_6_takes_the_place_of_a_hold_of_rules_7_to_13() {
    let retire = Decision::Order(Order::Retire {
        node: NodeId(5),
        watermark: LEADS,
    });
    // Rule 10: no spare can replace the silent member.
    let (_, view) = silent_three_and_unchecked(&[]);
    assert_eq!(evaluate(&view, &nodes(&[]), &POLICY), retire);
    // Rule 8: the leadership is not settled.
    let (config, mut view) = silent_three_and_unchecked(&[4]);
    relead(&mut view, &config, |leading| {
        leading.gc_effective = Some(LEADS);
        leading.settled = false;
    });
    assert_eq!(evaluate(&view, &nodes(&[spare(4)]), &POLICY), retire);
}

// ---- rule 7 ---------------------------------------------------------------

#[test]
fn rule_7_is_steady_while_no_member_is_silent_on_two_witnesses() {
    let config = majority(&[1, 2, 3]);
    // The leader missed node 3 once: under the threshold.
    let view = view_of(&config, &[(3, 1)], &[1, 2]);
    assert_eq!(decide(&view), Decision::Steady);
    // The leader missed node 3 twice, but node 3 reports: one witness.
    let view = view_of(&config, &[(3, 2)], &[1, 2, 3]);
    assert_eq!(decide(&view), Decision::Steady);
}

#[test]
fn rule_7_names_a_member_silent_on_both_witnesses() {
    let config = majority(&[1, 2, 3]);
    let view = view_of(&config, &[(3, 2)], &[1, 2]);
    assert_eq!(
        decide(&view),
        Decision::Hold(HoldReason::NoSpare { node: NodeId(3) })
    );
    let config = majority(&[1, 2, 3, 4, 5]);
    let view = view_of(&config, &[(5, 4), (4, 3)], &[1, 2, 3]);
    assert_eq!(
        decide(&view),
        Decision::Hold(HoldReason::NoSpare { node: NodeId(4) }),
        "the lowest silent member first"
    );
}

#[test]
fn rule_7_names_a_member_whose_store_is_lost_at_once_and_first() {
    let config = majority(&[1, 2, 3, 4, 5]);
    // Node 5 answered that its store is lost: silent at once, with no
    // missed window, and before node 4, which the leader missed.
    let mut view = view_of(&config, &[(4, 3)], &[1, 2, 3]);
    view.observe_lost(NodeId(5));
    assert_eq!(
        decide(&view),
        Decision::Hold(HoldReason::NoSpare { node: NodeId(5) }),
        "a lost member first"
    );
    view.observe_node(follower(6, &config));
    assert_eq!(
        evaluate(&view, &nodes(&[spare(6)]), &POLICY),
        reconfigure_to(majority(&[1, 2, 3, 4, 6])),
        "the spare replaces the lost member, not the member that may restart"
    );
    // A stale answer counts no more, and a feedback of the node replaces
    // it.
    let mut stale = View::new();
    stale.observe_lost(NodeId(5));
    for _ in 0..=POLICY.max_age {
        stale.tick();
    }
    stale.observe_node(leader(&config, &[]));
    for id in 2..=4 {
        stale.observe_node(follower(id, &config));
    }
    for id in 0..3 {
        stale.observe_matchmaker(matchmaker(id, &config));
    }
    assert_eq!(decide(&stale), Decision::Steady);
    let mut back = view_of(&config, &[], &[1, 2, 3, 4]);
    back.observe_lost(NodeId(5));
    back.observe_node(follower(5, &config));
    assert_eq!(decide(&back), Decision::Steady);
}

// ---- rules 8 to 14 ---------------------------------------------------------

fn spare(id: u64) -> NodeId {
    NodeId(id)
}

/// The view of [`view_of`] on a majority `{1, 2, 3}` where node 3 is silent
/// on both witnesses, with the fresh spares `spares` running the journal.
fn silent_three(spares: &[u64]) -> (AcceptorConfig, View) {
    let config = majority(&[1, 2, 3]);
    let mut view = view_of(&config, &[(3, 2)], &[1, 2]);
    for &id in spares {
        view.observe_node(follower(id, &config));
    }
    (config, view)
}

fn reconfigure_to(config: AcceptorConfig) -> Decision {
    Decision::Order(Order::Configure {
        leader: NodeId(1),
        ballot: LEADS,
        since: SINCE,
        config,
    })
}

fn relead(view: &mut View, config: &AcceptorConfig, edit: impl FnOnce(&mut LeaderFeedback)) {
    let mut leader = leader(config, &[(3, 2)]);
    edit(leader.leading.as_mut().expect("a leader"));
    view.observe_node(leader);
}

#[test]
fn rule_8_holds_while_the_leadership_is_not_settled() {
    let (config, mut view) = silent_three(&[4]);
    relead(&mut view, &config, |leading| leading.settled = false);
    assert_eq!(
        evaluate(&view, &nodes(&[spare(4)]), &POLICY),
        Decision::Hold(HoldReason::Unsettled)
    );
}

#[test]
fn rule_8_and_9_do_not_hold_without_a_silent_member() {
    let config = majority(&[1, 2, 3]);
    let mut view = view_of(&config, &[], &[1, 2, 3]);
    let mut leader = leader(&config, &[]);
    let leading = leader.leading.as_mut().expect("a leader");
    leading.settled = false;
    leading.prior = vec![majority(&[1, 2, 4])];
    view.observe_node(leader);
    assert_eq!(
        evaluate(&view, &nodes(&[spare(4)]), &POLICY),
        Decision::Steady
    );
}

#[test]
fn rule_9_holds_while_a_prior_configuration_is_in_force() {
    let (config, mut view) = silent_three(&[4]);
    relead(&mut view, &config, |leading| {
        leading.prior = vec![majority(&[1, 2, 5])];
    });
    assert_eq!(
        evaluate(&view, &nodes(&[spare(4)]), &POLICY),
        Decision::Hold(HoldReason::GcNotEffective {
            prior: vec![majority(&[1, 2, 5])],
            missing: ids(&[5]),
        })
    );
}

#[test]
fn rule_10_holds_without_a_spare_that_can_replace() {
    let no_spare = Decision::Hold(HoldReason::NoSpare { node: NodeId(3) });
    let (_, view) = silent_three(&[4]);
    assert_eq!(evaluate(&view, &nodes(&[]), &POLICY), no_spare, "no spare");
    assert_eq!(
        evaluate(&view, &nodes(&[spare(2)]), &POLICY),
        no_spare,
        "a member is no spare"
    );
    assert_eq!(
        evaluate(&view, &nodes(&[spare(3)]), &POLICY),
        no_spare,
        "the silent member is no spare of itself"
    );
    assert_eq!(
        evaluate(&view, &nodes(&[spare(5)]), &POLICY),
        no_spare,
        "a spare with no feedback does not run the journal"
    );
    // A spare whose feedback is stale.
    let (config, view) = silent_three(&[]);
    let mut stale = View::new();
    stale.observe_node(follower(4, &config));
    for _ in 0..=POLICY.max_age {
        stale.tick();
    }
    for aged in view.nodes().values() {
        stale.observe_node(aged.feedback.clone());
    }
    for aged in view.matchmakers().values() {
        stale.observe_matchmaker(aged.feedback.clone());
    }
    assert_eq!(
        evaluate(&stale, &nodes(&[spare(4)]), &POLICY),
        no_spare,
        "stale"
    );
    // A retired spare.
    let (config, mut view) = silent_three(&[]);
    view.observe_node(NodeFeedback {
        retire_mark: RetireMark { checked: true },
        ..follower(4, &config)
    });
    assert_eq!(
        evaluate(&view, &nodes(&[spare(4)]), &POLICY),
        no_spare,
        "retired"
    );
}

#[test]
fn rule_11_holds_when_a_role_cannot_address_the_spare() {
    let not_admitted = Decision::Hold(HoldReason::SpareNotAdmitted { node: NodeId(3) });
    // The leader's pool.
    let (config, mut view) = silent_three(&[8]);
    assert_eq!(
        evaluate(&view, &nodes(&[spare(8)]), &POLICY),
        not_admitted,
        "leader"
    );
    // A fresh member's pool.
    view.observe_node(follower(4, &config));
    view.observe_node(NodeFeedback {
        pool: ids(&[1, 2, 3]),
        ..follower(2, &config)
    });
    assert_eq!(
        evaluate(&view, &nodes(&[spare(4)]), &POLICY),
        not_admitted,
        "member"
    );
}

#[test]
fn rule_11_reads_no_pool_of_a_fresh_node_outside_the_configuration() {
    // Node 9 is fresh and outside `C`, and its pool lacks spare 4. It sends
    // no `Prepare` and no `Accept` to the spare, so its pool does not count.
    let (config, mut view) = silent_three(&[4]);
    view.observe_node(follower(4, &config));
    view.observe_node(NodeFeedback {
        pool: ids(&[1, 2, 3]),
        ..follower(9, &config)
    });
    assert_eq!(
        evaluate(&view, &nodes(&[spare(4)]), &POLICY),
        reconfigure_to(majority(&[1, 2, 4]))
    );
}

#[test]
fn rule_11_takes_the_first_spare_that_every_role_can_address() {
    let (_, view) = silent_three(&[8, 5, 4]);
    assert_eq!(
        evaluate(&view, &nodes(&[spare(8), spare(5), spare(4)]), &POLICY),
        reconfigure_to(majority(&[1, 2, 5])),
        "8 is outside the leader's pool; 5 comes before 4 in the caller's list"
    );
}

#[test]
fn rule_13_holds_when_a_column_of_the_new_grid_has_no_fresh_quorum() {
    // Full columns {1, 3} and {2, 4}. Node 4 is silent; node 3 sent no
    // fresh feedback but the leader did not miss it. Phase 1 of the grid
    // holds on the row {1, 2}. With spare 5 the grid is {1, 2, 3, 5}, and
    // its column {1, 3} has no fresh quorum.
    let config = grid();
    let mut view = view_of(&config, &[(4, 2)], &[1, 2]);
    view.observe_node(follower(5, &config));
    assert_eq!(
        evaluate(&view, &nodes(&[spare(5)]), &POLICY),
        Decision::Hold(HoldReason::NewConfigurationLost { node: NodeId(4) })
    );
}

#[test]
fn rule_14_replaces_the_silent_member_of_a_grid() {
    let config = grid();
    let mut view = view_of(&config, &[(4, 2)], &[1, 2, 3]);
    view.observe_node(follower(5, &config));
    assert_eq!(
        evaluate(&view, &nodes(&[spare(5)]), &POLICY),
        reconfigure_to(AcceptorConfig::new(
            ids(&[1, 2, 3, 5]),
            QuorumSystem::grid(2, 2)
        ))
    );
}

/// Three rows of three, rows `{1, 2, 3}`, `{4, 5, 6}` and `{7, 8, 9}`, with
/// `f = 2`: node 1 leads, and nodes 5 and 9 are silent.
fn two_silent_of_a_grid() -> (AcceptorConfig, View) {
    let config = AcceptorConfig::new((1..=9).map(NodeId).collect(), QuorumSystem::grid(3, 3))
        .try_with_failures(2)
        .expect("a grid of 3 x 3 tolerates two failures");
    let mut view = view_of(&config, &[(5, 2), (9, 2)], &[]);
    let leader = NodeFeedback {
        pool: (1..=12).map(NodeId).collect(),
        ..leader(&config, &[(5, 2), (9, 2)])
    };
    view.observe_node(leader);
    for id in [2, 3, 4, 6, 7, 8] {
        view.observe_node(joiner(id, &config, &[]));
    }
    (config, view)
}

/// The feedback of node `id` of `config`, whose pool holds nodes 1 to 12
/// but `unknown`.
fn joiner(id: u64, config: &AcceptorConfig, unknown: &[u64]) -> NodeFeedback {
    NodeFeedback {
        pool: (1..=12)
            .filter(|node| !unknown.contains(node))
            .map(NodeId)
            .collect(),
        ..follower(id, config)
    }
}

/// `config` of [`two_silent_of_a_grid`] with `spares` in place of nodes 5
/// and 9.
fn healed_grid(config: &AcceptorConfig, spares: [u64; 2]) -> AcceptorConfig {
    let members = [1, 2, 3, 4, 6, 7, 8].into_iter().chain(spares);
    AcceptorConfig::new(members.map(NodeId).collect(), config.quorum_system())
        .try_with_failures(config.failures())
        .expect("the size stays")
}

#[test]
fn rule_12_replaces_every_silent_member_of_a_grid_in_one_move() {
    // With one of them left, a column of the new grid would miss a member.
    let (config, mut view) = two_silent_of_a_grid();
    for id in [10, 11, 12] {
        view.observe_node(joiner(id, &config, &[]));
    }
    assert_eq!(
        evaluate(&view, &nodes(&[spare(12), spare(10), spare(11)]), &POLICY),
        reconfigure_to(healed_grid(&config, [10, 12])),
        "the first two spares of the caller"
    );
}

#[test]
fn rule_12_holds_when_a_grid_has_fewer_spares_than_silent_members() {
    let (config, mut view) = two_silent_of_a_grid();
    view.observe_node(joiner(10, &config, &[]));
    assert_eq!(
        evaluate(&view, &nodes(&[spare(10), spare(11)]), &POLICY),
        Decision::Hold(HoldReason::NoSpare { node: NodeId(9) }),
        "spare 11 sent no feedback, and node 5 takes spare 10"
    );
}

#[test]
fn rule_12_takes_spares_that_know_each_other() {
    // Each one would drop the messages of a node outside its own pool.
    for (unknown_to_10, unknown_to_11) in [(&[11][..], &[][..]), (&[], &[10])] {
        let (config, mut view) = two_silent_of_a_grid();
        view.observe_node(joiner(10, &config, unknown_to_10));
        view.observe_node(joiner(11, &config, unknown_to_11));
        assert_eq!(
            evaluate(&view, &nodes(&[spare(10), spare(11)]), &POLICY),
            Decision::Hold(HoldReason::SpareNotAdmitted { node: NodeId(5) })
        );
        view.observe_node(joiner(12, &config, &[]));
        assert_eq!(
            evaluate(&view, &nodes(&[spare(10), spare(11), spare(12)]), &POLICY),
            reconfigure_to(healed_grid(&config, [10, 12]))
        );
    }
}

#[test]
fn rule_12_takes_spares_that_know_no_member_that_leaves() {
    // A swap of one keeps the other silent member, which the spares do not
    // know; the swap of both keeps neither.
    let (config, mut view) = two_silent_of_a_grid();
    for id in [10, 11] {
        view.observe_node(joiner(id, &config, &[5, 9]));
    }
    assert_eq!(
        evaluate(&view, &nodes(&[spare(10), spare(11)]), &POLICY),
        reconfigure_to(healed_grid(&config, [10, 11]))
    );
    assert_eq!(
        evaluate(&view, &nodes(&[spare(10)]), &POLICY),
        Decision::Hold(HoldReason::NoSpare { node: NodeId(9) }),
        "one spare more heals the grid, not another pool"
    );
}

#[test]
fn rule_12_finds_the_spares_that_fit_behind_one_that_does_not() {
    // Spare 10 comes first and knows no other spare; 11 and 12 fit.
    let (config, mut view) = two_silent_of_a_grid();
    view.observe_node(joiner(10, &config, &[11, 12]));
    for id in [11, 12] {
        view.observe_node(joiner(id, &config, &[]));
    }
    assert_eq!(
        evaluate(&view, &nodes(&[spare(10), spare(11), spare(12)]), &POLICY),
        reconfigure_to(healed_grid(&config, [11, 12]))
    );
}

#[test]
fn rule_12_replaces_two_members_of_a_majority_that_the_spares_do_not_know() {
    // A swap of one keeps a silent member that the spare does not know, so
    // rule 11 admits none; the move of both keeps neither.
    let config = AcceptorConfig::new((1..=5).map(NodeId).collect(), QuorumSystem::Majority);
    let mut view = view_of(&config, &[(4, 2), (5, 2)], &[]);
    view.observe_node(NodeFeedback {
        pool: (1..=12).map(NodeId).collect(),
        ..leader(&config, &[(4, 2), (5, 2)])
    });
    for id in [2, 3] {
        view.observe_node(joiner(id, &config, &[]));
    }
    for id in [10, 11] {
        view.observe_node(joiner(id, &config, &[4, 5]));
    }
    let healed = [1, 2, 3, 10, 11].map(NodeId).to_vec();
    assert_eq!(
        evaluate(&view, &nodes(&[spare(10), spare(11)]), &POLICY),
        reconfigure_to(AcceptorConfig::new(healed, QuorumSystem::Majority))
    );
}

#[test]
fn rule_13_judges_the_swap_of_every_silent_member() {
    // Node 7 sent no fresh feedback, but the leader did not miss it: its
    // column has no fresh quorum in any new grid.
    let (config, _) = two_silent_of_a_grid();
    let mut view = view_of(&config, &[(5, 2), (9, 2)], &[]);
    for id in [2, 3, 4, 6, 8, 10, 11] {
        view.observe_node(joiner(id, &config, &[]));
    }
    view.observe_node(NodeFeedback {
        pool: (1..=12).map(NodeId).collect(),
        ..leader(&config, &[(5, 2), (9, 2)])
    });
    assert_eq!(
        evaluate(&view, &nodes(&[spare(10), spare(11)]), &POLICY),
        Decision::Hold(HoldReason::NewConfigurationLost { node: NodeId(5) })
    );
}

#[test]
fn rule_14_keeps_the_counts_of_proxy_leaders_and_replicas() {
    let config = majority(&[1, 2, 3]).with_counts(2, 3);
    let mut view = view_of(&config, &[(3, 2)], &[1, 2]);
    view.observe_node(follower(4, &config));
    assert_eq!(
        evaluate(&view, &nodes(&[spare(4)]), &POLICY),
        reconfigure_to(majority(&[1, 2, 4]).with_counts(2, 3))
    );
}

#[test]
fn rule_14_names_the_leadership_that_the_view_saw() {
    let (_, view) = silent_three(&[4]);
    let Decision::Order(Order::Configure {
        leader,
        ballot,
        since,
        config,
    }) = evaluate(&view, &nodes(&[spare(4)]), &POLICY)
    else {
        panic!("an order to reconfigure");
    };
    assert_eq!((leader, ballot, since), (NodeId(1), LEADS, SINCE));
    assert!(!config.contains(NodeId(3)), "the silent member leaves");
    assert!(config.contains(NodeId(4)), "the spare joins");
}

#[test]
#[should_panic(expected = "a member is silent for one window at least")]
fn a_policy_with_no_silent_window_is_refused() {
    let _ = evaluate(
        &View::new(),
        &Spares::default(),
        &Policy {
            max_age: 1,
            silent_windows: 0,
            install_ticks: 1,
        },
    );
}

// ---- a grid needs every column whole ----------------------------------------

#[test]
fn rule_13_holds_when_another_member_of_the_new_grid_is_not_fresh() {
    // The grid of 2 x 2 on nodes 1 to 4: columns {1, 3} and {2, 4}. Node 4
    // is silent, and node 3 sent no fresh feedback. The fresh nodes 1 and 2
    // still hold a Phase-1 quorum. Spare 5 takes the place of node 4, but
    // the column {1, 3} of the new grid holds node 3: no Phase-2 quorum of
    // that column is fresh.
    let config = grid();
    let mut view = view_of(&config, &[(4, 2)], &[1, 2]);
    view.observe_node(NodeFeedback {
        pool: ids(&[1, 2, 3, 4, 5]),
        ..follower(5, &config)
    });
    assert_eq!(
        evaluate(&view, &nodes(&[spare(5)]), &POLICY),
        Decision::Hold(HoldReason::NewConfigurationLost { node: NodeId(4) })
    );
}

#[test]
fn rule_6_never_retires_a_spare_of_the_caller() {
    // Node 4 runs the journal outside `{1, 2, 3}`, and the leader made a
    // floor effective: without the spare list, rule 6 retires it.
    let config = majority(&[1, 2, 3]);
    let floor = ballot(4, 1);
    let mut view = view_of(&config, &[], &[1, 2, 3]);
    with_floor(&mut view, &config, floor);
    view.observe_node(outside(4, &config, Some(floor)));
    assert_eq!(
        evaluate(&view, &nodes(&[]), &POLICY),
        Decision::Order(Order::Retire {
            node: NodeId(4),
            watermark: floor,
        })
    );
    assert_eq!(
        evaluate(&view, &nodes(&[spare(4)]), &POLICY),
        Decision::Steady,
        "a spare that the caller offers stays"
    );
    let waiting = Spares {
        nodes: Vec::new(),
        waiting: vec![spare(4)],
        leaving: BTreeSet::new(),
        matchmakers_leaving: BTreeSet::new(),
        matchmakers: Vec::new(),
    };
    assert_eq!(
        evaluate(&view, &waiting, &POLICY),
        Decision::Steady,
        "a spare that waits for its scrub stays too"
    );
}

#[test]
fn rule_11_holds_when_the_spare_would_not_vote_for_the_leader() {
    // A node drops a `Prepare` or an `Accept` from outside its own pool. On
    // the full grid of 2 x 2, the new column {2, 5} needs spare 5, so a
    // spare whose pool lacks the leader would stall it.
    let config = grid();
    let mut view = view_of(&config, &[(4, 2)], &[1, 2, 3]);
    view.observe_node(NodeFeedback {
        pool: ids(&[5]),
        ..follower(5, &config)
    });
    assert_eq!(
        evaluate(&view, &nodes(&[spare(5)]), &POLICY),
        Decision::Hold(HoldReason::SpareNotAdmitted { node: NodeId(4) })
    );
    view.observe_node(NodeFeedback {
        pool: ids(&[1, 2, 3, 5]),
        ..follower(5, &config)
    });
    assert_eq!(
        evaluate(&view, &nodes(&[spare(5)]), &POLICY),
        reconfigure_to(AcceptorConfig::new(
            ids(&[1, 2, 3, 5]),
            QuorumSystem::grid(2, 2)
        )),
        "the pool of the spare needs the leader and the members that stay, not the silent one"
    );
}

#[test]
fn rules_10_to_13_replace_a_higher_silent_member_when_the_lowest_has_no_spare() {
    // A majority of five. Nodes 2 and 3 are silent; the one spare, 6, has
    // no node 3 in its pool. So it would not vote with node 3 in place of
    // node 2 (rule 11), but it can take the place of node 3.
    let config = majority(&[1, 2, 3, 4, 5]);
    let mut view = view_of(&config, &[(2, 2), (3, 2)], &[1, 4, 5]);
    view.observe_node(NodeFeedback {
        pool: ids(&[1, 2, 4, 5, 6]),
        ..follower(6, &config)
    });
    assert_eq!(
        evaluate(&view, &nodes(&[]), &POLICY),
        Decision::Hold(HoldReason::NoSpare { node: NodeId(2) }),
        "with no spare, the hold names the lowest silent member"
    );
    assert_eq!(
        evaluate(&view, &nodes(&[spare(6)]), &POLICY),
        reconfigure_to(majority(&[1, 2, 4, 5, 6]))
    );
}

// ---- item M3 --------------------------------------------------------------

/// The set of generation 1 with the members `{0, 1, 2}`.
fn second_set() -> MatchmakerSet {
    MatchmakerSet::new(
        MatchmakerGeneration(1),
        vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(2)],
    )
}

/// A view where node 1 leads `config`, matchmakers 0 and 1 serve the set
/// of generation 1, and matchmaker 2 reports `lagging`.
fn lagging_view(config: &AcceptorConfig, lagging: MatchmakerFeedback) -> View {
    let mut view = view_of(config, &[], &[1, 2, 3]);
    for id in 0..2 {
        view.observe_matchmaker(MatchmakerFeedback {
            set: second_set(),
            ..matchmaker(id, config)
        });
    }
    view.observe_matchmaker(lagging);
    view
}

fn publish_to(matchmaker: u64) -> Decision {
    Decision::Order(Order::Publish {
        set: second_set(),
        to: Learner::Matchmaker(MatchmakerId(matchmaker)),
    })
}

#[test]
fn item_m3_tells_a_member_that_missed_the_publication() {
    let config = majority(&[1, 2, 3]);
    // Matchmaker 2 froze generation 0 and never heard the successor.
    let view = lagging_view(
        &config,
        MatchmakerFeedback {
            active: false,
            stopped: true,
            lost: false,
            ..matchmaker(2, &config)
        },
    );
    assert_eq!(decide(&view), publish_to(2));
    // It holds the bootstrap of generation 1, and was never told.
    let view = lagging_view(
        &config,
        MatchmakerFeedback {
            set: second_set(),
            active: false,
            ..matchmaker(2, &config)
        },
    );
    assert_eq!(decide(&view), publish_to(2));
}

#[test]
fn item_m3_tells_a_node_that_believes_an_older_set() {
    let config = majority(&[1, 2, 3]);
    // Every matchmaker serves generation 1, and the leader still believes
    // generation 0: a steady leader meets no refusal that names the set in
    // force (#1762 (a leader never learns the set another node finished)).
    let mut view = view_of(&config, &[], &[1, 2, 3]);
    for id in 0..3 {
        view.observe_matchmaker(MatchmakerFeedback {
            set: second_set(),
            ..matchmaker(id, &config)
        });
    }
    let mut lead = leader(&config, &[]);
    lead.matchmakers = Some(MatchmakerGeneration(0));
    view.observe_node(lead);
    assert_eq!(
        decide(&view),
        Decision::Order(Order::Publish {
            set: second_set(),
            to: Learner::Node(NodeId(1)),
        })
    );
    // A matchmaker that missed it goes first.
    view.observe_matchmaker(MatchmakerFeedback {
        set: second_set(),
        active: false,
        ..matchmaker(2, &config)
    });
    assert_eq!(decide(&view), publish_to(2));
    // A node that believes the set, or reports no belief, is told nothing.
    view.observe_matchmaker(MatchmakerFeedback {
        set: second_set(),
        ..matchmaker(2, &config)
    });
    let mut lead = leader(&config, &[]);
    lead.matchmakers = Some(MatchmakerGeneration(1));
    view.observe_node(lead);
    assert_eq!(decide(&view), Decision::Steady);
}

#[test]
fn item_m3_tells_nothing_to_a_member_that_serves_or_to_a_set_never_published() {
    let config = majority(&[1, 2, 3]);
    let view = lagging_view(
        &config,
        MatchmakerFeedback {
            set: second_set(),
            ..matchmaker(2, &config)
        },
    );
    assert_eq!(decide(&view), Decision::Steady);
    // An inactive member of generation 0 that keeps no stopped target: its
    // store was lost, and generation 0 was never published.
    let mut view = view_of(&config, &[], &[1, 2, 3]);
    view.observe_matchmaker(MatchmakerFeedback {
        active: false,
        ..matchmaker(2, &config)
    });
    assert_eq!(decide(&view), Decision::Steady);
    // A stale feedback of a lagging member.
    let mut view = View::new();
    view.observe_matchmaker(MatchmakerFeedback {
        active: false,
        ..matchmaker(2, &config)
    });
    for _ in 0..=POLICY.max_age {
        view.tick();
    }
    view.observe_node(leader(&config, &[]));
    view.observe_node(follower(2, &config));
    view.observe_node(follower(3, &config));
    for id in 0..2 {
        view.observe_matchmaker(MatchmakerFeedback {
            set: second_set(),
            ..matchmaker(id, &config)
        });
    }
    assert_eq!(decide(&view), Decision::Steady);
}

#[test]
fn item_m3_takes_the_place_of_a_hold_never_of_an_order() {
    let lagging = |config: &AcceptorConfig| MatchmakerFeedback {
        set: second_set(),
        active: false,
        ..matchmaker(2, config)
    };
    // Rule 14 replaces the silent member: the replacement goes first.
    let (config, mut view) = silent_three(&[4]);
    for id in 0..2 {
        view.observe_matchmaker(MatchmakerFeedback {
            set: second_set(),
            ..matchmaker(id, &config)
        });
    }
    view.observe_matchmaker(lagging(&config));
    assert_eq!(
        evaluate(&view, &nodes(&[spare(4)]), &POLICY),
        reconfigure_to(majority(&[1, 2, 4]))
    );
    // Rule 10 holds: no spare can replace it, so the member is told.
    assert_eq!(evaluate(&view, &nodes(&[]), &POLICY), publish_to(2));
}

#[test]
fn item_m3_tells_a_member_two_generations_behind_at_each_evaluation() {
    let config = majority(&[1, 2, 3]);
    let third = MatchmakerSet::new(
        MatchmakerGeneration(2),
        vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(2)],
    );
    let mut view = view_of(&config, &[], &[1, 2, 3]);
    for id in 0..2 {
        view.observe_matchmaker(MatchmakerFeedback {
            set: third.clone(),
            ..matchmaker(id, &config)
        });
    }
    // Matchmaker 2 still serves generation 0: it missed two publications.
    view.observe_matchmaker(matchmaker(2, &config));
    let told = Decision::Order(Order::Publish {
        set: third.clone(),
        to: Learner::Matchmaker(MatchmakerId(2)),
    });
    assert_eq!(decide(&view), told);
    // A member that cannot activate (it lost its store) is told again at
    // each evaluation, while its feedback is fresh (L26).
    view.tick();
    assert_eq!(decide(&view), told);
}

#[test]
fn item_m3_tells_an_old_member_with_no_successor_even_with_no_leader() {
    let config = majority(&[1, 2, 3]);
    // The set {3, 4, 5} of generation 1 serves; matchmaker 0 froze the set
    // of generation 0 and never heard the successor, so it refuses every
    // campaign with no successor to name. No leader stands: the lowest
    // fresh node relays the set.
    let next = MatchmakerSet::new(
        MatchmakerGeneration(1),
        vec![MatchmakerId(3), MatchmakerId(4), MatchmakerId(5)],
    );
    let mut view = View::new();
    view.observe_node(follower(3, &config));
    view.observe_node(follower(2, &config));
    view.observe_matchmaker(MatchmakerFeedback {
        active: false,
        stopped: true,
        lost: false,
        ..matchmaker(0, &config)
    });
    for id in 3..6 {
        view.observe_matchmaker(MatchmakerFeedback {
            id: MatchmakerId(id),
            set: next.clone(),
            ..matchmaker(id, &config)
        });
    }
    assert_eq!(
        decide(&view),
        Decision::Order(Order::Publish {
            set: next,
            to: Learner::Matchmaker(MatchmakerId(0)),
        })
    );
}

#[test]
fn item_m3_with_no_leader_tells_a_member_of_the_set_in_force() {
    let config = majority(&[1, 2, 3]);
    // The set {3, 4, 5} of generation 1 serves at 3 alone; 4 and 5 missed
    // their `Chosen`. No leader can be elected while the set has no
    // majority that serves, so item M3 tells them with no leader, in
    // turn: one of them can hold no bootstrap, and a `Chosen` to it never
    // activates it. No node lags here.
    let next = MatchmakerSet::new(
        MatchmakerGeneration(1),
        vec![MatchmakerId(3), MatchmakerId(4), MatchmakerId(5)],
    );
    let mut view = View::new();
    view.observe_node(follower(3, &config));
    view.observe_node(follower(2, &config));
    for id in 3..6 {
        view.observe_matchmaker(MatchmakerFeedback {
            id: MatchmakerId(id),
            set: next.clone(),
            active: id == 3,
            ..matchmaker(id, &config)
        });
    }
    assert_eq!(
        decide(&view),
        Decision::Order(Order::Publish {
            set: next.clone(),
            to: Learner::Matchmaker(MatchmakerId(4)),
        })
    );
    let told = |id| {
        Decision::Order(Order::Publish {
            set: next.clone(),
            to: Learner::Matchmaker(MatchmakerId(id)),
        })
    };
    // The turn walks the matchmakers of the view (3, 4, 5): at the turn of
    // 3 and of 4, member 4 is told; at the turn of 5, member 5.
    view.tick();
    assert_eq!(decide(&view), told(4), "the turn of 4");
    view.tick();
    assert_eq!(decide(&view), told(5), "the turn of 5 tells it");
    view.tick();
    assert_eq!(decide(&view), told(4), "and then the first one again");
    // Once every member serves, no party lags.
    for id in 4..6 {
        view.observe_matchmaker(MatchmakerFeedback {
            id: MatchmakerId(id),
            set: next.clone(),
            active: true,
            ..matchmaker(id, &config)
        });
    }
    assert_eq!(decide(&view), Decision::Hold(HoldReason::NoLeader));
}

#[test]
fn item_m3_publishes_the_successor_that_the_set_before_recorded() {
    let config = majority(&[1, 2, 3]);
    // A decree chose the set {3, 4, 5} of generation 1, and the members of
    // {0, 1, 2} recorded it as their successor. Each member of {3, 4, 5}
    // then crashed after its `Chosen`, before the activation was durable:
    // it boots with the bootstrap only, and reports the set it last knew.
    // The owner that chose the set stopped. No member serves the set, so
    // only the successor that the set before reports names it: item M3
    // tells the members in turn, with no leader (a member that holds no
    // bootstrap never keeps the others from their `Chosen`).
    let next = set(1, &[3, 4, 5]);
    let reports: Vec<MatchmakerFeedback> = (0..6)
        .map(|id| MatchmakerFeedback {
            active: false,
            successor: (id < 3).then(|| next.clone()),
            ..matchmaker(id, &config)
        })
        .collect();
    let mut view = View::new();
    view.observe_node(follower(2, &config));
    for report in &reports {
        view.observe_matchmaker(report.clone());
    }
    let told = |id| {
        Decision::Order(Order::Publish {
            set: next.clone(),
            to: Learner::Matchmaker(MatchmakerId(id)),
        })
    };
    assert_eq!(decide(&view), told(3), "the first turn tells the lowest");
    let beat = |view: &mut View| {
        view.tick();
        view.observe_node(follower(2, &config));
        for report in &reports {
            view.observe_matchmaker(report.clone());
        }
    };
    // The turn walks the matchmakers of the view (0 to 5), one at each
    // tick since the successor was first reported.
    let mut seen = BTreeSet::new();
    for _ in 1..POLICY.install_ticks {
        beat(&mut view);
        let Decision::Order(Order::Publish {
            set,
            to: Learner::Matchmaker(to),
        }) = decide(&view)
        else {
            panic!("item M3 publishes to a matchmaker");
        };
        assert_eq!(set, next);
        seen.insert(to.0);
    }
    assert_eq!(
        seen,
        BTreeSet::from([3, 4, 5]),
        "each member of the successor is told in turn"
    );
    // No `Chosen` helped within the install wait: item M1b gives the set its
    // bootstrap again.
    beat(&mut view);
    assert_eq!(
        decide(&view),
        Decision::Order(Order::RunHandover {
            set: set(0, &[0, 1, 2]),
            target: next.members().to_vec(),
        })
    );
    // A lost store reports no successor that counts: it was formatted
    // again, so what it says is not the record of a chosen set.
    let mut view = View::new();
    view.observe_matchmaker(MatchmakerFeedback {
        active: false,
        lost: true,
        successor: Some(next.clone()),
        ..matchmaker(0, &config)
    });
    view.observe_matchmaker(MatchmakerFeedback {
        id: MatchmakerId(3),
        active: false,
        ..matchmaker(3, &config)
    });
    assert_eq!(decide(&view), Decision::Hold(HoldReason::NoLeader));
    // A successor that a matchmaker outside its own set reports is data of
    // another set: it does not count either.
    let mut view = View::new();
    view.observe_matchmaker(MatchmakerFeedback {
        id: MatchmakerId(7),
        active: false,
        successor: Some(next.clone()),
        ..matchmaker(7, &config)
    });
    view.observe_matchmaker(MatchmakerFeedback {
        id: MatchmakerId(3),
        active: false,
        ..matchmaker(3, &config)
    });
    assert_eq!(decide(&view), Decision::Hold(HoldReason::NoLeader));
}

#[test]
fn item_m2_holds_for_a_member_whose_store_is_lost() {
    let config = majority(&[1, 2, 3]);
    let followers = [follower(2, &config), follower(3, &config)];
    let mut lost = stuck_two(&config)[..3].to_vec();
    lost[2].lost = true;
    let mut view = View::new();
    beats(
        &mut view,
        POLICY.install_ticks + 1,
        &config,
        &followers,
        &lost,
    );
    // A lost store refuses every bootstrap: no handover of the set to
    // itself brings it in, and no spare answers.
    assert_eq!(
        evaluate(&view, &offer(&[], &[]), &POLICY),
        Decision::Hold(HoldReason::NoSpareMatchmaker {
            matchmaker: MatchmakerId(2),
        })
    );
    // A spare replaces it.
    view.observe_matchmaker(stuck_two(&config)[3].clone());
    assert_eq!(evaluate(&view, &offer(&[], &[3]), &POLICY), off_two());
}

#[test]
fn rule_2_orders_the_leader_down_when_a_member_is_stranded_above_it() {
    // A member of `C` whose belief is a reconfiguration that leaves it
    // outside and that no matchmaker quorum takes: it promised above the
    // leader, so it never learns `C`, and its next campaign leaves it out.
    let config = majority(&[1, 2, 3]);
    let mut view = view_of(&config, &[], &[1, 2, 3]);
    view.observe_node(NodeFeedback {
        ballot: ballot(6, 3),
        acceptors: majority(&[4, 5]),
        next_member: false,
        ..follower(3, &config)
    });
    assert_eq!(
        decide(&view),
        Decision::Order(Order::StepDown {
            leader: NodeId(1),
            ballot: LEADS,
            above: None,
        })
    );
}

/// Rule 12 builds `C'` with the `f` of `C`.
///
/// The promise: rule 12 of `rules.rs` ("`C'` is `C` with the spare in place
/// of the silent member"), and departure D8 of
/// `docs/design/paper-departures.md` ("A configuration names its f ... the
/// floor point (D7) and the tier sizes read it"; `AcceptorConfig::with_failures`:
/// "Two configurations that differ only in `f` are two configurations").
#[test]
fn rule_12_keeps_the_failures_of_the_configuration() {
    // Five acceptors on a majority, built to survive one failure: the
    // default f of this size is two.
    let config = majority(&[1, 2, 3, 4, 5]).with_failures(1);
    assert_ne!(config.failures(), majority(&[1, 2, 3, 4, 6]).failures());
    // Node 5 is silent; node 6 is a fresh spare.
    let mut view = view_of(&config, &[(5, 2)], &[1, 2, 3, 4]);
    view.observe_node(follower(6, &config));
    let Decision::Order(Order::Configure { config: next, .. }) =
        evaluate(&view, &nodes(&[NodeId(6)]), &POLICY)
    else {
        panic!("rule 14 replaces the silent member");
    };
    assert_eq!(next.members(), ids(&[1, 2, 3, 4, 6]));
    assert_eq!(
        next.failures(),
        config.failures(),
        "the replacement keeps the f that the configuration was built for"
    );
}

/// Items M1 and M2 never offer a matchmaker whose store is lost: it refuses
/// every bootstrap, so the next handover would only bring it back.
#[test]
fn a_matchmaker_with_a_lost_store_is_no_spare() {
    let config = majority(&[1, 2, 3]);
    let followers = [follower(2, &config), follower(3, &config)];
    let first = set(0, &[0, 1, 2]);
    let lost = |id| MatchmakerFeedback {
        lost: true,
        ..in_set(id, &first, false, &config)
    };
    let served = [
        in_set(0, &first, true, &config),
        in_set(1, &first, true, &config),
    ];

    // Item M2: member 2 and spare 3 lost their stores.
    let mut feedback = served.to_vec();
    feedback.extend([lost(2), lost(3)]);
    let mut view = View::new();
    let ticks = POLICY.install_ticks + 1;
    beats(&mut view, ticks, &config, &followers, &feedback);
    assert_eq!(
        evaluate(&view, &offer(&[], &[3]), &POLICY),
        Decision::Hold(HoldReason::NoSpareMatchmaker {
            matchmaker: MatchmakerId(2)
        })
    );
    // The next spare of the list, whose store is whole, takes its place.
    feedback.push(in_set(4, &first, false, &config));
    beats(&mut view, 1, &config, &followers, &feedback);
    assert_eq!(
        evaluate(&view, &offer(&[], &[3, 4]), &POLICY),
        Decision::Order(Order::RunHandover {
            set: first.clone(),
            target: [0, 1, 4].map(MatchmakerId).to_vec(),
        })
    );

    // Item M1: a stop froze the set, and member 2 does not hold it.
    let mut view = View::new();
    for mut member in served {
        member.active = false;
        member.stopped = true;
        view.observe_matchmaker(member);
    }
    view.observe_matchmaker(lost(3));
    assert_eq!(
        evaluate(&view, &offer(&[], &[3]), &POLICY),
        Decision::Order(Order::RunHandover {
            set: first.clone(),
            target: first.members().to_vec(),
        })
    );
}

/// A retirement check needs every member of the set in force, so a member
/// that waits for its `Chosen` is told before rule 6 asks again. A
/// matchmaker outside the set never takes the place of a `Retire`.
#[test]
fn a_member_that_missed_its_publication_is_told_before_a_retirement() {
    let config = majority(&[1, 2, 3]);
    let (first, second) = (set(0, &[0, 1, 3]), set(1, &[0, 1, 2]));
    let mut nodes = vec![follower(2, &config), follower(3, &config)];
    nodes.push(NodeFeedback {
        retirement_unchecked: Some(SINCE),
        ..follower(5, &config)
    });
    let decide_with = |member_2: bool, outsider: MatchmakerFeedback| {
        let mut view = View::new();
        view.tick();
        let mut leader = leader(&config, &[]);
        let leading = leader.leading.as_mut().expect("node 1 leads");
        leading.gc_effective = Some(SINCE);
        view.observe_node(leader);
        for node in &nodes {
            view.observe_node(node.clone());
        }
        for id in 0..3 {
            view.observe_matchmaker(in_set(id, &second, id != 2 || member_2, &config));
        }
        view.observe_matchmaker(outsider);
        evaluate(&view, &offer(&[], &[]), &POLICY)
    };
    let quiet = in_set(3, &first, false, &config);
    let retire = |decision: &Decision| {
        matches!(
            decision,
            Decision::Order(Order::Retire {
                node: NodeId(5),
                ..
            })
        )
    };
    assert_eq!(
        decide_with(false, quiet.clone()),
        Decision::Order(Order::Publish {
            set: second.clone(),
            to: Learner::Matchmaker(MatchmakerId(2)),
        })
    );
    assert!(retire(&decide_with(true, quiet.clone())));
    let frozen = MatchmakerFeedback {
        stopped: true,
        ..quiet
    };
    assert!(retire(&decide_with(true, frozen)));
}

// ---- rule 1b --------------------------------------------------------------

/// The registration `(at, config)` that matchmaker `id` keeps and that names
/// no node it holds retired; it holds `retired` retired.
fn keeps_unretired(
    id: u64,
    retired: &[u64],
    unretired: Option<(Ballot, AcceptorConfig)>,
) -> MatchmakerFeedback {
    MatchmakerFeedback {
        retired: ids(retired),
        unretired,
        ..matchmaker(id, &majority(&[1, 2, 3]))
    }
}

/// A view with no leader: nodes 2, 3 and 4 report, each with the campaign
/// configuration `{1, 2, 3}`; matchmakers 0 and 1 hold node 1 retired, and
/// each matchmaker keeps `unretired`.
fn blocked_view(unretired: &[Option<(Ballot, AcceptorConfig)>; 3]) -> View {
    let mut view = View::new();
    for id in [2, 3, 4] {
        view.observe_node(follower(id, &majority(&[1, 2, 3])));
    }
    for (id, kept) in unretired.iter().enumerate() {
        let retired: &[u64] = if id < 2 { &[1] } else { &[] };
        view.observe_matchmaker(keeps_unretired(id as u64, retired, kept.clone()));
    }
    view
}

fn adopt(node: u64, at: Ballot, config: AcceptorConfig) -> Decision {
    Decision::Order(Order::Adopt {
        node: NodeId(node),
        bound: Bound::Heard(SINCE),
        at,
        config,
    })
}

#[test]
fn rule_1b_gives_the_lowest_blocked_node_a_registered_configuration() {
    let kept = Some((ballot(3, 2), majority(&[2, 3, 4])));
    let view = blocked_view(&[kept.clone(), kept, None]);
    assert_eq!(decide(&view), adopt(2, ballot(3, 2), majority(&[2, 3, 4])));
}

#[test]
fn rule_1b_takes_the_registration_with_the_highest_ballot() {
    let low = Some((ballot(3, 2), majority(&[2, 3, 4])));
    let high = Some((ballot(4, 3), majority(&[2, 3, 5])));
    let mut view = blocked_view(&[low, high, None]);
    view.observe_node(follower(5, &majority(&[1, 2, 3])));
    assert_eq!(decide(&view), adopt(2, ballot(4, 3), majority(&[2, 3, 5])));
}

#[test]
fn rule_1b_gives_nothing_while_a_leader_stands_with_no_node_above() {
    let kept = Some((ballot(3, 2), majority(&[2, 3, 4])));
    let mut view = blocked_view(&[kept.clone(), kept, None]);
    view.observe_node(leader(&majority(&[2, 3, 4]), &[]));
    assert!(
        !matches!(decide(&view), Decision::Order(Order::Adopt { .. })),
        "a fresh leader replaces each campaign configuration itself"
    );
}

/// A member whose campaign promised a ballot above the leader refuses the
/// leader's beats. With a blocked campaign configuration it campaigns for
/// good and never wins, so rule 2 alone would hold on `LeadershipMoves`
/// for good: rule 1b gives it a registered configuration.
#[test]
fn rule_1b_unblocks_a_member_that_campaigns_above_the_leader() {
    let live = majority(&[2, 3, 4]);
    let kept = Some((ballot(3, 2), live.clone()));
    let with = |campaign: AcceptorConfig| {
        let mut view = blocked_view(&[kept.clone(), kept.clone(), None]);
        view.observe_node(NodeFeedback {
            leading: leader(&live, &[]).leading,
            ..follower(2, &live)
        });
        view.observe_node(follower(4, &live));
        view.observe_node(NodeFeedback {
            ballot: Ballot {
                round: LEADS.round + 10,
                node: NodeId(3),
                step: 0,
            },
            campaign,
            ..follower(3, &live)
        });
        view
    };
    assert_eq!(
        decide(&with(majority(&[1, 2, 3]))),
        adopt(3, ballot(3, 2), live.clone()),
        "the blocked member above the leader gets the registered configuration"
    );
    assert_eq!(
        decide(&with(live.clone())),
        Decision::Hold(HoldReason::LeadershipMoves),
        "a member above the leader that can win still moves the leadership"
    );
}

#[test]
fn rule_1b_gives_nothing_when_one_matchmaker_refuses_alone() {
    let kept = Some((ballot(3, 2), majority(&[2, 3, 4])));
    let mut view = blocked_view(&[kept.clone(), kept, None]);
    view.observe_matchmaker(keeps_unretired(
        1,
        &[],
        Some((ballot(3, 2), majority(&[2, 3, 4]))),
    ));
    assert_eq!(
        decide(&view),
        Decision::Hold(HoldReason::NoLeader),
        "a configuration that a matchmaker quorum still takes is not blocked"
    );
}

#[test]
fn rule_1b_skips_a_blocked_candidate() {
    let named = Some((ballot(3, 2), majority(&[1, 2, 4])));
    let view = blocked_view(&[named.clone(), named, None]);
    assert_eq!(decide(&view), Decision::Hold(HoldReason::NoLeader));
}

#[test]
fn rule_1b_skips_a_candidate_with_no_live_quorum() {
    let gone = Some((ballot(3, 2), majority(&[5, 6, 7])));
    let view = blocked_view(&[gone.clone(), gone, None]);
    assert_eq!(decide(&view), Decision::Hold(HoldReason::NoLeader));
}

/// A registration that names a silent member: nodes 2, 3 and 4 hold the row
/// `{2, 3}`, a Phase-1 quorum, but not the column `{3, 5}`. A campaign on it
/// can win, as rule 4 asks of a leader, and the leader then replaces node 5.
#[test]
fn rule_1b_adopts_a_registration_whose_silent_member_leaves_a_column() {
    let one_down = AcceptorConfig::new(ids(&[2, 3, 4, 5]), QuorumSystem::grid(2, 2));
    let fresh = ids(&[2, 3, 4]).into_iter().collect();
    assert!(one_down.has_phase1_quorum(&fresh) && !is_live(&one_down, &fresh));
    let kept = Some((ballot(3, 2), one_down.clone()));
    let view = blocked_view(&[kept.clone(), kept, None]);
    assert_eq!(decide(&view), adopt(2, ballot(3, 2), one_down));
}

/// The newest registration wins also when a silent member leaves one of its
/// columns: the leader of its campaign replaces that member.
#[test]
fn rule_1b_takes_the_newest_registration_over_one_with_every_column() {
    let one_down = AcceptorConfig::new(ids(&[2, 3, 4, 5]), QuorumSystem::grid(2, 2));
    let low = Some((ballot(3, 2), majority(&[2, 3, 4])));
    let high = Some((ballot(4, 3), one_down.clone()));
    let view = blocked_view(&[low, high, None]);
    assert_eq!(decide(&view), adopt(2, ballot(4, 3), one_down));
}

/// A blocked node that cannot address the members of the registration does
/// not stop the search: the next blocked node gets the adoption, and its
/// leadership then heals the first one.
#[test]
fn rule_1b_passes_over_a_node_outside_whose_pool_the_candidate_lies() {
    let kept = Some((ballot(3, 2), majority(&[2, 3, 4])));
    let mut view = blocked_view(&[kept.clone(), kept, None]);
    view.observe_node(NodeFeedback {
        pool: ids(&[1, 2, 3]),
        ..follower(2, &majority(&[1, 2, 3]))
    });
    assert_eq!(
        decide(&view),
        adopt(3, ballot(3, 2), majority(&[2, 3, 4])),
        "node 2 cannot address node 4, so node 3 adopts"
    );
}

#[test]
fn rule_1b_gives_nothing_when_no_blocked_node_can_address_the_candidate() {
    let kept = Some((ballot(3, 2), majority(&[2, 3, 4])));
    let mut view = blocked_view(&[kept.clone(), kept, None]);
    for id in [2, 3, 4] {
        view.observe_node(NodeFeedback {
            pool: ids(&[1, 2, 3]),
            ..follower(id, &majority(&[1, 2, 3]))
        });
    }
    assert_eq!(
        decide(&view),
        Decision::Hold(HoldReason::NoLeader),
        "no blocked node can address node 4"
    );
}

#[test]
fn rule_1b_skips_a_node_whose_retirement_was_checked() {
    let kept = Some((ballot(3, 2), majority(&[2, 3, 4])));
    let mut view = blocked_view(&[kept.clone(), kept, None]);
    view.observe_node(NodeFeedback {
        retire_mark: RetireMark { checked: true },
        ..follower(2, &majority(&[1, 2, 3]))
    });
    assert_eq!(decide(&view), adopt(3, ballot(3, 2), majority(&[2, 3, 4])));
}

#[test]
fn rule_1b_gives_nothing_with_no_set_in_force() {
    let kept = Some((ballot(3, 2), majority(&[2, 3, 4])));
    let mut view = blocked_view(&[kept.clone(), kept.clone(), None]);
    for id in 0..2 {
        view.observe_matchmaker(MatchmakerFeedback {
            active: false,
            ..keeps_unretired(id, &[1], kept.clone())
        });
    }
    assert!(
        !matches!(decide(&view), Decision::Order(Order::Adopt { .. })),
        "with no set in force no registration is judged"
    );
}

#[test]
fn rule_1b_skips_a_candidate_that_changes_the_tier_of_the_node() {
    let kept = Some((ballot(3, 2), majority(&[2, 3, 4])));
    let mut view = blocked_view(&[kept.clone(), kept, None]);
    let tiered = majority(&[1, 2, 3]).with_counts(0, 2);
    view.observe_node(NodeFeedback {
        campaign: tiered.clone(),
        ..follower(2, &tiered)
    });
    assert_eq!(
        decide(&view),
        adopt(3, ballot(3, 2), majority(&[2, 3, 4])),
        "node 2 keeps a replica tier that the candidate drops, so node 3 adopts"
    );
}

// ---- rule 15 ---------------------------------------------------------------

/// The spares `nodes`, with the nodes `leaving` that the caller wants out.
fn leaves(nodes: &[u64], leaving: &[u64]) -> Spares {
    Spares {
        leaving: ids(leaving).into_iter().collect(),
        ..offer(nodes, &[])
    }
}

/// `config` whole, with the fresh spares `spares`.
fn whole_with(config: &AcceptorConfig, spares: &[u64]) -> View {
    let mut view = view_of(config, &[], &[1, 2, 3, 4]);
    for &id in spares {
        view.observe_node(follower(id, config));
    }
    view
}

#[test]
fn rule_15_replaces_a_member_that_works_and_leaves() {
    let config = grid();
    let view = whole_with(&config, &[5, 6]);
    let next = |members: &[u64]| {
        reconfigure_to(AcceptorConfig::new(ids(members), QuorumSystem::grid(2, 2)))
    };
    let decide = |spares: &Spares| evaluate(&view, spares, &POLICY);
    assert_eq!(decide(&leaves(&[5, 6], &[])), Decision::Steady);
    assert_eq!(decide(&leaves(&[5, 6], &[3])), next(&[1, 2, 4, 5]));
    assert_eq!(
        decide(&leaves(&[5, 6], &[4, 2])),
        next(&[1, 3, 4, 5]),
        "the lowest one first, one at a time"
    );
    assert_eq!(
        decide(&leaves(&[5, 6], &[1])),
        next(&[2, 3, 4, 5]),
        "the leader leaves as any other member"
    );
    assert_eq!(
        decide(&leaves(&[5, 6], &[3, 5])),
        next(&[1, 2, 4, 6]),
        "a spare that leaves too takes no place"
    );
}

#[test]
fn rule_15_waits_with_no_hold() {
    let config = grid();
    let view = whole_with(&config, &[5]);
    let steady = |view: &View, spares: &Spares| {
        assert_eq!(evaluate(view, spares, &POLICY), Decision::Steady);
    };
    // No spare stays.
    steady(&view, &leaves(&[], &[3]));
    steady(&view, &leaves(&[5], &[3, 5]));
    // The spare does not answer.
    steady(&view, &leaves(&[6], &[3]));
    // One other member sent no fresh feedback, and nobody finds it silent yet.
    let mut late = view_of(&config, &[], &[1, 2, 3]);
    late.observe_node(follower(5, &config));
    steady(&late, &leaves(&[5], &[3]));
    // The member that leaves does not answer.
    steady(&late, &leaves(&[5], &[4]));
    // The leadership is not settled, or a prior configuration is in force.
    for edit in [
        (|leading| leading.settled = false) as fn(&mut LeaderFeedback),
        |leading| leading.prior = vec![majority(&[1, 2, 3])],
    ] {
        let mut view = view.clone();
        let mut leader = leader(&config, &[]);
        edit(leader.leading.as_mut().expect("a leader"));
        view.observe_node(leader);
        steady(&view, &leaves(&[5], &[3]));
    }
}

#[test]
fn rule_15_yields_to_the_repair_of_a_silent_member() {
    let (_, view) = silent_three(&[4]);
    assert_eq!(
        evaluate(&view, &leaves(&[4], &[2]), &POLICY),
        reconfigure_to(majority(&[1, 2, 4])),
        "the spare goes to the silent member"
    );
    let (_, view) = silent_three(&[]);
    assert_eq!(
        evaluate(&view, &leaves(&[], &[2]), &POLICY),
        Decision::Hold(HoldReason::NoSpare { node: NodeId(3) }),
        "nobody leaves while a member is silent"
    );
}

#[test]
fn a_repair_takes_a_spare_that_leaves_last() {
    let (_, view) = silent_three(&[4, 5]);
    assert_eq!(
        evaluate(&view, &leaves(&[4, 5], &[4]), &POLICY),
        reconfigure_to(majority(&[1, 2, 5]))
    );
    let (_, view) = silent_three(&[4]);
    assert_eq!(
        evaluate(&view, &leaves(&[4], &[4]), &POLICY),
        reconfigure_to(majority(&[1, 2, 4])),
        "no other spare is left"
    );
}

#[test]
fn rule_6_retires_a_node_that_left_before_the_next_one_leaves() {
    let config = majority(&[1, 2, 3]);
    let mut view = view_of(&config, &[], &[1, 2, 3]);
    with_floor(&mut view, &config, LEADS);
    view.observe_node(outside(4, &config, Some(LEADS)));
    view.observe_node(follower(5, &config));
    let retire = Decision::Order(Order::Retire {
        node: NodeId(4),
        watermark: LEADS,
    });
    let decide = |view: &View, spares: &Spares| evaluate(view, spares, &POLICY);
    assert_eq!(decide(&view, &leaves(&[4, 5], &[])), Decision::Steady);
    assert_eq!(decide(&view, &leaves(&[4, 5], &[4, 3])), retire);
    let waits = Spares {
        waiting: ids(&[4]),
        ..leaves(&[5], &[4])
    };
    assert_eq!(decide(&view, &waits), retire, "also one that waits");
}

#[test]
fn rule_6_keeps_a_spare_that_leaves_while_a_member_is_silent() {
    // The leadership is not settled, so the repair waits, and node 4 is the
    // one spare that can end it.
    let (config, mut view) = silent_three(&[]);
    relead(&mut view, &config, |leading| {
        leading.gc_effective = Some(LEADS);
        leading.settled = false;
    });
    view.observe_node(outside(4, &config, Some(LEADS)));
    assert_eq!(
        evaluate(&view, &leaves(&[4], &[4]), &POLICY),
        Decision::Hold(HoldReason::Unsettled)
    );
}

// ---- items M4 and M5 -------------------------------------------------------

/// The spare matchmakers `spares`, with the matchmakers `leaving` that the caller
/// wants out.
fn matchmakers_leave(spares: &[u64], leaving: &[u64]) -> Spares {
    Spares {
        matchmakers_leaving: leaving.iter().copied().map(MatchmakerId).collect(),
        ..offer(&[], spares)
    }
}

/// A whole majority of three, the set `{0, 1, 2}` whole, and the matchmakers
/// `others` outside it, which serve no set.
fn whole_set_with(others: &[u64]) -> (AcceptorConfig, View) {
    let config = majority(&[1, 2, 3]);
    let mut view = view_of(&config, &[], &[1, 2, 3]);
    for &id in others {
        view.observe_matchmaker(in_set(id, &set(0, &[0, 1, 2]), false, &config));
    }
    (config, view)
}

#[test]
fn item_m4_hands_the_set_over_off_a_member_that_works_and_leaves() {
    let (_, view) = whole_set_with(&[3, 4]);
    let decide = |spares: &Spares| evaluate(&view, spares, &POLICY);
    let handover = |target: &[u64]| {
        Decision::Order(Order::RunHandover {
            set: set(0, &[0, 1, 2]),
            target: target.iter().copied().map(MatchmakerId).collect(),
        })
    };
    assert_eq!(decide(&matchmakers_leave(&[3, 4], &[])), Decision::Steady);
    assert_eq!(
        decide(&matchmakers_leave(&[3, 4], &[1])),
        handover(&[0, 2, 3])
    );
    assert_eq!(
        decide(&matchmakers_leave(&[3, 4], &[2, 0])),
        handover(&[1, 2, 3]),
        "the lowest one first, one at a time"
    );
    assert_eq!(
        decide(&matchmakers_leave(&[3, 4], &[1, 3])),
        Decision::Order(Order::Release {
            matchmaker: MatchmakerId(3),
            set: set(0, &[0, 1, 2]),
        }),
        "a spare that leaves is released first"
    );
    let mut without_3 = view.clone();
    for _ in 0..=POLICY.max_age {
        without_3.tick();
    }
    let (config, _) = whole_set_with(&[]);
    beats(
        &mut without_3,
        1,
        &config,
        &[follower(2, &config), follower(3, &config)],
        &[0, 1, 2, 4].map(|id| in_set(id, &set(0, &[0, 1, 2]), id != 4, &config)),
    );
    assert_eq!(
        evaluate(&without_3, &matchmakers_leave(&[3, 4], &[1, 3]), &POLICY),
        handover(&[0, 2, 4]),
        "a spare that leaves takes no place"
    );
    assert_eq!(
        decide(&matchmakers_leave(&[9], &[1])),
        Decision::Steady,
        "no spare answers"
    );
}

#[test]
fn item_m4_waits_for_a_whole_set_and_for_a_retirement() {
    let (config, mut view) = whole_set_with(&[3]);
    let spares = matchmakers_leave(&[3], &[1]);
    // A node outside the configuration waits for its retirement check, which
    // needs every member of the set in force: rule 6 goes first.
    with_floor(&mut view, &config, LEADS);
    view.observe_node(outside(4, &config, Some(LEADS)));
    assert_eq!(
        evaluate(&view, &spares, &POLICY),
        Decision::Order(Order::Retire {
            node: NodeId(4),
            watermark: LEADS,
        })
    );
    // A member of the set does not serve it: item M2 goes first once it is
    // stuck, and the leave waits until then.
    let (config, mut view) = whole_set_with(&[3]);
    view.observe_matchmaker(in_set(2, &set(0, &[0, 1, 2]), false, &config));
    assert_eq!(evaluate(&view, &spares, &POLICY), Decision::Steady);
}

#[test]
fn item_m5_releases_a_matchmaker_that_left_once_the_set_is_whole() {
    let (config, mut view) = whole_set_with(&[]);
    // Matchmaker 3 served the set before, and recorded its successor.
    let before = set(0, &[1, 2, 3]);
    let now = set(1, &[0, 1, 2]);
    for id in 0..3 {
        view.observe_matchmaker(in_set(id, &now, true, &config));
    }
    let left = MatchmakerFeedback {
        successor: Some(now.clone()),
        ..in_set(3, &before, false, &config)
    };
    view.observe_matchmaker(left.clone());
    let release = |id| {
        Decision::Order(Order::Release {
            matchmaker: MatchmakerId(id),
            set: now.clone(),
        })
    };
    let decide = |view: &View, spares: &Spares| evaluate(view, spares, &POLICY);
    assert_eq!(
        decide(&view, &matchmakers_leave(&[], &[])),
        Decision::Steady
    );
    assert_eq!(decide(&view, &matchmakers_leave(&[], &[3])), release(3));
    // A member of the set before that missed the stop still serves it.
    let mut missed = view.clone();
    missed.observe_matchmaker(in_set(3, &before, true, &config));
    assert_eq!(decide(&missed, &matchmakers_leave(&[], &[3])), release(3));
    // Not one that serves a later set.
    let mut later = view.clone();
    later.observe_matchmaker(in_set(3, &set(2, &[1, 2, 3]), true, &config));
    assert_ne!(decide(&later, &matchmakers_leave(&[], &[3])), release(3));
    // A spare that never served a set leaves the same way.
    view.observe_matchmaker(in_set(4, &now, false, &config));
    assert_eq!(decide(&view, &matchmakers_leave(&[], &[4])), release(4));
    // A member of the set in force is no candidate: item M4 hands it over first.
    assert_eq!(
        decide(&view, &matchmakers_leave(&[], &[2])),
        Decision::Steady
    );
    // Not while a member of the set in force does not serve it.
    let mut partial = view.clone();
    partial.observe_matchmaker(in_set(2, &now, false, &config));
    assert_eq!(
        decide(&partial, &matchmakers_leave(&[], &[3])),
        Decision::Order(Order::Publish {
            set: now.clone(),
            to: Learner::Matchmaker(MatchmakerId(2)),
        }),
        "the member that does not serve first gets the set"
    );
    // Not a matchmaker whose store is lost, nor one that serves a set.
    let mut lost = view.clone();
    lost.observe_matchmaker(MatchmakerFeedback {
        lost: true,
        ..left.clone()
    });
    assert_eq!(
        decide(&lost, &matchmakers_leave(&[], &[3])),
        Decision::Steady
    );
}

#[test]
fn item_m1_finishes_a_stop_without_a_member_that_leaves() {
    let config = majority(&[1, 2, 3]);
    let stopped = set(0, &[0, 1, 2]);
    let mut view = view_of(&config, &[], &[1, 2, 3]);
    for id in 0..3 {
        view.observe_matchmaker(MatchmakerFeedback {
            active: false,
            stopped: true,
            ..in_set(id, &stopped, false, &config)
        });
    }
    view.observe_matchmaker(in_set(3, &stopped, false, &config));
    let finish = |target: &[u64]| {
        Decision::Order(Order::RunHandover {
            set: stopped.clone(),
            target: target.iter().copied().map(MatchmakerId).collect(),
        })
    };
    assert_eq!(
        evaluate(&view, &matchmakers_leave(&[3], &[]), &POLICY),
        finish(&[0, 1, 2])
    );
    assert_eq!(
        evaluate(&view, &matchmakers_leave(&[3], &[1]), &POLICY),
        finish(&[0, 2, 3])
    );
    assert_eq!(
        evaluate(&view, &matchmakers_leave(&[], &[1]), &POLICY),
        finish(&[0, 1, 2]),
        "with no spare the member stays"
    );
}
