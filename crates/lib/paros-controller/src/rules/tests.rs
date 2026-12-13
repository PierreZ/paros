//! One table test for each rule and its negative, on a majority and on a
//! grid.

use super::*;
use paros_consensus::contract::feedback::{
    LeaderFeedback, MatchmakerFeedback, NodeFeedback, ProxyFeedback,
};
use paros_consensus::contract::write::RetireMark;
use paros_consensus::membership::{
    AcceptorConfig, MatchmakerGeneration, MatchmakerId, MatchmakerSet, ProxyId, QuorumSystem,
};
use paros_consensus::{Ballot, NodeId};

const POLICY: Policy = Policy {
    max_age: 3,
    silent_windows: 2,
    install_ticks: 6,
    matchmakers: 3,
};

/// The caller offers the spare nodes `spares` and no spare matchmaker.
fn nodes(spares: &[NodeId]) -> Spares {
    Spares {
        nodes: spares.to_vec(),
        matchmakers: Vec::new(),
    }
}

fn ballot(round: u64, node: u64) -> Ballot {
    Ballot {
        round,
        node: NodeId(node),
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
};
/// The ballot its configuration is bound to.
const SINCE: Ballot = Ballot {
    round: 4,
    node: NodeId(1),
};

fn follower(id: u64, config: &AcceptorConfig) -> NodeFeedback {
    NodeFeedback {
        id: NodeId(id),
        ballot: LEADS,
        acceptors: config.clone(),
        since: SINCE,
        pool: ids(&[1, 2, 3, 4, 5, 6, 7]),
        retire_mark: RetireMark::default(),
        named: SINCE,
        retirement_unchecked: None,
        leading: None,
    }
}

/// Node 1, leading `config` at [`LEADS`], with `missed` windows.
fn leader(config: &AcceptorConfig, missed: &[(u64, u64)]) -> NodeFeedback {
    NodeFeedback {
        leading: Some(LeaderFeedback {
            settled: true,
            prior: Vec::new(),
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
        stopped_toward: None,
        retired: Vec::new(),
        effective: Some((SINCE, config.clone())),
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
        pool: ids(&[1, 2, 3]),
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
fn rule_2_orders_the_leader_down_when_only_stranded_nodes_are_above_it() {
    let config = majority(&[1, 2, 3]);
    let mut view = view_of(&config, &[], &[1, 2, 3]);
    view.observe_node(stranded(5, &config, ballot(6, 5)));
    assert_eq!(
        decide(&view),
        Decision::Order(Order::StepDown {
            leader: NodeId(1),
            ballot: LEADS,
        })
    );
    view.observe_node(stranded(4, &config, ballot(7, 4)));
    assert_eq!(
        decide(&view),
        Decision::Order(Order::StepDown {
            leader: NodeId(1),
            ballot: LEADS,
        }),
        "two stranded nodes give the same order"
    );
}

#[test]
fn rule_2_holds_when_a_node_above_may_still_campaign() {
    let config = majority(&[1, 2, 3]);
    // A removed node that has not heard of its removal: its belief names
    // it, so it may campaign again.
    let mut view = view_of(&config, &[], &[1, 2, 3]);
    view.observe_node(NodeFeedback {
        acceptors: majority(&[1, 2, 5]),
        ..stranded(5, &config, ballot(6, 5))
    });
    assert_eq!(decide(&view), Decision::Hold(HoldReason::LeadershipMoves));

    // A member above the leader whose belief names it, beside a stranded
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
        pool: ids(&[1, 2, 3]),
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
        Decision::Hold(HoldReason::Matchmakers),
        "no matchmaker reports"
    );
    view.observe_matchmaker(matchmaker(0, &config));
    assert_eq!(decide(&view), Decision::Hold(HoldReason::Matchmakers));
    view.observe_matchmaker(MatchmakerFeedback {
        active: false,
        ..matchmaker(1, &config)
    });
    assert_eq!(
        decide(&view),
        Decision::Hold(HoldReason::Matchmakers),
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
fn rule_3_holds_when_a_matchmaker_holds_a_later_configuration() {
    let config = majority(&[1, 2, 3]);
    let mut view = view_of(&config, &[], &[1, 2, 3]);
    view.observe_matchmaker(MatchmakerFeedback {
        effective: Some((ballot(5, 2), majority(&[1, 2, 4]))),
        ..matchmaker(2, &config)
    });
    assert_eq!(decide(&view), Decision::Hold(HoldReason::Matchmakers));
}

#[test]
fn rule_3_holds_a_plain_journal_with_no_matchmaker() {
    let config = majority(&[1, 2, 3]);
    let mut view = View::new();
    view.observe_node(leader(&config, &[(3, 9)]));
    view.observe_node(follower(2, &config));
    assert_eq!(
        decide(&view),
        Decision::Hold(HoldReason::Matchmakers),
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
        Decision::Hold(HoldReason::Matchmakers),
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
        Decision::Hold(HoldReason::Matchmakers),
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

// ---- rule 3b --------------------------------------------------------------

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
fn rule_3b_hands_the_set_over_off_a_member_that_stays_inactive() {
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
        Decision::Order(Order::HandOver {
            leader: NodeId(1),
            generation: MatchmakerGeneration(0),
            target: vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(3)],
        })
    );
    // The caller's order: the first spare outside the set that answers.
    assert_eq!(
        evaluate(&view, &offer(&[], &[1, 9, 3]), &POLICY),
        Decision::Order(Order::HandOver {
            leader: NodeId(1),
            generation: MatchmakerGeneration(0),
            target: vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(3)],
        }),
        "a member and a matchmaker with no feedback are no spare"
    );
}

#[test]
fn rule_3b_waits_until_the_set_served_for_the_install_ticks() {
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
        Decision::Order(Order::HandOver { .. })
    ));
}

#[test]
fn rule_3b_replaces_a_member_that_knows_only_an_older_set() {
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
        Decision::Order(Order::HandOver {
            leader: NodeId(1),
            generation: MatchmakerGeneration(1),
            target: vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(2)],
        }),
        "a matchmaker that left an earlier set is a spare"
    );
}

#[test]
fn rule_3b_shrinks_the_set_when_no_spare_matchmaker_answers() {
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
    let shrunk = Decision::Order(Order::HandOver {
        leader: NodeId(1),
        generation: MatchmakerGeneration(0),
        target: vec![MatchmakerId(0), MatchmakerId(1)],
    });
    assert_eq!(evaluate(&view, &offer(&[], &[]), &POLICY), shrunk, "none");
    assert_eq!(
        evaluate(&view, &offer(&[], &[0, 2, 8]), &POLICY),
        shrunk,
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
    assert_eq!(
        evaluate(&view, &offer(&[], &[3]), &POLICY),
        shrunk,
        "silent"
    );
    // A spare heard `max_age + 1` ticks ago may only be restarting: no
    // order of rule 3b until it answers or turns silent.
    let mut view = View::new();
    beats(
        &mut view,
        POLICY.install_ticks - POLICY.max_age,
        &config,
        &followers,
        &stuck_two(&config),
    );
    beats(
        &mut view,
        POLICY.max_age + 1,
        &config,
        &followers,
        &stuck_two(&config)[..3],
    );
    assert_eq!(
        evaluate(&view, &offer(&[], &[3]), &POLICY),
        Decision::Steady,
        "restarting"
    );
    assert_eq!(
        evaluate(&view, &offer(&[], &[]), &POLICY),
        shrunk,
        "the same view, no spare offered"
    );
}

/// The set of generation 1 that a shrink left, `[0, 1]`, both serving it,
/// and the spare matchmakers `spares` with fresh feedback (outside any set).
fn shrunk_two(config: &AcceptorConfig, spares: &[u64]) -> Vec<MatchmakerFeedback> {
    let shrunk = set(1, &[0, 1]);
    let first = set(0, &[0, 1, 2]);
    let mut feedback = vec![
        in_set(0, &shrunk, true, config),
        in_set(1, &shrunk, true, config),
    ];
    feedback.extend(spares.iter().map(|id| in_set(*id, &first, false, config)));
    feedback
}

#[test]
fn rule_3b_grows_a_shrunk_set_back_when_a_spare_answers() {
    let config = majority(&[1, 2, 3]);
    let followers = [follower(2, &config), follower(3, &config)];
    let mut view = View::new();
    beats(
        &mut view,
        POLICY.install_ticks + 1,
        &config,
        &followers,
        &shrunk_two(&config, &[5]),
    );
    assert_eq!(
        evaluate(&view, &offer(&[], &[5]), &POLICY),
        Decision::Order(Order::HandOver {
            leader: NodeId(1),
            generation: MatchmakerGeneration(1),
            target: vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(5)],
        }),
        "a spare answers"
    );
    assert_eq!(
        evaluate(&view, &offer(&[], &[]), &POLICY),
        Decision::Steady,
        "no spare offered"
    );
    assert_eq!(
        evaluate(&view, &offer(&[], &[7]), &POLICY),
        Decision::Steady,
        "an offered spare that never answered"
    );
    // A pair that the operator chose (its last handover named two) never
    // grows: growth aims at the size of the operator's last choice.
    let two = Policy {
        matchmakers: 2,
        ..POLICY
    };
    assert_eq!(
        evaluate(&view, &offer(&[], &[5]), &two),
        Decision::Steady,
        "a pair that the operator chose"
    );
    // A set grows only once it served `install_ticks`: a new member may
    // still wait for its `Chosen`.
    let mut early = View::new();
    beats(
        &mut early,
        POLICY.install_ticks - 1,
        &config,
        &followers,
        &shrunk_two(&config, &[5]),
    );
    assert_eq!(
        evaluate(&early, &offer(&[], &[5]), &POLICY),
        Decision::Steady,
        "too early"
    );
}

#[test]
fn rule_3b_grows_a_set_one_spare_at_a_time() {
    let config = majority(&[1, 2, 3]);
    let followers = [follower(2, &config), follower(3, &config)];
    let mut view = View::new();
    beats(
        &mut view,
        POLICY.install_ticks + 1,
        &config,
        &followers,
        &shrunk_two(&config, &[5, 7]),
    );
    let five = Policy {
        matchmakers: 5,
        ..POLICY
    };
    assert_eq!(
        evaluate(&view, &offer(&[], &[7, 5]), &five),
        Decision::Order(Order::HandOver {
            leader: NodeId(1),
            generation: MatchmakerGeneration(1),
            target: vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(7)],
        }),
        "the first spare of the caller that answers"
    );
}

#[test]
fn rule_3b_drops_every_stuck_member_in_a_shrink() {
    // Five members, 3 inactive and 4 never heard: dropping only 3 would name
    // a target with the silent 4, and that handover never ends.
    let config = majority(&[1, 2, 3]);
    let followers = [follower(2, &config), follower(3, &config)];
    let five = set(0, &[0, 1, 2, 3, 4]);
    let matchmakers = [
        in_set(0, &five, true, &config),
        in_set(1, &five, true, &config),
        in_set(2, &five, true, &config),
        in_set(3, &five, false, &config),
    ];
    let mut view = View::new();
    beats(
        &mut view,
        POLICY.install_ticks + 1,
        &config,
        &followers,
        &matchmakers,
    );
    assert_eq!(
        evaluate(&view, &offer(&[], &[]), &POLICY),
        Decision::Order(Order::HandOver {
            leader: NodeId(1),
            generation: MatchmakerGeneration(0),
            target: vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(2)],
        })
    );
    // One spare: it replaces the lowest stuck member, one for one.
    let mut view = View::new();
    let spare = in_set(5, &five, false, &config);
    beats(
        &mut view,
        POLICY.install_ticks + 1,
        &config,
        &followers,
        &[matchmakers.as_slice(), &[spare]].concat(),
    );
    assert_eq!(
        evaluate(&view, &offer(&[], &[5]), &POLICY),
        Decision::Order(Order::HandOver {
            leader: NodeId(1),
            generation: MatchmakerGeneration(0),
            target: [0, 1, 2, 4, 5].into_iter().map(MatchmakerId).collect(),
        })
    );
}

/// The order of rule 3b that hands `{0, 1, 2}` over off matchmaker 2.
fn off_two() -> Decision {
    Decision::Order(Order::HandOver {
        leader: NodeId(1),
        generation: MatchmakerGeneration(0),
        target: [0, 1, 3].into_iter().map(MatchmakerId).collect(),
    })
}

#[test]
fn rule_3b_replaces_a_member_silent_past_the_install_ticks() {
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
fn rule_3b_replaces_a_member_never_heard_once_the_set_served() {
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
fn rule_3b_comes_after_a_reconfiguration_and_before_a_retirement() {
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
        Decision::Order(Order::Reconfigure { .. })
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
        Decision::Order(Order::HandOver { .. })
    ));
    // With no spare matchmaker, the handover without the stuck member
    // first: the check would meet it.
    assert_eq!(
        evaluate(&view, &offer(&[], &[]), &POLICY),
        Decision::Order(Order::HandOver {
            leader: NodeId(1),
            generation: MatchmakerGeneration(0),
            target: vec![MatchmakerId(0), MatchmakerId(1)],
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
fn rule_3a_orders_the_finish_of_a_stopped_set() {
    let config = majority(&[1, 2, 3]);
    let mut view = view_of(&config, &[], &[1, 2, 3]);
    let target = vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(4)];
    for id in 0..2 {
        view.observe_matchmaker(MatchmakerFeedback {
            active: false,
            stopped_toward: Some(target.clone()),
            ..matchmaker(id, &config)
        });
    }
    assert_eq!(
        decide(&view),
        Decision::Order(Order::FinishHandover {
            node: NodeId(1),
            generation: MatchmakerGeneration(0),
            target,
            replaced: Vec::new(),
        })
    );
}

/// A view where matchmakers 0 and 1 report generation 0 stopped toward
/// `[0, 1, 4]`, matchmakers 5 and 7 answer as spares, and matchmaker 4 is never
/// heard. Node 1 leads when `leading`; else node 2 campaigned last. Each
/// node and each heard matchmaker reports again at each of `ticks` ticks.
fn stopped_toward_a_silent_member(leading: bool, ticks: u64) -> View {
    stopped_toward(&[0, 1, 4], leading, ticks)
}

/// The view of [`stopped_toward_a_silent_member`], stopped toward
/// `target`: each member of `target` other than 0, 1 and 2 is never heard.
fn stopped_toward(target: &[u64], leading: bool, ticks: u64) -> View {
    stopped_toward_with(target, leading, ticks, ticks)
}

/// [`stopped_toward`], with spare 7 heard only in the first `heard_7`
/// ticks.
fn stopped_toward_with(target: &[u64], leading: bool, ticks: u64, heard_7: u64) -> View {
    let config = majority(&[1, 2, 3]);
    let mut view = View::new();
    let target: Vec<MatchmakerId> = target.iter().copied().map(MatchmakerId).collect();
    let observe = |view: &mut View, tick: u64| {
        if leading {
            view.observe_node(leader(&config, &[]));
            view.observe_node(follower(2, &config));
        } else {
            // Node 2 campaigned last, above the ballot that the others
            // follow.
            view.observe_node(follower(1, &config));
            view.observe_node(NodeFeedback {
                ballot: ballot(LEADS.round + 1, 2),
                ..follower(2, &config)
            });
        }
        view.observe_node(follower(3, &config));
        for id in 0..2 {
            view.observe_matchmaker(MatchmakerFeedback {
                active: false,
                stopped_toward: Some(target.clone()),
                ..matchmaker(id, &config)
            });
        }
        view.observe_matchmaker(matchmaker(2, &config));
        for spare in [5, 7] {
            if spare == 7 && tick >= heard_7 {
                continue;
            }
            view.observe_matchmaker(MatchmakerFeedback {
                active: false,
                ..matchmaker(spare, &config)
            });
        }
    };
    observe(&mut view, 0);
    for tick in 1..=ticks {
        view.tick();
        observe(&mut view, tick);
    }
    view
}

fn spare_matchmakers(ids: &[u64]) -> Spares {
    Spares {
        nodes: Vec::new(),
        matchmakers: ids.iter().copied().map(MatchmakerId).collect(),
    }
}

#[test]
fn rule_3a_finishes_toward_a_new_target_off_a_silent_member() {
    let view = stopped_toward_a_silent_member(true, POLICY.install_ticks);
    assert_eq!(
        evaluate(&view, &spare_matchmakers(&[5]), &POLICY),
        Decision::Order(Order::FinishHandover {
            node: NodeId(1),
            generation: MatchmakerGeneration(0),
            target: vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(5)],
            replaced: vec![MatchmakerId(4)],
        })
    );
}

#[test]
fn rule_3a_keeps_the_target_until_the_stop_stood_long_enough_or_with_no_spare() {
    let kept = Decision::Order(Order::FinishHandover {
        node: NodeId(1),
        generation: MatchmakerGeneration(0),
        target: vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(4)],
        replaced: Vec::new(),
    });
    // The stop is too recent: a member may only restart.
    let view = stopped_toward_a_silent_member(true, POLICY.install_ticks - 1);
    assert_eq!(evaluate(&view, &spare_matchmakers(&[5]), &POLICY), kept);
}

#[test]
fn rule_3a_shrinks_the_target_when_no_spare_covers_a_silent_member() {
    let shrunk = Decision::Order(Order::FinishHandover {
        node: NodeId(1),
        generation: MatchmakerGeneration(0),
        target: vec![MatchmakerId(0), MatchmakerId(1)],
        replaced: vec![MatchmakerId(4)],
    });
    let view = stopped_toward_a_silent_member(true, POLICY.install_ticks);
    // No spare answers: 0 and 1 are a majority of the kept target.
    assert_eq!(evaluate(&view, &spare_matchmakers(&[]), &POLICY), shrunk);
    // A spare inside the kept target is no spare.
    assert_eq!(evaluate(&view, &spare_matchmakers(&[1]), &POLICY), shrunk);
    // With no leader, the node of highest ballot takes the same order.
    let view = stopped_toward_a_silent_member(false, POLICY.install_ticks);
    assert_eq!(
        evaluate(&view, &spare_matchmakers(&[]), &POLICY),
        Decision::Order(Order::FinishHandover {
            node: NodeId(2),
            generation: MatchmakerGeneration(0),
            target: vec![MatchmakerId(0), MatchmakerId(1)],
            replaced: vec![MatchmakerId(4)],
        })
    );
}

#[test]
fn rule_3a_takes_the_spares_that_answer_into_a_shrunk_target() {
    // Two silent members, one spare: the new target drops both silent
    // members and takes the spare.
    let view = stopped_toward(&[0, 1, 2, 4, 6], true, POLICY.install_ticks);
    assert_eq!(
        evaluate(&view, &spare_matchmakers(&[5]), &POLICY),
        Decision::Order(Order::FinishHandover {
            node: NodeId(1),
            generation: MatchmakerGeneration(0),
            target: [0, 1, 2, 5].into_iter().map(MatchmakerId).collect(),
            replaced: vec![MatchmakerId(4), MatchmakerId(6)],
        })
    );
    // A retarget onto a spare, then a second loss: the finish measures
    // against the kept target of the first `Stop`, so one survivor and the
    // spare are a majority of its size.
    let view = stopped_toward(&[0, 4, 6], true, POLICY.install_ticks);
    assert_eq!(
        evaluate(&view, &spare_matchmakers(&[5]), &POLICY),
        Decision::Order(Order::FinishHandover {
            node: NodeId(1),
            generation: MatchmakerGeneration(0),
            target: vec![MatchmakerId(0), MatchmakerId(5)],
            replaced: vec![MatchmakerId(4), MatchmakerId(6)],
        })
    );
}

#[test]
fn rule_3a_waits_for_a_spare_that_may_only_restart() {
    // Spare 7 was heard `max_age + 1` ticks ago: not fresh, not silent.
    let ticks = POLICY.install_ticks;
    let view = stopped_toward_with(&[0, 1, 4], true, ticks, ticks - POLICY.max_age);
    let kept = Decision::Order(Order::FinishHandover {
        node: NodeId(1),
        generation: MatchmakerGeneration(0),
        target: vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(4)],
        replaced: Vec::new(),
    });
    assert_eq!(evaluate(&view, &spare_matchmakers(&[7]), &POLICY), kept);
    // A spare that answers still replaces, one for one.
    assert_eq!(
        evaluate(&view, &spare_matchmakers(&[7, 5]), &POLICY),
        Decision::Order(Order::FinishHandover {
            node: NodeId(1),
            generation: MatchmakerGeneration(0),
            target: vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(5)],
            replaced: vec![MatchmakerId(4)],
        })
    );
    // Silent for longer than `install_ticks`: gone, so the shrink.
    let view = stopped_toward_with(&[0, 1, 4], true, 3 * ticks, ticks);
    assert_eq!(
        evaluate(&view, &spare_matchmakers(&[7]), &POLICY),
        Decision::Order(Order::FinishHandover {
            node: NodeId(1),
            generation: MatchmakerGeneration(0),
            target: vec![MatchmakerId(0), MatchmakerId(1)],
            replaced: vec![MatchmakerId(4)],
        })
    );
}

#[test]
fn rule_3a_never_shrinks_a_target_below_a_majority() {
    // 4, 6 and 8 silent of five, no spare: 0 and 1 are no majority.
    let view = stopped_toward(&[0, 1, 4, 6, 8], true, POLICY.install_ticks);
    let kept = Decision::Order(Order::FinishHandover {
        node: NodeId(1),
        generation: MatchmakerGeneration(0),
        target: [0, 1, 4, 6, 8].into_iter().map(MatchmakerId).collect(),
        replaced: Vec::new(),
    });
    assert_eq!(evaluate(&view, &spare_matchmakers(&[]), &POLICY), kept);
    // One spare for three silent members: three of five, a majority.
    assert_eq!(
        evaluate(&view, &spare_matchmakers(&[5]), &POLICY),
        Decision::Order(Order::FinishHandover {
            node: NodeId(1),
            generation: MatchmakerGeneration(0),
            target: [0, 1, 5].into_iter().map(MatchmakerId).collect(),
            replaced: [4, 6, 8].into_iter().map(MatchmakerId).collect(),
        })
    );
    // Two spares cover two of three: still a shrink, to four.
    assert_eq!(
        evaluate(&view, &spare_matchmakers(&[5, 7]), &POLICY),
        Decision::Order(Order::FinishHandover {
            node: NodeId(1),
            generation: MatchmakerGeneration(0),
            target: [0, 1, 5, 7].into_iter().map(MatchmakerId).collect(),
            replaced: [4, 6, 8].into_iter().map(MatchmakerId).collect(),
        })
    );
}

#[test]
fn rule_3a_replaces_no_member_heard_within_the_install_wait() {
    // Matchmaker 4 reported once, `install_ticks` ticks ago: not silent yet.
    let config = majority(&[1, 2, 3]);
    let mut view = View::new();
    view.observe_matchmaker(MatchmakerFeedback {
        active: false,
        ..matchmaker(4, &config)
    });
    let target = vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(4)];
    for _ in 0..=POLICY.install_ticks {
        view.observe_node(leader(&config, &[]));
        view.observe_node(follower(2, &config));
        view.observe_node(follower(3, &config));
        for id in 0..2 {
            view.observe_matchmaker(MatchmakerFeedback {
                active: false,
                stopped_toward: Some(target.clone()),
                ..matchmaker(id, &config)
            });
        }
        view.observe_matchmaker(matchmaker(2, &config));
        view.observe_matchmaker(MatchmakerFeedback {
            active: false,
            ..matchmaker(5, &config)
        });
        view.tick();
    }
    assert_eq!(
        view.matchmakers()[&MatchmakerId(4)].age,
        POLICY.install_ticks + 1
    );
    assert_eq!(
        evaluate(&view, &spare_matchmakers(&[5]), &POLICY),
        Decision::Order(Order::FinishHandover {
            node: NodeId(1),
            generation: MatchmakerGeneration(0),
            target: vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(5)],
            replaced: vec![MatchmakerId(4)],
        })
    );
    // One tick less: heard within the wait, so kept.
    let mut view = View::new();
    view.observe_matchmaker(MatchmakerFeedback {
        active: false,
        ..matchmaker(4, &config)
    });
    for _ in 0..POLICY.install_ticks {
        view.observe_node(leader(&config, &[]));
        view.observe_node(follower(2, &config));
        view.observe_node(follower(3, &config));
        for id in 0..2 {
            view.observe_matchmaker(MatchmakerFeedback {
                active: false,
                stopped_toward: Some(target.clone()),
                ..matchmaker(id, &config)
            });
        }
        view.observe_matchmaker(matchmaker(2, &config));
        view.observe_matchmaker(MatchmakerFeedback {
            active: false,
            ..matchmaker(5, &config)
        });
        view.tick();
    }
    view.observe_node(leader(&config, &[]));
    for id in 0..2 {
        view.observe_matchmaker(MatchmakerFeedback {
            active: false,
            stopped_toward: Some(target.clone()),
            ..matchmaker(id, &config)
        });
    }
    assert_eq!(
        view.matchmakers()[&MatchmakerId(4)].age,
        POLICY.install_ticks
    );
    assert_eq!(
        view.stopped_for(MatchmakerGeneration(0)),
        Some(POLICY.install_ticks)
    );
    assert_eq!(
        evaluate(&view, &spare_matchmakers(&[5]), &POLICY),
        Decision::Order(Order::FinishHandover {
            node: NodeId(1),
            generation: MatchmakerGeneration(0),
            target,
            replaced: Vec::new(),
        })
    );
}

#[test]
fn the_stop_wait_starts_again_at_a_later_generation_and_names_no_older_one() {
    let config = majority(&[1, 2, 3]);
    let mut view = View::new();
    assert_eq!(view.stopped_for(MatchmakerGeneration(0)), None);
    view.observe_matchmaker(MatchmakerFeedback {
        active: false,
        stopped_toward: Some(vec![MatchmakerId(3), MatchmakerId(4), MatchmakerId(5)]),
        ..matchmaker(0, &config)
    });
    view.tick();
    view.tick();
    assert_eq!(view.stopped_for(MatchmakerGeneration(0)), Some(2));
    let later = MatchmakerSet::new(
        MatchmakerGeneration(1),
        vec![MatchmakerId(3), MatchmakerId(4), MatchmakerId(5)],
    );
    view.observe_matchmaker(MatchmakerFeedback {
        id: MatchmakerId(3),
        set: later,
        active: false,
        stopped_toward: Some(vec![MatchmakerId(6), MatchmakerId(7), MatchmakerId(8)]),
        ..matchmaker(3, &config)
    });
    assert_eq!(view.stopped_for(MatchmakerGeneration(1)), Some(0));
    assert_eq!(view.stopped_for(MatchmakerGeneration(0)), None);
    // A late report of the older stop does not move the wait back.
    view.observe_matchmaker(MatchmakerFeedback {
        active: false,
        stopped_toward: Some(vec![MatchmakerId(3), MatchmakerId(4), MatchmakerId(5)]),
        ..matchmaker(1, &config)
    });
    assert_eq!(view.stopped_for(MatchmakerGeneration(1)), Some(0));
}

#[test]
fn rule_3a_with_no_leader_orders_the_node_of_the_highest_ballot_only_to_replace() {
    let view = stopped_toward_a_silent_member(false, POLICY.install_ticks);
    assert_eq!(
        evaluate(&view, &spare_matchmakers(&[5]), &POLICY),
        Decision::Order(Order::FinishHandover {
            node: NodeId(2),
            generation: MatchmakerGeneration(0),
            target: vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(5)],
            replaced: vec![MatchmakerId(4)],
        })
    );
    // A finish toward the kept target (the stop is too recent to replace
    // a member) is what a campaign does by itself.
    let view = stopped_toward_a_silent_member(false, POLICY.install_ticks - 1);
    assert_eq!(
        evaluate(&view, &spare_matchmakers(&[5]), &POLICY),
        Decision::Hold(HoldReason::NoLeader)
    );
}

#[test]
fn rule_3a_reads_no_stopped_set_of_an_older_generation_or_of_a_stale_feedback() {
    let config = majority(&[1, 2, 3]);
    let target = vec![MatchmakerId(4), MatchmakerId(5), MatchmakerId(6)];
    // The set of generation 0 stopped, and generation 1 serves.
    let mut view = view_of(&config, &[], &[1, 2, 3]);
    view.observe_matchmaker(MatchmakerFeedback {
        active: false,
        stopped_toward: Some(target.clone()),
        ..matchmaker(0, &config)
    });
    for id in 4..7 {
        view.observe_matchmaker(MatchmakerFeedback {
            id: MatchmakerId(id),
            set: MatchmakerSet::new(
                MatchmakerGeneration(1),
                vec![MatchmakerId(4), MatchmakerId(5), MatchmakerId(6)],
            ),
            ..matchmaker(id, &config)
        });
    }
    assert_eq!(decide(&view), Decision::Steady);

    // A stale feedback of a stopped member.
    let mut view = View::new();
    view.observe_matchmaker(MatchmakerFeedback {
        active: false,
        stopped_toward: Some(target),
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
    assert_eq!(decide(&view), Decision::Hold(HoldReason::Phase1Lost));
    let view = view_of(&config, &[(3, 9)], &[1, 2]);
    assert_ne!(decide(&view), Decision::Hold(HoldReason::Phase1Lost));
}

#[test]
fn rule_4_holds_without_a_fresh_member_in_a_column_of_a_grid() {
    // Phase 1 on the full grid needs one member of each column.
    let config = grid();
    let view = view_of(&config, &[], &[1, 3]);
    assert_eq!(
        decide(&view),
        Decision::Hold(HoldReason::Phase1Lost),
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
    Decision::Order(Order::Reconfigure {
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
        Decision::Hold(HoldReason::GcNotEffective)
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
    // A fresh proxy's pool.
    let (_, mut view) = silent_three(&[4]);
    view.observe_proxy(ProxyFeedback {
        id: ProxyId(0),
        ballot: LEADS,
        pool: ids(&[1, 2, 3]),
    });
    assert_eq!(
        evaluate(&view, &nodes(&[spare(4)]), &POLICY),
        not_admitted,
        "proxy"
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
    let Decision::Order(Order::Reconfigure {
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
            matchmakers: 3,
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

// ---- rule 15 --------------------------------------------------------------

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

fn republish_to(matchmaker: u64) -> Decision {
    Decision::Order(Order::Republish {
        leader: NodeId(1),
        generation: MatchmakerGeneration(1),
        matchmaker: MatchmakerId(matchmaker),
    })
}

#[test]
fn rule_15_tells_a_member_that_missed_the_publication() {
    let config = majority(&[1, 2, 3]);
    // Matchmaker 2 froze generation 0 and never heard the successor.
    let view = lagging_view(
        &config,
        MatchmakerFeedback {
            active: false,
            stopped_toward: Some(second_set().members().to_vec()),
            ..matchmaker(2, &config)
        },
    );
    assert_eq!(decide(&view), republish_to(2));
    // It holds the bootstrap of generation 1, and was never told.
    let view = lagging_view(
        &config,
        MatchmakerFeedback {
            set: second_set(),
            active: false,
            ..matchmaker(2, &config)
        },
    );
    assert_eq!(decide(&view), republish_to(2));
}

#[test]
fn rule_15_tells_nothing_to_a_member_that_serves_or_to_a_set_never_published() {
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
fn rule_15_takes_the_place_of_a_hold_never_of_an_order() {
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
    assert_eq!(evaluate(&view, &nodes(&[]), &POLICY), republish_to(2));
}

#[test]
fn rule_15_tells_a_member_two_generations_behind_at_each_evaluation() {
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
    let told = Decision::Order(Order::Republish {
        leader: NodeId(1),
        generation: MatchmakerGeneration(2),
        matchmaker: MatchmakerId(2),
    });
    assert_eq!(decide(&view), told);
    // A member that cannot activate (it lost its store) is told again at
    // each evaluation, while its feedback is fresh (L26).
    view.tick();
    assert_eq!(decide(&view), told);
}

#[test]
fn rule_2_orders_the_leader_down_when_a_member_is_stranded_above_it() {
    // A member of `C` whose belief is a reconfiguration that leaves it
    // outside and that no matchmaker quorum takes: it promised above the
    // leader, so it never learns `C`, and it never campaigns.
    let config = majority(&[1, 2, 3]);
    let mut view = view_of(&config, &[], &[1, 2, 3]);
    view.observe_node(NodeFeedback {
        ballot: ballot(6, 3),
        acceptors: majority(&[4, 5]),
        ..follower(3, &config)
    });
    assert_eq!(
        decide(&view),
        Decision::Order(Order::StepDown {
            leader: NodeId(1),
            ballot: LEADS,
        })
    );
}
