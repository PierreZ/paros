//! The journal controller heals one journal.
//!
//! A driver reads the `feedback()` of each deployment of a journal and gives
//! it to the controller's [`View`]. At each of its ticks the controller ages
//! the view and calls [`evaluate`], which gives at most one order. The driver
//! carries the order with the calls of `paros-consensus` that it already
//! makes (`ColocatedNode::order_configuration`, `check_retirement`, `may_retire`).
//!
//! Here the feedback is written by hand, as it arrives from the wire, so
//! that each step shows one rule:
//!
//! 1. Nodes 1, 2 and 3 run the journal, node 1 leads, and three matchmakers
//!    agree: the controller is `Steady`.
//! 2. Node 3 stops. The leader misses it in two `CheckQuorum` windows and
//!    node 3 sends no feedback, so it is silent. With no spare, the
//!    controller holds.
//! 3. The driver offers node 4. The controller, the owner of acceptor
//!    configurations, orders the leader to take `{1, 2, 4}`: the leader
//!    stores it and moves to it.
//! 4. The leader made a GC floor effective on `{1, 2, 4}`. Node 3 runs again
//!    outside it and waits for the check of the matchmakers: the controller
//!    orders its retirement.
//! 5. Every member works, and the driver wants node 2 out. The controller
//!    orders the leader to take the spare 5 in its place. Node 2 is then
//!    outside, as node 3 in step 4.
//! 6. Matchmaker 2 restarts on a store that lost what it held: it boots
//!    inactive, and no `Chosen` can activate it. Once the set served for
//!    `install_ticks`, the controller orders the leader to hand the set over
//!    to `{0, 1, 3}`, with the spare matchmaker 3 in place of matchmaker 2.
//!    The retirement of node 3 waits: its check needs every member of the
//!    set.
//!
//! Run it with `cargo run -p paros-controller --example heal`.

use std::collections::BTreeSet;

use paros_consensus::contract::feedback::{LeaderFeedback, MatchmakerFeedback, NodeFeedback};
use paros_consensus::contract::write::{Bound, RetireMark};
use paros_consensus::membership::{
    AcceptorConfig, MatchmakerGeneration, MatchmakerId, MatchmakerSet, QuorumSystem,
};
use paros_consensus::{Ballot, NodeId};
use paros_controller::{Decision, HoldReason, Order, Policy, Spares, View, evaluate};

/// A feedback is fresh for 4 ticks of the controller, a member is silent
/// after 2 missed windows, and a matchmaker that does not serve the set in
/// force is stuck once the set served for 8 ticks. The caller chooses them:
/// the core has no default.
const POLICY: Policy = Policy {
    max_age: 4,
    silent_windows: 2,
    install_ticks: 8,
};

/// The ballot of node 1's leadership, and the ballot its configuration is
/// bound to.
const LEADS: Ballot = Ballot {
    round: 5,
    node: NodeId(1),
    step: 0,
};
const SINCE: Ballot = Ballot {
    round: 4,
    node: NodeId(1),
    step: 0,
};

fn majority(members: &[u64]) -> AcceptorConfig {
    AcceptorConfig::new(
        members.iter().copied().map(NodeId).collect(),
        QuorumSystem::Majority,
    )
}

/// What node `id` reports while it follows node 1 on `config`.
fn node(id: u64, config: &AcceptorConfig) -> NodeFeedback {
    NodeFeedback {
        id: NodeId(id),
        ballot: LEADS,
        acceptors: config.clone(),
        since: SINCE,
        next_member: config.contains(NodeId(id)),
        pool: (1..=5).map(NodeId).collect(),
        campaign: config.clone(),
        campaign_bound: Bound::Heard(SINCE),
        retire_mark: RetireMark::default(),
        retirement_unchecked: None,
        matchmakers: Some(MatchmakerGeneration(0)),
        leading: None,
    }
}

/// What node 1 reports while it leads `config`.
fn leader(config: &AcceptorConfig, missed: &[(u64, u64)], floor: Option<Ballot>) -> NodeFeedback {
    NodeFeedback {
        leading: Some(LeaderFeedback {
            settled: true,
            prior: Vec::new(),
            prior_cut: 0,
            gc_effective: floor,
            missed: missed.iter().map(|(id, w)| (NodeId(*id), *w)).collect(),
        }),
        ..node(1, config)
    }
}

/// What matchmaker `id` reports: it serves the set `{0, 1, 2}` and holds
/// `config` as the configuration in force.
fn matchmaker(id: u64, config: &AcceptorConfig, since: Ballot) -> MatchmakerFeedback {
    MatchmakerFeedback {
        id: MatchmakerId(id),
        set: MatchmakerSet::new(MatchmakerGeneration(0), (0..3).map(MatchmakerId).collect()),
        active: true,
        stopped: false,
        successor: None,
        lost: false,
        retired: Vec::new(),
        reconfigured: Some((since, config.clone())),
        registered: Some((since, config.clone())),
        unretired: Some((since, config.clone())),
    }
}

fn main() {
    let first = majority(&[1, 2, 3]);
    let mut view = View::new();

    println!("== 1. the journal is whole");
    view.observe_node(leader(&first, &[], None));
    view.observe_node(node(2, &first));
    view.observe_node(node(3, &first));
    for id in 0..3 {
        view.observe_matchmaker(matchmaker(id, &first, SINCE));
    }
    assert_eq!(
        evaluate(&view, &Spares::default(), &POLICY),
        Decision::Steady
    );
    println!("   steady");

    println!("== 2. node 3 stops, and no spare is offered");
    // Node 3 sends no more feedback. Its last one gets older at each tick,
    // while the leader, node 2 and the matchmakers keep reporting.
    for _ in 0..=POLICY.max_age {
        view.tick();
        view.observe_node(leader(&first, &[(3, 2)], None));
        view.observe_node(node(2, &first));
        for id in 0..3 {
            view.observe_matchmaker(matchmaker(id, &first, SINCE));
        }
    }
    let hold = evaluate(&view, &Spares::default(), &POLICY);
    assert_eq!(
        hold,
        Decision::Hold(HoldReason::NoSpare { node: NodeId(3) })
    );
    println!("   {hold:?}");

    println!("== 3. the driver offers node 4");
    view.observe_node(node(4, &first));
    let spares = Spares {
        nodes: vec![NodeId(4)],
        waiting: Vec::new(),
        leaving: BTreeSet::new(),
        matchmakers_leaving: BTreeSet::new(),
        matchmakers: Vec::new(),
    };
    let Decision::Order(Order::Configure {
        leader: who,
        ballot,
        since,
        config,
    }) = evaluate(&view, &spares, &POLICY)
    else {
        panic!("the controller orders a configuration");
    };
    // The driver carries the order only to the leadership that the view
    // saw: it compares the three with the node before it calls
    // `ColocatedNode::order_configuration(&config)`.
    assert_eq!((who, ballot, since), (NodeId(1), LEADS, SINCE));
    assert_eq!(config, majority(&[1, 2, 4]));
    println!("   node {who} is ordered {:?}", config.members());

    println!("== 4. the new configuration is in force, and node 3 is back outside it");
    let next = config;
    let bound = Ballot {
        round: 6,
        node: NodeId(1),
        step: 0,
    };
    let floor = bound;
    view.observe_node(NodeFeedback {
        since: bound,
        ballot: bound,
        ..leader(&next, &[], Some(floor))
    });
    for id in [2, 4] {
        view.observe_node(NodeFeedback {
            since: bound,
            ballot: bound,
            ..node(id, &next)
        });
    }
    for id in 0..3 {
        view.observe_matchmaker(matchmaker(id, &next, bound));
    }
    // Node 3 restarts, hears the floor in a beat of node 1, and may retire
    // once the matchmakers check that no registration names it.
    view.observe_node(NodeFeedback {
        ballot: bound,
        since: bound,
        retirement_unchecked: Some(floor),
        ..node(3, &next)
    });
    let order = evaluate(&view, &spares, &POLICY);
    assert_eq!(
        order,
        Decision::Order(Order::Retire {
            node: NodeId(3),
            watermark: floor,
        })
    );
    println!("   {order:?}: its driver calls check_retirement, then may_retire");

    leaves(&next, bound);
    stuck_matchmaker(&mut view, &next, bound, spares);
}

/// Step 5: every member works, and the driver wants node 2 out.
fn leaves(config: &AcceptorConfig, bound: Ballot) {
    println!("== 5. every member works, and the driver wants node 2 out");
    let mut view = View::new();
    let runs = |feedback: NodeFeedback| NodeFeedback {
        since: bound,
        ballot: bound,
        ..feedback
    };
    view.observe_node(runs(leader(config, &[], Some(bound))));
    for id in [2, 4, 5] {
        view.observe_node(runs(node(id, config)));
    }
    for id in 0..3 {
        view.observe_matchmaker(matchmaker(id, config, bound));
    }
    let spares = Spares {
        nodes: vec![NodeId(5)],
        leaving: BTreeSet::from([NodeId(2)]),
        ..Spares::default()
    };
    let Decision::Order(Order::Configure { config, .. }) = evaluate(&view, &spares, &POLICY) else {
        panic!("the controller orders a configuration");
    };
    assert_eq!(config, majority(&[1, 4, 5]));
    println!(
        "   ordered {:?}: node 2 retires later, as node 3",
        config.members()
    );
}

/// Step 6: matchmaker 2 boots inactive, and the driver offers matchmaker 3.
fn stuck_matchmaker(view: &mut View, next: &AcceptorConfig, bound: Ballot, spares: Spares) {
    let floor = bound;
    println!("== 6. matchmaker 2 boots inactive, and the driver offers matchmaker 3");
    let spares = Spares {
        matchmakers: vec![MatchmakerId(3)],
        ..spares
    };
    let lost = MatchmakerFeedback {
        active: false,
        ..matchmaker(2, next, bound)
    };
    let spare = MatchmakerFeedback {
        id: MatchmakerId(3),
        active: false,
        reconfigured: None,
        registered: None,
        unretired: None,
        ..matchmaker(3, next, bound)
    };
    for _ in 0..POLICY.install_ticks {
        view.tick();
        view.observe_node(NodeFeedback {
            since: bound,
            ballot: bound,
            ..leader(next, &[], Some(floor))
        });
        for id in [2, 4] {
            view.observe_node(NodeFeedback {
                since: bound,
                ballot: bound,
                ..node(id, next)
            });
        }
        view.observe_node(NodeFeedback {
            ballot: bound,
            since: bound,
            retirement_unchecked: Some(floor),
            ..node(3, next)
        });
        for id in 0..2 {
            view.observe_matchmaker(matchmaker(id, next, bound));
        }
        view.observe_matchmaker(lost.clone());
        view.observe_matchmaker(spare.clone());
    }
    let order = evaluate(view, &spares, &POLICY);
    assert_eq!(
        order,
        Decision::Order(Order::RunHandover {
            set: MatchmakerSet::new(
                MatchmakerGeneration(0),
                vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(2)],
            ),
            target: vec![MatchmakerId(0), MatchmakerId(1), MatchmakerId(3)],
        })
    );
    println!("   {order:?}: the controller runs the handover itself");
}
