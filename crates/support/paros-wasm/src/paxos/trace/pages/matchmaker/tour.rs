//! The tour run of Matchmaker Paxos (tour plan §5.5): chapter 7, "Change the
//! acceptors". One world with no restart of the world, and the narrator
//! makes each change and each fault in it: the matchmakers before Phase 1, a
//! new set of acceptors as a new ballot, the crash of the leader, a Phase 1
//! over the old set and the new one, and the retirement of the acceptor that
//! left.

use super::{LEVEL, chosen_at, leads, matchmaking, prepare_to};
use crate::paxos::action::{Action, BallotSpec};
use crate::paxos::level::common::{crash, propose, start_election as elect};
use crate::paxos::trace::pages::{any, log_outcome, touches};
use crate::paxos::trace::{Recorder, Scenario};
use paros_consensus::NodeId;

/// Chapter 7: the matchmakers, a change of the acceptors, the leader's
/// crash, and the retirement of node 2.
pub(super) fn tour() -> Scenario {
    let mut run = Recorder::new(LEVEL);
    run.tour("matchmakers", "Change the acceptors");
    run.beat(
        "Nodes 0, 1 and 2 are the acceptors. Two matchmakers keep which acceptors each ballot \
         uses. Node 3 waits outside.",
    )
    .beat(
        "To lead, node 0 first registers ballot 1.0 with acceptors 0, 1 and 2 at the matchmakers.",
    )
    .more("base")
    .play(elect(0), "node 0 starts an election")
    .settle(matchmaking)
    .holds(
        prepare_to(1),
        "the Prepare leaves only after the matchmakers answered",
    )
    .beat("Only now does node 0 send its Prepare. Two promises of three: node 0 leads.")
    .settle(any)
    .holds(leads(0), "node 0 leads")
    .beat("A client writes alpha. Two votes of three choose it at slot 0.")
    .play(propose(0, "alpha"), "the client writes alpha")
    .settle(any)
    .holds(chosen_at(0, "alpha"), "alpha is chosen at slot 0")
    .beat("Now node 2 must leave, and node 3 takes its place.")
    .beat(
        "A set never changes in place. Node 0 registers the next step of its ballot, 1.0.1, \
         with acceptors 0, 1 and 3.",
    )
    .more("replace")
    .play(
        Action::Reconfigure {
            node: 0,
            members: vec![0, 1, 3],
            quorum: None,
        },
        "the operator replaces node 2 with node 3",
    )
    .settle(matchmaking)
    .holds(
        |world| prepare_to(1)(world) && !prepare_to(3)(world),
        "the Prepare of ballot 1.0.1 goes to the old set only",
    )
    .beat(
        "Node 0 already leads: no Phase 1 on the new set. A Prepare seals the old set. Node 0 \
         leads at 1.0.1 with acceptors 0, 1 and 3.",
    )
    .settle(any)
    .holds(leads(0), "node 0 leads again")
    .beat("The new set chooses bravo at slot 1.")
    .play(propose(0, "bravo"), "the client writes bravo")
    .settle(any)
    .holds(chosen_at(1, "bravo"), "bravo is chosen at slot 1");
    crash_and_retire(&mut run);
    run.finish("tour", "Change the acceptors", log_outcome)
}

/// The leader crashes, node 1 takes over with a Phase 1 over both sets,
/// then the old set is forgotten and node 2 retires.
fn crash_and_retire(run: &mut Recorder) {
    run.beat("Now node 0 crashes.")
        .more("leader-crash")
        .play(crash(0), "node 0 crashes")
        .beat(
            "Node 1 registers ballot 2.1. The matchmakers report two sets: 0, 1, 2 for ballot 1.0 \
             and 0, 1, 3 for ballot 1.0.1.",
        )
        .play(elect(1), "node 1 starts an election")
        .settle_dropping(touches(0))
        .holds(leads(1), "node 1 leads")
        .beat(
            "Phase 1 needs a majority of each set. Node 2 is not in the new set, but its promise still \
             counts for the old one.",
        );
    run.beat("Node 1 beats. Its ballot holds, so the matchmakers forget the sets below it.");
    let mut watermark = None;
    for _ in 0..12 {
        watermark = run
            .world()
            .log()
            .and_then(|log| log.gc_effective(NodeId(1)))
            .map(|(ballot, _)| ballot);
        if watermark.is_some() {
            break;
        }
        run.play(Action::Tick { node: 1 }, "the leader's clock ticks")
            .settle_dropping(touches(0));
    }
    let watermark = watermark.expect("a matchmaker quorum holds the floor");
    let retire_node_2 = || Action::Retire {
        node: 1,
        target: 2,
        gc_watermark: Some(BallotSpec::of(watermark)),
    };
    run.beat("No set names node 2 now, so it retires.")
        .play(retire_node_2(), "the operator asks node 2 to retire")
        .settle_dropping(touches(0))
        .play(retire_node_2(), "the operator retires node 2")
        .settle_dropping(touches(0))
        .holds(
            |world| world.nodes.iter().any(|node| node.id == 2 && !node.alive),
            "node 2 is retired",
        )
        .beat("A new set is a new ballot.")
        .more("break-the-rule");
}
