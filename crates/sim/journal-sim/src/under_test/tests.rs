//! The time that a disk may be late, the guard of the operator's moves, and the
//! rule that the judge of the declared nodes expects, on hand-written lost nodes.

use std::collections::BTreeSet;
use std::time::Duration;

use async_trait::async_trait;
use moonpool_sim::{
    Keep, SimContext, SimulationBuilder, SimulationResult, TimeProvider as _, Workload,
};
use paros_consensus::NodeId;
use paros_consensus::membership::QuorumSystem;
use paros_journal::config::Tunables;

use super::silence::Progress;
use super::{Asked, learned_late, quorum_kept, rules_due};
use crate::topology::TaskId;

#[test]
fn a_target_keeps_a_majority_and_not_one_node_less() {
    let lost: BTreeSet<TaskId> = [TaskId(0)].into_iter().collect();
    assert!(quorum_kept(
        QuorumSystem::Majority,
        &lost,
        &[TaskId(0), TaskId(1), TaskId(2)]
    ));
    let lost: BTreeSet<TaskId> = [TaskId(0), TaskId(1)].into_iter().collect();
    assert!(!quorum_kept(
        QuorumSystem::Majority,
        &lost,
        &[TaskId(0), TaskId(1), TaskId(2)]
    ));
}

#[test]
fn a_target_with_a_repeated_node_counts_it_once() {
    // Node 2 lost. The journal takes the target [0, 2, 0] as {0, 2}, which
    // the lost node leaves with no majority.
    let lost: BTreeSet<TaskId> = [TaskId(2)].into_iter().collect();
    assert!(!quorum_kept(
        QuorumSystem::Majority,
        &lost,
        &[TaskId(0), TaskId(2), TaskId(0)]
    ));
    assert!(quorum_kept(
        QuorumSystem::Majority,
        &lost,
        &[TaskId(0), TaskId(1), TaskId(2)]
    ));
}

#[test]
fn a_grid_target_keeps_all_but_one_node() {
    let grid = QuorumSystem::Grid { rows: 2, cols: 2 };
    let target = [TaskId(0), TaskId(1), TaskId(2), TaskId(3)];
    let lost: BTreeSet<TaskId> = [TaskId(0)].into_iter().collect();
    assert!(quorum_kept(grid, &lost, &target));
    // Two lost nodes may be a whole column: no copy of a chosen value is left.
    let lost: BTreeSet<TaskId> = [TaskId(0), TaskId(3)].into_iter().collect();
    assert!(!quorum_kept(grid, &lost, &target));
}

/// What [`rules_due`] gives a majority journal whose node 7 lost its store,
/// with the hosts `declared`: each host has the number of its node.
fn due(in_force: &[&[u64]], asked: &[&[u64]], declared: &[&[u64]]) -> Vec<Keep> {
    let ids = |config: &&[u64]| config.iter().copied().map(NodeId).collect::<Vec<_>>();
    let log = Asked::default();
    for config in asked {
        log.add(&ids(config));
    }
    let lost = BTreeSet::from([NodeId(7)]);
    let named = |config: &[NodeId]| {
        let named = config.iter().filter(|id| !lost.contains(id));
        named.map(|id| id.0.to_string()).collect::<Vec<_>>()
    };
    let in_force: Vec<_> = in_force.iter().map(ids).collect();
    let declared: Vec<_> = declared.iter().map(|set| named(&ids(set))).collect();
    let asked = log.lock().clone();
    rules_due(Keep::Majority, &in_force, &asked, &declared, &lost, named)
}

#[test]
fn a_target_that_names_a_node_twice_asks_for_its_real_size() {
    let rules = due(
        &[&[0, 1, 2]],
        &[&[0, 1, 2], &[1, 3, 7, 1]],
        &[&[0, 1, 2], &[1, 3]],
    );
    assert_eq!(rules, [Keep::AtLeast(2)]);
}

#[test]
fn a_target_that_the_leader_does_not_report_asks_for_its_whole_size() {
    let (first, target): (&[u64], &[u64]) = (&[0, 1, 2], &[0, 1, 2, 3, 7]);
    let rules = due(&[first], &[first, target], &[first, &[0, 1, 2, 3]]);
    assert_eq!(rules, [Keep::AtLeast(3)]);
}

#[test]
fn a_whole_configuration_in_force_has_the_rule_of_the_journal() {
    let rules = due(&[&[0, 1, 2]], &[&[0, 1, 2], &[0, 1, 2, 7]], &[&[0, 1, 2]]);
    assert_eq!(rules, [Keep::Majority]);
}

#[test]
fn a_lost_member_in_force_keeps_the_need_of_the_largest_configuration() {
    let three: &[u64] = &[0, 1, 7];
    let five: &[u64] = &[0, 1, 2, 3, 7];
    assert_eq!(due(&[three], &[three], &[three]), [Keep::AtLeast(2)]);
    let both = [three, five];
    assert_eq!(due(&both, &both, &both), [Keep::AtLeast(3)]);
}

#[test]
fn a_second_set_with_the_hosts_in_force_is_a_target() {
    let (first, target): (&[u64], &[u64]) = (&[0, 1, 2], &[0, 1, 2, 3, 7]);
    let other: &[u64] = &[0, 1, 2, 7];
    let rules = due(&[first], &[first, target, other], &[first, first]);
    assert_eq!(rules, [Keep::Majority, Keep::AtLeast(2), Keep::AtLeast(3)]);
}

#[test]
#[should_panic(expected = "the run asked for")]
fn a_set_that_nobody_asked_for_is_a_fault() {
    due(&[&[0, 1, 2]], &[&[0, 1, 2]], &[&[0, 1, 2], &[3, 4, 5]]);
}

/// A learned record goes to the disk with the next report, and after a second
/// without one.
#[test]
fn a_learned_record_is_late_by_one_report_period_or_a_second() {
    let late = [1, 5, 100, u64::MAX].map(learned_late);
    assert_eq!(late, [50, 250, 1050, 1050].map(Duration::from_millis));
}

/// Tunables that are not the default ones.
const SLOW: Tunables = Tunables {
    tick: Duration::from_millis(80),
    resend: Duration::from_millis(900),
    call_timeout: Duration::from_secs(5),
    ..Tunables::DEFAULT
};

/// A connection of a handle that runs with [`SLOW`].
struct Connected;

#[async_trait]
impl Workload for Connected {
    fn name(&self) -> &'static str {
        "the silence of one connection"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let time = ctx.time();
        let progress = Progress::new(time.clone(), SLOW);
        // What moved counts as moving for some time, and nothing moves after it.
        progress.link_moves();
        let _ = time.sleep(Duration::from_secs(1)).await;
        let moved = 2 * SLOW.tick;
        assert_eq!(progress.quiet() + moved, Duration::from_secs(1));
        progress.is_underway();
        let _ = time.sleep(Duration::from_secs(1)).await;
        let moved = moved + SLOW.resend;
        assert_eq!(progress.quiet() + moved, Duration::from_secs(2));
        // The client looks at each tick.
        let asked = time.now();
        progress.silent().await;
        let end = asked + SLOW.call_timeout;
        assert!((end..=end + SLOW.tick).contains(&time.now()));
        Ok(())
    }
}

#[test]
fn a_client_counts_the_silence_with_the_tunables_of_its_handle() {
    let report = SimulationBuilder::new()
        .workload_factory(|| Box::new(Connected))
        .set_iterations(1)
        .run()
        .expect("the simulation is configured");
    assert!(report.seeds_failing.is_empty(), "{report:?}");
}
