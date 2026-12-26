use paros_consensus::NodeId;
use paros_metrics::{MemoryMetrics, check_definitions};

use super::*;

#[test]
fn the_definitions_are_sound() {
    assert_eq!(check_definitions(&DEFINITIONS), Ok(()));
}

#[test]
fn a_node_that_ends_gives_back_what_it_holds() {
    let metrics = MemoryMetrics::new();
    let mut numbers = NodeNumbers::new(&metrics, 8);
    let other = NodeNumbers::new(&metrics, 8);
    let value = |level: &'static Definition, labels: &[&'static str]| metrics.value(level, labels);
    for (waiting, reads) in [(3, 1), (2, 5)] {
        numbers.holds(&Holds {
            waiting,
            reads,
            remembered: 0,
            leads: true,
        });
    }
    assert_eq!(value(WRITES_WAITING.definition(), &[]), Some(2));
    assert_eq!(value(CALLS_HELD.definition(), &[READ]), Some(5));
    assert_eq!(value(CALLS_HELD.definition(), &[REMEMBERED]), Some(0));
    assert_eq!(value(CALLS_HELD_LIMIT.definition(), &[READ]), Some(16));
    assert_eq!(value(LEADS.definition(), &[]), Some(1));
    drop(numbers);
    for (level, labels) in [
        (WRITES_WAITING.definition(), &[] as &[_]),
        (CALLS_HELD.definition(), &[READ]),
        (LEADS.definition(), &[]),
    ] {
        assert_eq!(value(level, labels), Some(0), "{level:?}");
    }
    assert_eq!(value(CALLS_HELD_LIMIT.definition(), &[READ]), Some(8));
    drop(other);
}

#[test]
fn a_controller_waits_for_one_thing_at_a_time() {
    let metrics = MemoryMetrics::new();
    let mut holding = Holding::new(&metrics);
    let value = |reason: &'static str| metrics.value(HOLDING.definition(), &[reason]);
    let no_spare = HoldReason::NoSpare { node: NodeId(1) };
    holding.set(Some(&HoldReason::NoLeader));
    holding.set(Some(&no_spare));
    // The same reason for another node.
    holding.set(Some(&HoldReason::NoSpare { node: NodeId(2) }));
    assert_eq!((value("no_leader"), value("no_spare")), (Some(0), Some(1)));
    holding.set(None);
    assert_eq!(value("no_spare"), Some(0));
    holding.set(Some(&no_spare));
    drop(holding);
    assert_eq!(value("no_spare"), Some(0));
}
