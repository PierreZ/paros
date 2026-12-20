//! The walks as a Specular trace harness (`consensus_sim::specular`): each
//! harness finds walks that meet every rule of its view, and writes each
//! kept walk as a Specular NDJSON file. A rule that no walk meets leaves a
//! step that Specular never sees: add the walk move or the steer that
//! reaches it.

use consensus_sim::specular::{Control, Harness};

/// The harnesses whose name starts with `prefix` meet their rules and
/// write their traces.
fn harnesses_meet_their_rules(prefix: &str) {
    let mut found = false;
    for harness in Harness::all() {
        let name = harness.name();
        if !name.starts_with(prefix) {
            continue;
        }
        found = true;
        let search = harness.traces();
        assert!(
            search.unmet.is_empty(),
            "{name}: no walk meets {:?}",
            search.unmet
        );
        assert!(!search.recorded.is_empty(), "{name}: no trace");
        for recorded in &search.recorded {
            assert!(
                !recorded.trace.is_empty(),
                "{name} seed {}: an empty trace",
                recorded.seed
            );
            let text = recorded
                .trace
                .to_specular_ndjson()
                .unwrap_or_else(|err| panic!("{name} seed {}: {err}", recorded.seed));
            assert_eq!(
                text.lines().count(),
                recorded.trace.len() + 1,
                "{name} seed {}: one config line and one line per event",
                recorded.seed
            );
        }
    }
    assert!(found, "no harness is named {prefix}*");
}

#[test]
fn the_decree_walks_meet_their_rules() {
    harnesses_meet_their_rules("decree-");
}

#[test]
fn the_batcher_walks_meet_their_rules() {
    harnesses_meet_their_rules("batcher");
}

#[test]
fn the_multi_paxos_walks_meet_their_rules() {
    harnesses_meet_their_rules("multi_paxos-");
}

#[test]
fn the_proxy_leader_walks_meet_their_rules() {
    harnesses_meet_their_rules("proxy_leader-");
}

#[test]
fn the_matchmaker_walks_meet_their_rules() {
    harnesses_meet_their_rules("matchmaker");
}

#[test]
fn the_read_walks_meet_their_rules() {
    harnesses_meet_their_rules("reads-");
}

#[test]
fn the_truncation_walks_meet_their_rules() {
    harnesses_meet_their_rules("truncation-");
}

#[test]
fn the_compartment_walks_meet_their_rules() {
    harnesses_meet_their_rules("compartments-");
}

#[test]
fn the_disk_fault_walks_meet_their_rules() {
    harnesses_meet_their_rules("faults-");
}

#[test]
fn the_retirement_walks_meet_their_rules() {
    harnesses_meet_their_rules("retire-");
}

#[test]
fn the_handover_walks_meet_their_rules() {
    harnesses_meet_their_rules("handover-");
}

#[test]
fn every_harness_has_a_test() {
    let prefixes = [
        "decree-",
        "batcher",
        "multi_paxos-",
        "proxy_leader-",
        "matchmaker",
        "reads-",
        "truncation-",
        "compartments-",
        "faults-",
        "retire-",
        "handover-",
    ];
    for harness in Harness::all() {
        let name = harness.name();
        assert!(
            prefixes.iter().any(|p| name.starts_with(p)),
            "{name}: no test of tests/specular.rs walks it"
        );
    }
}

/// Each control keeps some walk that every oracle passed and in which the
/// planted bug changed a step (`Control::traces` keeps no other walk): the
/// bug is in its traces, for a model to refuse.
#[test]
fn every_control_has_traces_that_hold_the_bug() {
    for control in Control::all() {
        let name = control.name();
        let recorded = control.traces();
        assert!(
            !recorded.is_empty(),
            "control {name}: no walk within the seed bound holds the bug and passes the oracles"
        );
        for one in &recorded {
            assert!(
                one.trace.to_specular_ndjson().is_ok(),
                "control {name} seed {}",
                one.seed
            );
        }
    }
}
