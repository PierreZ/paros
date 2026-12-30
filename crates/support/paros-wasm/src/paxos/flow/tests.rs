//! The flow moves the messages of the roles of `paros-consensus` and
//! nothing else: a write reaches the client, a read is served, a dead
//! acceptor is replaced by the spare, and a new leader takes over.

use super::{Flow, Move};

fn act(flow: &mut Flow, action: &Move) {
    flow.act(action.clone())
        .unwrap_or_else(|why| panic!("{action:?}: {why}"));
}

fn write(flow: &mut Flow, value: &str) {
    act(
        flow,
        &Move::Write {
            value: value.to_string(),
        },
    );
    act(flow, &Move::Settle);
    // A batcher sends a batch at its next beat when it is not full.
    act(flow, &Move::Tick);
    act(flow, &Move::Settle);
}

#[test]
fn acceptor_1_leads_a_grid_of_four_with_one_spare() {
    let view = Flow::new().view();
    assert_eq!(view.leader.as_deref(), Some("n1"));
    let grid: Vec<_> = view
        .lanes
        .iter()
        .filter(|lane| lane.grid.is_some())
        .map(|lane| lane.id.clone())
        .collect();
    assert_eq!(grid, ["n1", "n2", "n3", "n4"]);
    let spares: Vec<_> = view
        .lanes
        .iter()
        .filter(|lane| lane.spare)
        .map(|lane| lane.id.clone())
        .collect();
    assert_eq!(spares, ["n5"]);
    assert!(view.wire.is_empty(), "the setup settles");
}

#[test]
fn a_write_goes_through_a_batcher_a_proxy_leader_a_column_and_reaches_the_client() {
    let mut flow = Flow::new();
    act(
        &mut flow,
        &Move::Write {
            value: "hello".to_string(),
        },
    );
    let view = flow.view();
    assert_eq!(view.wire.len(), 1);
    assert_eq!(
        (view.wire[0].from.as_str(), view.wire[0].to.as_str()),
        ("client", "b0")
    );
    act(&mut flow, &Move::Next);
    act(&mut flow, &Move::Tick);
    // The batch goes to the leader, then the leader's Accept to one proxy leader.
    let kinds: Vec<String> = flow
        .view()
        .wire
        .iter()
        .map(|m| format!("{} {}>{}", m.kind, m.from, m.to))
        .collect();
    assert!(kinds.iter().any(|k| k == "Batch b0>n1"), "{kinds:?}");
    act(&mut flow, &Move::Settle);
    let view = flow.view();
    assert!(view.safe);
    assert!(
        view.heard
            .iter()
            .any(|h| h.starts_with("The client hears: written at position 0")),
        "{:?}",
        view.heard
    );
    let slot = view
        .log
        .iter()
        .find(|slot| slot.values.iter().any(|(v, _)| v.contains("hello")))
        .expect("a slot holds hello");
    assert_eq!(slot.values.len(), 1);
    let learners = &slot.values[0].1;
    for replica in ["r0", "r1", "r2"] {
        assert!(
            learners.iter().any(|l| l == replica),
            "{replica} learns hello: {learners:?}"
        );
    }
}

#[test]
fn a_lost_accept_leaves_the_write_unanswered_until_a_new_round() {
    let mut flow = Flow::new();
    act(
        &mut flow,
        &Move::Write {
            value: "x".to_string(),
        },
    );
    act(&mut flow, &Move::Next);
    act(&mut flow, &Move::Tick);
    // Carry each message, and lose each Accept from a proxy leader.
    for _ in 0..200 {
        let view = flow.view();
        let Some(first) = view.wire.first() else {
            break;
        };
        let lose = first.kind == "Accept" && first.from.starts_with('p');
        act(
            &mut flow,
            &if lose {
                Move::Drop { id: first.id }
            } else {
                Move::Deliver { id: first.id }
            },
        );
    }
    assert!(
        flow.view().heard.is_empty(),
        "nobody voted, so nothing is chosen"
    );
}

#[test]
fn a_read_at_a_replica_is_served_after_a_write() {
    let mut flow = Flow::new();
    write(&mut flow, "a");
    act(&mut flow, &Move::Read { replica: 1 });
    act(&mut flow, &Move::Settle);
    assert!(
        flow.view()
            .heard
            .iter()
            .any(|h| h.contains("serves the read at slot")),
        "{:?}",
        flow.view().heard
    );
}

#[test]
fn the_spare_takes_the_place_of_a_dead_acceptor_and_the_journal_goes_on() {
    let mut flow = Flow::new();
    write(&mut flow, "before");
    act(
        &mut flow,
        &Move::Crash {
            who: "n3".to_string(),
        },
    );
    act(
        &mut flow,
        &Move::Replace {
            dead: "n3".to_string(),
        },
    );
    act(&mut flow, &Move::Settle);
    let view = flow.view();
    let grid: Vec<_> = view
        .lanes
        .iter()
        .filter(|lane| lane.grid.is_some())
        .map(|lane| lane.id.clone())
        .collect();
    assert_eq!(
        grid,
        ["n1", "n2", "n4", "n5"],
        "acceptor 5 takes the seat of acceptor 3"
    );
    assert_eq!(view.leader.as_deref(), Some("n1"));
    write(&mut flow, "after");
    let view = flow.view();
    assert!(view.safe);
    assert!(
        view.heard
            .iter()
            .filter(|h| h.starts_with("The client hears"))
            .count()
            >= 2,
        "{:?}",
        view.heard
    );
}

#[test]
fn a_new_leader_takes_over_when_the_leader_dies_and_no_slot_has_two_values() {
    let mut flow = Flow::new();
    write(&mut flow, "one");
    act(
        &mut flow,
        &Move::Crash {
            who: "n1".to_string(),
        },
    );
    act(
        &mut flow,
        &Move::Campaign {
            who: "n2".to_string(),
        },
    );
    act(&mut flow, &Move::Settle);
    assert_eq!(flow.view().leader.as_deref(), Some("n2"));
    write(&mut flow, "two");
    let view = flow.view();
    assert!(view.safe);
    assert!(
        view.heard.iter().any(|h| h.contains("position 1")),
        "{:?}",
        view.heard
    );
}

#[test]
fn a_move_on_nothing_is_refused_with_its_reason() {
    let mut flow = Flow::new();
    assert!(flow.act(Move::Next).is_err());
    assert!(flow.act(Move::Deliver { id: 99 }).is_err());
    assert!(
        flow.act(Move::Crash {
            who: "x9".to_string()
        })
        .is_err()
    );
    assert!(
        flow.act(Move::Restart {
            who: "n1".to_string()
        })
        .is_err()
    );
    assert!(
        flow.act(Move::Campaign {
            who: "p0".to_string()
        })
        .is_err()
    );
    assert!(
        flow.act(Move::Write {
            value: String::new()
        })
        .is_err()
    );
    assert!(
        flow.act(Move::Replace {
            dead: "n5".to_string()
        })
        .is_err()
    );
}

#[test]
fn the_safety_line_turns_red_when_one_slot_has_two_values() {
    let mut flow = Flow::new();
    write(&mut flow, "one");
    assert!(flow.view().safe);
    // A role that learned another value at the same slot: the core never does
    // it, so the test writes it in the record of the driver.
    let slot = *flow.chosen.keys().next_back().expect("a slot is chosen");
    flow.chosen
        .entry(slot)
        .or_default()
        .insert("r9".to_string(), "other".to_string());
    assert!(!flow.view().safe);
}

#[test]
fn a_write_whose_proxy_leader_dies_is_chosen_after_a_new_round() {
    let mut flow = Flow::new();
    act(
        &mut flow,
        &Move::Write {
            value: "lost".to_string(),
        },
    );
    act(&mut flow, &Move::Next);
    act(&mut flow, &Move::Tick);
    // Carry until the leader's Accept is on its way to a proxy leader, then
    // crash that proxy leader.
    let proxy = loop {
        let view = flow.view();
        let first = view.wire.first().expect("the write is on its way").clone();
        if first.kind == "Accept" && first.to.starts_with('p') {
            break first.to;
        }
        act(&mut flow, &Move::Deliver { id: first.id });
    };
    act(&mut flow, &Move::Crash { who: proxy });
    act(&mut flow, &Move::Settle);
    assert_eq!(flow.view().heard, Vec::<String>::new());
    // The leader's clock runs out and it opens a new round on a live proxy leader.
    for _ in 0..40 {
        act(&mut flow, &Move::Tick);
        if !flow.view().wire.is_empty() {
            act(&mut flow, &Move::Settle);
        }
        if flow
            .view()
            .heard
            .iter()
            .any(|h| h.starts_with("The client hears"))
        {
            break;
        }
    }
    assert!(
        flow.view()
            .heard
            .iter()
            .any(|h| h.starts_with("The client hears")),
        "{:?}",
        flow.view().heard
    );
    assert!(flow.view().safe);
}

#[test]
fn a_replica_that_was_down_catches_up() {
    let mut flow = Flow::new();
    act(
        &mut flow,
        &Move::Crash {
            who: "r2".to_string(),
        },
    );
    write(&mut flow, "while down");
    act(
        &mut flow,
        &Move::Restart {
            who: "r2".to_string(),
        },
    );
    for _ in 0..10 {
        act(&mut flow, &Move::Tick);
        if !flow.view().wire.is_empty() {
            act(&mut flow, &Move::Settle);
        }
    }
    let view = flow.view();
    let slot = view
        .log
        .iter()
        .find(|slot| slot.values.iter().any(|(v, _)| v.contains("while down")))
        .expect("the write is chosen");
    assert!(
        slot.values[0].1.iter().any(|l| l == "r2"),
        "replica 2 learns the write: {:?}",
        slot.values
    );
}
