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
        flow.view().wire.is_empty(),
        "the 200 steps carry every message"
    );
    assert!(
        flow.view().heard.is_empty(),
        "nobody voted, so nothing is chosen"
    );
    // The leader's clock runs out on the open round, and a new round
    // chooses the write.
    tick_until_heard(&mut flow);
    assert!(flow.view().safe);
}

/// Tick and settle until the client hears an answer to a write.
fn tick_until_heard(flow: &mut Flow) {
    for _ in 0..40 {
        act(flow, &Move::Tick);
        if !flow.view().wire.is_empty() {
            act(flow, &Move::Settle);
        }
        if flow
            .view()
            .heard
            .iter()
            .any(|h| h.starts_with("The client hears: written"))
        {
            return;
        }
    }
    panic!("no answer after 40 ticks: {:?}", flow.view().heard);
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
            .any(|h| h.contains("the read is served at slot")),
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
        "acceptor 5 comes in, acceptor 3 goes out"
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
    tick_until_heard(&mut flow);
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

#[test]
fn a_settle_after_many_ticks_stops_at_its_budget_and_says_so() {
    let mut flow = Flow::new();
    for _ in 0..400 {
        act(&mut flow, &Move::Tick);
    }
    act(&mut flow, &Move::Settle);
    let view = flow.view();
    assert!(
        view.said.iter().any(|s| s.contains("still on the wire")),
        "{:?}",
        view.said
    );
    while !flow.view().wire.is_empty() {
        act(&mut flow, &Move::Settle);
    }
    assert!(flow.view().safe);
}

#[test]
fn a_read_whose_questions_are_lost_is_dropped_and_the_next_read_is_served() {
    let mut flow = Flow::new();
    write(&mut flow, "a");
    act(&mut flow, &Move::Read { replica: 1 });
    let dropped: Vec<u64> = flow
        .view()
        .wire
        .iter()
        .filter(|m| m.from == "r1")
        .map(|m| m.id)
        .collect();
    assert!(!dropped.is_empty(), "the reader asks somebody");
    for id in dropped {
        act(&mut flow, &Move::Drop { id });
    }
    for _ in 0..40 {
        act(&mut flow, &Move::Tick);
        if !flow.view().wire.is_empty() {
            act(&mut flow, &Move::Settle);
        }
        if flow.view().heard.iter().any(|h| h.contains("are dropped")) {
            break;
        }
    }
    assert!(
        flow.view().heard.iter().any(|h| h.contains("are dropped")),
        "the reader gives up on the read: {:?}",
        flow.view().heard
    );
    act(&mut flow, &Move::Read { replica: 1 });
    act(&mut flow, &Move::Settle);
    assert!(
        flow.view()
            .heard
            .iter()
            .any(|h| h.contains("the read is served")),
        "{:?}",
        flow.view().heard
    );
}

#[test]
fn the_view_names_the_leader_of_the_highest_ballot_when_two_believe_they_lead() {
    let mut flow = Flow::new();
    act(
        &mut flow,
        &Move::Campaign {
            who: "n2".to_string(),
        },
    );
    // Every message lands, except those to acceptor 1: it still believes
    // that it leads.
    for _ in 0..500 {
        let view = flow.view();
        let Some(first) = view.wire.first() else {
            break;
        };
        let to_one = first.to == "n1";
        act(
            &mut flow,
            &if to_one {
                Move::Drop { id: first.id }
            } else {
                Move::Deliver { id: first.id }
            },
        );
    }
    let view = flow.view();
    let leads: Vec<&str> = view
        .lanes
        .iter()
        .filter(|lane| lane.leads)
        .map(|lane| lane.id.as_str())
        .collect();
    assert_eq!(
        leads,
        ["n1", "n2"],
        "each lane says what its acceptor believes"
    );
    assert_eq!(view.leader.as_deref(), Some("n2"), "the newer ballot leads");
}

#[test]
fn a_refused_move_changes_nothing() {
    let mut flow = Flow::new();
    act(
        &mut flow,
        &Move::Crash {
            who: "b0".to_string(),
        },
    );
    let before = serde_json::to_string(&flow.view()).expect("a view");
    let why = flow
        .act(Move::Write {
            value: "x".to_string(),
        })
        .expect_err("batcher 0 is down");
    assert_eq!(why.0, "batcher 0 is down: start it again");
    assert_eq!(serde_json::to_string(&flow.view()).expect("a view"), before);
    let why = flow
        .act(Move::Campaign {
            who: "n1".to_string(),
        })
        .expect_err("acceptor 1 leads");
    assert_eq!(why.0, "acceptor 1 leads already");
    let n2 = flow
        .view()
        .lanes
        .into_iter()
        .find(|lane| lane.id == "n2")
        .expect("n2");
    assert!(n2.can_campaign, "a follower may campaign");
    assert_eq!(serde_json::to_string(&flow.view()).expect("a view"), before);
}

/// One move of every kind, picked by `pick`, on a role picked by `role`.
fn any_move(pick: u64, role: u64, flow: &Flow) -> Move {
    const ROLES: [&str; 17] = [
        "n1", "n2", "n3", "n4", "n5", "m0", "m1", "m2", "p0", "p1", "p2", "r0", "r1", "r2", "b0",
        "b1", "u0",
    ];
    let who = ROLES[usize::try_from(role % 17).expect("small")].to_string();
    let wire = flow.view().wire;
    let id = if wire.is_empty() {
        0
    } else {
        wire[usize::try_from(role).expect("small") % wire.len()].id
    };
    match pick % 11 {
        0 => Move::Deliver { id },
        1 => Move::Drop { id },
        2 | 3 => Move::Next,
        4 => Move::Settle,
        5 => Move::Write {
            value: format!("v{role}"),
        },
        6 => Move::Read { replica: role % 3 },
        7 => Move::Tick,
        8 => Move::Crash { who },
        9 => Move::Restart { who },
        _ => {
            if role.is_multiple_of(2) {
                Move::Campaign { who }
            } else {
                Move::Replace { dead: who }
            }
        }
    }
}

/// A run of `moves` moves of `seed`, from a small generator of the test.
fn run(seed: u64, moves: usize) -> Flow {
    let mut flow = Flow::new();
    let mut state = seed;
    let mut next = || {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        state >> 33
    };
    for _ in 0..moves {
        let (pick, role) = (next(), next());
        let action = any_move(pick, role, &flow);
        let _ = flow.act(action);
        assert!(flow.view().safe, "seed {seed}: one slot has two values");
    }
    flow
}

#[test]
fn no_move_of_a_visitor_stops_the_engine_or_breaks_the_rule() {
    for seed in 0..40 {
        run(seed, 200);
    }
}

#[test]
fn the_same_moves_give_the_same_journal() {
    let one = serde_json::to_string(&run(7, 200).view()).expect("a view");
    let two = serde_json::to_string(&run(7, 200).view()).expect("a view");
    assert_eq!(one, two);
}

#[test]
fn every_write_is_answered_when_a_later_write_is_chosen_first() {
    let mut flow = Flow::new();
    // Four writes, one to each batcher in turn: the fourth fills batcher 0,
    // so a and d are chosen before b and c.
    for value in ["a", "b", "c", "d"] {
        act(
            &mut flow,
            &Move::Write {
                value: value.to_string(),
            },
        );
        act(&mut flow, &Move::Next);
    }
    act(&mut flow, &Move::Settle);
    act(&mut flow, &Move::Tick);
    act(&mut flow, &Move::Settle);
    let answers = flow
        .view()
        .heard
        .iter()
        .filter(|line| line.starts_with("The client hears: written"))
        .count();
    assert_eq!(answers, 4, "{:?}", flow.view().heard);
}

#[test]
fn a_cut_role_loses_each_message_and_heals() {
    let mut flow = Flow::new();
    act(&mut flow, &Move::Partition { who: "r0".into() });
    assert!(
        flow.view()
            .lanes
            .iter()
            .any(|l| l.id == "r0" && l.partitioned)
    );
    assert!(flow.act(Move::Partition { who: "r0".into() }).is_err());
    write(&mut flow, "a");
    let view = flow.view();
    // The other replicas learn the write; the cut one learns nothing.
    let slot = view
        .log
        .iter()
        .find(|s| !s.values.is_empty())
        .expect("chosen");
    let lanes = &slot.values[0].1;
    assert!(lanes.contains(&"r1".to_string()) && !lanes.contains(&"r0".to_string()));
    assert!(
        view.said
            .iter()
            .any(|line| line.contains("the network cuts replica 0"))
    );
    act(&mut flow, &Move::Heal { who: "r0".into() });
    assert!(!flow.view().lanes.iter().any(|l| l.partitioned));
    // After the cut, replica 0 learns again.
    write(&mut flow, "b");
    let learned = flow.view().log.iter().any(|slot| {
        slot.values
            .iter()
            .any(|(value, lanes)| value.contains('b') && lanes.contains(&"r0".to_string()))
    });
    assert!(learned, "replica 0 learns a write after its cut ends");
}

#[test]
fn the_matchmakers_show_the_grid_of_each_ballot() {
    let mut flow = Flow::new();
    write(&mut flow, "a");
    let before = flow.view().grids.len();
    assert!(before >= 1, "the first leader registers its grid");
    act(&mut flow, &Move::Crash { who: "n3".into() });
    act(&mut flow, &Move::Replace { dead: "n3".into() });
    act(&mut flow, &Move::Settle);
    let grids = flow.view().grids;
    assert!(grids.len() > before, "the move registers a new grid");
    let newest = &grids[0];
    assert_eq!(newest.kind, "reconfiguration");
    let members: Vec<&String> = newest.rows.iter().flatten().collect();
    assert!(members.contains(&&"n5".to_string()) && !members.contains(&&"n3".to_string()));
    assert_eq!(newest.at.len(), 3, "every matchmaker holds it");
}
