//! Each judge on hand-written histories: the correct one is green, and each
//! broken one is red in the judge of its rule, and in no other.

use replicated_state_machine_sim::event::{Entry, Event, Outcome, Snapshot, Transfer};
use replicated_state_machine_sim::judge::reds;

fn proposed(id: u64, amount: u64) -> Event {
    Event::Proposed(
        0,
        Transfer {
            id,
            from: 0,
            to: 1,
            amount,
        },
    )
}

fn applied(id: u64, seq: u64, taken: bool, nth: u64) -> Event {
    Event::Applied {
        member: 0,
        id,
        seq,
        outcome: Some(Outcome {
            taken,
            nth,
            at: seq,
        }),
    }
}

fn last(member: usize) -> Event {
    Event::Final {
        member,
        position: 6,
        state: Snapshot {
            accounts: vec![70, 130, 100, 100, 100, 100],
            history: vec![
                Entry {
                    seq: 1,
                    id: 1,
                    taken: true,
                },
                Entry {
                    seq: 2,
                    id: 2,
                    taken: false,
                },
                Entry {
                    seq: 5,
                    id: 4,
                    taken: false,
                },
            ],
        },
    }
}

/// One member and a new one: a transfer that applies, one that the ledger
/// refuses, one that the journal refuses, and a quiet tail.
fn good() -> Vec<Event> {
    vec![
        proposed(1, 30),
        applied(1, 1, true, 1),
        Event::Synced {
            member: 0,
            since: 2,
            position: 2,
        },
        Event::State {
            member: 0,
            position: 2,
            digest: 9,
        },
        proposed(2, 500),
        applied(2, 2, false, 2),
        proposed(3, 1),
        Event::NeverApplies(0, 3),
        Event::Members(1),
        Event::Quiet,
        Event::Turn(0),
        proposed(4, 500),
        applied(4, 5, false, 3),
        Event::TurnDone(0),
        Event::Tail(6),
        last(1),
        last(0),
    ]
}

/// The one red judge of `events`, by name.
fn red(events: &[Event]) -> String {
    let reds = reds(events);
    assert_eq!(reds.len(), 1, "one judge turns red: {reds:?}");
    let name = reds[0].strip_prefix("judge ").expect("a judge");
    name.split(':').next().expect("a name").to_owned()
}

/// `good()` with the event at `at` replaced.
fn with(at: usize, event: Event) -> Vec<Event> {
    let mut events = good();
    events[at] = event;
    events
}

/// `good()` where each final state went through `change`.
fn with_state(change: impl Fn(&mut Snapshot)) -> Vec<Event> {
    let mut events = good();
    for event in &mut events {
        if let Event::Final { state, .. } = event {
            change(state);
        }
    }
    events
}

#[test]
fn a_correct_history_is_green() {
    assert_eq!(reds(&good()), Vec::<String>::new());
}

#[test]
fn two_states_at_one_position_are_red() {
    let mut events = good();
    events.push(Event::State {
        member: 1,
        position: 2,
        digest: 8,
    });
    assert_eq!(red(&events), "agreement");
}

#[test]
fn a_transfer_applied_twice_is_red() {
    let events = with_state(|state| {
        state.history.push(Entry {
            seq: 3,
            id: 1,
            taken: true,
        });
        state.accounts[0] -= 30;
        state.accounts[1] += 30;
    });
    assert_eq!(red(&events), "once");
}

#[test]
fn an_answered_transfer_that_is_gone_is_red() {
    let events = with_state(|state| {
        state.history.pop();
    });
    assert_eq!(red(&events), "once");
}

#[test]
fn a_transfer_that_the_journal_took_and_lost_is_red() {
    let mut events = good();
    events.insert(1, proposed(3, 1));
    events.insert(2, Event::Landed(0, 3));
    assert_eq!(red(&events), "once");
}

#[test]
fn a_refused_transfer_that_applied_is_red() {
    assert_eq!(red(&with(7, Event::NeverApplies(0, 2))), "once");
}

#[test]
fn a_transfer_at_another_place_is_red() {
    assert_eq!(red(&with(5, applied(2, 3, false, 2))), "once");
}

#[test]
fn a_wrong_outcome_is_red() {
    assert_eq!(red(&with(5, applied(2, 2, true, 2))), "once");
}

#[test]
fn a_transfer_that_nobody_proposed_is_red() {
    let events = with_state(|state| {
        state.history.push(Entry {
            seq: 4,
            id: 77,
            taken: false,
        });
    });
    assert_eq!(red(&events), "once");
}

#[test]
fn wrong_accounts_are_red() {
    assert_eq!(red(&with_state(|state| state.accounts[2] += 1)), "once");
}

#[test]
fn a_read_below_an_answered_transfer_is_red() {
    let synced = Event::Synced {
        member: 0,
        since: 2,
        position: 1,
    };
    assert_eq!(red(&with(2, synced)), "fresh");
    let led = Event::Led {
        member: 0,
        since: 2,
        position: 1,
    };
    assert_eq!(red(&with(2, led)), "fresh");
    // The call started before the answer: it may miss the transfer.
    let early = Event::Synced {
        member: 0,
        since: 1,
        position: 1,
    };
    assert_eq!(reds(&with(2, early)), Vec::<String>::new());
}

#[test]
fn a_transfer_below_an_earlier_answer_is_red() {
    let mut events = good();
    events.swap(0, 4);
    events.swap(1, 5);
    assert!(
        reds(&events)
            .iter()
            .any(|red| red.starts_with("judge fresh:")),
        "transfer 1 was proposed after the answer of transfer 2, and applied below it"
    );
}

#[test]
fn a_broken_call_is_red() {
    let events = with(3, Event::Broken(0, "a sync ended wrong".into()));
    assert_eq!(red(&events), "contract");
}

#[test]
fn a_quiet_tail_that_does_not_end_is_red() {
    // No transfer applied, no turn done, no tail, no end of the new member,
    // no end of member 0.
    for missing in [12, 13, 14, 15, 16] {
        let mut events = good();
        events.remove(missing);
        assert_eq!(red(&events), "converge", "without event {missing}");
    }
}

#[test]
fn a_turn_with_a_transfer_from_before_it_is_red() {
    let mut events = good();
    events.swap(10, 11);
    assert_eq!(red(&events), "converge");
}

#[test]
fn a_turn_with_the_transfer_of_another_member_is_red() {
    let mut events = good();
    let Event::Proposed(member, _) = &mut events[11] else {
        panic!("the transfer of the turn");
    };
    *member = 1;
    assert_eq!(red(&events), "converge");
}
