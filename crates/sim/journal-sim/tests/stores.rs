//! The judge of the stores on hand-written histories: what a node or a
//! matchmaker reads back at a boot, against the batches that its store
//! took. Each correct boot is green, and each planted loss is red at the
//! boot that read it.

use std::collections::BTreeMap;
use std::ops::Range;

use journal_sim::event::store::{
    MatchmakerImage, MatchmakerScalars, MatchmakerWrite, NodeImage, NodeWrite,
};
use journal_sim::event::{
    AcceptorId, Ballot, DamagedRecord, Event, MatchmakerRef, Stamped, VoteRecord,
};
use journal_sim::judge::stores::Stores;
use journal_sim::judge::{Judge as _, Verdict};

const NODE: AcceptorId = AcceptorId(1);
const MATCHMAKER: MatchmakerRef = MatchmakerRef(7);

fn ballot(round: u64) -> Ballot {
    Ballot {
        round,
        node: 1,
        step: 0,
    }
}

fn record(slot: u64, round: u64) -> VoteRecord {
    VoteRecord {
        slot,
        ballot: ballot(round),
        value: 100 * round + slot,
    }
}

/// The verdict of the judge after the last of `events`, which must be green
/// until then.
fn last(events: Vec<Event>) -> Verdict {
    let mut judge = Stores::default();
    let count = events.len();
    let mut verdict = Verdict::Green;
    for (seq, event) in (0u64..).zip(events) {
        assert_eq!(verdict, Verdict::Green, "red before the last event");
        verdict = judge.observe(&Stamped {
            seq,
            time_ms: seq,
            event,
        });
    }
    if let Verdict::Red { at, .. } = &verdict {
        assert_eq!(*at, count as u64 - 1);
    }
    assert_eq!(judge.finish(), verdict);
    verdict
}

fn assert_red(events: Vec<Event>, rule: &str) {
    match last(events) {
        Verdict::Red { why, .. } => assert!(
            why.contains("took back what it made durable") && why.contains(rule),
            "red for another rule: {why}"
        ),
        Verdict::Green => panic!("the judge did not see {rule:?}"),
    }
}

fn persists(writes: Vec<NodeWrite>) -> Event {
    Event::Persists {
        acceptor: NODE,
        writes,
    }
}

const PERSISTED: Event = Event::Persisted { acceptor: NODE };

fn boots(image: NodeImage) -> Event {
    Event::StoreRead {
        acceptor: NODE,
        image: Box::new(image),
    }
}

/// The writes of a node that did each thing once: its log holds the slots 2
/// to 4, over a trimmed state.
fn writes() -> Vec<NodeWrite> {
    vec![
        NodeWrite::Promise(ballot(1)),
        NodeWrite::Vote(record(1, 1)),
        NodeWrite::Vote(record(3, 1)),
        NodeWrite::Vote(record(4, 1)),
        NodeWrite::Learned(record(2, 1)),
        NodeWrite::Learned(record(3, 1)),
        NodeWrite::ChosenIndex(3),
        NodeWrite::AcceptorFloor(3),
        NodeWrite::Trim {
            floor: 2,
            state: Some(5),
            jump: false,
        },
        NodeWrite::Fence(ballot(1)),
        NodeWrite::Won(ballot(1)),
        NodeWrite::Retire(true),
        NodeWrite::Config(9),
    ]
}

/// What a store that took [`writes`] reads back.
fn image() -> NodeImage {
    NodeImage {
        identity: 0,
        owner: Some(1),
        promise: ballot(1),
        acceptor_floor: 3,
        votes: vec![record(3, 1), record(4, 1)],
        damaged_votes: vec![],
        floor: 2,
        state: Some(5),
        state_damaged: false,
        lost: None,
        learned: vec![record(2, 1), record(3, 1)],
        damaged_learned: vec![],
        chosen: Some(3),
        fence: ballot(1),
        won: ballot(1),
        retire: true,
        config: Some(9),
    }
}

/// A boot of `image` after a durable batch that learned slot 1, and the
/// durable batch [`writes`], which trims it.
fn boot_after_writes(image: NodeImage) -> Vec<Event> {
    vec![
        persists(vec![NodeWrite::Learned(record(1, 1))]),
        PERSISTED,
        persists(writes()),
        PERSISTED,
        boots(image),
    ]
}

#[test]
fn a_boot_that_reads_every_write_is_green() {
    assert_eq!(last(boot_after_writes(image())), Verdict::Green);
    // A new store holds nothing.
    assert_eq!(last(vec![boots(NodeImage::default())]), Verdict::Green);
}

/// Each part of the image, lost or changed in silence, is red at the boot.
#[test]
fn a_boot_that_lost_one_write_is_red() {
    type Break = (&'static str, fn(&mut NodeImage));
    let breaks: [Break; 17] = [
        ("the promise reads", |i| i.promise = Ballot::default()),
        ("the acceptor floor reads", |i| i.acceptor_floor = 2),
        ("the acceptor floor reads", |i| i.acceptor_floor = 4),
        ("the vote at slot 4 reads None", |i| {
            i.votes.pop();
        }),
        ("the vote at slot 4 reads", |i| i.votes[1].value += 1),
        ("the vote at slot 4 reads", |i| {
            i.votes[1].ballot = ballot(0);
        }),
        ("the vote at slot 9 reads", |i| i.votes.push(record(9, 1))),
        ("the learned record at slot 3 reads None", |i| {
            i.learned.pop();
        }),
        ("the learned record at slot 9 reads", |i| {
            i.learned.push(record(9, 1));
        }),
        ("the floor of the replica reads", |i| i.floor = 0),
        ("the trimmed state reads", |i| i.state = None),
        ("the chosen index reads", |i| i.chosen = Some(2)),
        ("the chosen index reads", |i| i.chosen = Some(4)),
        ("the registration fence reads", |i| {
            i.fence = Ballot::default();
        }),
        ("the won ballot reads", |i| i.won = Ballot::default()),
        ("the retire mark reads", |i| i.retire = false),
        ("the stored configuration reads", |i| i.config = None),
    ];
    for (rule, plant) in breaks {
        let mut read = image();
        plant(&mut read);
        assert_red(boot_after_writes(read), rule);
    }
}

/// A record that the boot reports damaged is not a silent loss, and the
/// store still owes it at the next boot. A damaged record that the store
/// never held is red.
#[test]
fn a_damaged_record_is_reported_and_still_owed() {
    let mut read = image();
    read.votes.pop();
    read.damaged_votes.push(DamagedRecord {
        slot: 4,
        ballot: ballot(1),
    });
    read.learned.pop();
    read.damaged_learned.push(3);
    let mut events = boot_after_writes(read.clone());
    assert_eq!(last(events.clone()), Verdict::Green);
    events.push(boots(read.clone()));
    assert_eq!(last(events.clone()), Verdict::Green);
    let mut lost = read.clone();
    lost.damaged_votes.clear();
    events.push(boots(lost));
    assert_red(events, "the vote at slot 4 reads None");

    let mut other = read.clone();
    other.damaged_votes[0].ballot = ballot(0);
    assert_red(boot_after_writes(other), "the vote at slot 4 reads None");
    let mut never = image();
    never.damaged_votes.push(DamagedRecord {
        slot: 9,
        ballot: ballot(1),
    });
    assert_red(boot_after_writes(never), "the vote at slot 9 reads damaged");
    let mut never = image();
    never.damaged_learned.push(9);
    assert_red(
        boot_after_writes(never),
        "the learned record at slot 9 reads damaged",
    );
}

/// A node whose trimmed state is damaged boots with no floor and no chosen
/// index, may read the learned records that its store did not delete yet,
/// and goes on from there.
#[test]
fn a_damaged_trimmed_state_forgets_the_floor() {
    let mut read = image();
    read.state = None;
    read.state_damaged = true;
    read.lost = Some(2);
    read.floor = 0;
    read.chosen = None;
    read.learned.insert(0, record(1, 1));
    let events = boot_after_writes(read.clone());
    assert_eq!(last(events.clone()), Verdict::Green);

    // The votes and the learned records above the floor stay.
    let mut lost = read.clone();
    lost.votes.pop();
    assert_red(boot_after_writes(lost), "the vote at slot 4 reads None");
    let mut lost = read.clone();
    lost.learned.pop();
    assert_red(
        boot_after_writes(lost),
        "the learned record at slot 3 reads None",
    );
    // A learned record that the store did not delete yet reads as it was.
    let mut other = read.clone();
    other.learned[0].value += 1;
    assert_red(
        boot_after_writes(other),
        "the learned record at slot 1 reads",
    );
    let mut kept = read;
    kept.chosen = Some(3);
    assert_red(boot_after_writes(kept), "the chosen index reads");

    // It takes the state of a peer at slot 4.
    let mut healed = events;
    healed.push(persists(vec![NodeWrite::Trim {
        floor: 4,
        state: Some(6),
        jump: true,
    }]));
    healed.push(PERSISTED);
    let mut read = image();
    read.floor = 4;
    read.state = Some(6);
    read.learned.clear();
    healed.push(boots(read));
    assert_eq!(last(healed), Verdict::Green);

    // A store that never trimmed has no trimmed state to damage.
    let never = NodeImage {
        state_damaged: true,
        lost: Some(0),
        ..NodeImage::default()
    };
    assert_red(vec![boots(never)], "the trimmed state reads damaged");
}

/// A trimmed state that read damaged can read well at a later boot. The store
/// kept the older state of a peer beside it until then, and takes the newest
/// one that it reads. Only these two states can come back, and the older one
/// only while the boot reports the newest one damaged.
#[test]
fn a_damaged_trimmed_state_can_read_well_again() {
    let trim = |floor, state| {
        let state = Some(state);
        let jump = true;
        persists(vec![NodeWrite::Trim { floor, state, jump }])
    };
    let reads = |floor, state, damaged: bool| NodeImage {
        acceptor_floor: 3,
        floor,
        state,
        lost: damaged.then_some(5),
        learned: vec![],
        chosen: Some(floor.max(4) - 1),
        ..image()
    };
    let damaged = NodeImage {
        state_damaged: true,
        chosen: None,
        ..reads(0, None, true)
    };
    // The newest state is 6 at slot 5. It reads damaged, and the node takes
    // the state 8 at slot 4 from a peer.
    let history = |rest: Vec<Event>| {
        let mut events = vec![persists(writes()), PERSISTED, trim(5, 6), PERSISTED];
        events.extend([boots(damaged.clone()), trim(4, 8), PERSISTED]);
        events.extend(rest);
        events
    };
    let newest = reads(5, Some(6), false);
    let older = reads(4, Some(8), true);
    for rest in [
        vec![newest.clone()],
        vec![older.clone()],
        vec![older.clone(), newest.clone(), older.clone(), newest.clone()],
        vec![damaged.clone(), newest.clone()],
    ] {
        let rest = rest.into_iter().map(boots).collect();
        assert_eq!(last(history(rest)), Verdict::Green);
    }
    for (read, rule) in [
        // The state from before the newest one.
        (reads(2, Some(5), true), "the trimmed state reads"),
        (reads(2, Some(5), false), "the trimmed state reads Some(5)"),
        // A state that the store never held.
        (reads(5, Some(7), false), "the trimmed state reads Some(7)"),
        (reads(4, Some(7), true), "the trimmed state reads Some(7)"),
        // No state.
        (reads(0, None, false), "the trimmed state reads None"),
        // The right state with another floor.
        (reads(4, Some(6), false), "the floor of the replica reads 4"),
        // The older state, and no word on the newest one.
        (reads(4, Some(8), false), "the trimmed state reads Some(8)"),
        // The newest state, reported damaged.
        (reads(5, Some(6), true), "the trimmed state reads"),
    ] {
        assert_red(history(vec![boots(read)]), rule);
    }

    // Once the node learned the slots up to the newest floor, the store writes
    // the older state over the damaged one, which cannot come back.
    let learned = |mut read: NodeImage| {
        read.learned = vec![record(4, 1)];
        read.chosen = Some(4);
        read
    };
    let mut events = history(vec![
        persists(vec![
            NodeWrite::Learned(record(4, 1)),
            NodeWrite::ChosenIndex(4),
        ]),
        PERSISTED,
        boots(learned(reads(4, Some(8), false))),
    ]);
    assert_eq!(last(events.clone()), Verdict::Green);
    events.push(boots(reads(5, Some(6), false)));
    assert_red(events, "the trimmed state reads Some(6)");

    // The same after a state at a higher floor.
    let above = history(vec![trim(6, 9), PERSISTED]);
    for (read, green) in [
        (reads(6, Some(9), false), true),
        (reads(5, Some(6), false), false),
        (reads(4, Some(8), true), false),
    ] {
        let mut events = above.clone();
        events.push(boots(read));
        if green {
            assert_eq!(last(events), Verdict::Green);
        } else {
            assert_red(events, "the trimmed state reads");
        }
    }
}

/// The learned records of `slots`.
fn slots(slots: Range<u64>) -> Vec<VoteRecord> {
    slots.map(|slot| record(slot, 1)).collect()
}

/// A batch that learns `range`.
fn learns(range: Range<u64>) -> Event {
    let writes = slots(range).into_iter().map(NodeWrite::Learned);
    persists(writes.collect())
}

/// A batch that trims to `state` at `floor`.
fn trims(floor: u64, state: u64) -> Event {
    let (state, jump) = (Some(state), false);
    persists(vec![NodeWrite::Trim { floor, state, jump }])
}

/// A boot that reads `state` at `floor` and the records `learned`, with the
/// other trimmed state damaged at the floor `lost`.
fn state(floor: u64, state: u64, lost: Option<u64>, learned: Vec<VoteRecord>) -> NodeImage {
    NodeImage {
        floor,
        state: Some(state),
        lost,
        chosen: floor.checked_sub(1),
        learned,
        ..NodeImage::default()
    }
}

/// A boot that reads no trimmed state, and the records `learned`.
fn bare(learned: Vec<VoteRecord>) -> NodeImage {
    NodeImage {
        learned,
        ..NodeImage::default()
    }
}

/// The same, with each trimmed state damaged.
fn damaged(lost: u64, learned: Vec<VoteRecord>) -> NodeImage {
    NodeImage {
        state_damaged: true,
        lost: Some(lost),
        ..bare(learned)
    }
}

fn assert_green(events: &[Event]) {
    assert_eq!(last(events.to_vec()), Verdict::Green);
}

/// `before`, and then `rest`.
fn then(before: &[Event], rest: Vec<Event>) -> Vec<Event> {
    [before.to_vec(), rest].concat()
}

/// A trim that a crash left in doubt, whose state landed damaged and whose
/// scalars are lost: the store owes only what the scalars say, and goes back
/// to the slots from before the trim.
#[test]
fn a_damaged_state_that_was_in_doubt_gives_way_to_the_slots() {
    let doubted = [learns(0..3), PERSISTED, trims(2, 6)];
    let read = then(&doubted, vec![boots(damaged(0, slots(0..3)))]);
    let back = then(&read, vec![boots(bare(slots(0..3)))]);
    assert_green(&back);
    let gone = boots(bare(slots(1..3)));
    assert_red(then(&back, vec![gone.clone()]), "learned record");
    assert_red(then(&read, vec![gone]), "learned record");
    // The state is gone then.
    let state = boots(state(2, 6, None, slots(2..3)));
    assert_green(&then(&read, vec![state.clone()]));
    assert_red(then(&back, vec![state]), "reads Some(6)");

    // A state from a peer: the slots below its floor were never here.
    let jumped = [learns(0..3), PERSISTED, trims(9, 6)];
    let rest = |lost| vec![boots(damaged(lost, slots(0..3))), boots(bare(slots(0..3)))];
    assert_green(&then(&jumped, rest(0)));
    assert_red(then(&jumped, rest(9)), "the trimmed state reads None");
    let durable = then(&jumped, vec![PERSISTED]);
    assert_red(then(&durable, rest(9)), "the trimmed state reads None");
    let old = vec![boots(damaged(0, slots(0..3)))];
    assert_red(then(&durable, old), "damaged with the floor 0");
}

/// A durable trimmed state that reads damaged is owed until the node holds
/// each slot below its floor, and each of them must read well.
#[test]
fn a_durable_state_gives_way_only_to_each_of_its_slots() {
    let durable = [learns(0..3), PERSISTED, trims(2, 6), PERSISTED];
    let read = then(&durable, vec![boots(damaged(2, slots(2..3)))]);
    let whole = boots(bare(slots(0..3)));
    let again = |range| then(&read, vec![learns(range), PERSISTED]);
    assert_green(&then(&again(0..2), vec![whole.clone()]));
    let short = vec![boots(bare(slots(1..3)))];
    assert_red(then(&again(1..2), short), "the trimmed state reads None");
    // No boot reported the state damaged.
    assert_red(then(&durable, vec![whole]), "the trimmed state reads None");

    // A slot that reads damaged is not held, until the node learns it again.
    let unread = |learned: Vec<VoteRecord>, lost| NodeImage {
        damaged_learned: vec![1],
        ..damaged(lost, learned)
    };
    let without = || [slots(0..1), slots(2..3)].concat();
    let hole = then(&durable, vec![boots(unread(without(), 2))]);
    let bare_hole = NodeImage {
        damaged_learned: vec![1],
        ..bare(without())
    };
    assert_red(
        then(&hole, vec![boots(bare_hole)]),
        "the trimmed state reads None",
    );
    let healed = vec![learns(1..2), PERSISTED, boots(bare(slots(0..3)))];
    assert_green(&then(&hole, healed));
}

/// A boot that reads a state well holds its floor. The next write makes that
/// floor durable, so the slots from before the trim cannot take over.
#[test]
fn a_state_that_read_well_is_owed() {
    let doubted = [learns(0..3), PERSISTED, trims(2, 6)];
    let read = vec![
        boots(state(2, 6, None, slots(2..3))),
        learns(3..4),
        PERSISTED,
    ];
    let owed = then(&doubted, read);
    let none = vec![boots(bare(slots(2..4)))];
    assert_red(then(&owed, none.clone()), "the trimmed state reads None");
    let lost = then(&owed, vec![boots(damaged(2, slots(2..4)))]);
    assert_red(then(&lost, none), "the trimmed state reads None");
    let old = vec![boots(damaged(0, slots(2..4)))];
    assert_red(then(&owed, old), "damaged with the floor 0");
}

/// The records of a batch in doubt land together: a vote of it without its
/// trimmed state is red.
#[test]
fn a_vote_in_doubt_without_its_state_is_red() {
    let batch = persists(vec![
        NodeWrite::Vote(record(4, 1)),
        NodeWrite::Trim {
            floor: 2,
            state: Some(6),
            jump: false,
        },
    ]);
    let torn = NodeImage {
        promise: ballot(1),
        votes: vec![record(4, 1)],
        ..bare(slots(0..3))
    };
    let events = vec![learns(0..3), PERSISTED, batch, boots(torn)];
    assert_red(events, "the trimmed state reads None");
}

/// A state at or above the floor that the scalars hold ends the damage, also
/// when the damaged state itself was at a higher floor.
#[test]
fn a_state_at_the_floor_of_the_scalars_ends_the_damage() {
    let events = [
        learns(0..3),
        PERSISTED,
        trims(2, 6),
        boots(damaged(0, slots(0..3))),
        trims(1, 9),
        PERSISTED,
    ];
    let newer = vec![boots(state(1, 9, None, slots(1..3)))];
    assert_green(&then(&events, newer));
    let red = vec![boots(state(2, 6, None, slots(2..3)))];
    assert_red(then(&events, red), "reads Some(6)");
}

/// The base that a scrub wrote is a trimmed state as each other: it can be
/// damaged, and it can read well again after that.
#[test]
fn the_base_of_a_scrub_can_be_damaged() {
    let events = [
        learns(0..3),
        PERSISTED,
        trims(2, 6),
        PERSISTED,
        boots(damaged(2, slots(0..3))),
        boots(bare(slots(0..3))),
        boots(damaged(0, slots(0..3))),
        boots(bare(slots(0..3))),
    ];
    assert_green(&events);

    // The base is the state 8 at slot 4, and a peer gives 9 at slot 3.
    let durable = [learns(0..5), PERSISTED, trims(5, 6), PERSISTED];
    let events = then(
        &durable,
        vec![
            boots(damaged(5, vec![])),
            trims(4, 8),
            PERSISTED,
            learns(4..5),
            PERSISTED,
            boots(state(4, 8, None, slots(4..5))),
            boots(damaged(4, slots(4..5))),
            trims(3, 9),
            PERSISTED,
            boots(state(4, 8, None, slots(4..5))),
        ],
    );
    assert_green(&events);
}

/// A node whose two states are damaged can hold each slot from zero on again:
/// the store then goes back to the slots and drops both.
#[test]
fn two_damaged_states_give_way_to_the_slots() {
    let durable = [learns(0..5), PERSISTED, trims(5, 6), PERSISTED];
    let read = then(
        &durable,
        vec![
            boots(damaged(5, vec![])),
            trims(4, 8),
            PERSISTED,
            boots(damaged(5, vec![])),
        ],
    );
    let learned = |range| then(&read, vec![learns(range), PERSISTED]);
    let whole = then(&learned(0..5), vec![boots(bare(slots(0..5)))]);
    assert_green(&whole);
    let short = vec![boots(bare(slots(1..5)))];
    assert_red(then(&learned(1..5), short), "the trimmed state reads None");
}

/// A scrub that no event shows can write the base before the next batch: the
/// lost floor is then over, and a trim of that batch leaves its own floor.
#[test]
fn a_scrub_can_write_the_base_before_a_batch() {
    let events = [
        learns(0..3),
        PERSISTED,
        trims(2, 6),
        PERSISTED,
        boots(damaged(2, slots(0..3))),
        trims(1, 9),
    ];
    let doubted = boots(damaged(0, slots(0..3)));
    assert_green(&then(&events, vec![doubted.clone()]));
    let landed = then(&events, vec![PERSISTED]);
    let read = boots(damaged(1, slots(1..3)));
    assert_green(&then(&landed, vec![read]));
    assert_red(then(&landed, vec![doubted]), "damaged with the floor 0");
}

/// A crash can keep the base that a scrub wrote and lose its scalars. A slot
/// that goes damaged after that does not bring the lost state back.
#[test]
fn a_crash_can_cut_the_scrub_that_writes_the_base() {
    let hole = |read: NodeImage| NodeImage {
        damaged_learned: vec![1],
        learned: [slots(0..1), slots(2..3)].concat(),
        ..read
    };
    let events = [
        learns(0..3),
        PERSISTED,
        trims(2, 6),
        PERSISTED,
        boots(damaged(2, slots(0..3))),
        boots(hole(damaged(2, vec![]))),
        boots(hole(bare(vec![]))),
    ];
    assert_green(&events);
}

/// A boot reports what it did not read: the damage with the floor that the
/// node lost, and a node that has no state says so.
#[test]
fn a_boot_reports_the_damage_and_its_floor() {
    let durable = [learns(0..3), PERSISTED, trims(2, 6), PERSISTED];
    let no_floor = NodeImage {
        lost: None,
        ..damaged(2, slots(2..3))
    };
    let red = vec![boots(no_floor)];
    assert_red(then(&durable, red), "has no lost floor");
    let silent = NodeImage {
        state_damaged: false,
        ..damaged(2, slots(2..3))
    };
    let red = vec![boots(silent)];
    assert_red(then(&durable, red), "the trimmed state reads None");
}

/// The interim state proves the promise of its batch, as the other one does.
#[test]
fn an_interim_state_proves_its_promise() {
    let batch = persists(vec![
        NodeWrite::Promise(ballot(2)),
        NodeWrite::Trim {
            floor: 4,
            state: Some(8),
            jump: false,
        },
    ]);
    let durable = [learns(0..5), PERSISTED, trims(5, 6), PERSISTED];
    let events = then(&durable, vec![boots(damaged(5, vec![])), batch]);
    let read = |promise| {
        boots(NodeImage {
            promise,
            ..state(4, 8, Some(5), vec![])
        })
    };
    assert_green(&then(&events, vec![read(ballot(2))]));
    let older = vec![read(Ballot::default())];
    assert_red(then(&events, older), "the promise reads");
}

/// A state that read well and then damaged, before its floor was durable: the
/// slots from before it must all be there.
#[test]
fn a_state_that_read_well_leaves_no_hole() {
    let events = [
        learns(0..3),
        PERSISTED,
        trims(2, 6),
        boots(state(2, 6, None, slots(2..3))),
    ];
    let holds = vec![boots(damaged(0, slots(0..3))), boots(bare(slots(0..3)))];
    assert_green(&then(&events, holds));
    for batch in [vec![], vec![persists(vec![]), PERSISTED]] {
        let hole = boots(damaged(0, slots(2..3)));
        let events = then(&then(&events, batch), vec![hole]);
        assert_red(events, "took back what it made durable");
    }
}

/// The base that a cut scrub wrote reads damaged, and the node goes on from a
/// newer state. The base must not come back once the slots above it are gone.
#[test]
fn an_old_base_comes_back_only_with_its_slots() {
    let hole = |read: NodeImage| NodeImage {
        damaged_learned: vec![1],
        ..read
    };
    let events = [
        learns(0..3),
        PERSISTED,
        trims(2, 6),
        PERSISTED,
        boots(damaged(2, slots(0..3))),
        boots(hole(damaged(2, [slots(0..1), slots(2..3)].concat()))),
        trims(1, 7),
        PERSISTED,
    ];
    let newer = NodeImage {
        lost: Some(2),
        ..state(1, 7, Some(2), slots(2..3))
    };
    assert_green(&then(&events, vec![boots(hole(newer))]));
    let old = NodeImage {
        chosen: Some(0),
        ..hole(bare(slots(2..3)))
    };
    let events = then(&events, vec![boots(old)]);
    assert_red(events, "no record holds slot 0 below the floor 2");
}

/// Once the damaged state is in force again or written over, the interim one
/// is gone.
#[test]
fn an_interim_state_ends_with_the_damage() {
    let durable = [learns(0..5), PERSISTED, trims(5, 6), PERSISTED];
    let read = then(
        &durable,
        vec![boots(damaged(5, vec![])), trims(4, 8), PERSISTED],
    );
    let interim = boots(state(4, 8, Some(5), vec![]));
    assert_green(&then(&read, vec![interim.clone()]));
    // A state at the lost floor.
    let over = then(&read, vec![trims(5, 9), PERSISTED]);
    let newest = boots(state(5, 9, None, vec![]));
    assert_green(&then(&over, vec![newest]));
    assert_red(then(&over, vec![interim.clone()]), "reads Some(8)");
    let old = boots(state(5, 6, None, vec![]));
    assert_red(then(&over, vec![old]), "reads Some(6)");
    // The damage went away, and the node wrote again.
    let well = vec![
        boots(state(5, 6, None, vec![])),
        learns(5..6),
        PERSISTED,
        boots(state(4, 8, Some(5), slots(5..6))),
    ];
    assert_red(then(&read, well), "reads Some(8)");
    // A scrub made the interim state the base.
    let based = vec![
        learns(4..5),
        PERSISTED,
        boots(state(4, 8, None, slots(4..5))),
        boots(state(4, 8, Some(4), slots(4..5))),
    ];
    assert_red(then(&read, based), "reads Some(8)");
}

/// The interim state of a batch in doubt lands with the scalars of the batch
/// before.
#[test]
fn an_interim_state_in_doubt_lands_without_its_scalars() {
    let durable = [learns(0..5), PERSISTED, trims(5, 6), PERSISTED];
    let batch = persists(vec![
        NodeWrite::Fence(ballot(3)),
        NodeWrite::Trim {
            floor: 4,
            state: Some(8),
            jump: false,
        },
    ]);
    let read = |fence| {
        boots(NodeImage {
            fence,
            ..state(4, 8, Some(5), vec![])
        })
    };
    let events = then(&durable, vec![boots(damaged(5, vec![])), batch]);
    assert_green(&then(&events, vec![read(Ballot::default())]));
    assert_green(&then(&events, vec![read(ballot(3))]));
    let other = vec![read(ballot(2))];
    assert_red(then(&events, other), "the registration fence reads");
}

/// An interim state proved the promise of a boot, and the next batch drops it.
/// The store writes that promise first, so no crash takes it back.
#[test]
fn a_promise_that_a_boot_read_stays_without_its_proof() {
    let jump = NodeWrite::Trim {
        floor: 4,
        state: Some(6),
        jump: true,
    };
    let interim = NodeWrite::Trim {
        floor: 1,
        state: Some(8),
        jump: false,
    };
    let read = |promise, lost| {
        boots(NodeImage {
            promise,
            ..state(4, 6, lost, vec![])
        })
    };
    let events = [
        persists(vec![jump]),
        PERSISTED,
        boots(damaged(4, vec![])),
        persists(vec![NodeWrite::Promise(ballot(2)), interim]),
        read(ballot(2), None),
    ];
    for batch in [vec![], vec![NodeWrite::Promise(ballot(3))]] {
        let doubted = then(&events, vec![persists(batch)]);
        assert_green(&then(&doubted, vec![read(ballot(2), None)]));
        let back = vec![read(Ballot::default(), None)];
        assert_red(then(&doubted, back), "the promise reads");
    }
}

/// Two floors can fold to one state: the store tells them apart by the floor.
#[test]
fn one_state_at_two_floors() {
    let durable = [learns(0..5), PERSISTED, trims(5, 6), PERSISTED];
    let events = then(
        &durable,
        vec![
            boots(damaged(5, vec![])),
            trims(4, 6),
            PERSISTED,
            learns(4..5),
            PERSISTED,
        ],
    );
    let base = boots(state(4, 6, None, slots(4..5)));
    assert_green(&then(&events, vec![base]));
    let newest = boots(state(5, 6, None, vec![]));
    assert_green(&then(&events, vec![newest]));
    let other = boots(state(3, 6, None, slots(4..5)));
    assert_red(
        then(&events, vec![other]),
        "the floor of the replica reads 3",
    );
}

/// A batch in doubt: a second batch that the store never returned for.
fn doubt() -> Vec<Event> {
    vec![
        persists(writes()),
        PERSISTED,
        persists(vec![
            NodeWrite::Promise(ballot(2)),
            NodeWrite::Vote(record(4, 2)),
            NodeWrite::Vote(record(5, 2)),
            NodeWrite::Learned(record(4, 2)),
            NodeWrite::ChosenIndex(4),
            NodeWrite::AcceptorFloor(4),
            NodeWrite::Trim {
                floor: 4,
                state: Some(6),
                jump: false,
            },
            NodeWrite::Fence(ballot(2)),
            NodeWrite::Won(ballot(2)),
        ]),
    ]
}

/// What a boot reads when it finds the batch of [`doubt`] whole.
fn whole() -> NodeImage {
    NodeImage {
        promise: ballot(2),
        acceptor_floor: 4,
        votes: vec![record(4, 2), record(5, 2)],
        floor: 4,
        state: Some(6),
        learned: vec![record(4, 2)],
        chosen: Some(4),
        fence: ballot(2),
        won: ballot(2),
        ..image()
    }
}

/// The batch in doubt reads whole, not at all, or as its records with the
/// scalars of the batch before, and then it is durable as it read.
#[test]
fn a_batch_in_doubt_reads_in_three_ways() {
    let records = NodeImage {
        chosen: Some(3),
        fence: ballot(1),
        ..whole()
    };
    for (read, other) in [
        (whole(), image()),
        (image(), whole()),
        (records.clone(), whole()),
        (records, image()),
    ] {
        let mut events = doubt();
        events.push(boots(read.clone()));
        assert_eq!(last(events.clone()), Verdict::Green, "{read:?}");
        events.push(boots(read));
        assert_eq!(last(events.clone()), Verdict::Green);
        events.push(boots(other));
        assert_red(events, "with the durable batches");
    }
}

/// A part of the records of a batch in doubt, or its scalars without its
/// records, is no image that a crash may leave.
#[test]
fn a_part_of_a_batch_in_doubt_is_red() {
    let mut part = whole();
    part.votes.pop();
    let scalars = NodeImage {
        fence: ballot(2),
        ..image()
    };
    for read in [part, scalars] {
        let mut events = doubt();
        events.push(boots(read));
        assert_red(events, "with the batch in doubt");
    }
}

/// The records of a batch in doubt prove the promise of the batch: a boot
/// that reads them under the promise of the batch before is red.
#[test]
fn a_promise_below_a_vote_is_red() {
    let doubt = |read: NodeImage| {
        vec![
            persists(vec![NodeWrite::Promise(ballot(1))]),
            PERSISTED,
            persists(vec![
                NodeWrite::Promise(ballot(2)),
                NodeWrite::Vote(record(4, 2)),
            ]),
            boots(read),
        ]
    };
    let read = NodeImage {
        promise: ballot(2),
        votes: vec![record(4, 2)],
        ..NodeImage::default()
    };
    assert_eq!(last(doubt(read.clone())), Verdict::Green);
    let below = NodeImage {
        promise: ballot(1),
        ..read
    };
    assert_red(doubt(below), "the promise reads");
}

/// A vote at a ballot of the node's own proves that the node won it: a boot
/// that reads the records of a batch in doubt, and not its chosen index, holds
/// the won ballot of that vote. The vote of another node proves nothing, and
/// neither does a vote without matchmakers.
#[test]
fn a_won_ballot_below_a_vote_of_the_node_is_red() {
    let doubt = |owner: Option<u64>, won: u64| {
        let read = NodeImage {
            owner,
            promise: ballot(2),
            won: ballot(won),
            votes: vec![record(4, 2)],
            learned: vec![record(0, 1)],
            ..NodeImage::default()
        };
        vec![
            persists(vec![
                NodeWrite::Promise(ballot(1)),
                NodeWrite::Won(ballot(1)),
            ]),
            PERSISTED,
            persists(vec![
                NodeWrite::Learned(record(0, 1)),
                NodeWrite::ChosenIndex(0),
                NodeWrite::Promise(ballot(2)),
                NodeWrite::Won(ballot(2)),
                NodeWrite::Vote(record(4, 2)),
            ]),
            boots(read),
        ]
    };
    assert_eq!(last(doubt(Some(1), 2)), Verdict::Green);
    assert_red(doubt(Some(1), 1), "the won ballot reads");
    for other in [Some(2), None] {
        assert_eq!(last(doubt(other, 1)), Verdict::Green);
        assert_red(doubt(other, 2), "the won ballot reads");
    }
}

/// A floor that only the metainfo of a batch in doubt holds did not move
/// when the metainfo is lost: a vote below it must still be there.
#[test]
fn a_lost_floor_drops_no_vote() {
    let doubt = |read: NodeImage| {
        vec![
            persists(writes()),
            PERSISTED,
            persists(vec![
                NodeWrite::AcceptorFloor(4),
                NodeWrite::Vote(record(5, 1)),
            ]),
            boots(read),
        ]
    };
    let mut read = image();
    read.votes.push(record(5, 1));
    assert_eq!(last(doubt(read.clone())), Verdict::Green);
    read.votes.remove(0);
    assert_red(doubt(read), "the vote at slot 3 reads None");
}

/// A boot raises the acceptor floor to the one of a trimmed state whose
/// batch lost its metainfo. The metainfo holds that floor only once the node
/// writes again or scrubs: a trimmed state that is damaged before then gives
/// the old floor back, with each vote above it.
#[test]
fn a_floor_that_a_damaged_state_proved_goes_back() {
    let records = NodeImage {
        chosen: Some(3),
        fence: ballot(1),
        ..whole()
    };
    let raised = NodeImage {
        state: None,
        state_damaged: true,
        lost: Some(4),
        floor: 0,
        chosen: None,
        learned: vec![record(2, 1), record(3, 1), record(4, 2)],
        ..records.clone()
    };
    let old = NodeImage {
        acceptor_floor: 3,
        votes: vec![record(3, 1), record(4, 2), record(5, 2)],
        lost: Some(2),
        ..raised.clone()
    };
    let history = |rest: Vec<Event>| {
        let mut events = doubt();
        events.push(boots(records.clone()));
        events.extend(rest);
        events
    };
    for read in [&raised, &old] {
        assert_eq!(last(history(vec![boots(read.clone())])), Verdict::Green);
    }
    let mut lost = old.clone();
    lost.votes.remove(0);
    assert_red(history(vec![boots(lost)]), "the vote at slot 3 reads None");
    let lower = NodeImage {
        acceptor_floor: 2,
        ..old.clone()
    };
    assert_red(history(vec![boots(lower)]), "the acceptor floor reads");
    // The next batch of the node writes the raised floor.
    let batch = persists(vec![NodeWrite::Fence(ballot(3))]);
    let after = |read: &NodeImage| NodeImage {
        fence: ballot(3),
        ..read.clone()
    };
    let green = vec![batch.clone(), PERSISTED, boots(after(&raised))];
    assert_eq!(last(history(green)), Verdict::Green);
    let old = NodeImage {
        lost: Some(4),
        ..after(&old)
    };
    let red = vec![batch, PERSISTED, boots(old)];
    assert_red(history(red), "the acceptor floor reads");
}

/// A store whose boot raised the floors writes its scalars before it deletes
/// the learned records below the floor of the replica. So a boot that misses
/// such a record reports the raised floor as the lost one.
#[test]
fn a_clear_lands_after_its_scalars() {
    let records = NodeImage {
        chosen: Some(3),
        fence: ballot(1),
        ..whole()
    };
    let cleared = NodeImage {
        state: None,
        state_damaged: true,
        lost: Some(4),
        floor: 0,
        chosen: None,
        ..records.clone()
    };
    for batch in [vec![], vec![persists(vec![NodeWrite::Fence(ballot(3))])]] {
        let history = |read: NodeImage| {
            let mut events = doubt();
            events.push(boots(records.clone()));
            events.extend(batch.clone());
            events.push(boots(read));
            events
        };
        assert_eq!(last(history(cleared.clone())), Verdict::Green);
        let old = NodeImage {
            acceptor_floor: 3,
            votes: vec![record(3, 1), record(4, 2), record(5, 2)],
            lost: Some(2),
            ..cleared.clone()
        };
        assert_red(history(old), "the learned record at slot 2 reads None");
        let mut lost = cleared.clone();
        lost.votes.remove(0);
        assert_red(history(lost), "the vote at slot 4 reads None");
        let mut lost = cleared.clone();
        lost.learned.clear();
        assert_red(history(lost), "the learned record at slot 4 reads None");
    }
}

/// A batch that writes a record that the store already holds writes the
/// scalars too, with the floor that the boot raised.
#[test]
fn a_record_written_again_makes_a_raised_floor_durable() {
    let records = NodeImage {
        chosen: Some(3),
        fence: ballot(1),
        ..whole()
    };
    let old = NodeImage {
        acceptor_floor: 3,
        votes: vec![record(3, 1), record(4, 2), record(5, 2)],
        state: None,
        state_damaged: true,
        lost: Some(4),
        floor: 0,
        chosen: None,
        ..records.clone()
    };
    for writes in [vec![NodeWrite::Vote(record(5, 2))], vec![]] {
        let mut events = doubt();
        events.push(boots(records.clone()));
        events.push(persists(writes));
        events.push(PERSISTED);
        events.push(boots(old.clone()));
        assert_red(events, "the acceptor floor reads");
    }
}

/// A learned record that its own batch trims is never written: the record of
/// its slot from before stays until the store deletes it.
#[test]
fn a_record_that_its_batch_trims_is_not_written() {
    let history = |round: u64| {
        vec![
            persists(vec![NodeWrite::Learned(record(5, 1))]),
            PERSISTED,
            persists(vec![
                NodeWrite::Learned(record(5, 2)),
                NodeWrite::Trim {
                    floor: 6,
                    state: Some(5),
                    jump: false,
                },
            ]),
            PERSISTED,
            boots(NodeImage {
                state_damaged: true,
                lost: Some(6),
                learned: vec![record(5, round)],
                ..NodeImage::default()
            }),
        ]
    };
    assert_eq!(last(history(1)), Verdict::Green);
    assert_red(history(2), "the learned record at slot 5 reads");
}

/// A learned record below a damaged trimmed state that a boot reports
/// damaged is owed from then on, as each other record.
#[test]
fn a_damaged_record_below_the_floor_is_owed() {
    let read = NodeImage {
        state: None,
        state_damaged: true,
        lost: Some(2),
        floor: 0,
        chosen: None,
        damaged_learned: vec![1],
        ..image()
    };
    // The node writes, so the store holds what the node read.
    let mut events = boot_after_writes(read.clone());
    events.push(persists(vec![NodeWrite::Fence(ballot(3))]));
    events.push(PERSISTED);
    let mut after = NodeImage {
        fence: ballot(3),
        ..read
    };
    events.push(boots(after.clone()));
    assert_eq!(last(events.clone()), Verdict::Green);
    events.pop();
    after.damaged_learned.clear();
    events.push(boots(after));
    assert_red(events, "the learned record at slot 1 reads None");
}

/// A damaged trimmed state does not show which one it is, so a boot can
/// leave two states of the store possible: the next boot is judged by both.
#[test]
fn a_boot_that_two_states_explain_keeps_both() {
    let read = NodeImage {
        votes: vec![record(5, 1)],
        promise: ballot(1),
        state_damaged: true,
        lost: Some(2),
        ..NodeImage::default()
    };
    let trim = |floor, state| NodeWrite::Trim {
        floor,
        state: Some(state),
        jump: false,
    };
    let history = |state: Option<u64>, floor: u64| {
        vec![
            persists(vec![
                NodeWrite::Promise(ballot(1)),
                NodeWrite::Vote(record(5, 1)),
                trim(2, 5),
            ]),
            PERSISTED,
            persists(vec![trim(4, 6)]),
            boots(read.clone()),
            boots(NodeImage {
                state,
                floor,
                state_damaged: false,
                lost: None,
                chosen: floor.checked_sub(1),
                ..read.clone()
            }),
        ]
    };
    assert_eq!(last(history(Some(5), 2)), Verdict::Green);
    assert_eq!(last(history(Some(6), 4)), Verdict::Green);
    assert_red(history(Some(7), 4), "the trimmed state reads");
}

/// The identity mark of a store never changes.
#[test]
fn another_identity_mark_is_red() {
    let other = NodeImage {
        identity: 1,
        ..image()
    };
    let mut events = boot_after_writes(image());
    events.push(boots(other));
    assert_red(events, "the identity mark reads");
}

/// A batch whose store returned is not in doubt any more.
#[test]
fn a_durable_batch_is_never_taken_back() {
    let mut events = doubt();
    events.push(PERSISTED);
    events.push(boots(image()));
    assert_red(events, "with the durable batches");
}

fn matchmaker_scalars(watermark: u64, rest: u64) -> MatchmakerScalars {
    MatchmakerScalars {
        generation: 0,
        watermark: ballot(watermark),
        rest,
    }
}

/// A boot of `image`. The scalars of a store that was only formatted have
/// the fingerprint 1 in these histories.
fn matchmaker_boots(image: &MatchmakerImage) -> Event {
    Event::MatchmakerStoreRead {
        matchmaker: MATCHMAKER,
        image: Box::new(image.clone()),
        formatted: image.scalars == matchmaker_scalars(0, 1),
    }
}

fn matchmaker_persists(writes: Vec<MatchmakerWrite>) -> Event {
    Event::MatchmakerPersists {
        matchmaker: MATCHMAKER,
        writes,
    }
}

const MATCHMAKER_PERSISTED: Event = Event::MatchmakerPersisted {
    matchmaker: MATCHMAKER,
};

/// A matchmaker that registered three ballots and collected the first one,
/// and what its store holds.
fn matchmaker() -> (Vec<Event>, MatchmakerImage) {
    let formatted = MatchmakerImage {
        scalars: matchmaker_scalars(0, 1),
        registrations: BTreeMap::new(),
    };
    let events = vec![
        matchmaker_boots(&formatted),
        matchmaker_persists(vec![
            MatchmakerWrite::Register(ballot(1), 11),
            MatchmakerWrite::Register(ballot(2), 12),
        ]),
        MATCHMAKER_PERSISTED,
        matchmaker_persists(vec![
            MatchmakerWrite::Register(ballot(3), 13),
            MatchmakerWrite::Watermark(ballot(2)),
        ]),
        MATCHMAKER_PERSISTED,
    ];
    let held = MatchmakerImage {
        scalars: matchmaker_scalars(2, 1),
        registrations: BTreeMap::from([(ballot(2), 12), (ballot(3), 13)]),
    };
    (events, held)
}

#[test]
fn a_matchmaker_that_reads_every_write_is_green() {
    let (mut events, held) = matchmaker();
    events.push(matchmaker_boots(&held));
    assert_eq!(last(events), Verdict::Green);
}

#[test]
fn a_matchmaker_that_lost_one_write_is_red() {
    let breaks: [fn(&mut MatchmakerImage); 6] = [
        |i| {
            i.registrations.pop_last();
        },
        |i| {
            i.registrations.insert(ballot(3), 14);
        },
        |i| {
            i.registrations.insert(ballot(1), 11);
        },
        |i| i.scalars.watermark = ballot(1),
        |i| i.scalars.rest = 2,
        |i| i.scalars.generation = 1,
    ];
    for plant in breaks {
        let (mut events, mut read) = matchmaker();
        plant(&mut read);
        events.push(matchmaker_boots(&read));
        assert_red(events, "the store of matchmaker 7");
    }
}

/// A batch of a matchmaker in doubt reads whole or not at all: also an
/// install, which replaces every registration.
#[test]
fn a_matchmaker_batch_in_doubt_reads_whole_or_not_at_all() {
    let installed = MatchmakerImage {
        scalars: MatchmakerScalars {
            generation: 1,
            ..matchmaker_scalars(3, 4)
        },
        registrations: BTreeMap::from([(ballot(3), 33)]),
    };
    let doubt = || {
        let (mut events, held) = matchmaker();
        events.push(matchmaker_persists(vec![MatchmakerWrite::Install {
            scalars: installed.scalars,
            registrations: installed.registrations.clone(),
        }]));
        (events, held)
    };
    let (_, held) = doubt();
    for read in [&held, &installed] {
        let (mut events, _) = doubt();
        events.push(matchmaker_boots(read));
        assert_eq!(last(events), Verdict::Green);
    }
    let (mut events, held) = doubt();
    events.push(matchmaker_boots(&MatchmakerImage {
        scalars: installed.scalars,
        registrations: held.registrations,
    }));
    assert_red(events, "with the batch in doubt");
}

/// The first boot of a matchmaker reads the store that the program
/// formatted.
#[test]
fn a_matchmaker_store_starts_empty() {
    let (_, held) = matchmaker();
    // The scalars that the format wrote are gone.
    let unformatted = MatchmakerImage::default();
    // The scalars are right, and a registration is there.
    let registered = MatchmakerImage {
        scalars: matchmaker_scalars(0, 1),
        registrations: held.registrations.clone(),
    };
    for read in [held, unformatted, registered] {
        match last(vec![matchmaker_boots(&read)]) {
            Verdict::Red { why, .. } => assert!(why.contains("only formatted"), "{why}"),
            Verdict::Green => panic!("a new store holds {read:?}"),
        }
    }
}
