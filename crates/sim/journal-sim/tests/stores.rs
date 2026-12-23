//! The judge of the stores on hand-written histories: what a node or a
//! matchmaker reads back at a boot, against the batches that its store
//! took. Each correct boot is green, and each planted loss is red at the
//! boot that read it.

use std::collections::BTreeMap;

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
        promise: ballot(1),
        acceptor_floor: 3,
        votes: vec![record(3, 1), record(4, 1)],
        damaged_votes: vec![],
        floor: 2,
        state: Some(5),
        state_damaged: false,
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
        ..NodeImage::default()
    };
    assert_red(vec![boots(never)], "the trimmed state reads damaged");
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
        floor: 0,
        chosen: None,
        learned: vec![record(2, 1), record(3, 1), record(4, 2)],
        ..records.clone()
    };
    let old = NodeImage {
        acceptor_floor: 3,
        votes: vec![record(3, 1), record(4, 2), record(5, 2)],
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
    let red = vec![batch, PERSISTED, boots(after(&old))];
    assert_red(history(red), "the acceptor floor reads");
}

/// The next write of a node whose boot raised the floors deletes the learned
/// records below the floor of the replica. A crash can keep that and lose the
/// scalars that came with it: a scrub, which no event shows, or a batch in
/// doubt.
#[test]
fn a_clear_can_land_without_its_scalars() {
    let records = NodeImage {
        chosen: Some(3),
        fence: ballot(1),
        ..whole()
    };
    let cleared = NodeImage {
        acceptor_floor: 3,
        votes: vec![record(3, 1), record(4, 2), record(5, 2)],
        state: None,
        state_damaged: true,
        floor: 0,
        chosen: None,
        learned: vec![record(4, 2)],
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
        let mut lost = cleared.clone();
        lost.votes.remove(0);
        assert_red(history(lost), "the vote at slot 3 reads None");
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
