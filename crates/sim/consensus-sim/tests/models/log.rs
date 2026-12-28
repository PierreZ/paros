//! The Quint model `paros-consensus/models/Log.qnt` alone: each guard of the
//! model refuses a step that it alone refuses.

use moonpool_quint::{Label, Value, label, record};

use crate::rules::each_rule_has_a_script;
use crate::script::{Script, load};

/// The command of the model that changes nothing.
const NOOP: u64 = 0;

/// Nodes 1 to `nodes`. The quorums are the ones of a grid with these rows and
/// columns, or a majority when there is none.
fn start(nodes: u64, rows: &[&[u64]], cols: &[&[u64]]) -> Script {
    start_with(nodes, grid(nodes, rows, cols), 0)
}

fn grid(nodes: u64, rows: &[&[u64]], cols: &[&[u64]]) -> Value {
    let sets = |sets: &[&[u64]]| Value::set(sets.iter().map(|set| set_of(set)));
    record! {
        members: Value::set(1..=nodes), rows: sets(rows), cols: sets(cols),
        learners: Value::set(1..=nodes), keep: nodes.div_ceil(2),
    }
}

/// Nodes 1 to `nodes`, and matchmakers 1 to `matchmakers`.
fn start_with(nodes: u64, quorums: Value, matchmakers: u64) -> Script {
    let names = Value::set(1..=nodes);
    let start = label!("start", names = names, quorums = quorums);
    let start = start.arg("helpers", Value::set(1..=matchmakers));
    Script::start(load("Log.qnt"), &start)
}

/// A group of acceptors where a majority is a quorum.
fn majority(members: &[u64]) -> Value {
    record! {
        members: set_of(members), rows: set_of(&[]), cols: set_of(&[]),
        learners: set_of(members), keep: members.len().div_ceil(2),
    }
}

fn set_of(items: &[u64]) -> Value {
    Value::set(items.iter().copied())
}

/// Votes: a slot, the ballot and the command.
fn reports(votes: &[(u64, u64, u64)]) -> Value {
    let votes = votes.iter();
    Value::set(votes.map(|(slot, bal, cmd)| record! { slot: *slot, bal: *bal, cmd: *cmd }))
}

/// Three nodes and no matchmaker.
fn three() -> Script {
    start(3, &[], &[])
}

/// Phase 1 over the three nodes.
fn prepare(p: u64, b: u64, first: u64) -> Label {
    ask(p, b, first, &[majority(&[1, 2, 3])])
}

/// Phase 1 over the groups `prior`.
fn ask(p: u64, b: u64, first: u64, prior: &[Value]) -> Label {
    let prior = Value::set(prior.iter().cloned());
    label!("Prepare", p = p, b = b, first = first, prior = prior)
}

fn select(p: u64, b: u64, group: &[u64]) -> Label {
    label!("Select", p = p, b = b, g = majority(group))
}

fn register(m: u64, b: u64) -> Label {
    label!("Register", m = m, b = b)
}

fn go(b: u64, front: u64, prior: &[Value]) -> Label {
    let prior = Value::set(prior.iter().cloned());
    label!("Move", b = b, front = front, prior = prior)
}

/// A page of a promise: the votes from the slot `first` on, below `upto`. With
/// no `upto`, up to the end of the log.
fn page(a: u64, b: u64, first: u64, upto: Option<u64>, told: &[(u64, u64, u64)]) -> Label {
    let upto = upto.map_or(Value::Int(-1), Value::from);
    label!(
        "Promise",
        a = a,
        b = b,
        first = first,
        upto = upto,
        told = reports(told)
    )
}

fn promise(a: u64, b: u64, first: u64, told: &[(u64, u64, u64)]) -> Label {
    page(a, b, first, None, told)
}

fn hold(n: u64, upto: u64) -> Label {
    label!("Hold", n = n, upto = upto)
}

fn raise(a: u64, floor: u64) -> Label {
    label!("Raise", a = a, floor = floor)
}

fn cover(b: u64) -> Label {
    label!("Cover", b = b)
}

fn collect(b: u64) -> Label {
    label!("Collect", b = b)
}

fn forget(m: u64, b: u64) -> Label {
    label!("Forget", m = m, b = b)
}

fn stop(m: u64, generation: u64) -> Label {
    label!("Stop", m = m, gen = generation)
}

/// A matchmaker starts in a set with its state: its floor, and the ballots that it
/// holds.
fn serve(m: u64, generation: u64, set: &[u64], state: (u64, &[u64])) -> Label {
    let (floor, held) = state;
    let step = label!("Serve", m = m, gen = generation, members = set_of(set));
    step.arg("floor", floor).arg("held", set_of(held))
}

fn retire(n: u64) -> Label {
    label!("Retire", n = n)
}

fn step_down(n: u64) -> Label {
    label!("StepDown", n = n)
}

fn win(b: u64, who: &[u64], front: u64) -> Label {
    win_paged(b, who, &[], front)
}

/// Each page is an acceptor and the slot up to which the ballot heard it.
fn win_paged(b: u64, who: &[u64], pages: &[(u64, u64)], front: u64) -> Label {
    let pages = pages.iter().map(|(a, upto)| record! { a: *a, upto: *upto });
    label!(
        "Win",
        b = b,
        who = set_of(who),
        pages = Value::set(pages),
        front = front
    )
}

fn jump(n: u64, upto: u64) -> Label {
    label!("Jump", n = n, upto = upto)
}

fn propose(b: u64, s: u64, cmd: u64) -> Label {
    label!("Propose", b = b, s = s, cmd = cmd)
}

fn accept(a: u64, b: u64, s: u64, cmd: u64) -> Label {
    label!("Accept", a = a, b = b, s = s, cmd = cmd)
}

fn lose(n: u64) -> Label {
    label!("Lose", n = n)
}

fn learn(n: u64, s: u64, cmd: u64) -> Label {
    label!("Learn", n = n, s = s, cmd = cmd)
}

fn restart(n: u64, upto: u64, lost: &[u64]) -> Label {
    label!("Restart", n = n, upto = upto, lost = set_of(lost))
}

/// One leader: Phase 1, Phase 2, a learner, and the end of a leadership.
#[test]
fn each_rule_of_a_leader_has_its_control() {
    let mut run = three();
    run.refuses(&prepare(1, 1, 1), "Phase 1 starts at the floor of the node")
        .refuses(&select(1, 1, &[1]), "a group needs matchmakers")
        .refuses(
            &ask(1, 1, 0, &[majority(&[1])]),
            "with no matchmaker, Phase 1 asks the fixed group",
        )
        .takes(&prepare(1, 1, 0))
        .refuses(&prepare(2, 1, 0), "a ballot is opened once")
        .refuses(&promise(2, 2, 0, &[]), "the ballot is open")
        .refuses(&promise(2, 1, 0, &[(0, 1, 7)]), "a report is a vote")
        .refuses(&win(1, &[1], 0), "a majority promised")
        .refuses(&win(1, &[1, 2], 0), "a counted promise was sent")
        .refuses(&propose(1, 0, 7), "a ballot that asks proposes nothing")
        .takes(&promise(2, 1, 0, &[]))
        .refuses(
            &prepare(2, 0, 0),
            "a node opens no ballot below its promise",
        )
        .refuses(&win(2, &[1, 2], 0), "the ballot that wins is open")
        .refuses(&win(1, &[1, 2], 1), "no vote was reported")
        .takes(&win(1, &[1, 2], 0))
        .refuses(&win(1, &[1, 2], 0), "a ballot wins once")
        .refuses(&collect(1), "nobody forgets without matchmakers")
        .refuses(&propose(2, 0, 7), "the ballot that proposes is open")
        .refuses(&propose(1, 1, 7), "commands take the slots in order")
        .takes(&propose(1, 0, 7))
        .refuses(&propose(1, 0, 8), "a ballot proposes once at a slot")
        .takes(&propose(1, 1, 8))
        .refuses(&accept(1, 1, 2, 7), "a vote is for a proposal")
        .refuses(&accept(1, 1, 0, 8), "a vote is for the proposed value")
        .takes(&accept(1, 1, 0, 7))
        .refuses(&learn(3, 0, 7), "one vote chooses nothing")
        .takes(&accept(3, 1, 0, 7))
        .refuses(&learn(3, 0, 8), "a node learns the chosen value")
        .takes(&learn(3, 0, 7))
        .takes(&accept(1, 1, 1, 8))
        .takes(&accept(2, 1, 1, 8))
        .takes(&learn(3, 1, 8))
        .refuses(&restart(3, 3, &[]), "a node knows each slot below `upto`")
        .refuses(&restart(3, 1, &[0]), "no slot below `upto` is lost")
        .refuses(&restart(3, 2, &[2]), "a lost slot was learned")
        .takes(&restart(3, 1, &[1]))
        .refuses(&step_down(2), "a node that steps down was the leader")
        .takes(&step_down(1))
        .refuses(&propose(1, 2, 9), "a ballot that ended proposes nothing");
}

/// Three ballots: a leader recovers the highest vote of each slot, and fills the
/// gaps.
#[test]
fn each_rule_of_a_recovery_has_its_control() {
    let mut run = three();
    // Ballot 1 leaves one vote at slot 2, and nobody hears of slots 0 and 1.
    run.takes(&prepare(1, 1, 0))
        .takes(&promise(2, 1, 0, &[]))
        .takes(&win(1, &[1, 2], 0))
        .takes(&propose(1, 0, 7))
        .takes(&propose(1, 1, 8))
        .takes(&propose(1, 2, 9))
        .takes(&accept(1, 1, 2, 9));
    // Ballot 2 does not hear of it, and leaves one vote at slot 2 too.
    run.takes(&prepare(2, 2, 0))
        .takes(&promise(3, 2, 0, &[]))
        .takes(&win(2, &[2, 3], 0))
        .takes(&propose(2, 0, 4))
        .takes(&propose(2, 1, 5))
        .takes(&propose(2, 2, 6))
        .takes(&accept(3, 2, 2, 6))
        .refuses(&accept(2, 1, 2, 9), "no vote below the promise");
    // Ballot 3 hears of both.
    run.refuses(&prepare(3, 2, 0), "a node opens a ballot above its promise")
        .takes(&prepare(3, 3, 0))
        .refuses(&promise(1, 3, 0, &[]), "a promise reports each vote")
        .takes(&promise(1, 3, 0, &[(2, 1, 9)]))
        .refuses(&promise(1, 2, 0, &[(2, 1, 9)]), "a promise never falls")
        .refuses(&win(3, &[1, 3], 0), "the front is above each reported vote")
        .takes(&win(3, &[1, 3], 3))
        .refuses(&propose(3, 2, 9), "the highest vote is proposed again")
        .refuses(&propose(3, 0, 4), "a slot with no vote gets a no-op")
        .refuses(&propose(3, 4, 4), "the first new command follows the front")
        .takes(&propose(3, 2, 6))
        .refuses(&propose(3, 2, 6), "a ballot recovers a slot once")
        .takes(&propose(3, 0, NOOP))
        .takes(&propose(3, 3, 4))
        .takes(&accept(1, 3, 2, 6))
        .takes(&accept(3, 3, 2, 6))
        .holds("ahead", &Value::Bool(true));
    // Two learners hold slot 0, so a new ballot may start above it, and
    // proposes nothing below.
    run.takes(&accept(1, 3, 0, NOOP))
        .takes(&accept(3, 3, 0, NOOP))
        .takes(&learn(1, 0, NOOP))
        .takes(&hold(1, 1))
        .refuses(&raise(2, 1), "one of three learners is not enough")
        .takes(&learn(3, 0, NOOP))
        .takes(&hold(3, 1))
        .takes(&raise(2, 1))
        .takes(&prepare(2, 4, 1))
        .takes(&promise(1, 4, 1, &[(2, 3, 6)]))
        .takes(&win(4, &[1, 2], 3))
        .refuses(&propose(4, 0, NOOP), "nothing below the first slot")
        // A node that opens a ballot ends the one that it led.
        .takes(&prepare(2, 5, 1))
        .refuses(
            &propose(4, 1, NOOP),
            "a leader that campaigns leads no more",
        );
    // A restart ends the leadership.
    run.takes(&promise(1, 5, 1, &[(2, 3, 6)]))
        .takes(&win(5, &[1, 2], 3))
        .takes(&restart(2, 0, &[]))
        .refuses(&propose(5, 1, NOOP), "a crash ends a ballot");
}

/// A candidate that promised a higher ballot never leads: that ballot may count on
/// it, and leave out its group.
#[test]
fn a_candidate_that_promised_leads_no_more() {
    three()
        .takes(&prepare(1, 1, 0))
        .takes(&promise(2, 1, 0, &[]))
        .takes(&prepare(2, 2, 0))
        .takes(&promise(1, 2, 0, &[]))
        .refuses(&win(1, &[1, 2], 0), "node 1 promised ballot 2");
}

/// A grid of two rows and two columns: a row promises, a column votes.
#[test]
fn each_quorum_of_a_grid_has_its_control() {
    let square = grid(4, &[&[1, 2], &[3, 4]], &[&[1, 3], &[2, 4]]);
    let mut run = start_with(4, square.clone(), 0);
    run.takes(&ask(1, 1, 0, &[square]))
        .takes(&promise(3, 1, 0, &[]))
        .takes(&promise(4, 1, 0, &[]))
        .refuses(&win(1, &[1, 3], 0), "a column is no Phase-1 quorum")
        .refuses(&win(1, &[1, 4], 0), "a diagonal is no Phase-1 quorum")
        .takes(&win(1, &[3, 4], 0))
        .takes(&propose(1, 0, 7))
        .takes(&accept(1, 1, 0, 7))
        .takes(&accept(2, 1, 0, 7))
        .refuses(&learn(1, 0, 7), "a row is no Phase-2 quorum")
        .takes(&accept(4, 1, 0, 7))
        .takes(&learn(1, 0, 7));
    // A majority of four, and an acceptor outside the group.
    let four = majority(&[1, 2, 3, 4]);
    let mut run = start_with(5, four.clone(), 0);
    run.takes(&ask(1, 1, 0, &[four]))
        .takes(&promise(2, 1, 0, &[]))
        .takes(&promise(5, 1, 0, &[]))
        .refuses(&win(1, &[1, 2], 0), "half is no majority")
        .refuses(&win(1, &[1, 2, 5], 0), "only a member counts in a quorum")
        .takes(&promise(3, 1, 0, &[]))
        .takes(&win(1, &[1, 2, 3], 0))
        .takes(&propose(1, 0, 7))
        .refuses(&accept(5, 1, 0, 7), "only a member votes");
}

/// Three matchmakers and groups of one node: a ballot hears of each ballot
/// below it, and asks each of their groups.
#[test]
fn each_rule_of_a_matchmaker_has_its_control() {
    let [one, two] = [1, 2].map(|node| majority(&[node]));
    let all = majority(&[1, 2, 3]);
    let mut run = start_with(3, all.clone(), 3);
    run.refuses(&ask(1, 1, 0, &[all]), "the matchmakers answer first")
        .refuses(&register(1, 1), "a ballot has a group")
        .takes(&select(1, 1, &[1]))
        .refuses(&select(2, 1, &[2]), "a ballot has one group")
        .refuses(&promise(1, 1, 0, &[]), "the ballot asked for promises")
        .takes(&register(1, 1))
        .refuses(&register(1, 1), "a matchmaker registers a ballot once")
        .refuses(&ask(1, 1, 0, &[]), "one of three is no majority")
        .takes(&register(2, 1))
        .refuses(&ask(2, 1, 0, &[]), "a node opens its own ballots")
        .takes(&select(2, 2, &[2]))
        .takes(&register(1, 2))
        .takes(&register(3, 2))
        .refuses(&register(3, 1), "a matchmaker takes no lower ballot")
        .refuses(&ask(2, 2, 0, &[]), "a matchmaker told of ballot 1")
        .takes(&ask(1, 1, 0, &[]))
        .takes(&win(1, &[1], 0))
        .takes(&propose(1, 0, 7))
        .refuses(&accept(3, 1, 0, 7), "only a member or the leader votes")
        .takes(&accept(1, 1, 0, 7))
        .takes(&learn(3, 0, 7));
    // Ballot 2 recovers the value from the group of ballot 1.
    run.takes(&ask(2, 2, 0, std::slice::from_ref(&one)))
        .refuses(&win(2, &[2], 0), "the group of ballot 1 promised")
        .takes(&promise(1, 2, 0, &[(0, 1, 7)]))
        .takes(&win(2, &[1, 2], 1))
        .refuses(&propose(2, 0, 8), "a value chosen by another group stays")
        .takes(&propose(2, 0, 7))
        .holds("crossed", &Value::Bool(true));
    // Ballot 3 hears of two groups, and asks each.
    run.takes(&select(3, 3, &[1]))
        .takes(&register(1, 3))
        .takes(&register(2, 3))
        .takes(&ask(3, 3, 0, &[one, two]))
        .takes(&promise(1, 3, 0, &[(0, 1, 7)]))
        .refuses(&win(3, &[1, 3], 1), "each group of a ballot below promised")
        .takes(&promise(2, 3, 0, &[]))
        .takes(&win(3, &[1, 2, 3], 1))
        .takes(&propose(3, 0, 7))
        .takes(&propose(3, 1, 9))
        // The leader is not in its group: its vote is in no quorum.
        .takes(&accept(3, 3, 1, 9))
        .refuses(&learn(3, 1, 9), "the group of the ballot votes")
        .takes(&accept(1, 3, 1, 9))
        .takes(&learn(3, 1, 9));
    // A crash ends a ballot that asks the matchmakers.
    run.takes(&select(2, 4, &[2]))
        .takes(&register(1, 4))
        .takes(&register(3, 4))
        .takes(&restart(2, 0, &[]))
        .refuses(
            &ask(2, 4, 0, &[majority(&[1]), majority(&[2])]),
            "a ballot that ended opens no Phase 1",
        );
    // Two matchmakers: one of them is no majority.
    let mut run = start_with(2, majority(&[1, 2]), 2);
    run.takes(&select(1, 1, &[1]))
        .takes(&register(1, 1))
        .refuses(&ask(1, 1, 0, &[]), "half is no majority");
}

/// A leader moves to its next ballot, and to another group.
#[test]
fn each_rule_of_a_move_has_its_control() {
    let one = [majority(&[1])];
    let mut run = start_with(3, majority(&[1, 2, 3]), 1);
    // The ballots 1 and 2 are of node 1.
    run.takes(&select(1, 1, &[1]))
        .takes(&register(1, 1))
        .takes(&ask(1, 1, 0, &[]))
        .takes(&select(1, 2, &[2]))
        .refuses(&go(1, 0, &one), "the matchmakers answered")
        .takes(&register(1, 2))
        .refuses(&go(1, 0, &one), "only a leader moves")
        .takes(&win(1, &[1], 0))
        .takes(&propose(1, 0, 7))
        .refuses(
            &go(1, 0, &one),
            "new commands follow the ones of the leader",
        )
        .refuses(&go(1, 1, &[]), "a move hears of each ballot below")
        .refuses(&go(0, 1, &one), "the leader has a ballot")
        .takes(&go(1, 1, &one))
        .refuses(&propose(1, 1, 8), "the ballot before a move ends")
        .refuses(&accept(1, 1, 0, 7), "a leader that moves promises")
        .refuses(&propose(2, 0, 8), "a move proposes the same value again")
        .takes(&propose(2, 0, 7))
        .holds("carried", &Value::Bool(true))
        .takes(&propose(2, 1, 8))
        .refuses(&go(2, 2, &one), "the next ballot has a group")
        .refuses(&promise(1, 2, 0, &[]), "a move asks from its front")
        .takes(&promise(2, 2, 1, &[]))
        .takes(&accept(2, 2, 0, 7))
        .takes(&learn(3, 0, 7));
    // Ballot 3 is of node 1 and ballot 4 of node 2.
    let both = [majority(&[1]), majority(&[2])];
    run.takes(&select(1, 3, &[1]))
        .takes(&register(1, 3))
        .takes(&cover(2))
        .takes(&go(2, 2, &both))
        .takes(&select(2, 4, &[1]))
        .takes(&register(1, 4))
        .refuses(&go(3, 2, &both), "a node moves to its own ballot");
    // Ballot 5 recovers slot 0, which is chosen, does not propose it, and moves to
    // ballot 6. No Phase 1 of ballot 6 asked for slot 0.
    let mut run = start_with(3, majority(&[1, 2, 3]), 1);
    run.takes(&select(2, 4, &[1]))
        .takes(&register(1, 4))
        .takes(&ask(2, 4, 0, &[]))
        .takes(&win(4, &[2], 0))
        .takes(&propose(4, 0, 7))
        .takes(&accept(1, 4, 0, 7))
        .takes(&select(1, 5, &[1]))
        .takes(&register(1, 5))
        .takes(&ask(1, 5, 0, &one))
        .takes(&win(5, &[1], 1))
        .takes(&select(1, 6, &[2]))
        .takes(&register(1, 6))
        .takes(&go(5, 1, &one))
        .refuses(&propose(6, 0, NOOP), "no no-op below the slots asked for")
        .takes(&select(1, 7, &[1]))
        .takes(&register(1, 7))
        // A leader that promised a higher ballot does not move.
        .takes(&select(3, 8, &[1]))
        .takes(&register(1, 8))
        .takes(&ask(3, 8, 0, &both))
        .takes(&promise(1, 8, 0, &[(0, 4, 7)]))
        .refuses(&go(6, 1, &both), "a promise passed the next ballot");
}

/// A move leads before the older groups promised it.
#[test]
fn each_rule_of_the_end_of_a_move_has_its_control() {
    let [two, three] = [2, 3].map(|node| majority(&[node]));
    let mut run = start_with(3, majority(&[1, 2, 3]), 1);
    run.takes(&select(1, 1, &[2]))
        .takes(&register(1, 1))
        .takes(&ask(1, 1, 0, &[]))
        .takes(&win(1, &[1], 0))
        .takes(&select(1, 2, &[3]))
        .takes(&register(1, 2))
        .takes(&go(1, 0, std::slice::from_ref(&two)))
        .refuses(&collect(2), "the older group can still choose")
        .refuses(&cover(2), "the older group promised")
        .refuses(&cover(9), "the ballot is open")
        .takes(&select(1, 3, &[2]))
        .takes(&register(1, 3));
    let both = [two, three];
    run.refuses(&go(2, 0, &both), "a move waits for the one before")
        .takes(&promise(2, 2, 0, &[]))
        .takes(&cover(2))
        .refuses(&cover(2), "a move is covered once")
        .takes(&go(2, 0, &both))
        .takes(&promise(2, 3, 0, &[]))
        .takes(&promise(3, 3, 0, &[]))
        .takes(&step_down(1))
        .refuses(&cover(3), "a ballot that ended covers nothing");
    // Node 1 leads ballot 1, and the matchmaker answered ballot 2.
    let leader = |next: u64| {
        let mut run = start_with(3, majority(&[1, 2, 3]), 1);
        run.takes(&select(1, 1, &[2]))
            .takes(&register(1, 1))
            .takes(&ask(1, 1, 0, &[]))
            .takes(&win(1, &[1], 0))
            .takes(&select(next, 2, &[3]))
            .takes(&register(1, 2));
        run
    };
    let two = [majority(&[2])];
    leader(1)
        .takes(&step_down(1))
        .refuses(&go(1, 0, &two), "a leader that stepped down does not move");
    leader(2).refuses(&go(1, 0, &two), "a leader moves to a ballot of its own");
    leader(1)
        .takes(&select(3, 3, &[3]))
        .takes(&register(1, 3))
        .takes(&ask(3, 3, 0, &both))
        .takes(&promise(1, 3, 0, &[]))
        .refuses(&go(1, 0, &two), "a promise passed the next ballot");
    // Node 1 never used ballot 1, so its move from 2 to 3 does not ask the group.
    let mut run = start_with(3, majority(&[1, 2, 3]), 1);
    run.takes(&select(1, 1, &[3]))
        .takes(&register(1, 1))
        .takes(&select(1, 2, &[2]))
        .takes(&register(1, 2))
        .takes(&ask(1, 2, 0, &[]))
        .takes(&win(2, &[1], 0))
        .takes(&select(1, 3, &[1]))
        .takes(&register(1, 3))
        .takes(&go(2, 0, &two));
    // Ballot 2 heard of a vote that is not chosen.
    let all = majority(&[1, 2, 3]);
    let mut run = start_with(3, all.clone(), 1);
    run.takes(&select(1, 1, &[1, 2, 3]))
        .takes(&register(1, 1))
        .takes(&ask(1, 1, 0, &[]))
        .takes(&win(1, &[1], 0))
        .takes(&propose(1, 0, 7))
        .takes(&accept(1, 1, 0, 7))
        .takes(&select(2, 2, &[1, 2, 3]))
        .takes(&register(1, 2))
        .takes(&ask(2, 2, 0, std::slice::from_ref(&all)))
        .takes(&promise(1, 2, 0, &[(0, 1, 7)]))
        .takes(&win(2, &[1, 2], 1))
        .takes(&select(2, 3, &[1, 2, 3]))
        .takes(&register(1, 3))
        .refuses(&go(2, 1, &[]), "a move waits for the recovery")
        .takes(&propose(2, 0, 7))
        .takes(&go(2, 1, &[]));
}

/// A promise in more than one page.
#[test]
fn each_rule_of_a_page_has_its_control() {
    let mut run = three();
    run.takes(&prepare(1, 1, 0))
        .takes(&promise(2, 1, 0, &[]))
        .takes(&win(1, &[1, 2], 0))
        .takes(&propose(1, 0, 7))
        .takes(&propose(1, 1, 8))
        .takes(&accept(2, 1, 0, 7))
        .takes(&accept(2, 1, 1, 8))
        .takes(&prepare(3, 2, 0))
        .takes(&page(2, 2, 0, Some(1), &[(0, 1, 7)]))
        .refuses(&win(2, &[2, 3], 1), "a page is no whole promise")
        // This page leaves out slot 1.
        .takes(&page(2, 2, 2, None, &[]))
        .refuses(&win(2, &[2, 3], 1), "a page after a gap counts for nothing")
        .takes(&page(2, 2, 1, None, &[(1, 1, 8)]))
        // An answer again takes nothing back.
        .takes(&page(2, 2, 0, Some(1), &[(0, 1, 7)]))
        .takes(&win(2, &[2, 3], 2))
        .refuses(&propose(2, 0, 9), "the first page counts")
        .takes(&propose(2, 0, 7));
    // Ballot 2 needs no promise of acceptor 2, and reads its first page.
    let mut run = three();
    run.takes(&prepare(1, 1, 0))
        .takes(&promise(2, 1, 0, &[]))
        .takes(&win(1, &[1, 2], 0))
        .takes(&propose(1, 0, 7))
        .takes(&propose(1, 1, 8))
        .takes(&accept(2, 1, 0, 7))
        .takes(&accept(2, 1, 1, 8))
        .takes(&prepare(3, 2, 0))
        .takes(&promise(1, 2, 0, &[]))
        .refuses(&win_paged(2, &[1, 3], &[(2, 1)], 0), "no page was sent")
        .takes(&page(2, 2, 0, Some(1), &[(0, 1, 7)]))
        .refuses(&win_paged(2, &[1, 3], &[(2, 1)], 0), "a page counts")
        .refuses(&win_paged(2, &[1, 3], &[(2, 2)], 1), "a page ends")
        .takes(&page(2, 2, 1, None, &[(1, 1, 8)]))
        .refuses(&win_paged(2, &[1, 3], &[(2, 1)], 2), "one page was read")
        .takes(&win_paged(2, &[1, 3], &[(2, 1)], 1))
        .refuses(&propose(2, 0, 9), "the page has a vote")
        .takes(&propose(2, 0, 7));
    // A vote is a promise.
    let mut run = three();
    run.takes(&prepare(1, 1, 0))
        .takes(&prepare(2, 2, 0))
        .takes(&promise(1, 2, 0, &[]))
        .takes(&win(2, &[1, 2], 0))
        .takes(&propose(2, 0, 7))
        .takes(&accept(3, 2, 0, 7))
        .refuses(&promise(3, 1, 0, &[(0, 2, 7)]), "a vote is a promise");
}

/// A ballot that never led needs no promise of its group.
#[test]
fn each_rule_of_an_abandoned_ballot_has_its_control() {
    let [two, three, four] = [2, 3, 4].map(|node| majority(&[node]));
    let all = majority(&[1, 2, 3, 4]);
    // Ballot 1 opens Phase 1 and never leads.
    let mut run = start_with(4, all.clone(), 3);
    run.takes(&select(1, 1, &[3]))
        .takes(&register(1, 1))
        .takes(&register(2, 1))
        .takes(&ask(1, 1, 0, &[]))
        .takes(&select(2, 2, &[4]))
        .takes(&register(1, 2))
        .takes(&register(2, 2))
        .refuses(&ask(2, 2, 0, &[]), "the owner of ballot 1 said nothing yet")
        .takes(&ask(2, 2, 0, std::slice::from_ref(&three)))
        .refuses(&win(2, &[2], 0), "ballot 1 can still lead")
        .takes(&promise(1, 2, 0, &[]))
        .takes(&win(2, &[2], 0))
        .takes(&select(1, 3, &[3]))
        .takes(&register(1, 3))
        .takes(&register(2, 3))
        .refuses(
            &ask(1, 3, 0, &[three.clone(), four.clone(), two.clone()]),
            "a ballot asks only groups that it heard of",
        )
        .takes(&ask(1, 3, 0, &[three, four]))
        .takes(&promise(2, 3, 0, &[]))
        .refuses(&win(3, &[1, 2], 0), "ballot 2 led");
    // One matchmaker answered ballot 1, and the others hold ballot 2.
    let mut run = start_with(4, all.clone(), 3);
    run.takes(&select(1, 1, &[3]))
        .takes(&register(1, 1))
        .takes(&select(2, 2, &[2]))
        .takes(&register(1, 2))
        .takes(&register(2, 2))
        .refuses(&ask(2, 2, 0, &[]), "a matchmaker can still take ballot 1")
        .takes(&register(3, 2))
        .takes(&ask(2, 2, 0, &[]));
    // One matchmaker answered ballot 1, one holds ballot 2, and one forgot.
    let mut run = start_with(4, all, 3);
    run.takes(&select(1, 1, &[3]))
        .takes(&register(1, 1))
        .takes(&select(2, 2, &[2]))
        .takes(&register(2, 2))
        .takes(&register(1, 2))
        .takes(&ask(2, 2, 0, &[majority(&[3])]))
        .takes(&promise(1, 2, 0, &[]))
        .takes(&win(2, &[2], 0))
        .takes(&collect(2))
        .takes(&select(3, 3, &[3]))
        .takes(&register(1, 3))
        .takes(&register(2, 3))
        .refuses(
            &ask(3, 3, 0, std::slice::from_ref(&two)),
            "ballot 1 can open",
        )
        .takes(&forget(3, 2))
        .takes(&ask(3, 3, 0, &[two]));
}

/// Each node is the group of a ballot. Ballots 2, 4 and 5 lead in the groups of
/// nodes 1, 2 and 3, and matchmaker 1 forgot the ballots below 4.
fn collected() -> Script {
    let [one, two] = [1, 2].map(|node| majority(&[node]));
    let mut run = start_with(3, majority(&[1, 2, 3]), 3);
    // Ballot 2 chooses a value in the group of node 1.
    run.takes(&select(1, 2, &[1]))
        .takes(&register(1, 2))
        .takes(&register(2, 2))
        .takes(&register(3, 2))
        .takes(&ask(1, 2, 0, &[]))
        .takes(&win(2, &[1], 0))
        .takes(&propose(2, 0, 7))
        .takes(&accept(1, 2, 0, 7))
        .takes(&learn(1, 0, 7))
        .refuses(&hold(1, 2), "a node holds what it reports")
        .takes(&hold(1, 1))
        .refuses(&hold(1, 0), "a report never falls")
        .takes(&step_down(1))
        .refuses(&collect(2), "a ballot that ended asks nothing")
        .refuses(&collect(3), "the ballot is open");
    // Ballot 4 recovers it in the group of node 2.
    run.takes(&select(2, 4, &[2]))
        .takes(&register(1, 4))
        .takes(&register(2, 4))
        .takes(&ask(2, 4, 0, std::slice::from_ref(&one)))
        .takes(&promise(1, 4, 0, &[(0, 2, 7)]))
        .takes(&win(4, &[1, 2], 1))
        .takes(&propose(4, 0, 7))
        .takes(&accept(2, 4, 0, 7))
        .takes(&learn(2, 0, 7))
        .takes(&hold(2, 1))
        .refuses(&collect(4), "a later Phase 1 can ask for the slots below")
        .refuses(&raise(2, 2), "nobody holds slot 1")
        .refuses(&jump(1, 2), "nobody holds slot 1")
        .takes(&jump(1, 1))
        .takes(&hold(1, 1))
        .holds("learnedChosen", &Value::Bool(true))
        .takes(&raise(2, 1))
        .refuses(&raise(2, 1), "a floor rises")
        .refuses(&accept(2, 4, 0, 7), "no vote below the floor")
        .refuses(
            &restart(2, 0, &[0]),
            "a crash loses nothing that was reported",
        )
        .refuses(&forget(1, 4), "a leader asks first")
        .takes(&collect(4))
        .refuses(&collect(4), "a leader asks once");
    // Ballot 5 heard of ballot 2 before a matchmaker forgot it.
    run.takes(&select(3, 5, &[3]))
        .takes(&register(1, 5))
        .takes(&register(2, 5))
        .refuses(&ask(3, 5, 0, std::slice::from_ref(&two)), "ballot 2 counts")
        .takes(&forget(1, 4))
        .refuses(&retire(1), "one matchmaker of three is no majority")
        .takes(&ask(3, 5, 0, std::slice::from_ref(&two)))
        .refuses(
            &promise(2, 5, 0, &[(0, 4, 7)]),
            "an acceptor says that it has a floor",
        )
        .takes(&raise(3, 1))
        .takes(&promise(2, 5, 1, &[]))
        .takes(&win(5, &[2, 3], 1))
        .refuses(
            &collect(5),
            "the learners of the ballot hold the slots below",
        )
        .takes(&learn(3, 0, 7))
        .takes(&hold(3, 1))
        .takes(&propose(5, 1, 8))
        .takes(&accept(3, 5, 1, 8))
        .takes(&learn(3, 1, 8))
        .takes(&hold(3, 2))
        .takes(&collect(5))
        // The old leader learns of the floor.
        .takes(&raise(2, 2))
        .refuses(
            &propose(4, 1, 9),
            "a leader proposes nothing below its floor",
        )
        .takes(&propose(4, 2, 9));
    run
}

/// A group of a ballot below the floor counts no more, also when a later ballot has
/// the group again and never led.
#[test]
fn a_group_that_came_back_needs_no_promise_for_a_ballot_below_the_floor() {
    let [one, two, three] = [1, 2, 3].map(|node| majority(&[node]));
    let mut run = collected();
    // Matchmaker 2 still holds ballot 2, which led in the group of node 1.
    run.takes(&select(1, 6, &[1]))
        .takes(&register(1, 6))
        .takes(&register(2, 6))
        .takes(&select(1, 7, &[1]))
        .takes(&register(1, 7))
        .takes(&register(2, 7))
        .refuses(
            &ask(1, 7, 0, std::slice::from_ref(&three)),
            "ballot 4 is at the floor, and it led",
        )
        .refuses(&ask(1, 7, 0, &[one, two.clone()]), "ballot 5 led")
        .takes(&ask(1, 7, 0, &[two.clone(), three.clone()]));
    // A matchmaker forgets ballot 2 after its first answer, and a late page says it.
    let mut run = collected();
    run.takes(&select(1, 6, &[1]))
        .takes(&register(2, 6))
        .takes(&register(3, 6))
        .takes(&select(1, 7, &[1]))
        .takes(&register(2, 7))
        .takes(&register(3, 7))
        .refuses(
            &ask(1, 7, 0, &[two.clone(), three.clone()]),
            "ballot 2 led, and no floor covers it",
        )
        .takes(&forget(2, 4))
        .takes(&ask(1, 7, 0, &[two.clone(), three.clone()]));
    // A floor above the ballot covers none of its groups: ballot 6 answers too late.
    let mut run = collected();
    run.takes(&select(1, 6, &[2]))
        .takes(&register(1, 6))
        .takes(&register(2, 6))
        .takes(&select(3, 7, &[3]))
        .takes(&register(1, 7))
        .takes(&register(2, 7))
        .takes(&raise(3, 2))
        .takes(&ask(3, 7, 2, &[two.clone(), three.clone()]))
        .takes(&promise(2, 7, 2, &[]))
        .takes(&win(7, &[2, 3], 2))
        .takes(&collect(7))
        .takes(&forget(1, 7))
        .refuses(&ask(1, 6, 0, &[]), "ballot 5 led, and it is below ballot 6")
        .takes(&ask(1, 6, 0, &[two, three]));
}

/// The learners, the floors, the ballots that the matchmakers forget, and a node
/// that shuts down.
#[test]
fn each_rule_of_a_collection_has_its_control() {
    let [one, two, three] = [1, 2, 3].map(|node| majority(&[node]));
    let mut run = collected();
    // One matchmaker forgot ballot 2 and one did not: the higher floor counts.
    run.takes(&select(3, 6, &[3]))
        .takes(&register(1, 6))
        .takes(&register(3, 6))
        .refuses(
            &ask(3, 6, 1, &[one.clone(), two.clone(), three.clone()]),
            "the higher floor counts",
        )
        .takes(&ask(3, 6, 1, &[two, three]));
    // Node 1 shuts down.
    run.takes(&forget(2, 4))
        .refuses(&retire(2), "a ballot from the floor on names the node")
        .takes(&retire(1))
        .refuses(&retire(1), "a node shuts down once")
        .refuses(
            &promise(1, 4, 0, &[(0, 2, 7)]),
            "a node that is gone promises nothing",
        )
        .refuses(&learn(1, 0, 7), "a node that is gone learns nothing")
        .refuses(&hold(1, 1), "a node that is gone reports nothing")
        .refuses(&raise(1, 1), "a node that is gone has no new floor")
        .refuses(&jump(1, 1), "a node that is gone learns nothing")
        .refuses(&restart(1, 0, &[]), "a node that is gone does not start")
        .takes(&select(2, 8, &[1]))
        .refuses(&register(1, 8), "no group names a node that is gone")
        .takes(&select(3, 9, &[3]))
        .takes(&register(1, 9));
    // A matchmaker that forgot takes no ballot below, also when it holds none.
    let mut run = start_with(3, one, 3);
    run.takes(&select(1, 2, &[1]))
        .takes(&register(1, 2))
        .takes(&register(2, 2))
        .takes(&ask(1, 2, 0, &[]))
        .takes(&win(2, &[1], 0))
        .takes(&collect(2))
        .takes(&forget(3, 2))
        .takes(&select(2, 1, &[2]))
        .refuses(&register(3, 1), "a matchmaker forgot the ballots there")
        // An old request takes no floor back.
        .takes(&select(1, 5, &[1]))
        .takes(&register(1, 5))
        .takes(&register(2, 5))
        .takes(&ask(1, 5, 0, &[majority(&[1])]))
        .takes(&win(5, &[1], 0))
        .takes(&collect(5))
        .takes(&forget(3, 5))
        .takes(&forget(3, 2))
        .takes(&select(2, 4, &[2]))
        .refuses(&register(3, 4), "a floor never falls");
}

/// The learners of a leader hold the slots below a floor, and no later ballot
/// chose one of them.
#[test]
fn each_rule_of_a_floor_has_its_control() {
    let one = majority(&[1]);
    let mut run = led(true);
    run.takes(&propose(1, 1, 9))
        .takes(&select(3, 5, &[3]))
        .takes(&learn(3, 0, 7))
        .takes(&hold(3, 1))
        .refuses(&raise(2, 1), "node 3 is the learner of no leader");
    // Ballot 2 chooses slot 1 in the group of node 2, and node 1 learns it.
    run.takes(&select(2, 2, &[2]))
        .takes(&register(1, 2))
        .takes(&register(2, 2))
        .takes(&ask(2, 2, 0, std::slice::from_ref(&one)))
        .takes(&promise(1, 2, 0, &[(0, 1, 7)]))
        .takes(&win(2, &[1, 2], 1))
        .takes(&propose(2, 0, 7))
        .takes(&propose(2, 1, 8))
        .takes(&accept(2, 2, 1, 8))
        .takes(&learn(1, 0, 7))
        .takes(&learn(1, 1, 8))
        .takes(&hold(1, 2))
        .refuses(&raise(3, 2), "node 1 is not in the group that chose slot 1")
        .takes(&raise(3, 1));
}

/// A learner that loses its store learns the log again. The leader that heard the
/// lost store can still count it, and a later one cannot.
#[test]
fn each_rule_of_a_lost_store_has_its_control() {
    // The nodes 2, 3 and 4 are the learners of node 1, and never vote.
    let group = record! {
        members: set_of(&[1]), rows: set_of(&[]), cols: set_of(&[]),
        learners: set_of(&[2, 3, 4]), keep: 2_u64,
    };
    let select = |b: u64| label!("Select", p = 1_u64, b = b, g = group.clone());
    let mut run = start_with(4, group.clone(), 1);
    run.takes(&select(1))
        .takes(&register(1, 1))
        .takes(&ask(1, 1, 0, &[]))
        .takes(&win(1, &[1], 0))
        .takes(&propose(1, 0, 7))
        .takes(&accept(1, 1, 0, 7))
        .takes(&learn(2, 0, 7))
        .takes(&hold(2, 1))
        .refuses(&lose(1), "an acceptor keeps its promise")
        .takes(&lose(2))
        .refuses(&hold(2, 1), "the new store holds nothing")
        .takes(&hold(2, 0))
        .refuses(&raise(1, 1), "one learner said that it holds slot 0")
        .takes(&learn(3, 0, 7))
        .takes(&hold(3, 1))
        .refuses(&lose(3), "one of the two learners keeps the log")
        .takes(&raise(1, 1));
    // Ballot 2 never heard the lost store.
    run.takes(&select(2))
        .takes(&register(1, 2))
        .takes(&ask(1, 2, 1, std::slice::from_ref(&group)))
        .takes(&win(2, &[1], 1))
        .refuses(&collect(2), "a later leader counts no lost store")
        .takes(&jump(2, 1))
        .takes(&hold(2, 1))
        .takes(&lose(3))
        .takes(&collect(2));
}

/// A candidate hears of a floor before it leads. A vote that it heard there can be
/// an old one.
#[test]
fn a_leader_proposes_nothing_below_its_floor() {
    let five = majority(&[1, 2, 3, 4, 5]);
    let mut run = start_with(5, five, 0);
    let ask = |p: u64, b: u64| ask(p, b, 0, &[majority(&[1, 2, 3, 4, 5])]);
    // Ballot 1 leaves one vote for 7, and ballot 2 chooses 8.
    run.takes(&ask(1, 1))
        .takes(&promise(2, 1, 0, &[]))
        .takes(&promise(3, 1, 0, &[]))
        .takes(&win(1, &[1, 2, 3], 0))
        .takes(&propose(1, 0, 7))
        .takes(&accept(1, 1, 0, 7))
        .takes(&ask(2, 2))
        .takes(&promise(3, 2, 0, &[]))
        .takes(&promise(4, 2, 0, &[]))
        .takes(&win(2, &[2, 3, 4], 0))
        .takes(&propose(2, 0, 8));
    for a in [2, 3, 4] {
        run.takes(&accept(a, 2, 0, 8));
    }
    for n in [2, 3, 4] {
        run.takes(&learn(n, 0, 8)).takes(&hold(n, 1));
    }
    // Ballot 3 hears of 7 only: the others have a floor, and so does its owner.
    run.takes(&ask(5, 3))
        .takes(&promise(1, 3, 0, &[(0, 1, 7)]))
        .takes(&raise(5, 1))
        .takes(&raise(2, 1))
        .takes(&promise(2, 3, 1, &[]))
        .takes(&win(3, &[1, 2, 5], 1))
        .refuses(&propose(3, 0, 7), "slot 0 is below the floor of node 5");
}

/// Three matchmakers and a leader at ballot 1, in the group of node 1. The
/// matchmakers 1 and 2 hold it.
fn led(chooses: bool) -> Script {
    let mut run = start_with(3, majority(&[1, 2, 3]), 3);
    run.takes(&select(1, 1, &[1]))
        .takes(&register(1, 1))
        .takes(&register(2, 1))
        .takes(&ask(1, 1, 0, &[]))
        .takes(&win(1, &[1], 0));
    if chooses {
        run.takes(&propose(1, 0, 7)).takes(&accept(1, 1, 0, 7));
    }
    run
}

/// Another set of matchmakers takes the place of the first one.
#[test]
fn each_rule_of_a_new_set_has_its_control() {
    let one = majority(&[1]);
    let mut run = led(true);
    run.refuses(&stop(1, 1), "a matchmaker stops in its generation")
        .refuses(&stop(4, 0), "a spare does not stop")
        .takes(&stop(1, 0))
        .refuses(&stop(1, 0), "a matchmaker stops once")
        .takes(&select(2, 2, &[2]))
        .refuses(
            &register(1, 2),
            "a matchmaker that stopped registers nothing",
        )
        .refuses(&serve(4, 1, &[4], (0, &[1])), "one of three is no majority")
        .takes(&stop(2, 0))
        .refuses(&serve(5, 1, &[4], (0, &[1])), "a member of the set serves")
        .refuses(&serve(4, 1, &[4], (0, &[])), "the ballots are carried")
        .refuses(&serve(4, 1, &[4], (0, &[1, 2])), "nobody held ballot 2")
        .refuses(&serve(4, 1, &[4], (1, &[1])), "nobody has this floor")
        .refuses(&serve(4, 2, &[4], (0, &[1])), "no generation is left out")
        .takes(&serve(4, 1, &[4], (0, &[1])))
        .refuses(&serve(4, 1, &[4], (0, &[1])), "a member serves once")
        .refuses(&serve(5, 1, &[4, 5], (0, &[1])), "a generation has one set")
        .takes(&register(4, 2))
        .refuses(&ask(2, 2, 0, &[]), "the new set told of ballot 1")
        .takes(&ask(2, 2, 0, std::slice::from_ref(&one)))
        .takes(&promise(1, 2, 0, &[(0, 1, 7)]))
        .takes(&win(2, &[1, 2], 1))
        .holds("handed", &Value::Bool(true))
        .takes(&propose(2, 0, 7))
        .takes(&accept(2, 2, 0, 7))
        .takes(&learn(2, 0, 7))
        .takes(&hold(2, 1))
        .takes(&raise(2, 1))
        .takes(&collect(2))
        .refuses(&forget(1, 2), "a matchmaker that stopped forgets nothing")
        .refuses(&retire(1), "the new set did not forget ballot 1")
        // The set in force is the one that counts.
        .takes(&forget(4, 2))
        .takes(&retire(1));
    // A ballot counts the answers of one set.
    let set = [3, 4, 5];
    let mut run = led(true);
    run.takes(&select(2, 2, &[2]))
        .takes(&register(3, 2))
        .takes(&stop(1, 0))
        .takes(&stop(2, 0))
        .takes(&serve(4, 1, &set, (0, &[1])))
        .takes(&register(4, 2))
        .refuses(
            &ask(2, 2, 0, std::slice::from_ref(&one)),
            "an answer of each set is no majority",
        )
        .takes(&serve(5, 1, &set, (0, &[1])))
        .takes(&register(5, 2))
        .takes(&ask(2, 2, 0, std::slice::from_ref(&one)));
    // The new set has the highest floor, and a member of both sets its own one.
    let mut run = led(false);
    run.takes(&collect(1))
        .takes(&select(1, 2, &[1]))
        .takes(&register(1, 2))
        .takes(&register(2, 2))
        .takes(&ask(1, 2, 0, std::slice::from_ref(&one)))
        .takes(&win(2, &[1], 0))
        .takes(&collect(2))
        .takes(&forget(2, 1))
        .takes(&stop(1, 0))
        .takes(&stop(2, 0))
        .refuses(&serve(4, 1, &set, (0, &[1, 2])), "the highest floor counts")
        .takes(&serve(4, 1, &set, (1, &[1, 2])))
        .takes(&forget(3, 2))
        .refuses(&serve(3, 1, &set, (1, &[1, 2])), "its own floor is higher")
        .refuses(
            &serve(3, 1, &set, (2, &[1, 2])),
            "ballot 1 is below the floor",
        )
        .takes(&serve(3, 1, &set, (2, &[2])));
}

/// Whether a ballot can still open Phase 1, when the set of matchmakers changes.
#[test]
fn each_rule_of_an_answer_to_come_has_its_control() {
    let three = [majority(&[3])];
    // Matchmaker 1 answered ballot 1, matchmaker 2 holds ballot 2, and
    // matchmaker 3 holds nothing.
    let waits = || {
        let mut run = start_with(3, majority(&[1, 2, 3]), 3);
        run.takes(&select(1, 1, &[3]))
            .takes(&register(1, 1))
            .takes(&select(2, 2, &[2]))
            .takes(&register(1, 2))
            .takes(&register(2, 2))
            .refuses(&ask(2, 2, 0, &[]), "matchmaker 3 can take ballot 1");
        run
    };
    // It stops, so it answers no more.
    waits().takes(&stop(3, 0)).takes(&ask(2, 2, 0, &[]));
    // It serves in the next set, and answers no more in the first one.
    let mut run = waits();
    run.takes(&stop(3, 0))
        .takes(&stop(2, 0))
        .takes(&serve(3, 1, &[3], (0, &[2])))
        .takes(&ask(2, 2, 0, &[]));
    // Ballot 1 has one answer in the next set, and a member of it did not start.
    let set = [4, 5, 6];
    let mut run = start_with(3, majority(&[1, 2, 3]), 3);
    run.takes(&stop(1, 0))
        .takes(&stop(2, 0))
        .takes(&serve(4, 1, &set, (0, &[])))
        .takes(&serve(5, 1, &set, (0, &[])))
        .takes(&select(1, 1, &[3]))
        .takes(&register(4, 1))
        .takes(&select(2, 2, &[2]))
        .takes(&register(4, 2))
        .takes(&register(5, 2))
        .refuses(&ask(2, 2, 0, &[]), "matchmaker 6 can take ballot 1")
        .takes(&ask(2, 2, 0, &three));
}

/// The rules of the model that are no guard, and a wrong text in their place.
const CHANGES: &[(&str, &str)] = &[
    ("ballots' = ended(p).put(b", "ballots' = ballots.put(b"),
    (
        "    told == reports(a, first, upto),\n    prom' = prom.set(a, b)",
        "    told == reports(a, first, upto),\n    prom' = prom",
    ),
    (
        "if (r.bal > top.bal)",
        "if (top.bal == 0 or r.bal < top.bal)",
    ),
    (
        "if (s >= ballot.front) s == ballot.next\n",
        "if (s >= ballot.front) true\n",
    ),
    ("cmd == ballot.heard.get(s).cmd", "true"),
    (
        "else s >= ballot.first and cmd == NOOP",
        "else s >= ballot.first",
    ),
    ("else s >= ballot.first and cmd == NOOP", "else cmd == NOOP"),
    (
        "who.intersect(sets.get(gen)).size() > sets",
        "who.intersect(sets.get(gen)).size() >= sets",
    ),
    (
        "prior.forall(g => phase1(g, who) or",
        "prior.exists(g => phase1(g, who) or",
    ),
    (
        "phase1(g, who) or unused(b, g, promises.get(b).keys())",
        "phase1(g, who)",
    ),
    (
        "stuck(x) or (not(ballots.get(x).won)",
        "(not(ballots.get(x).won)",
    ),
    ("not(ballots.get(x).won) and who", "who"),
    ("and who.contains(ballots.get(x).owner)", ""),
    ("      answers.get(x).keys().contains(seat),\n", ""),
    ("      not(registry.keys().contains(seat)),\n", ""),
    ("        serves(m),\n        seatOf", "        seatOf"),
    ("        seatOf(m) == seat,\n", ""),
    ("        forgot.get(seat) <= x,\n", ""),
    ("        registry.get(seat).forall(held => held < x),\n", ""),
    (".filter(seat => seat._1 == gen).powerset()", ".powerset()"),
    ("most(gen - 1, from.map(seat => seat._2))", "from != Set()"),
    (
        "floor == max(from.map(seat => forgot.get(seat)), ownFloor(m))",
        "floor == max(from.map(seat => forgot.get(seat)), 0)",
    ),
    (
        "floor == max(from.map(seat => forgot.get(seat)), ",
        "floor == max(Set(), ",
    ),
    (
        "flatten().filter(b => b >= floor),\n    }),",
        "flatten(),\n    }),",
    ),
    ("val last = max(sets.keys(), 0)", "val last = 0"),
    (
        "        ballots.get(b).won,\n        heldBy",
        "        heldBy",
    ),
    ("        alone or chosenBy(b, floor),\n", ""),
    ("r._2 == s and r._1 <= b and phase2", "r._2 == s and phase2"),
    (
        "r._1 <= b and phase2(ballots.get(r._1).group, rounds.get(r).by)",
        "r._1 <= b",
    ),
    ("later.union(Set(least))", "Set(least)"),
    ("least < f and f <= b", "least < f"),
    (
        "max(who.map(seat => answers.get(b).get(seat).floor), 0)",
        "0",
    ),
    ("max(toldFloors(b, told), 0)", "0"),
    (
        "max(toldFloors(b, told), 0)",
        "max(told.map(seat => answers.get(b).get(seat).floor), 0)",
    ),
    ("floor <= x and ballots", "floor < x and ballots"),
    (".filter(x => floor <= x)\n", "\n"),
    ("prior.subseteq(named) and named", "named"),
    (".forall(g => spare(g))", ".size() >= 0"),
    (
        "      unused(after(b), g, Set(ballots.get(b).owner)),\n",
        "",
    ),
    (" or chosen.exists(c => c.slot == s)),", "),"),
    (
        "max(Set(before.next), ballots.get(b).first) < first",
        "false",
    ),
    ("before.next == END or max", "max"),
    ("before.votes.union(told)", "told"),
    ("{ ...mine, next: floor }", "mine"),
    ("{ ...mine, first: floor }", "mine"),
    ("floor => max(Set(b), floor)", "_ => b"),
    (
        "most(last, registry.keys().filter(seat => seat._1 == last and forgot.get(seat) >= b)\n        .map(seat => seat._2))",
        "true",
    ),
    ("x < b or not(ballots", "x < 0 or not(ballots"),
    (
        "registry.get(seat).forall(x =>\n        x < b or not(ballots.get(x).group.members.contains(n)))",
        "true",
    ),
    ("s >= reported.get(n) and ", ""),
    ("reported.get(n) >= slot", "true"),
    (".size() >= g.keep", ".size() > 0"),
    (
        "ballots.get(b).group.members.contains(a) or a == ballots.get(b).owner",
        "ballots.get(b).group.members.contains(a)",
    ),
    ("phase2(ballots.get(b).group, by)", "by != Set()"),
    (
        "ballots' = ended(old.owner).set(after(b)",
        "ballots' = ballots.set(after(b)",
    ),
    ("prom' = prom.set(old.owner, after(b))", "prom' = prom"),
    (
        "...new, prior: prior, asked: front, first: front",
        "...new, prior: prior, first: old.first",
    ),
    ("cmd: rounds.get((b, s)).cmd }", "cmd: NOOP }"),
    (
        "prom.get(a) <= b,\n    floors.get(a) <= s",
        "prom.get(a) < b,\n    floors.get(a) <= s",
    ),
    (
        "prom.get(a) <= b,\n    floors.get(a) <= first",
        "prom.get(a) < b,\n    floors.get(a) <= first",
    ),
    (
        "    prom' = prom.set(a, b),\n    votes'",
        "    prom' = prom,\n    votes'",
    ),
    ("2 * who.intersect(g.members).size() >", "2 * who.size() >"),
    (".size() > g.members.size()", ".size() >= g.members.size()"),
    ("row.subseteq(who)", "row.intersect(who) != Set()"),
    ("col.subseteq(who)", "col.intersect(who) != Set()"),
    (
        "s >= upto and s >= reported.get(n) and mine",
        "s >= reported.get(n) and mine",
    ),
    (
        "s >= reported.get(n) and mine.keys().contains(s)",
        "s >= reported.get(n)",
    ),
    (
        ".stage == \"leads\"),\n    ballots' = ended(n)",
        ".stage == \"leads\"),\n    ballots' = ballots",
    ),
    (
        "reported' = reported, losses' = losses, gone' = gone, ballots' = ended(n)",
        "reported' = reported, losses' = losses, gone' = gone, ballots' = ballots",
    ),
    ("r.slot < page.upto", "true"),
    ("page.upto <= promises.get(b)", "0 <= promises.get(b)"),
    ("or lostTo(b, n, slot)", ""),
    ("l.node == n and l.bal == b", "l.node == n"),
    ("l.node == n and l.bal == b", "l.bal == b"),
    ("learned' = learned.set(n, Map())", "learned' = learned"),
    ("reported' = reported.set(n, 0)", "reported' = reported"),
    ("o == n or lostTo(b, o, reported.get(o) + 1)", "o == n"),
];

/// Without any one of the rules of the model, one of the scripts fails.
#[test]
fn each_rule_of_the_model_has_a_script() {
    each_rule_has_a_script(
        "Log.qnt",
        CHANGES,
        &[
            each_rule_of_a_leader_has_its_control,
            each_rule_of_a_recovery_has_its_control,
            a_candidate_that_promised_leads_no_more,
            each_quorum_of_a_grid_has_its_control,
            each_rule_of_a_matchmaker_has_its_control,
            each_rule_of_a_move_has_its_control,
            each_rule_of_the_end_of_a_move_has_its_control,
            each_rule_of_a_page_has_its_control,
            each_rule_of_an_abandoned_ballot_has_its_control,
            a_group_that_came_back_needs_no_promise_for_a_ballot_below_the_floor,
            each_rule_of_a_collection_has_its_control,
            each_rule_of_a_floor_has_its_control,
            each_rule_of_a_lost_store_has_its_control,
            a_leader_proposes_nothing_below_its_floor,
            each_rule_of_a_new_set_has_its_control,
            each_rule_of_an_answer_to_come_has_its_control,
        ],
    );
}
