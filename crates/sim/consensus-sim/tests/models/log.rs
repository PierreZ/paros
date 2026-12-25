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
    record! { members: Value::set(1..=nodes), rows: sets(rows), cols: sets(cols) }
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
    record! { members: set_of(members), rows: set_of(&[]), cols: set_of(&[]) }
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

fn promise(a: u64, b: u64, first: u64, told: &[(u64, u64, u64)]) -> Label {
    label!("Promise", a = a, b = b, first = first, told = reports(told))
}

fn win(b: u64, who: &[u64], front: u64) -> Label {
    label!("Win", b = b, who = set_of(who), front = front)
}

fn propose(b: u64, s: u64, cmd: u64) -> Label {
    label!("Propose", b = b, s = s, cmd = cmd)
}

fn accept(a: u64, b: u64, s: u64, cmd: u64) -> Label {
    label!("Accept", a = a, b = b, s = s, cmd = cmd)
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
    run.refuses(&prepare(1, 1, 1), "each slot below the first is chosen")
        .refuses(&select(1, 1, &[1]), "a group needs matchmakers")
        .refuses(
            &ask(1, 1, 0, &[majority(&[1])]),
            "with no matchmaker, Phase 1 asks the fixed group",
        )
        .takes(&prepare(1, 1, 0))
        .refuses(&prepare(2, 1, 0), "a ballot is opened once")
        .refuses(&promise(2, 2, 0, &[]), "the ballot is open")
        .refuses(&promise(2, 1, 1, &[]), "a promise is for the slots asked")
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
        .refuses(&promise(3, 1, 0, &[(0, 1, 7)]), "a vote is a promise")
        .refuses(&learn(3, 0, 8), "a node learns the chosen value")
        .takes(&learn(3, 0, 7))
        .takes(&accept(1, 1, 1, 8))
        .takes(&accept(2, 1, 1, 8))
        .takes(&learn(3, 1, 8))
        .refuses(&restart(3, 3, &[]), "a node knows each slot below `upto`")
        .refuses(&restart(3, 1, &[0]), "no slot below `upto` is lost")
        .refuses(&restart(3, 2, &[2]), "a lost slot was learned")
        .takes(&restart(3, 1, &[1]))
        .refuses(
            &label!("StepDown", n = 2),
            "a node that steps down was the leader",
        )
        .takes(&label!("StepDown", n = 1))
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
        .refuses(
            &promise(1, 3, 0, &[(2, 1, 9)]),
            "an acceptor promises a ballot once",
        )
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
    // Slot 0 is chosen, so a new ballot may start above it, and proposes
    // nothing below.
    run.takes(&accept(1, 3, 0, NOOP))
        .takes(&accept(3, 3, 0, NOOP))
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
        .takes(&go(2, 2, &both))
        .takes(&select(2, 4, &[1]))
        .takes(&register(1, 4))
        .refuses(&go(3, 2, &both), "a node moves to its own ballot");
    // Ballot 5 recovers slot 1, does not propose it, and moves to ballot 6. No
    // Phase 1 of ballot 6 asked for slot 1.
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

/// Without any one of the rules of the model, one of the scripts fails.
#[test]
fn each_rule_of_the_model_has_a_script() {
    each_rule_has_a_script(
        "Log.qnt",
        &[
            ("ballots' = ended(p).put(b", "ballots' = ballots.put(b"),
            (
                "    told == reports(a, first),\n    prom' = prom.set(a, b)",
                "    told == reports(a, first),\n    prom' = prom",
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
                "2 * who.size() > matchmakers.size()",
                "2 * who.size() >= matchmakers.size()",
            ),
            (
                "prior.forall(g => phase1(g, who))",
                "prior.exists(g => phase1(g, who))",
            ),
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
                "...new, prior: prior, first: front",
                "...new, prior: prior, first: old.first",
            ),
            ("cmd: rounds.get((b, s)).cmd }", "cmd: NOOP }"),
            ("prom.get(a) <= b", "prom.get(a) < b"),
            (
                "    prom' = prom.set(a, b),\n    votes'",
                "    prom' = prom,\n    votes'",
            ),
            ("2 * who.intersect(g.members).size() >", "2 * who.size() >"),
            (".size() > g.members.size()", ".size() >= g.members.size()"),
            ("row.subseteq(who)", "row.intersect(who) != Set()"),
            ("col.subseteq(who)", "col.intersect(who) != Set()"),
            (
                "s >= upto and mine.keys().contains(s)",
                "mine.keys().contains(s)",
            ),
            ("s >= upto and mine", "s >= upto or mine"),
            (
                ".stage == \"leads\"),\n    ballots' = ended(n)",
                ".stage == \"leads\"),\n    ballots' = ballots",
            ),
            (
                "mine.get(s))),\n    },\n    ballots' = ended(n)",
                "mine.get(s))),\n    },\n    ballots' = ballots",
            ),
        ],
        &[
            each_rule_of_a_leader_has_its_control,
            each_rule_of_a_recovery_has_its_control,
            each_quorum_of_a_grid_has_its_control,
            each_rule_of_a_matchmaker_has_its_control,
            each_rule_of_a_move_has_its_control,
        ],
    );
}
