//! Single-decree Paxos under the walk, with the Quint model
//! `paros-consensus/models/Decree.qnt` beside it: the correct core passes every
//! seed, each planted bug of the driver turns the model red, and each guard of
//! the model refuses a step that it alone refuses.

use std::panic::catch_unwind;
use std::rc::Rc;

use crate::rules::each_rule_has_a_script;
use crate::script::{Model, Script, load};
use consensus_sim::campaign::{campaign, try_campaign, walk_of};
use consensus_sim::decree::{
    DecreeMsg, DecreeMutant, DecreeSteer, DecreeWalk, DecreeWorld, Pick, ProposerInput,
    ProposerRole, model_reach, planted, reach as decree,
};
use consensus_sim::oracle::ledger::{ONE_VALUE, PERSIST_BEFORE_SEND};
use moonpool_quint::{Label, Value, label};
use moonpool_walk::Harness;
use paros_consensus::decree::Phase1Rule;

/// Seeds of the walks of the correct core, for each Phase-1 rule.
const SEEDS: u64 = 2 * consensus_sim::cluster::SEEDS;

/// The seeds of a control, from seed 1: one bound for all, so no control
/// names a seed of its own.
const CONTROL_SEEDS: u64 = 100;

/// The model, compiled once for a test.
fn model() -> Model {
    load("Decree.qnt")
}

/// The walks where acceptors hold votes of different ballots, so Phase 1 hears
/// of more than one.
fn lone_votes(mutant: DecreeMutant) -> DecreeWalk {
    DecreeWalk::new(Phase1Rule::Quorum)
        .with(mutant)
        .steered(DecreeSteer::LoneVotes)
}

#[test]
fn single_decree() {
    let model = model();
    let followed = |walk: DecreeWalk| walk_of(walk.followed(Rc::clone(&model))).seeds(SEEDS);
    for rule in [Phase1Rule::Quorum, Phase1Rule::EveryAcceptor] {
        campaign(
            &followed(DecreeWalk::new(rule)),
            &[
                decree::CHOSEN,
                decree::ADOPTED,
                decree::PREEMPTED,
                decree::LATE_PROPOSER,
                model_reach::ADOPTED,
                model_reach::PREEMPTED,
                model_reach::LEARNED,
            ],
        );
        // With four acceptors, half of them is no majority.
        let four = followed(DecreeWalk::new(rule).over(4)).seeds(SEEDS / 2);
        campaign(&four, &[decree::CHOSEN, decree::ADOPTED]);
    }
    // Many crashes and few deliveries: a decree dies between two votes, and
    // the next one does not hear of the first.
    let sparse = followed(DecreeWalk::new(Phase1Rule::Quorum))
        .chaos_steps(150)
        .crash_weights(20, 40)
        .deliver_weights(20, 45);
    campaign(&sparse, &[model_reach::SPLIT]);
    let lone = followed(lone_votes(DecreeMutant::None));
    campaign(&lone, &[decree::LOWER_LAST, decree::ADOPTED]);
    // The walks take every action of the model. No view has the name of these
    // variables: the views show `decree` through `running`, `proposing`,
    // `refused` and `waits`, `CountVote` names what `reported` gets, and the
    // steps read the others.
    let model = model.borrow();
    let actions = [
        "Count",
        "CountRefusal",
        "CountVote",
        "CrashAcceptor",
        "CrashProposer",
        "Open",
        "Promise",
        "Refuse",
        "Vote",
    ];
    assert!(model.taken().keys().eq(actions), "{:?}", model.taken());
    assert_eq!(
        model.never_compared(),
        [
            "acceptors",
            "every",
            "decree",
            "opened",
            "promises",
            "proposals",
            "votes",
            "refusals",
            "reported",
        ]
    );
}

/// Each planted bug of the driver turns the model red within a few seeds,
/// where the bug changes a step.
#[test]
fn the_model_refuses_each_planted_bug() {
    let model = model();
    let quorum = |mutant| DecreeWalk::new(Phase1Rule::Quorum).with(mutant);
    for (walk, wanted) in [
        (quorum(DecreeMutant::ForgetPromise), "prom["),
        (quorum(DecreeMutant::HideVote), "no step Promise("),
        (quorum(DecreeMutant::IgnoreVote), "proposing["),
        (lone_votes(DecreeMutant::LastVote), "proposing["),
    ] {
        let system = walk_of(walk.followed(Rc::clone(&model)));
        let system = system.seeds(CONTROL_SEEDS).env_prefix(None);
        let failure = try_campaign(&system, &[]).expect_err("the model refuses the bug");
        let line = failure.lines().next().unwrap_or_default();
        eprintln!("{walk:?}: {line}");
        assert!(line.contains(wanted), "{walk:?}: {failure}");
    }
}

/// The oracle of the disk needs no model: alone, it catches a vote that leaves
/// before its sync.
#[test]
fn persist_before_send_catches_a_lazy_vote_without_the_model() {
    let walk = DecreeWalk::new(Phase1Rule::Quorum).with(DecreeMutant::LazyVote);
    let walk = walk_of(walk.system()).seeds(CONTROL_SEEDS).env_prefix(None);
    let failure = try_campaign(&walk, &[]).expect_err("the mutant is caught");
    assert!(failure.contains(PERSIST_BEFORE_SEND), "{failure}");
}

/// The oracle over the durable votes needs no model: alone, it catches a prior
/// vote that Phase 1 did not hear of.
#[test]
fn one_value_catches_an_ignored_vote_without_the_model() {
    let walk = DecreeWalk::new(Phase1Rule::Quorum).with(DecreeMutant::IgnoreVote);
    let walk = walk_of(walk.system());
    let walk = walk
        .seeds(CONTROL_SEEDS)
        .crash_weights(12, 24)
        .env_prefix(None);
    let failure = try_campaign(&walk, &[]).expect_err("the mutant is caught");
    assert!(failure.contains(ONE_VALUE), "{failure}");
}

/// A run without the model, where acceptor 1 promises two ballots, crashes,
/// and then gets the `Accept` of both.
fn crash_between_two_ballots(mutant: DecreeMutant) -> Harness<DecreeWorld> {
    let mut run = DecreeWalk::new(Phase1Rule::Quorum)
        .with(mutant)
        .system()
        .harness(1);
    // Each proposer gets a quorum of promises, and both have acceptor 1.
    for (proposer, acceptors) in [(10, [0, 1]), (11, [1, 2])] {
        run.with(|world, cx| {
            world.input::<ProposerRole>(proposer, ProposerInput::Open(Pick(proposer)), cx);
        });
        for acceptor in acceptors {
            assert!(run.deliver_where(|m| m.to == acceptor
                && matches!(m.message, DecreeMsg::Prepare { from, .. } if from.0 == proposer)));
            assert!(run.deliver_where(|m| m.to == proposer
                && matches!(m.message, DecreeMsg::Promise { from, .. } if from.0 == acceptor)));
        }
    }
    run.with(|world, cx| world.crash_losing(1, 0, cx));
    run.restart(&1);
    for (proposer, acceptors) in [(10, [0, 1]), (11, [1, 2])] {
        for acceptor in acceptors {
            assert!(run.deliver_where(|m| m.to == acceptor
                && matches!(m.message, DecreeMsg::Accept { from, .. } if from.0 == proposer)));
        }
    }
    run
}

/// The same oracle catches a promise that a crash lost, in the schedule that
/// needs the promise. The correct core keeps it, and refuses the lower ballot.
#[test]
fn one_value_catches_a_lost_promise_without_the_model() {
    let kept = crash_between_two_ballots(DecreeMutant::None);
    assert!(!planted(&kept.into_run()), "a synced promise is never lost");
    let lost = catch_unwind(|| drop(crash_between_two_ballots(DecreeMutant::ForgetPromise)));
    let lost = lost.expect_err("the mutant is caught");
    let why = lost.downcast_ref::<String>().map_or("", String::as_str);
    assert!(why.contains(ONE_VALUE), "{why}");
}

/// A run of the model alone.
fn start(every: bool) -> Script {
    start_over(3, every)
}

fn start_over(acceptors: u64, every: bool) -> Script {
    Script::start(
        model(),
        &label!(
            "start",
            names = Value::set(0..acceptors),
            proposers = Value::set([10, 11]),
            all_promise = every,
        ),
    )
}

fn open(p: u64, b: u64, v: u64) -> Label {
    label!("Open", p = p, b = b, v = v)
}

fn promise(a: u64, b: u64, vb: u64, vv: u64) -> Label {
    label!("Promise", a = a, b = b, vb = vb, vv = vv)
}

fn count(p: u64, a: u64, b: u64, vb: u64, vv: u64) -> Label {
    label!("Count", p = p, a = a, b = b, vb = vb, vv = vv)
}

fn vote(a: u64, b: u64, v: u64) -> Label {
    label!("Vote", a = a, b = b, v = v)
}

/// Acceptor 1 refuses the ballot `b` of proposer 10 with its promise `n`.
fn refuse(b: u64, n: u64) -> Label {
    label!("Refuse", a = 1, p = 10, b = b, n = n)
}

fn count_vote(p: u64, a: u64, b: u64, told: u64) -> Label {
    label!("CountVote", p = p, a = a, b = b, told = told)
}

fn count_refusal(p: u64, n: u64) -> Label {
    label!("CountRefusal", p = p, n = n)
}

/// The values that the proposers 10 and 11 propose.
fn proposing(ten: u64, eleven: u64) -> Value {
    Value::map([(10, ten), (11, eleven)])
}

/// The promises that refused the proposers 10 and 11.
fn refused(ten: u64, eleven: u64) -> Value {
    Value::map([(10, ten), (11, eleven)])
}

/// Each guard of the model has its control: a step that this guard alone
/// refuses, or a choice that this rule alone makes.
#[test]
fn each_rule_of_the_model_has_its_control() {
    let mut run = start(false);

    // Ballot 2 gets one vote, for the value 20.
    run.refuses(&open(10, 2, 0), "a value is positive")
        .takes(&open(10, 2, 20))
        .refuses(&open(11, 2, 30), "no ballot is opened twice")
        .refuses(&open(10, 1, 20), "a proposer opens higher ballots only")
        .refuses(&promise(0, 3, 0, 0), "the ballot is open")
        .refuses(
            &promise(0, 2, 1, 0),
            "a promise reports the ballot of the vote",
        )
        .refuses(
            &promise(0, 2, 0, 1),
            "a promise reports the value of the vote",
        )
        .refuses(&count(10, 0, 2, 0, 0), "a counted promise was sent")
        .takes(&promise(0, 2, 0, 0))
        .takes(&promise(1, 2, 0, 0))
        .takes(&count(10, 0, 2, 0, 0))
        // The same promise again is no second acceptor.
        .takes(&count(10, 0, 2, 0, 0))
        .holds("proposing", &proposing(0, 0))
        .refuses(
            &vote(0, 2, 20),
            "a vote is for a proposal: no quorum promised",
        )
        .takes(&count(10, 1, 2, 0, 0))
        .holds("proposing", &proposing(20, 0))
        .refuses(&vote(0, 2, 21), "a vote is for the proposed value")
        .takes(&vote(0, 2, 20));

    // Ballot 3 gets a quorum that did not see that vote, and one more vote.
    run.takes(&open(11, 3, 30))
        .refuses(&refuse(2, 2), "an acceptor refuses only below its promise")
        .takes(&promise(1, 3, 0, 0))
        .takes(&promise(2, 3, 0, 0))
        .refuses(&promise(1, 2, 0, 0), "a promise never falls")
        .refuses(&vote(1, 2, 20), "no vote below the promise")
        .refuses(&refuse(1, 3), "a refused ballot is open")
        .refuses(&refuse(2, 4), "a refusal names the promise")
        .refuses(
            &label!("Refuse", a = 1, p = 11, b = 2, n = 3),
            "a refusal goes to the proposer of the ballot",
        )
        .refuses(&count_refusal(10, 3), "a counted refusal was sent")
        .takes(&refuse(2, 3))
        .refuses(&count_refusal(11, 3), "a refusal goes to its proposer")
        .takes(&count(11, 1, 3, 0, 0))
        .takes(&count(11, 2, 3, 0, 0))
        // A promise after the quorum changes nothing.
        .takes(&promise(0, 3, 2, 20))
        .takes(&count(11, 0, 3, 2, 20))
        .holds("proposing", &proposing(20, 30))
        .takes(&vote(1, 3, 30))
        .holds("split", &Value::Bool(true))
        .holds("chosen", &Value::set(Vec::<u64>::new()))
        .refuses(&count_vote(11, 2, 3, 30), "a counted vote was sent")
        .takes(&count_vote(11, 1, 3, 0))
        .holds("learned", &Value::Bool(false));

    // Ballot 4 hears of the votes at 2 and 3, and takes the higher one.
    run.takes(&count_refusal(10, 3))
        .holds("refused", &refused(3, 0))
        .takes(&open(10, 4, 40))
        // A refusal and a promise of an older ballot change nothing.
        .takes(&count_refusal(10, 3))
        .holds("refused", &refused(0, 0))
        .takes(&count(10, 1, 2, 0, 0))
        .takes(&promise(0, 4, 2, 20))
        .takes(&promise(1, 4, 3, 30))
        .refuses(&vote(0, 4, 20), "the ballot of the vote has a proposal")
        .refuses(
            &count(10, 0, 4, 0, 0),
            "a counted promise has the vote that was sent",
        )
        .takes(&count(10, 0, 4, 2, 20))
        .holds("proposing", &proposing(0, 30))
        .takes(&count(10, 1, 4, 3, 30))
        .holds("proposing", &proposing(30, 30))
        .refuses(&count_vote(10, 1, 4, 0), "a counted vote is of the ballot")
        .takes(&vote(1, 4, 30))
        // A vote of an older ballot does not count.
        .takes(&count_vote(10, 0, 2, 0))
        .takes(&count_vote(10, 1, 4, 0))
        .refuses(
            &count_vote(10, 0, 2, 30),
            "a vote of an older ballot makes no quorum",
        )
        .takes(&count_vote(10, 0, 2, 0))
        .holds("learned", &Value::Bool(false))
        .takes(&vote(2, 3, 30))
        .refuses(&count_vote(11, 2, 3, 0), "a quorum of votes is a report")
        .refuses(&count_vote(11, 2, 3, 31), "a report is the proposed value")
        .takes(&count_vote(11, 2, 3, 30))
        .refuses(
            &count_vote(11, 2, 3, 30),
            "the same vote again is no report",
        )
        .holds("learned", &Value::Bool(true))
        .holds("chosen", &Value::set([30]))
        // A crash takes the decree, and no disk.
        .takes(&label!("CrashProposer", p = 10))
        .holds("proposing", &proposing(0, 30))
        .refuses(&open(10, 4, 40), "a crash keeps the last ballot")
        // No decree: a refusal changes nothing.
        .takes(&count_refusal(10, 3))
        .holds("refused", &refused(0, 0))
        .takes(&label!("CrashAcceptor", a = 1))
        .holds("prom", &Value::map([(0, 4), (1, 4), (2, 3)]))
        .refuses(&label!("CrashAcceptor", a = 7), "an acceptor of the run");
}

/// The control of the two rules that keep the highest number: the order of the
/// messages does not matter.
#[test]
fn the_model_keeps_the_highest_vote_and_the_highest_refusal() {
    let mut run = start(false);
    // Two ballots leave one vote each.
    run.takes(&open(10, 2, 20))
        .takes(&promise(0, 2, 0, 0))
        .takes(&promise(1, 2, 0, 0))
        .takes(&count(10, 0, 2, 0, 0))
        .takes(&count(10, 1, 2, 0, 0))
        .takes(&vote(0, 2, 20))
        .takes(&open(11, 4, 30))
        .takes(&promise(1, 4, 0, 0))
        .takes(&promise(2, 4, 0, 0))
        .takes(&count(11, 1, 4, 0, 0))
        .takes(&count(11, 2, 4, 0, 0))
        .takes(&vote(1, 4, 30));

    // Ballot 5 hears of the higher vote first, and keeps it. A vote is also a
    // promise.
    run.takes(&open(11, 5, 50))
        .takes(&promise(0, 5, 2, 20))
        .takes(&promise(1, 5, 4, 30))
        .takes(&count(11, 1, 5, 4, 30))
        .takes(&count(11, 0, 5, 2, 20))
        .holds("proposing", &proposing(20, 30))
        .takes(&vote(2, 5, 30))
        .holds("prom", &Value::map([(0, 5), (1, 5), (2, 5)]));

    // Ballot 6 hears of two refusals: it keeps the higher one, and no promise
    // counts after it.
    run.takes(&open(10, 6, 60))
        .takes(&promise(0, 6, 2, 20))
        .takes(&promise(1, 6, 4, 30))
        .takes(&open(11, 7, 70))
        .takes(&promise(1, 7, 4, 30))
        .takes(&refuse(6, 7))
        .takes(&open(11, 8, 80))
        .takes(&promise(1, 8, 4, 30))
        .takes(&refuse(6, 8))
        .takes(&count_refusal(10, 8))
        .takes(&count_refusal(10, 7))
        .holds("refused", &refused(8, 0))
        .takes(&count(10, 0, 6, 2, 20))
        .takes(&count(10, 1, 6, 4, 30))
        .holds("proposing", &proposing(0, 0));
}

/// `Phase1Rule::EveryAcceptor`: a quorum of promises does not end Phase 1.
#[test]
fn every_acceptor_must_promise_under_the_second_rule() {
    let mut run = start(true);
    run.takes(&open(10, 2, 20))
        .takes(&promise(0, 2, 0, 0))
        .takes(&promise(1, 2, 0, 0))
        .takes(&promise(2, 2, 0, 0))
        .takes(&count(10, 0, 2, 0, 0))
        .takes(&count(10, 1, 2, 0, 0))
        .holds("proposing", &proposing(0, 0))
        .refuses(&vote(0, 2, 20), "one acceptor did not promise")
        .takes(&count(10, 2, 2, 0, 0))
        .holds("proposing", &proposing(20, 0))
        .takes(&vote(0, 2, 20));
}

/// Two of four acceptors end no phase.
#[test]
fn half_of_the_acceptors_is_no_quorum() {
    let mut run = start_over(4, false);
    run.takes(&open(10, 2, 20));
    for a in 0..3 {
        run.holds("proposing", &proposing(0, 0))
            .takes(&promise(a, 2, 0, 0))
            .takes(&count(10, a, 2, 0, 0));
    }
    run.holds("proposing", &proposing(20, 0));
    for a in 0..3 {
        run.holds("learned", &Value::Bool(false))
            .takes(&vote(a, 2, 20))
            .takes(&count_vote(10, a, 2, if a == 2 { 20 } else { 0 }));
    }
    run.holds("learned", &Value::Bool(true));
}

/// Without any one of the rules of the model, one of the scripts fails.
#[test]
fn each_rule_of_the_model_has_a_script() {
    each_rule_has_a_script(
        "Decree.qnt",
        &[
            (
                "2 * s.size() > acceptors.size()",
                "2 * s.size() >= acceptors.size()",
            ),
            ("every implies s == acceptors", "true"),
            (
                "opened.contains({ prop: p, bal: b })",
                "opened.exists(o => o.bal == b)",
            ),
            (
                "    vb == vbal.get(a),\n    vv == vval.get(a),\n    prom' = prom.set(a, b)",
                "    vb == vbal.get(a),\n    vv == vval.get(a),\n    prom' = prom",
            ),
            (
                "d.bal == b and d.refused == 0 and d.value == 0",
                "d.refused == 0 and d.value == 0",
            ),
            (
                "d.bal == b and d.refused == 0 and d.value == 0\n",
                "d.bal == b and d.value == 0\n",
            ),
            (
                "== b and d.refused == 0 and d.value == 0",
                "== b and d.refused == 0",
            ),
            ("vb > d.vbal", "vb > 0"),
            ("if (vb > d.vbal)", "if (vb < d.vbal or d.vbal == 0)"),
            ("top.vbal > 0", "false"),
            ("not(phase1Done(by))", "false"),
            (
                "promises.contains({ acc: a, bal: b, vbal: vb, vval: vv })",
                "promises.exists(m => m.acc == a and m.bal == b)",
            ),
            ("p.bal == b and p.value == v", "p.value == v"),
            ("== b and p.value == v", "== b"),
            (
                "b >= prom.get(a),\n    prom' = prom.set(a, b),\n    vbal' = vbal.set",
                "b >= prom.get(a),\n    prom' = prom,\n    vbal' = vbal.set",
            ),
            ("d.bal == b and quorum(by)", "quorum(by)"),
            ("quorum(by) and by != d.votedBy", "by != d.votedBy"),
            (" and by != d.votedBy", ""),
            ("val counts = d.bal == b\n", "val counts = true\n"),
            (
                "d.bal > 0 and n > d.bal and n > d.refused)\n",
                "n > d.bal and n > d.refused)\n",
            ),
            ("n > d.bal and n > d.refused)\n", "n > d.refused)\n"),
            (" and n > d.refused)\n", ")\n"),
            ("decree.set(p, NO_DECREE)", "decree"),
        ],
        &[
            each_rule_of_the_model_has_its_control,
            the_model_keeps_the_highest_vote_and_the_highest_refusal,
            every_acceptor_must_promise_under_the_second_rule,
            half_of_the_acceptors_is_no_quorum,
        ],
    );
}
