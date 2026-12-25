//! Single-decree Paxos under the walk, with the Quint model
//! `paros-consensus/models/Decree.qnt` beside it: the correct core passes every
//! seed, each planted bug of the driver turns the model red, and each guard of
//! the model refuses a step that it alone refuses.

use std::cell::RefCell;
use std::path::Path;
use std::rc::Rc;

use consensus_sim::campaign::{campaign, try_campaign};
use consensus_sim::decree::{
    Beside, DecreeModel, DecreeMutant, DecreeSteer, FOLLOWED, model_reach, reach as decree,
};
use consensus_sim::oracle::ledger::ONE_VALUE;
use moonpool_quint::{Follower, Label, Refusal, Value, label};
use moonpool_walk::Walk;
use paros_consensus::decree::Phase1Rule;

/// Seeds of the walks of the correct core, for each Phase-1 rule.
const SEEDS: u64 = 2 * consensus_sim::cluster::SEEDS;

/// The seeds of a control, from seed 1: one bound for all, so no control
/// names a seed of its own.
const CONTROL_SEEDS: u64 = 100;

/// The model, compiled once for a campaign.
fn model() -> Follower {
    let path =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../lib/paros-consensus/models/Decree.qnt");
    Follower::load(path)
        .and_then(|model| model.invariant("safe"))
        .unwrap_or_else(|error| panic!("{error}"))
}

/// The walk of `rule` with `mutant`, and the model beside it.
fn followed(rule: Phase1Rule, mutant: DecreeMutant, model: &Beside) -> Walk<DecreeModel> {
    let model = Rc::clone(model);
    Walk::new().model(move |_| DecreeModel::build(rule, mutant).beside(Rc::clone(&model)))
}

/// The walk where acceptors hold votes of different ballots, so Phase 1 hears
/// of more than one.
fn lone_votes(mutant: DecreeMutant, model: &Beside) -> Walk<DecreeModel> {
    let model = Rc::clone(model);
    Walk::new().model(move |_| {
        DecreeModel::build(Phase1Rule::Quorum, mutant)
            .steered(DecreeSteer::LoneVotes)
            .beside(Rc::clone(&model))
    })
}

#[test]
fn single_decree() {
    let follower = Rc::new(RefCell::new(model()));
    let beside: Beside = Rc::clone(&follower) as Beside;
    for rule in [Phase1Rule::Quorum, Phase1Rule::EveryAcceptor] {
        let walk = followed(rule, DecreeMutant::None, &beside).seeds(SEEDS);
        campaign(
            &walk,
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
    }
    // Many crashes and few deliveries: a decree dies between two votes, and
    // the next one does not hear of the first.
    let sparse = followed(Phase1Rule::Quorum, DecreeMutant::None, &beside)
        .seeds(SEEDS)
        .chaos_steps(150)
        .crash_weights(20, 20)
        .deliver_weights(20, 45);
    campaign(&sparse, &[model_reach::SPLIT]);
    let lone = lone_votes(DecreeMutant::None, &beside).seeds(SEEDS);
    campaign(&lone, &[decree::LOWER_LAST, decree::ADOPTED]);
    // The walks take every action of the model. No view has the name of these
    // variables. The views show `decree` through `running`, `proposing`,
    // `refused` and `waits`, and the steps read the others.
    let follower = follower.borrow();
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
    assert!(
        follower.taken().keys().eq(actions),
        "{:?}",
        follower.taken()
    );
    assert_eq!(
        follower.never_compared(),
        [
            "acceptors",
            "every",
            "decree",
            "opened",
            "promises",
            "proposals",
            "votes",
            "refusals",
        ]
    );
}

/// Each planted bug of the driver turns the model red within a few seeds,
/// where the bug changes a step.
#[test]
fn the_model_refuses_each_planted_bug() {
    let beside: Beside = Rc::new(RefCell::new(model()));
    for (mutant, wanted) in [
        (DecreeMutant::ForgetPromise, "prom["),
        (DecreeMutant::HideVote, "no step Promise("),
        (DecreeMutant::IgnoreVote, "proposing["),
        (DecreeMutant::LastVote, "proposing["),
    ] {
        let walk = if mutant == DecreeMutant::LastVote {
            lone_votes(mutant, &beside)
        } else {
            followed(Phase1Rule::Quorum, mutant, &beside)
        };
        let walk = walk.seeds(CONTROL_SEEDS).env_prefix(None);
        let failure = try_campaign(&walk, &[]).expect_err("the model refuses the bug");
        let line = failure.lines().find(|line| line.contains(FOLLOWED));
        let line = line.unwrap_or_else(|| panic!("{mutant:?}: {failure}"));
        eprintln!("{mutant:?}: {line}");
        assert!(line.contains(wanted), "{mutant:?}: {failure}");
    }
}

/// The oracle over the durable votes needs no model: alone, it catches a lost
/// promise and a prior vote that Phase 1 did not hear of.
#[test]
fn one_value_catches_a_bug_of_the_driver_without_the_model() {
    for mutant in [DecreeMutant::ForgetPromise, DecreeMutant::IgnoreVote] {
        let walk = Walk::<DecreeModel>::new()
            .seeds(CONTROL_SEEDS)
            .crash_weights(12, 12)
            .env_prefix(None)
            .model(move |_| DecreeModel::build(Phase1Rule::Quorum, mutant));
        let failure = try_campaign(&walk, &[]).expect_err("the mutant is caught");
        assert!(failure.contains(ONE_VALUE), "{mutant:?}: {failure}");
    }
}

/// A run of the model alone, by hand.
struct Script(Follower);

impl Script {
    fn start(every: bool) -> Self {
        let mut model = model();
        let start = label!(
            "start",
            names = Value::set(0..3),
            proposers = Value::set([10, 11]),
            all_promise = every,
        );
        model.start(&start).unwrap_or_else(|why| panic!("{why}"));
        Self(model)
    }

    /// The model takes the step.
    fn takes(&mut self, label: &Label) -> &mut Self {
        self.0
            .follow(label)
            .unwrap_or_else(|why| panic!("a step of Paxos: {why}"));
        self
    }

    /// The model refuses the step, because of `guard`.
    fn refuses(&mut self, label: &Label, guard: &str) -> &mut Self {
        let result = self.0.follow(label);
        assert!(
            matches!(result, Err(Refusal::NoStep { .. })),
            "{guard}: {label}: {result:?}"
        );
        self
    }

    /// The definition `name` of the model is `value`.
    fn holds(&mut self, name: &str, value: &Value) -> &mut Self {
        let model = self.0.get(name).unwrap_or_else(|why| panic!("{why}"));
        assert_eq!(&model, value, "{name}");
        self
    }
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
    let mut run = Script::start(false);
    let count_vote = |p: u64, a: u64, b: u64| label!("CountVote", p = p, a = a, b = b);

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
        .refuses(&count_vote(11, 2, 3), "a counted vote was sent")
        .takes(&count_vote(11, 1, 3))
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
        .refuses(&count_vote(10, 1, 4), "a counted vote is of the ballot")
        .takes(&vote(1, 4, 30))
        // A vote of an older ballot does not count.
        .takes(&count_vote(10, 0, 2))
        .takes(&count_vote(10, 1, 4))
        .holds("learned", &Value::Bool(false))
        .takes(&vote(2, 3, 30))
        .takes(&count_vote(11, 2, 3))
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
    let mut run = Script::start(false);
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
    let mut run = Script::start(true);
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
