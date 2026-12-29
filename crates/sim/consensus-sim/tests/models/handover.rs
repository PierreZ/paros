//! The handovers of the matchmaker set, with the Quint model
//! `paros-consensus/models/Handover.qnt`, and the model alone: each guard refuses
//! a step that it alone refuses.

use consensus_sim::cluster::{Flavor, Mutant};
use moonpool_quint::{Label, Value, label};

use crate::cell::HANDOVER;
use crate::rules::each_rule_has_a_script;
use crate::script::{Script, load};

/// The states of the model that a walk must reach.
const REPLACED: &str = "replaced";
const SKIPPED: &str = "skipped";
const CONTESTED: &str = "contested";

#[test]
fn handover() {
    HANDOVER.followed(&Flavor::handover(), &[REPLACED, SKIPPED, CONTESTED]);
}

#[test]
fn later_wipe() {
    HANDOVER.followed(&Flavor::later_wipe(), &[REPLACED]);
}

#[test]
fn owner_heal() {
    HANDOVER.followed(&Flavor::owner_heal(), &[REPLACED]);
}

#[test]
fn retiring_handover() {
    HANDOVER.followed(&Flavor::retiring_handover(), &[REPLACED]);
}

#[test]
fn healing_grid_handover() {
    HANDOVER.followed(&Flavor::healing_grid_handover(), &[REPLACED]);
}

#[test]
fn a_bootstrap_that_misses_a_ballot_is_refused() {
    HANDOVER.refused(Flavor::handover(), Mutant::ShrinkBootstrap);
}

#[test]
fn each_argument_of_a_handover_is_judged() {
    HANDOVER.judges_each_argument(&[(Flavor::handover(), 200), (Flavor::owner_heal(), 10)], 20);
}

fn set_of(items: &[u64]) -> Value {
    Value::set(items.iter().copied())
}

/// Matchmakers 1 to 5, and the first set.
fn start(first: &[u64]) -> Script {
    let start = label!(
        "start",
        names = set_of(&[1, 2, 3, 4, 5]),
        first = set_of(first)
    );
    Script::start(load("Handover.qnt"), &start)
}

fn register(m: u64, b: u64) -> Label {
    label!("Register", m = m, b = b)
}

fn forget(m: u64, b: u64) -> Label {
    label!("Forget", m = m, b = b)
}

fn stop(m: u64, generation: u64) -> Label {
    label!("Stop", m = m, gen = generation)
}

/// A step of a member with its state: its floor, and the ballots that it holds.
fn with(action: &str, m: u64, generation: u64, set: &[u64], state: (u64, &[u64])) -> Label {
    let (floor, held) = state;
    let step = label!(action, m = m, gen = generation, members = set_of(set));
    step.arg("floor", floor).arg("held", set_of(held))
}

fn boot(m: u64, generation: u64, set: &[u64], state: (u64, &[u64])) -> Label {
    with("Boot", m, generation, set, state)
}

fn serve(m: u64, generation: u64, set: &[u64], state: (u64, &[u64])) -> Label {
    with("Serve", m, generation, set, state)
}

fn vote(m: u64, generation: u64, b: u64, set: &[u64]) -> Label {
    label!("Vote", m = m, gen = generation, b = b, members = set_of(set))
}

#[test]
fn each_rule_of_a_matchmaker_has_its_control() {
    let mut run = start(&[1, 2, 3]);
    run.refuses(&register(4, 1), "a spare serves nobody")
        .refuses(&forget(4, 1), "a spare serves nobody")
        .refuses(&stop(4, 0), "a spare does not stop")
        .takes(&register(1, 2))
        .refuses(&register(1, 2), "a ballot registers above the ones held")
        .refuses(&register(1, 1), "a ballot registers above the ones held")
        .takes(&forget(2, 3))
        .refuses(
            &register(2, 2),
            "a matchmaker takes no ballot below its floor",
        )
        .takes(&register(2, 3))
        // A late request takes no floor back.
        .takes(&forget(2, 1))
        .takes(&forget(3, 3))
        .takes(&forget(3, 1))
        .refuses(&register(3, 2), "a floor never falls")
        .refuses(&stop(1, 1), "a matchmaker stops in its generation")
        .takes(&stop(1, 0))
        .refuses(&stop(1, 0), "a matchmaker stops once")
        .refuses(
            &register(1, 4),
            "a matchmaker that stopped registers nothing",
        )
        .refuses(&forget(1, 4), "a matchmaker that stopped forgets nothing");
}

#[test]
fn each_rule_of_a_boot_has_its_control() {
    let next = [4, 5];
    let mut run = start(&[1, 2, 3]);
    run.takes(&register(1, 1))
        .takes(&register(2, 1))
        .takes(&register(3, 2))
        .takes(&forget(2, 1))
        .takes(&stop(1, 0))
        .refuses(&boot(4, 1, &next, (0, &[1])), "one of three is no majority")
        .takes(&stop(2, 0))
        .refuses(&boot(4, 1, &next, (0, &[1])), "the highest floor counts")
        .refuses(&boot(4, 1, &next, (1, &[])), "each ballot counts")
        .refuses(
            &boot(4, 1, &next, (1, &[1, 2])),
            "matchmaker 3 did not stop",
        )
        .refuses(&boot(1, 1, &next, (1, &[1])), "a member of the set boots")
        .takes(&boot(4, 1, &next, (1, &[1])))
        .takes(&stop(3, 0))
        // Another majority stopped, with another state.
        .takes(&boot(5, 1, &next, (1, &[1, 2])))
        .refuses(
            &boot(5, 2, &next, (1, &[1])),
            "the generation before stopped",
        )
        .refuses(&boot(5, 1, &next, (2, &[2])), "nobody has this state");
    // A floor drops the ballots below it.
    let mut run = start(&[1, 2, 3]);
    run.takes(&register(1, 1))
        .takes(&forget(2, 2))
        .takes(&stop(1, 0))
        .takes(&stop(2, 0))
        .refuses(&boot(4, 1, &next, (2, &[1])), "ballot 1 is below the floor")
        .takes(&boot(4, 1, &next, (2, &[])));
}

#[test]
fn each_rule_of_a_vote_has_its_control() {
    let (next, other) = ([4], [2, 5]);
    let mut run = start(&[1, 2, 3]);
    run.takes(&stop(1, 0))
        .takes(&stop(2, 0))
        .refuses(&vote(1, 0, 1, &next), "a majority of the next set booted")
        .takes(&boot(4, 1, &next, (0, &[])))
        .refuses(&vote(1, 0, 1, &[5]), "a majority of that very set booted")
        .takes(&boot(2, 1, &other, (0, &[])))
        .refuses(&vote(1, 0, 1, &other), "one of two is no majority")
        .takes(&boot(5, 1, &other, (0, &[])))
        .refuses(&vote(4, 0, 1, &next), "a spare does not vote")
        .refuses(&vote(1, 1, 1, &next), "a member votes in its generation")
        .refuses(&serve(4, 1, &next, (0, &[])), "no set is chosen")
        .takes(&vote(1, 0, 1, &next))
        .refuses(&vote(2, 0, 1, &other), "a ballot has one set")
        .takes(&vote(2, 0, 2, &other))
        .refuses(
            &serve(4, 1, &next, (0, &[])),
            "one vote of three is no majority",
        )
        // A member that still serves votes too.
        .takes(&vote(3, 0, 1, &next))
        .refuses(&vote(3, 0, 2, &other), "one set is chosen")
        .refuses(&serve(5, 1, &other, (0, &[])), "the other set is chosen")
        .refuses(&serve(5, 1, &next, (0, &[])), "a member of the set serves")
        .refuses(
            &serve(4, 1, &next, (1, &[])),
            "a member has the state of its boot",
        )
        .takes(&serve(4, 1, &next, (0, &[])))
        .refuses(&serve(4, 1, &next, (0, &[])), "a member serves once")
        .holds("replaced", &Value::from(true))
        .holds("contested", &Value::from(true));
    // The next generation: a ballot of its decree is another one.
    run.refuses(&vote(4, 1, 1, &next), "no member booted for generation 2")
        .takes(&register(4, 6))
        .takes(&stop(4, 1))
        .takes(&boot(1, 2, &[1], (0, &[6])))
        .takes(&vote(4, 1, 1, &[1]))
        .takes(&serve(1, 2, &[1], (0, &[6])))
        .holds("skipped", &Value::from(true))
        .refuses(&register(1, 5), "the ballots are carried");
    // A member of both sets has the higher floor of the two.
    let set = [1, 2, 3];
    let boots = |run: &mut Script, state: (u64, &[u64])| {
        run.takes(&boot(1, 1, &set, state))
            .takes(&boot(2, 1, &set, state))
            .takes(&vote(1, 0, 1, &set))
            .takes(&vote(2, 0, 1, &set))
            .takes(&vote(1, 0, 3, &set));
    };
    let mut run = start(&set);
    run.takes(&register(1, 1))
        .takes(&register(1, 3))
        .takes(&stop(1, 0))
        .takes(&stop(2, 0));
    boots(&mut run, (0, &[1, 3]));
    run.takes(&forget(3, 2))
        .takes(&boot(3, 1, &set, (0, &[1, 3])))
        .refuses(&serve(3, 1, &set, (0, &[1, 3])), "its own floor is higher")
        .refuses(
            &serve(3, 1, &set, (2, &[1, 3])),
            "ballot 1 is below its floor",
        )
        .takes(&serve(3, 1, &set, (2, &[3])))
        .refuses(
            &boot(4, 2, &[4], (0, &[1, 3])),
            "the generation before stopped",
        );
    // One of three votes in generation 1. The votes of generation 0 do not count, and
    // its ballots neither.
    run.takes(&serve(1, 1, &set, (0, &[1, 3])))
        .takes(&stop(1, 1))
        .takes(&stop(3, 1))
        .takes(&boot(4, 2, &[4], (2, &[3])))
        .takes(&vote(1, 1, 1, &[4]))
        .takes(&vote(1, 1, 4, &[4]))
        .refuses(&serve(4, 2, &[4], (2, &[3])), "one of three is no majority");
}

/// A vote that comes after the choice of a later ballot: it is a legal step of Paxos,
/// and it chooses nothing.
#[test]
fn each_rule_of_a_late_vote_has_its_control() {
    let (next, other) = ([4], [5]);
    let ready = || {
        let mut run = start(&[1, 2, 3]);
        run.takes(&stop(1, 0))
            .takes(&stop(2, 0))
            .takes(&boot(4, 1, &next, (0, &[])))
            .takes(&boot(5, 1, &other, (0, &[])));
        run
    };
    let mut run = ready();
    run.takes(&vote(1, 0, 2, &next))
        .refuses(&vote(1, 0, 1, &other), "a member votes at no lower ballot")
        .takes(&vote(2, 0, 2, &next))
        .refuses(&vote(3, 0, 3, &other), "a later ballot has the chosen set")
        .takes(&vote(3, 0, 1, &other))
        .refuses(&serve(5, 1, &other, (0, &[])), "the other set is chosen")
        .takes(&vote(3, 0, 3, &next))
        .takes(&serve(4, 1, &next, (0, &[])));
    // Each majority has a vote for the set below ballot 3, and none of them chose it.
    for chosen in [false, true] {
        let mut run = ready();
        run.takes(&vote(1, 0, 1, &next))
            .takes(&vote(2, 0, 2, &next));
        if chosen {
            run.takes(&vote(1, 0, 4, &next))
                .takes(&vote(2, 0, 4, &next));
        }
        run.refuses(&vote(3, 0, 3, &other), "ballot 3 hears of the set");
    }
    // The highest vote counts, not each one: the members 1 and 3 have both sets.
    let mut run = ready();
    run.takes(&vote(1, 0, 1, &next))
        .takes(&vote(1, 0, 2, &other))
        .takes(&vote(2, 0, 3, &next))
        .takes(&vote(3, 0, 4, &other));
    // A ballot between two that chose has the set too.
    let mut run = ready();
    run.takes(&vote(1, 0, 1, &next))
        .takes(&vote(2, 0, 1, &next))
        .takes(&vote(1, 0, 3, &next))
        .takes(&vote(2, 0, 3, &next))
        .refuses(&vote(3, 0, 2, &other), "ballot 1 chose a set");
    // A minority at a higher ballot chooses nothing: the choice is at ballot 1.
    let mut run = ready();
    run.takes(&vote(1, 0, 1, &next))
        .takes(&vote(1, 0, 3, &next))
        .takes(&vote(2, 0, 1, &next))
        .refuses(&vote(3, 0, 2, &other), "the choice was at ballot 1");
    // Two sets with a majority of votes each: Phase 1 keeps the second from it.
    let mut run = ready();
    run.takes(&vote(1, 0, 1, &other))
        .takes(&vote(1, 0, 2, &next))
        .takes(&vote(2, 0, 2, &next))
        .refuses(&vote(3, 0, 1, &other), "one set is chosen");
}

/// The rules of the model that are no guard, and a wrong text in their place.
const CHANGES: &[(&str, &str)] = &[
    ("> members.size()", ">= members.size()"),
    ("max(from.map(s => s.floor), 0)", "0"),
    (".flatten().filter(b => b >= floor) }", ".flatten() }"),
    ("floor: max(Set(b), s.floor)", "floor: b"),
    (
        "boot.gen == gen + 1 and boot.members == members)",
        "boot.members == members)",
    ),
    (
        "boot.gen == gen + 1 and boot.members == members)",
        "boot.gen == gen + 1)",
    ),
    (
        "v.gen == gen and v.bal == b implies v.members",
        "v.gen == gen implies v.members",
    ),
    (
        "v.gen == gen and v.bal == b implies v.members",
        "v.bal == b implies v.members",
    ),
    (
        "cast.filter(v => v.gen == gen and v.bal == b)",
        "cast.filter(v => v.gen == gen)",
    ),
    (
        "cast.filter(v => v.gen == gen and v.bal == b)",
        "cast.filter(v => v.bal == b)",
    ),
    ("stopped.filter(s => s.gen == gen - 1)", "stopped"),
    ("v.gen == gen and v.m == m implies", "v.m == m implies"),
    ("v.gen == gen and v.bal < b and who", "v.bal < b and who"),
    ("v.gen == gen and v.bal < b and who", "v.gen == gen and who"),
    (" and v.bal < b and who.contains(v.m)", " and v.bal < b"),
    ("majority(sets.get(gen), who) and seen", "seen"),
    ("v.members == members or seen", "seen"),
    (" or seen.exists(w => v.bal < w.bal))", ")"),
    ("v.bal < w.bal", "v.bal <= w.bal"),
    (
        "choosesAt(now, gen, b) and sets.keys().contains(gen + 1) implies",
        "sets.keys().contains(gen + 1) implies",
    ),
];

/// Without any one of the rules of the model, one of the scripts fails.
#[test]
fn each_rule_of_the_model_has_a_script() {
    each_rule_has_a_script(
        "Handover.qnt",
        CHANGES,
        &[
            each_rule_of_a_matchmaker_has_its_control,
            each_rule_of_a_boot_has_its_control,
            each_rule_of_a_vote_has_its_control,
            each_rule_of_a_late_vote_has_its_control,
        ],
    );
}
