//! Check the Quint models of `paros-consensus/models/` with TLC, in every state
//! of a few small sizes (`docs/walk-traces.md`).
//!
//! `cargo run -p consensus-sim --example check-models -- [name]` runs each check
//! whose name has `name` in it. A check is a size of a model and some wrong
//! rules. TLC must find no error in the model, and an error in the model with
//! each wrong rule. So the list says which rules a size can judge: a rule that
//! is not in the list of a size is not judged by it.
//!
//! This is a tool for a person, not for CI. It runs the program `quint` of the
//! dev shell, which downloads TLC once.

use std::net::TcpListener;
use std::path::Path;
use std::process::{Command, ExitCode};
use std::time::Instant;

/// A text of a model, and the text in its place.
type Change = (&'static str, &'static str);

/// A size of a model, and the wrong rules that it refutes.
struct Check {
    name: &'static str,
    model: &'static str,
    size: &'static [Change],
    /// Whether TLC ends on the model without a wrong rule. When it was not seen to
    /// end, only the wrong rules run.
    ends: bool,
    /// The name of each wrong rule, and its changes.
    wrong: &'static [(&'static str, &'static [Change])],
}

/// One slot.
const ONE_SLOT: Change = ("SLOTS = 0.to(1)", "SLOTS = 0.to(0)");
/// Two nodes.
const TWO_NODES: Change = ("  pure val NODES = 1.to(3)", "  pure val NODES = 1.to(2)");
/// Two ballots, of two nodes.
const TWO_BALLOTS: Change = ("Map(1 -> 1, 2 -> 2, 3 -> 3)", "Map(1 -> 1, 2 -> 2)");
/// One matchmaker.
const ONE_MATCHMAKER: Change = (
    "MATCHMAKERS: Set[int] = Set()",
    "MATCHMAKERS: Set[int] = 1.to(1)",
);
/// Three matchmakers.
const THREE_MATCHMAKERS: Change = (
    "MATCHMAKERS: Set[int] = Set()",
    "MATCHMAKERS: Set[int] = 1.to(3)",
);
/// The groups {1} and {2}.
const SINGLE_GROUPS: Change = (
    "GROUPS = Set(FIRST)",
    "GROUPS = Set(group(Set(1)), group(Set(2)))",
);
/// The ballots 1 and 3 are of node 1, and ballot 2 is of node 2.
const BACK_AGAIN: Change = ("Map(1 -> 1, 2 -> 2, 3 -> 3)", "Map(1 -> 1, 2 -> 2, 3 -> 1)");
/// The learners, the floors, and what the matchmakers forget.
const COLLECTS: Change = ("COLLECTS = false", "COLLECTS = true");
/// Ballot 1 has the group {1}, and each other one has {2}.
const FIXED_GROUPS: Change = (
    "      Select(OWNERS.get(b), b, g)\n",
    "      all { g == group(Set(if (b == 1) 1 else 2)), Select(OWNERS.get(b), b, g) }\n",
);
/// No crash.
const NO_CRASH: Change = (
    "        Restart(n, 0, Set()),\n",
    "        false, Restart(n, 0, Set()),\n",
);

/// Every check. A model finishes in the time that `docs/walk-traces.md` gives.
const CHECKS: &[Check] = &[
    Check {
        name: "decree-two-ballots",
        model: "Decree",
        size: &[("BALLOTS = 1.to(3)", "BALLOTS = 1.to(2)")],
        ends: true,
        wrong: &[
            (
                "a vote below the promise",
                &[(
                    "    b >= prom.get(a),\n    prom' = prom.set(a, b),\n    vbal'",
                    "    prom' = prom.set(a, b),\n    vbal'",
                )],
            ),
            (
                "a promise below the promise",
                &[("    b >= prom.get(a),\n    vb ==", "    vb ==")],
            ),
            (
                "a vote is no promise",
                &[(
                    "    prom' = prom.set(a, b),\n    vbal' = vbal.set",
                    "    prom' = prom,\n    vbal' = vbal.set",
                )],
            ),
            (
                "the own value, not the one it heard of",
                &[("top.vbal > 0", "false")],
            ),
            (
                "Phase 2 with no Phase 1",
                &[("not(phase1Done(by))", "false")],
            ),
        ],
    },
    Check {
        name: "decree-three-ballots",
        model: "Decree",
        size: &[
            ("RULES = Set(false, true)", "RULES = Set(false)"),
            ("FAULTS = true", "FAULTS = false"),
        ],
        ends: false,
        wrong: &[(
            "the last vote, not the highest",
            &[("if (vb > d.vbal)", "if (vb > 0)")],
        )],
    },
    Check {
        name: "batcher-two-clients",
        model: "Batcher",
        size: &[
            (
                "start(Set(1, 2), Set(0, 1), 3, 3)",
                "start(Set(1, 2), Set(0), 1, 1)",
            ),
            ("COUNTS = 1.to(2)", "COUNTS = 1.to(1)"),
            ("LANE = 3", "LANE = 2"),
        ],
        ends: true,
        wrong: &[
            ("a lane over the limits", &[("      fits(lane),\n", "")]),
            ("a write runs again", &[("same.contains(t)", "false")]),
        ],
    },
    Check {
        name: "batcher-two-journals",
        model: "Batcher",
        size: &[
            (
                "start(Set(1, 2), Set(0, 1), 3, 3)",
                "start(Set(1), Set(0, 1), 2, 2)",
            ),
            ("LANE = 3", "LANE = 2"),
        ],
        ends: true,
        wrong: &[
            ("a lane over the limits", &[("      fits(lane),\n", "")]),
            ("a write runs again", &[("same.contains(t)", "false")]),
        ],
    },
    Check {
        name: "log-two-slots",
        model: "Log",
        size: &[TWO_BALLOTS],
        ends: true,
        wrong: &[
            (
                "a vote below the promise",
                &[(
                    "    prom.get(a) <= b,\n    floors.get(a) <= s,\n",
                    "    floors.get(a) <= s,\n",
                )],
            ),
            (
                "any value, not the one it heard of",
                &[("cmd == ballot.heard.get(s).cmd", "true")],
            ),
            (
                "the front below a vote",
                &[(
                    "      front == max(heard.keys().map(s => s + 1), ballots.get(b).first),\n",
                    "",
                )],
            ),
        ],
    },
    Check {
        name: "log-three-ballots",
        model: "Log",
        size: &[ONE_SLOT],
        ends: true,
        wrong: &[
            (
                "the lowest vote",
                &[(
                    "if (r.bal > top.bal)",
                    "if (top.bal == 0 or r.bal < top.bal)",
                )],
            ),
            (
                "any value, not the one it heard of",
                &[("cmd == ballot.heard.get(s).cmd", "true")],
            ),
            (
                "a vote below the promise",
                &[(
                    "    prom.get(a) <= b,\n    floors.get(a) <= s,\n",
                    "    floors.get(a) <= s,\n",
                )],
            ),
            (
                "a vote is no promise",
                &[(
                    "    prom' = prom.set(a, b),\n    votes'",
                    "    prom' = prom,\n    votes'",
                )],
            ),
        ],
    },
    Check {
        name: "log-four-nodes",
        model: "Log",
        size: &[
            ("  pure val NODES = 1.to(3)", "  pure val NODES = 1.to(4)"),
            ("Map(1 -> 1, 2 -> 2, 3 -> 3)", "Map(1 -> 1, 2 -> 4)"),
            ONE_SLOT,
        ],
        ends: true,
        wrong: &[(
            "half of a group is a quorum",
            &[(
                ".size() > g.members.size()",
                ".size() + 1 > g.members.size()",
            )],
        )],
    },
    Check {
        name: "matchmakers-three",
        model: "Log",
        size: &[
            TWO_NODES,
            TWO_BALLOTS,
            ONE_SLOT,
            THREE_MATCHMAKERS,
            SINGLE_GROUPS,
        ],
        ends: true,
        wrong: &[
            (
                "one matchmaker is enough",
                &[("most(gen, who.map(seat => seat._2)),", "who != Set(),")],
            ),
            (
                "a matchmaker takes a lower ballot",
                &[(
                    "    registry.get(seatOf(m)).forall(held => held < b),\n",
                    "    not(registry.get(seatOf(m)).contains(b)),\n",
                )],
            ),
        ],
    },
    Check {
        name: "matchmakers-two",
        model: "Log",
        size: &[
            TWO_NODES,
            TWO_BALLOTS,
            ONE_SLOT,
            (
                "MATCHMAKERS: Set[int] = Set()",
                "MATCHMAKERS: Set[int] = 1.to(2)",
            ),
            SINGLE_GROUPS,
        ],
        ends: true,
        wrong: &[(
            "half of the matchmakers is enough",
            &[(
                "2 * who.intersect(sets.get(gen)).size() > sets",
                "2 * who.intersect(sets.get(gen)).size() >= sets",
            )],
        )],
    },
    Check {
        name: "matchmakers-groups",
        model: "Log",
        size: &[
            TWO_NODES,
            BACK_AGAIN,
            ONE_SLOT,
            ONE_MATCHMAKER,
            SINGLE_GROUPS,
        ],
        ends: true,
        wrong: &[
            (
                "a matchmaker takes a lower ballot",
                &[(
                    "    registry.get(seatOf(m)).forall(held => held < b),\n",
                    "    not(registry.get(seatOf(m)).contains(b)),\n",
                )],
            ),
            (
                "any set of groups",
                &[(".forall(g => spare(g))", ".size() >= 0")],
            ),
            (
                "Phase 1 on its own group only",
                &[(
                    "ballots.get(b).prior.forall(g => phase1(g, who) or unused(b, g, promises.get(b).keys()))",
                    "phase1(ballots.get(b).group, who)",
                )],
            ),
            (
                "Phase 1 on one of the groups",
                &[(
                    "prior.forall(g => phase1(g, who) or unused(b, g, promises.get(b).keys()))",
                    "prior.exists(g => phase1(g, who))",
                )],
            ),
            (
                "a vote below the promise",
                &[(
                    "    prom.get(a) <= b,\n    floors.get(a) <= s,\n",
                    "    floors.get(a) <= s,\n",
                )],
            ),
            (
                "a vote is no promise",
                &[(
                    "    prom' = prom.set(a, b),\n    votes'",
                    "    prom' = prom,\n    votes'",
                )],
            ),
            (
                "the lowest vote",
                &[(
                    "if (r.bal > top.bal)",
                    "if (top.bal == 0 or r.bal < top.bal)",
                )],
            ),
            (
                "any value, not the one it heard of",
                &[("cmd == ballot.heard.get(s).cmd", "true")],
            ),
            (
                "the front below a vote",
                &[(
                    "      front == max(heard.keys().map(s => s + 1), ballots.get(b).first),\n",
                    "",
                )],
            ),
        ],
    },
    Check {
        name: "matchmakers-union",
        model: "Log",
        size: &[
            ONE_SLOT,
            ONE_MATCHMAKER,
            (
                "GROUPS = Set(FIRST)",
                "GROUPS = Set(group(Set(1)), group(Set(2, 3)))",
            ),
        ],
        ends: true,
        wrong: &[(
            "a majority of the union of the groups",
            &[(
                "prior.forall(g => phase1(g, who) or unused(b, g, promises.get(b).keys()))",
                "prior.map(g => g.members).flatten() == Set() or phase1(group(ballots.get(b).prior.map(g => g.members).flatten()), who)",
            )],
        )],
    },
    Check {
        name: "matchmakers-majorities",
        model: "Log",
        size: &[
            ("  pure val NODES = 1.to(3)", "  pure val NODES = 1.to(4)"),
            ("Map(1 -> 1, 2 -> 2, 3 -> 3)", "Map(1 -> 1, 2 -> 4)"),
            ONE_SLOT,
            ONE_MATCHMAKER,
            (
                "GROUPS = Set(FIRST)",
                "GROUPS = Set(group(Set(1, 2, 3)), group(Set(2, 3, 4)))",
            ),
        ],
        ends: true,
        wrong: &[
            (
                "Phase 1 on its own group only",
                &[(
                    "ballots.get(b).prior.forall(g => phase1(g, who) or unused(b, g, promises.get(b).keys()))",
                    "phase1(ballots.get(b).group, who)",
                )],
            ),
            (
                "a candidate wins after it promised a higher ballot",
                &[("    prom.get(ballots.get(b).owner) <= b,\n", "")],
            ),
        ],
    },
    Check {
        name: "move",
        model: "Log",
        size: &[
            TWO_NODES,
            ("Map(1 -> 1, 2 -> 2, 3 -> 3)", "Map(1 -> 1, 2 -> 1, 3 -> 2)"),
            ONE_SLOT,
            ONE_MATCHMAKER,
            SINGLE_GROUPS,
        ],
        ends: true,
        wrong: &[
            (
                "the ballot before a move still leads",
                &[(
                    "ballots' = ended(old.owner).set(after(b)",
                    "ballots' = ballots.set(after(b)",
                )],
            ),
            (
                "a move goes on from any slot",
                &[("      front == old.next,\n", "")],
            ),
            (
                "a move fills with no-ops",
                &[
                    (
                        "heard: rounds.keys().filter(r => r._1 == b)",
                        "heard: rounds.keys().filter(r => r._1 == b + 9)",
                    ),
                    (
                        "asked: front, first: front, stage: \"leads\"",
                        "asked: front, first: old.first, stage: \"leads\"",
                    ),
                ],
            ),
            (
                "a move with no matchmaker",
                &[(
                    "    matched(after(b), prior, g => or {",
                    "    true or matched(after(b), prior, g => or {",
                )],
            ),
        ],
    },
    Check {
        name: "move-slots",
        model: "Log",
        size: &[
            TWO_NODES,
            ("Map(1 -> 1, 2 -> 2, 3 -> 3)", "Map(1 -> 1, 2 -> 1)"),
            ONE_MATCHMAKER,
            SINGLE_GROUPS,
        ],
        ends: true,
        wrong: &[
            (
                "a move goes on from any slot",
                &[("      front == old.next,\n", "")],
            ),
            (
                "a move proposes no-ops again",
                &[("cmd: rounds.get((b, s)).cmd }", "cmd: NOOP }")],
            ),
        ],
    },
    Check {
        name: "move-between",
        model: "Log",
        size: &[
            TWO_NODES,
            BACK_AGAIN,
            ONE_SLOT,
            ONE_MATCHMAKER,
            SINGLE_GROUPS,
        ],
        ends: true,
        wrong: &[(
            "a move over a ballot of another node",
            &[("after(b: int): int = b + 1", "after(b: int): int = b + 2")],
        )],
    },
    Check {
        name: "log-grid",
        model: "Log",
        size: &[
            ("  pure val NODES = 1.to(3)", "  pure val NODES = 1.to(4)"),
            ("Map(1 -> 1, 2 -> 2, 3 -> 3)", "Map(1 -> 1, 2 -> 4)"),
            ONE_SLOT,
            (
                "FIRST = group(NODES)",
                "FIRST = { members: NODES, rows: Set(Set(1, 2), Set(3, 4)), cols: Set(Set(1, 3), Set(2, 4)), learners: NODES, keep: 2 }",
            ),
        ],
        ends: true,
        wrong: &[
            (
                "one acceptor of a row is a Phase-1 quorum",
                &[("row.subseteq(who)", "row.intersect(who) != Set()")],
            ),
            (
                "one acceptor of a column is a Phase-2 quorum",
                &[("col.subseteq(who)", "col.intersect(who) != Set()")],
            ),
        ],
    },
    Check {
        name: "move-late",
        model: "Log",
        size: &[
            TWO_NODES,
            ("Map(1 -> 1, 2 -> 2, 3 -> 3)", "Map(1 -> 1, 2 -> 2, 3 -> 2)"),
            ONE_SLOT,
            ONE_MATCHMAKER,
            SINGLE_GROUPS,
        ],
        ends: true,
        wrong: &[
            (
                "a move with no Phase 1 before it",
                &[
                    (
                        "      old.stage == \"leads\",\n",
                        "      old.stage != \"matches\",\n",
                    ),
                    ("      old.covered,\n", ""),
                ],
            ),
            (
                "a no-op below the first slot",
                &[("else s >= ballot.first and cmd == NOOP", "else cmd == NOOP")],
            ),
        ],
    },
    Check {
        name: "collect-two-ballots",
        model: "Log",
        size: &[
            TWO_NODES,
            TWO_BALLOTS,
            ONE_SLOT,
            ONE_MATCHMAKER,
            SINGLE_GROUPS,
            COLLECTS,
        ],
        ends: true,
        wrong: &[(
            "a floor of a ballot that never led",
            &[(
                "        ballots.get(b).won,\n        heldBy",
                "        heldBy",
            )],
        )],
    },
    Check {
        name: "collect-three-ballots",
        model: "Log",
        size: &[
            TWO_NODES,
            BACK_AGAIN,
            ONE_SLOT,
            ONE_MATCHMAKER,
            SINGLE_GROUPS,
            COLLECTS,
            FIXED_GROUPS,
            NO_CRASH,
        ],
        ends: true,
        wrong: &[
            (
                "a collection that no acceptor floor covers",
                &[(
                    "      phase2(mine.group, floors.keys().filter(a => floors.get(a) >= mine.front)),\n",
                    "",
                )],
            ),
            (
                "a collection that no learner of the group covers",
                &[("      heldBy(mine.group, mine.front),\n", "")],
            ),
            (
                "a floor above what the leader chose",
                &[("        alone or chosenBy(b, floor),\n", "")],
            ),
            (
                "a floor of a ballot that never led",
                &[(
                    "        ballots.get(b).won,\n        heldBy",
                    "        heldBy",
                )],
            ),
            (
                "a node shuts down while a ballot names it",
                &[(
                    "x < b or not(ballots.get(x).group.members.contains(n))",
                    "true",
                )],
            ),
            (
                "Phase 1 leaves out any group",
                &[(
                    "not(ballots.get(x).won) and who.contains(ballots.get(x).owner)",
                    "true",
                )],
            ),
            (
                "an acceptor hides that it dropped the votes below its floor",
                &[
                    ("    floors.get(a) <= first,\n", ""),
                    (
                        "mine.keys().filter(s => s >= first and",
                        "mine.keys().filter(s => s >= first and s >= floors.get(a) and",
                    ),
                ],
            ),
        ],
    },
    Check {
        name: "new-set-one",
        model: "Log",
        size: &[
            TWO_NODES,
            TWO_BALLOTS,
            ONE_SLOT,
            ONE_MATCHMAKER,
            SINGLE_GROUPS,
            (
                "NEXT: Set[Set[int]] = Set()",
                "NEXT: Set[Set[int]] = Set(Set(2))",
            ),
        ],
        ends: true,
        wrong: &[
            (
                "a new set with no ballots",
                &[
                    (
                        "      held == from.map(seat => registry.get(seat)).flatten().filter(b => b >= floor),\n",
                        "",
                    ),
                    (
                        "      val held = from.map(seat => registry.get(seat)).flatten().filter(b => b >= floor)\n",
                        "      val held = Set()\n",
                    ),
                ],
            ),
            (
                "a new set before the old one stopped",
                &[("      most(gen - 1, from.map(seat => seat._2)),\n", "")],
            ),
            (
                "a matchmaker that stopped registers a ballot",
                &[("    serves(m),\n    registry", "    registry")],
            ),
        ],
    },
    Check {
        name: "new-set-three",
        model: "Log",
        size: &[
            TWO_NODES,
            TWO_BALLOTS,
            ONE_SLOT,
            THREE_MATCHMAKERS,
            SINGLE_GROUPS,
            FIXED_GROUPS,
            NO_CRASH,
            (
                "NEXT: Set[Set[int]] = Set()",
                "NEXT: Set[Set[int]] = Set(Set(4))",
            ),
        ],
        ends: true,
        wrong: &[(
            "one matchmaker of three that stopped is enough",
            &[("most(gen - 1, from.map(seat => seat._2))", "from != Set()")],
        )],
    },
    Check {
        name: "new-set-shared",
        model: "Log",
        size: &[
            TWO_NODES,
            TWO_BALLOTS,
            ONE_SLOT,
            THREE_MATCHMAKERS,
            SINGLE_GROUPS,
            FIXED_GROUPS,
            NO_CRASH,
            (
                "NEXT: Set[Set[int]] = Set()",
                "NEXT: Set[Set[int]] = Set(Set(3, 4, 5))",
            ),
        ],
        ends: false,
        wrong: &[(
            "the answers of two sets count together",
            &[(".filter(seat => seat._1 == gen).powerset()", ".powerset()")],
        )],
    },
    Check {
        name: "handover-chain",
        model: "Handover",
        size: &[
            ("NAMES = 1.to(3)", "NAMES = 1.to(2)"),
            ("FIRST = Set(1, 2)", "FIRST = Set(1)"),
            (
                "TARGETS = Set(FIRST, Set(3))",
                "TARGETS = Set(Set(1), Set(2))",
            ),
        ],
        ends: true,
        wrong: &[
            (
                "the next set gets no floor",
                &[("max(from.map(s => s.floor), 0)", "0")],
            ),
            (
                "a matchmaker that stopped registers a ballot",
                &[(
                    "    serving.contains(m),\n    states.get(m).floor <= b,",
                    "    states.get(m).floor <= b,",
                )],
            ),
            (
                "a boot before the set stopped",
                &[(
                    "        majority(sets.get(gen - 1), from.map(s => s.m)),\n",
                    "",
                )],
            ),
            (
                "a boot from an older generation",
                &[("stopped.filter(s => s.gen == gen - 1)", "stopped")],
            ),
        ],
    },
    Check {
        name: "handover-decree",
        model: "Handover",
        size: &[
            ("FIRST = Set(1, 2)", "FIRST = Set(1)"),
            (
                "TARGETS = Set(FIRST, Set(3))",
                "TARGETS = Set(Set(2), Set(3))",
            ),
            ("BALLOTS = 1.to(2)", "BALLOTS = 1.to(1)"),
            ("VOTES = 1.to(1)", "VOTES = 1.to(2)"),
            ("LAST = 2", "LAST = 1"),
        ],
        ends: true,
        wrong: &[(
            "a set serves that the decree did not choose",
            &[("    sets.get(gen) == members,\n", "")],
        )],
    },
    Check {
        name: "handover-two",
        model: "Handover",
        size: &[
            ("TARGETS = Set(FIRST, Set(3))", "TARGETS = Set(Set(3))"),
            ("BALLOTS = 1.to(2)", "BALLOTS = 1.to(1)"),
            ("LAST = 2", "LAST = 1"),
        ],
        ends: true,
        wrong: &[(
            "half of a set is a majority",
            &[(
                "2 * who.size() > members.size()",
                "2 * who.size() >= members.size()",
            )],
        )],
    },
];

/// What TLC says of a model.
#[derive(Debug, PartialEq, Eq)]
enum Verdict {
    /// No error in any state.
    Holds,
    /// A run that breaks `safe`.
    Broken,
    /// No answer.
    Failed(String),
}

fn main() -> ExitCode {
    let filter = std::env::args().nth(1).unwrap_or_default();
    let mut ok = true;
    let mut ran = 0;
    for check in CHECKS.iter().filter(|check| check.name.contains(&filter)) {
        ran += 1;
        if check.ends {
            ok &= report(check, "the model", &[], &Verdict::Holds);
        } else {
            println!("     {}: the model: not run, it is too large", check.name);
        }
        for (rule, changes) in check.wrong {
            ok &= report(check, rule, changes, &Verdict::Broken);
        }
    }
    if ran == 0 {
        eprintln!("no check has {filter:?} in its name");
        return ExitCode::FAILURE;
    }
    if ok {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

/// Run one check, print a line, and say whether the verdict is `wanted`.
fn report(check: &Check, rule: &str, changes: &[Change], wanted: &Verdict) -> bool {
    let from = Instant::now();
    let (verdict, states) = changed(check, changes).map_or_else(
        |why| (Verdict::Failed(why), String::new()),
        |text| verify(check, &text),
    );
    let ok = verdict == *wanted;
    let mark = if ok { "ok  " } else { "FAIL" };
    let seconds = from.elapsed().as_secs();
    println!(
        "{mark} {}: {rule}: {verdict:?}, {states}, {seconds} s",
        check.name
    );
    ok
}

/// The text of the model of `check` at its size, with `changes`.
fn changed(check: &Check, changes: &[Change]) -> Result<String, String> {
    let models = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../lib/paros-consensus/models");
    let path = models.join(check.model).with_extension("qnt");
    let mut text = std::fs::read_to_string(path).map_err(|err| err.to_string())?;
    for (old, new) in check.size.iter().chain(changes) {
        let count = text.matches(old).count();
        if count != 1 {
            return Err(format!("the model has {count} times: {old}"));
        }
        text = text.replace(old, new);
    }
    Ok(text)
}

/// The verdict of TLC on the model `text`, and how many states it found.
fn verify(check: &Check, text: &str) -> (Verdict, String) {
    let failed = |why: String| (Verdict::Failed(why), String::new());
    // A free port, so that two checks can run at the same time.
    let endpoint = match TcpListener::bind("localhost:0").and_then(|free| free.local_addr()) {
        Ok(free) => format!("localhost:{}", free.port()),
        Err(err) => return failed(err.to_string()),
    };
    let folder = std::env::temp_dir().join(format!("check-models-{}", std::process::id()));
    let file = format!("{}.qnt", check.model);
    let written =
        std::fs::create_dir_all(&folder).and_then(|()| std::fs::write(folder.join(&file), text));
    if let Err(err) = written {
        return failed(err.to_string());
    }
    let output = Command::new("quint")
        .args(["verify", &file, "--backend", "tlc", "--invariant", "safe"])
        .args(["--server-endpoint", &endpoint])
        .current_dir(&folder)
        .output();
    // Best effort: a folder left in the temporary directory changes no verdict.
    let _ = std::fs::remove_dir_all(&folder);
    let output = match output {
        Ok(output) => String::from_utf8_lossy(&output.stdout).into_owned(),
        Err(err) => return failed(format!("quint: {err}")),
    };
    let states = output
        .lines()
        .rev()
        .find(|line| line.contains("distinct states found"))
        .and_then(|line| line.split(", ").nth(1))
        .unwrap_or("no count of states")
        .to_owned();
    let verdict = if output.contains("[violation]") {
        Verdict::Broken
    } else if output.contains("[ok]") {
        Verdict::Holds
    } else {
        Verdict::Failed(output.lines().rev().take(5).collect::<Vec<_>>().join(" / "))
    };
    (verdict, states)
}
