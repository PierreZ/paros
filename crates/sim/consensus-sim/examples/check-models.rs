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
    /// Whether TLC ends on the model without a wrong rule. When it does not in an
    /// hour, only the wrong rules run.
    ends: bool,
    /// The name of each wrong rule, and its changes.
    wrong: &'static [(&'static str, &'static [Change])],
}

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
            println!("     {}: the model: not run, TLC does not end", check.name);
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
    let folder = std::env::temp_dir().join(format!("check-models-{}", std::process::id()));
    let file = format!("{}.qnt", check.model);
    let written =
        std::fs::create_dir_all(&folder).and_then(|()| std::fs::write(folder.join(&file), text));
    if let Err(err) = written {
        return failed(err.to_string());
    }
    let output = Command::new("quint")
        .args(["verify", &file, "--backend", "tlc", "--invariant", "safe"])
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
