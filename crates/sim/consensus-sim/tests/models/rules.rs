//! The control of the scripts of a model: take one rule out of the model, and a
//! script fails.

use std::panic::catch_unwind;
use std::path::Path;

use crate::script::{path_of, replace};

/// A model with one wrong rule: what changed, and the text of the model.
struct Wrong {
    change: String,
    text: String,
}

/// Without any one of the rules of the model `file`, one of its scripts fails.
///
/// The rules are every guard of an action, found in the text of the model, so a
/// new guard that no script needs is red. `changes` has the rules that are not a
/// guard: the text of each one, and a wrong text in its place.
pub fn each_rule_has_a_script(file: &str, changes: &[(&str, &str)], scripts: &[fn()]) {
    let text = std::fs::read_to_string(path_of(file)).unwrap_or_else(|why| panic!("{why}"));
    let mut wrong = without_a_guard(&text);
    assert!(!wrong.is_empty(), "{file} has guards");
    for (rule, other) in changes {
        assert_eq!(text.matches(rule).count(), 1, "{file} has once: {rule}");
        wrong.push(Wrong {
            change: format!("{rule} -> {other}"),
            text: text.replace(rule, other),
        });
    }
    let threads = std::thread::available_parallelism().map_or(1, usize::from);
    let unseen: Vec<String> = std::thread::scope(|scope| {
        let parts: Vec<_> = wrong
            .chunks(wrong.len().div_ceil(threads))
            .enumerate()
            .map(|(thread, part)| {
                scope.spawn(move || {
                    // A folder for this thread: `quint` names a model by its file.
                    let folder = Path::new(env!("CARGO_TARGET_TMPDIR"));
                    let folder = folder.join(format!("wrong-{file}-{thread}"));
                    std::fs::create_dir_all(&folder).expect("a folder for the wrong models");
                    let path = folder.join(file);
                    let unseen = part.iter().filter(|wrong| {
                        std::fs::write(&path, &wrong.text).expect("the wrong model is written");
                        replace(file, &path);
                        scripts.iter().all(|script| catch_unwind(script).is_ok())
                    });
                    unseen.map(|wrong| wrong.change.clone()).collect::<Vec<_>>()
                })
            })
            .collect();
        let parts = parts.into_iter().map(std::thread::ScopedJoinHandle::join);
        parts
            .flat_map(|part| part.expect("each wrong model compiles"))
            .collect()
    });
    eprintln!("{file}: {} wrong models", wrong.len());
    assert!(
        unseen.is_empty(),
        "no script needs these rules: {unseen:#?}"
    );
}

/// The model without each guard of its actions, one at a time. A guard is a line
/// of an `all` or of an `or` that sets no variable.
fn without_a_guard(text: &str) -> Vec<Wrong> {
    let lines: Vec<&str> = text.lines().collect();
    let mut wrong = Vec::new();
    // For each open bracket, whether it is the one of an `all` or of an `or`.
    let mut open: Vec<bool> = Vec::new();
    // Whether the line before ended an item.
    let mut ended = true;
    for (at, line) in lines.iter().enumerate() {
        let line = line.trim();
        if line.starts_with("action step") {
            break;
        }
        if line.is_empty() || line.starts_with("//") {
            continue;
        }
        let depth = open.len();
        let list = open.last() == Some(&true);
        for bracket in line.chars() {
            match bracket {
                '(' | '{' | '[' => open.push(false),
                ')' | '}' | ']' => {
                    open.pop();
                }
                _ => {}
            }
        }
        if (line.ends_with("all {") || line.ends_with("or {"))
            && let Some(last) = open.last_mut()
        {
            *last = true;
        }
        let whole = open.len() == depth && line.ends_with(',');
        let sets = line.contains("' =") || line.starts_with("keep") || line.starts_with("val ");
        if list && ended && whole && !sets && !line.starts_with('}') {
            let without = lines.iter().enumerate();
            let without = without.map(|(other, old)| if other == at { "true," } else { *old });
            wrong.push(Wrong {
                change: format!("line {}: no {line}", at + 1),
                text: without.collect::<Vec<_>>().join("\n"),
            });
        }
        ended = line.ends_with([',', '{']) || line.starts_with("val ");
    }
    wrong
}
