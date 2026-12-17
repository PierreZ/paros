//! The must-reach list (`src/must_reach.rs`) names real marks: each mark is
//! a message that a source holds, each count is a kind that journal-sim
//! counts, and every `probe!` of paros-journal is on the list. A mark that
//! is renamed or added without the list fails here, on every pull request,
//! before a night misses it.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use journal_sim::must_reach::{MUST_REACH, SLOT_KEEPS, Seen, line, mark_name};

/// The text of every `.rs` file under `dir`.
fn sources(dir: &Path) -> Vec<(PathBuf, String)> {
    let mut found = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).expect("a source folder") {
            let path = entry.expect("a folder entry").path();
            if path.is_dir() {
                stack.push(path);
            } else if path.extension().is_some_and(|ext| ext == "rs") {
                let text = std::fs::read_to_string(&path).expect("a source file");
                found.push((path, text));
            }
        }
    }
    found
}

fn crate_src(relative: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join(relative)
}

/// The first string literal after each `probe!(reachable,` of `text`.
fn reachable_probes(text: &str) -> Vec<String> {
    let mut found = Vec::new();
    let mut rest = text;
    while let Some(at) = rest.find("probe!(") {
        rest = &rest[at + "probe!(".len()..];
        let head = rest.trim_start();
        let Some(after) = head.strip_prefix("reachable,") else {
            continue;
        };
        let after = after.trim_start();
        let Some(body) = after.strip_prefix('"') else {
            continue;
        };
        let end = body.find('"').expect("a closed message");
        found.push(body[..end].to_owned());
    }
    found
}

#[test]
fn every_mark_is_a_message_of_a_source() {
    let texts: Vec<String> = [
        "../../lib/paros-journal/src",
        "../../lib/paros-consensus/src",
        "src",
    ]
    .iter()
    .flat_map(|dir| sources(&crate_src(dir)))
    // The list itself writes every mark: only a source that marks counts.
    .filter(|(path, _)| !path.ends_with("must_reach.rs"))
    .map(|(_, text)| text)
    .collect();
    for must in MUST_REACH {
        if let Seen::Mark(message) = must.seen {
            let literal = format!("\"{message}\"");
            assert!(
                texts.iter().any(|text| text.contains(&literal)),
                "no source holds the mark {message:?}"
            );
        }
    }
}

#[test]
fn every_count_is_a_kind_of_journal_sim() {
    let texts: Vec<String> = sources(&crate_src("src"))
        .into_iter()
        .filter(|(path, _)| !path.ends_with("must_reach.rs"))
        .map(|(_, text)| text)
        .collect();
    for must in MUST_REACH {
        if let Seen::Count(kind) = must.seen {
            let literal = format!("\"{kind}\"");
            assert!(
                texts.iter().any(|text| text.contains(&literal)),
                "journal-sim counts no kind {kind:?}"
            );
        }
    }
}

#[test]
fn every_probe_of_paros_journal_is_on_the_list() {
    let listed: BTreeSet<&str> = MUST_REACH
        .iter()
        .filter_map(|must| match must.seen {
            Seen::Mark(message) => Some(message),
            Seen::Count(_) => None,
        })
        .collect();
    let mut probes = 0;
    // `probe.rs` defines the macro: its doc shows a placeholder.
    for (path, text) in sources(&crate_src("../../lib/paros-journal/src"))
        .into_iter()
        .filter(|(path, _)| !path.ends_with("probe.rs"))
    {
        for message in reachable_probes(&text) {
            probes += 1;
            assert!(
                listed.contains(message.as_str()),
                "the probe {message:?} of {} is not on the must-reach list",
                path.display()
            );
        }
    }
    assert!(probes > 0, "no probe found in paros-journal");
}

#[test]
fn the_list_names_each_entry_once() {
    let mut seen = BTreeSet::new();
    for must in MUST_REACH {
        assert!(
            seen.insert(must.seen),
            "{:?} is twice on the list",
            must.seen
        );
        assert!(!must.proves.is_empty(), "{:?} proves nothing", must.seen);
    }
}

#[test]
fn the_readme_holds_the_list() {
    let readme = std::fs::read_to_string(crate_src("README.md")).expect("the README");
    let rows = readme
        .lines()
        .filter(|line| line.starts_with("| mark |") || line.starts_with("| count |"))
        .count();
    assert_eq!(
        rows,
        MUST_REACH.len(),
        "the README has another number of entries"
    );
    for must in MUST_REACH {
        let row = match must.seen {
            Seen::Mark(message) => format!("| mark | `{message}` | {} |", must.proves),
            Seen::Count(kind) => format!("| count | `{kind}` | {} |", must.proves),
        };
        assert!(readme.contains(&row), "the README lacks the row {row}");
    }
}

/// moonpool names a long mark by its first bytes: two marks with the
/// same name would hide each other in the hits, and another mark with the
/// name of a listed one would reach it in its place. So no two listed marks
/// share a name, and no other message of a source starts with the kept
/// bytes of a long listed mark.
#[test]
fn every_mark_has_its_own_name() {
    let texts: Vec<String> = [
        "../../lib/paros-journal/src",
        "../../lib/paros-consensus/src",
        "src",
    ]
    .iter()
    .flat_map(|dir| sources(&crate_src(dir)))
    .filter(|(path, _)| !path.ends_with("must_reach.rs"))
    .map(|(_, text)| text)
    .collect();
    let mut names = BTreeSet::new();
    for must in MUST_REACH {
        let Seen::Mark(message) = must.seen else {
            continue;
        };
        let name = mark_name(message);
        assert!(
            names.insert(name.clone()),
            "two marks share the name {name:?}"
        );
        if message.len() <= SLOT_KEEPS {
            continue;
        }
        let kept = format!("\"{}", name.trim_end_matches('…'));
        let whole = format!("\"{message}\"");
        for text in &texts {
            for (at, _) in text.match_indices(&kept) {
                assert!(
                    text[at..].starts_with(&whole),
                    "another message has the name {name:?} of a listed mark"
                );
            }
        }
    }
}

/// A long mark matches the name of its cut slot in the hits.
#[test]
fn a_long_mark_matches_its_cut_name() {
    let message = format!("{}é tail", "x".repeat(SLOT_KEEPS - 1));
    let cut = format!("mark {}…", "x".repeat(SLOT_KEEPS - 1));
    assert_eq!(format!("mark {}", mark_name(&message)), cut);
    assert_eq!(line(Seen::Mark("short")), "mark short");
}
