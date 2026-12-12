//! Every coverage mark of the journal crates fits the slot that moonpool
//! keeps for its message.
//!
//! moonpool-assertions stores the message of a mark in 64 bytes, the last
//! one a null, and cuts a longer message: a campaign that asks whether a
//! seed reached the full message then never finds it, and the mark looks
//! unreached for ever. So no message is longer than 63 bytes.

use std::fs;
use std::path::{Path, PathBuf};

/// The longest message that moonpool keeps whole.
const MESSAGE_BYTES: usize = 63;

/// The macros whose first string literal is the message of a mark.
const MACROS: [&str; 3] = ["assert_sometimes!(", "assert_reachable!(", "probe!("];

/// The source folders that hold the marks that a campaign of journal-sim
/// reads by name ([`journal_sim::campaign::Report::reached`]).
const FOLDERS: [&str; 3] = [
    "src",
    "../../lib/paros-journal/src",
    "../../lib/paros-journal-moonpool/src",
];

fn files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).expect("a source folder") {
        let path = entry.expect("a folder entry").path();
        if path.is_dir() {
            files(&path, out);
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            out.push(path);
        }
    }
}

/// The first string literal of `text`, if it closes.
fn first_literal(text: &str) -> Option<&str> {
    let start = text.find('"')? + 1;
    let end = start + text[start..].find('"')?;
    Some(&text[start..end])
}

#[test]
fn every_mark_fits_its_slot() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut sources = Vec::new();
    for folder in FOLDERS {
        files(&root.join(folder), &mut sources);
    }
    let mut seen = 0;
    let mut long = Vec::new();
    for path in &sources {
        let text = fs::read_to_string(path).expect("a source file");
        for name in MACROS {
            for (at, _) in text.match_indices(name) {
                // A macro definition or a doc line is no mark.
                let line_start = text[..at].rfind('\n').map_or(0, |i| i + 1);
                let line = text[line_start..at].trim_start();
                if line.starts_with("//") || line.starts_with("macro_rules") {
                    continue;
                }
                let call = &text[at..text.len().min(at + 400)];
                let call = &call[..call.find(';').unwrap_or(call.len())];
                if let Some(message) = first_literal(call) {
                    seen += 1;
                    if message.len() > MESSAGE_BYTES {
                        long.push(format!("{}: {message:?}", path.display()));
                    }
                }
            }
        }
    }
    assert!(
        seen > 10,
        "the scan found only {seen} marks: it reads the wrong files"
    );
    assert!(
        long.is_empty(),
        "these marks are longer than {MESSAGE_BYTES} bytes, and moonpool cuts them: {long:#?}"
    );
}
