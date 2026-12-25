//! The layout of each level of `status`: the one of `status` in `fdbcli`.
//!
//! ```text
//! The cell is available.
//!
//! Cell:
//!   Nodes                  - 5
//!
//! Node details:
//!   10.0.1.1:4500          (up; 3 journals; controller)
//! ```
//!
//! First one sentence, and one line for each issue. Then sections with one
//! `name - value` on each line, and at the end the details of each thing.

use std::fmt::Write as _;

const TAKES: &str = "a String takes every text";

/// The columns of a name, as in `fdbcli`.
const NAME: usize = 22;

/// The text of one level, from its top.
pub(super) struct Page(String);

impl Page {
    /// Whether `thing` works, then its issues.
    pub(super) fn new(thing: &str, available: bool, issues: &[String]) -> Self {
        let state = match (available, issues.is_empty()) {
            (true, true) => "is available",
            (true, false) => "is available, but has issues",
            (false, _) => "is degraded",
        };
        Self::says(&format!("The {thing} {state}."), issues)
    }

    /// `sentence`, then the issues.
    pub(super) fn says(sentence: &str, issues: &[String]) -> Self {
        let mut text = format!("{sentence}\n");
        if !issues.is_empty() {
            writeln!(text, "\n{}", issues.join("\n")).expect(TAKES);
        }
        Self(text)
    }

    /// A section: a title, and a value for each name.
    pub(super) fn section<N: AsRef<str>>(
        mut self,
        title: &str,
        lines: impl IntoIterator<Item = (N, String)>,
    ) -> Self {
        writeln!(self.0, "\n{title}:").expect(TAKES);
        for (name, value) in lines {
            writeln!(self.0, "  {:<NAME$} - {value}", name.as_ref()).expect(TAKES);
        }
        self
    }

    /// The details of each thing of a kind: its name, and what there is to say
    /// of it. With `None`, nobody could list them.
    pub(super) fn details(
        mut self,
        title: &str,
        things: Option<Vec<(String, Vec<String>)>>,
    ) -> Self {
        writeln!(self.0, "\n{title}:").expect(TAKES);
        let Some(things) = things else {
            self.0.push_str("  unknown\n");
            return self;
        };
        if things.is_empty() {
            self.0.push_str("  none\n");
        }
        let width = things.iter().map(|(name, _)| name.len());
        let width = width.max().unwrap_or(NAME).max(NAME);
        for (name, facts) in things {
            writeln!(self.0, "  {name:<width$} ({})", facts.join("; ")).expect(TAKES);
        }
        self
    }

    pub(super) fn end(self) -> String {
        self.0
    }
}
