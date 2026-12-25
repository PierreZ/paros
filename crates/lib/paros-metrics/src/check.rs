//! The check of the definitions of a program.

use std::collections::BTreeSet;
use std::fmt;

use crate::Definition;

/// What is wrong with a definition. Each variant holds the name of the metric.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mistake {
    /// The name is not two or more parts with a dot between them, each of
    /// `a-z`, `0-9` and `_`, with a letter first.
    Name(&'static str),
    /// The help is empty.
    Help(&'static str),
    /// A label has a bad name, or two labels have the same one.
    Label(&'static str),
    /// Another definition has this name. A dot and a `_` count as the same,
    /// because Prometheus has no dot in a name.
    Twice(&'static str),
}

impl fmt::Display for Mistake {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Name(name) => write!(f, "{name:?} is not a name such as `system.component.what`"),
            Self::Help(name) => write!(f, "{name} has no help"),
            Self::Label(name) => {
                write!(f, "{name} has a label with a bad name, or one label twice")
            }
            Self::Twice(name) => write!(f, "{name} is the name of two metrics"),
        }
    }
}

impl std::error::Error for Mistake {}

/// Checks all the definitions of a program, so that each output can show them.
/// A test of the program calls it: the code that records cannot fail.
///
/// # Errors
///
/// The first [`Mistake`], in the order of `all`.
pub fn check_definitions(all: &[&'static Definition]) -> Result<(), Mistake> {
    let mut names = BTreeSet::new();
    for metric in all {
        let name = metric.name;
        if !name.contains('.') || !name.split('.').all(is_word) {
            return Err(Mistake::Name(name));
        }
        if metric.help.trim().is_empty() {
            return Err(Mistake::Help(name));
        }
        let labels: BTreeSet<_> = metric.labels.iter().collect();
        if labels.len() != metric.labels.len() || !metric.labels.iter().all(|label| is_word(label))
        {
            return Err(Mistake::Label(name));
        }
        if !names.insert(name.replace('.', "_")) {
            return Err(Mistake::Twice(name));
        }
    }
    Ok(())
}

fn is_word(word: &str) -> bool {
    word.starts_with(|first: char| first.is_ascii_lowercase())
        && word
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}
