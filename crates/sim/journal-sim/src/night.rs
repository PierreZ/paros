//! How many seeds of a night reached each entry that the night must reach,
//! and how it went the nights before.
//!
//! The must-reach lists ask that one seed of a night reaches each entry. An
//! entry that three seeds reached is green, and a night with other seeds can
//! miss it: with `n` seeds on average, about one night in `e^n` does. So the
//! entries that the fewest seeds reached show where the simulation is thin.
//! Each of them wants a steer of the workload or of the faults before a night
//! turns red. The table of a night judges nothing, and it excuses nothing.
//!
//! The parts of a night pass their counts on in files. Each file holds one
//! [`SeedReach`]: an entry with 0 seeds is an entry that the run had to reach
//! and did not. The [`History`] keeps the sums of the last [`NIGHTS`] nights.

use std::fmt::Write as _;

use moonpool_sim::SeedReach;
use serde::{Deserialize, Serialize};

/// How many nights the history keeps.
pub const NIGHTS: usize = 90;

/// How many entries of each list [`History::thinnest`] names.
const NAMED: usize = 20;

/// How many nights before the last one [`History::thinnest`] shows.
const BEFORE: usize = 5;

/// Reads the reach that [`write`] wrote to `path`.
///
/// # Errors
///
/// Why the file gives no reach.
pub fn read(path: &str) -> Result<SeedReach, String> {
    let text = std::fs::read_to_string(path);
    let text = text.map_err(|error| format!("cannot read {path}: {error}"))?;
    serde_json::from_str(&text).map_err(|error| format!("{path} holds no reach: {error}"))
}

/// Reads the reach of each run at `paths`, and adds them up.
///
/// # Errors
///
/// Why a file gives no reach.
pub fn read_all<'a>(paths: impl IntoIterator<Item = &'a str>) -> Result<SeedReach, String> {
    let mut all = SeedReach::default();
    for path in paths {
        all.absorb(&read(path)?);
    }
    Ok(all)
}

/// Writes `reach` to `path`.
///
/// # Errors
///
/// Why it could not.
pub fn write(path: &str, reach: &SeedReach) -> Result<(), String> {
    let text = serde_json::to_string(reach).map_err(|error| error.to_string())?;
    std::fs::write(path, text + "\n").map_err(|error| format!("cannot write {path}: {error}"))
}

/// What one list of entries got in one night.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Night {
    /// The name of the night: its day, its run and its commit.
    name: String,
    /// Whose list it is: `journal`, `cell`...
    list: String,
    /// The seeds that reached each entry of the list, 0 included.
    reach: SeedReach,
}

/// The last nights, oldest first. Its text is one line of JSON for each list
/// of each night.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct History(Vec<Night>);

impl History {
    /// Reads the text of a history.
    ///
    /// # Errors
    ///
    /// It names the first line that is no night.
    pub fn parse(text: &str) -> Result<Self, String> {
        let lines = text.lines().zip(1..).map(|(line, at)| {
            serde_json::from_str(line)
                .map_err(|error| format!("line {at} of the history is no night: {error}"))
        });
        lines.collect::<Result<_, _>>().map(Self)
    }

    /// The text that [`History::parse`] reads.
    ///
    /// # Errors
    ///
    /// Why a night has no text.
    pub fn text(&self) -> Result<String, String> {
        let mut text = String::new();
        for night in &self.0 {
            text += &serde_json::to_string(night).map_err(|error| error.to_string())?;
            text.push('\n');
        }
        Ok(text)
    }

    /// Adds what the entries of `list` got in `night`, as the newest night. A
    /// second time for one night replaces the first. Nights above [`NIGHTS`]
    /// go, the oldest first.
    pub fn add(&mut self, night: &str, list: &str, reach: SeedReach) {
        self.0.retain(|one| one.name != night || one.list != list);
        self.0.push(Night {
            name: night.to_owned(),
            list: list.to_owned(),
            reach,
        });
        let mut kept: Vec<&str> = Vec::new();
        for one in self.0.iter().rev() {
            if !kept.contains(&one.name.as_str()) {
                kept.push(&one.name);
            }
        }
        if let Some(oldest) = kept.get(NIGHTS).map(|night| (*night).to_owned()) {
            self.0.retain(|one| one.name != oldest);
        }
    }

    /// The entries of each list that the fewest seeds of `night` reached, as
    /// text: the count of the night, and the ones of the nights before it.
    #[must_use]
    pub fn thinnest(&self, night: &str) -> String {
        let mut text = String::new();
        for (at, tonight) in self.0.iter().enumerate() {
            if tonight.name != night {
                continue;
            }
            let before = self.0[..at].iter().rev();
            let before = before.filter(|one| one.list == tonight.list && one.name != night);
            let before: Vec<&SeedReach> = before.map(|one| &one.reach).take(BEFORE).collect();
            let mut entries: Vec<(&String, &u64)> = tonight.reach.sites.iter().collect();
            entries.sort_by_key(|(entry, seeds)| (**seeds, *entry));
            let _ = writeln!(
                text,
                "{}: the {} entries of {} that the fewest seeds reached",
                tonight.list,
                NAMED.min(entries.len()),
                entries.len()
            );
            let row = |tonight: u64, before: Vec<Option<u64>>, entry: &str| {
                let before = before.into_iter().map(|seeds| {
                    let seeds = seeds.map_or_else(|| "-".to_owned(), |seeds| seeds.to_string());
                    format!("{seeds:>6}")
                });
                let before: String = before.collect();
                format!(
                    "  {tonight:>6} |{before:<width$} | {entry}",
                    width = 6 * BEFORE
                )
            };
            let ran = before.iter().map(|reach| Some(reach.seeds)).collect();
            let ran = row(
                tonight.reach.seeds,
                ran,
                "seeds of all its runs (this night | the ones before it, newest first)",
            );
            let _ = writeln!(text, "{ran}");
            for (entry, seeds) in entries.into_iter().take(NAMED) {
                // An entry that was not on the list that night has no count.
                let before = before.iter().map(|reach| reach.sites.get(entry).copied());
                let _ = writeln!(text, "{}", row(*seeds, before.collect(), entry));
            }
        }
        text
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reach(seeds: u64, sites: &[(&str, u64)]) -> SeedReach {
        let sites = sites
            .iter()
            .map(|(site, seeds)| ((*site).to_owned(), *seeds));
        SeedReach {
            seeds,
            sites: sites.collect(),
        }
    }

    #[test]
    fn a_night_names_its_thinnest_entries_first_beside_the_nights_before() {
        let mut history = History::default();
        history.add("monday", "journal", reach(90, &[("rare", 4)]));
        history.add("monday", "cell", reach(5, &[("rare", 1)]));
        let tuesday = [("common", 80), ("never", 0), ("rare", 3)];
        history.add("tuesday", "journal", reach(100, &tuesday));
        let text = history.thinnest("tuesday");
        let lines: Vec<&str> = text.lines().collect();
        let squeeze = |line: &str| line.split_whitespace().collect::<Vec<_>>().join(" ");
        let lines: Vec<String> = lines.into_iter().map(squeeze).collect();
        assert_eq!(
            lines,
            [
                "journal: the 3 entries of 3 that the fewest seeds reached",
                "100 | 90 | seeds of all its runs (this night | the ones before it, newest first)",
                "0 | - | never",
                "3 | 4 | rare",
                "80 | - | common",
            ]
        );
    }

    #[test]
    fn a_history_keeps_its_last_nights_and_one_line_for_each() {
        let mut history = History::default();
        for night in 0..=NIGHTS {
            for list in ["journal", "cell"] {
                history.add(&night.to_string(), list, reach(1, &[("rare", 1)]));
            }
        }
        let last = NIGHTS.to_string();
        history.add(&last, "journal", reach(2, &[("rare", 2)]));
        assert_eq!(history.0.len(), 2 * NIGHTS);
        assert!(history.0.iter().all(|one| one.name != "0"));
        let of_last = history.0.iter().filter(|one| one.name == last);
        assert_eq!(of_last.count(), 2);
        let text = history.text().expect("a text");
        assert_eq!(History::parse(&text), Ok(history));
    }

    #[test]
    fn a_line_that_is_no_night_is_an_error_that_names_it() {
        let mut history = History::default();
        history.add("monday", "journal", reach(1, &[]));
        let text = history.text().expect("a text");
        let cut = History::parse(&format!("{text}{}", &text[..20]));
        let why = cut.expect_err("the second line was cut");
        assert!(why.starts_with("line 2 of the history"), "{why}");
        assert_eq!(History::parse(""), Ok(History::default()));
    }
}
