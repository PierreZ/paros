//! The checkpoint runs that a member reads, followed over its pages by the
//! rules of `paros_replicated_state_machine::fold`: the orders of the records
//! that a campaign must reach, and the commands that a planted break
//! ([`crate::planted::Break`]) loses. No judge uses it.

use std::collections::{BTreeMap, BTreeSet};

use paros_consensus::journal::Seq;
use paros_replicated_state_machine::fold::OPEN_RUNS;
use paros_replicated_state_machine::journal::Page;
use paros_replicated_state_machine::record::{Record, crc32c};

use crate::foreign::NO_STATE;

/// A command landed inside the run.
pub const INSIDE: &str = "command inside a checkpoint";
/// Another record landed between the position that the run covers and its
/// first record.
pub const BEHIND: &str = "checkpoint behind another record";
/// The fold held another run at the same time.
pub const ACROSS: &str = "checkpoint across another one";
/// A new member started from the run, and commands stood before it.
pub const LATE_START: &str = "new member from a checkpoint behind a command";
/// The run ended after a run for a higher position did.
pub const OLDER: &str = "end of an older checkpoint";
/// One more run than a fold holds began.
pub const CROWDED: &str = "run dropped by one too many";

/// What the member read of a run.
#[derive(Debug, Default)]
struct Run {
    bytes: Vec<u8>,
    orders: BTreeSet<&'static str>,
}

impl Run {
    /// Is the run whole at its end? The run of a program that is no member
    /// holds no state.
    fn is_whole(&self, checksum: u32) -> bool {
        crc32c(0, &self.bytes) == checksum && !self.is_foreign()
    }

    fn is_foreign(&self) -> bool {
        self.bytes.starts_with(NO_STATE)
    }

    /// Does the run hold a part of the state of a member? A `Begin` alone
    /// does not say who wrote it.
    fn is_of_a_member(&self) -> bool {
        !self.bytes.is_empty() && !self.is_foreign()
    }
}

/// The records from a floor to the first run that the fold takes.
#[derive(Clone, Copy, Debug)]
struct Start {
    floor: Seq,
    /// A command landed.
    command: bool,
    /// The run for the floor began.
    begun: bool,
}

/// The checkpoint runs that a member reads, over its pages.
#[derive(Debug, Default)]
pub struct Reading {
    /// The first position that no read gave yet.
    next: u64,
    /// The runs that the fold holds, by the position that each one covers.
    open: BTreeMap<Seq, Run>,
    /// The runs that a taken one for a higher position passed.
    passed: BTreeMap<Seq, Run>,
    /// The last run that the fold took.
    last: Option<Seq>,
    /// The position where the reads of this fold started.
    floor: Seq,
    /// Set while a fold that started at a floor holds no state.
    start: Option<Start>,
}

/// What a page holds.
#[derive(Debug, Default)]
pub struct Seen {
    /// The indexes of the commands inside a run of a member, after its first
    /// chunk.
    pub inside: Vec<usize>,
    /// The indexes of the commands between the floor where the reads started
    /// and the run for it.
    pub before: Vec<usize>,
    /// The runs that the fold took, each one with its orders.
    pub taken: Vec<(Seq, BTreeSet<&'static str>)>,
    /// The orders of runs that the fold did not take.
    pub voided: BTreeSet<&'static str>,
}

impl Reading {
    /// Reads `page`.
    pub fn page(&mut self, page: &Page) -> Seen {
        if page.from.0 > self.next {
            // A new fold starts at the floor of the journal.
            *self = Self {
                floor: page.from,
                start: Some(Start {
                    floor: page.from,
                    command: false,
                    begun: false,
                }),
                ..Self::default()
            };
        }
        let mut seen = Seen::default();
        for (index, (at, record)) in (page.from.0..).zip(&page.records).enumerate() {
            if at < self.next {
                continue;
            }
            self.next = at + 1;
            match Record::decode(record) {
                Some(Record::Begin { covers_up_to }) if covers_up_to.0 <= at => {
                    self.begin(covers_up_to, at, &mut seen);
                }
                Some(Record::Chunk {
                    covers_up_to,
                    offset,
                    bytes,
                }) => {
                    if let Some(run) = self.run(covers_up_to)
                        && run.bytes.len() as u64 == offset
                    {
                        run.bytes.extend_from_slice(&bytes);
                    }
                }
                Some(Record::Command(_)) => self.command(index, &mut seen),
                Some(Record::End {
                    covers_up_to,
                    length,
                    checksum,
                }) if self
                    .run(covers_up_to)
                    .is_some_and(|run| run.bytes.len() as u64 == length) =>
                {
                    self.end(covers_up_to, checksum, &mut seen);
                }
                _ => {}
            }
        }
        seen
    }

    /// The run for `covers`, when it began.
    fn run(&mut self, covers: Seq) -> Option<&mut Run> {
        self.open
            .get_mut(&covers)
            .or_else(|| self.passed.get_mut(&covers))
    }

    /// The run for `covers` begins at `at`.
    fn begin(&mut self, covers: Seq, at: u64, seen: &mut Seen) {
        if self.run(covers).is_some() {
            return;
        }
        if self.last > Some(covers) {
            self.passed.insert(covers, Run::default());
            return;
        }
        if covers < self.floor || self.last == Some(covers) {
            return;
        }
        let mut run = Run::default();
        if covers.0 < at {
            run.orders.insert(BEHIND);
        }
        if let Some(start) = &mut self.start
            && start.floor == covers
        {
            start.begun = true;
            if start.command {
                run.orders.insert(LATE_START);
            }
        }
        if !self.open.is_empty() {
            run.orders.insert(ACROSS);
        }
        for other in self.open.values_mut() {
            other.orders.insert(ACROSS);
        }
        self.open.insert(covers, run);
        if self.open.len() > OPEN_RUNS {
            self.open.pop_first();
            seen.voided.insert(CROWDED);
        }
    }

    /// A command lands, at `index` of the page.
    fn command(&mut self, index: usize, seen: &mut Seen) {
        if let Some(start) = &mut self.start {
            start.command = true;
            if !start.begun {
                seen.before.push(index);
            }
        }
        if self.open.values().any(Run::is_of_a_member) {
            seen.inside.push(index);
        }
        for run in self.open.values_mut() {
            run.orders.insert(INSIDE);
        }
    }

    /// The run for `covers` ends, and it holds the length of its state.
    fn end(&mut self, covers: Seq, checksum: u32, seen: &mut Seen) {
        if let Some(run) = self.passed.remove(&covers) {
            if run.is_whole(checksum) {
                seen.voided.insert(OLDER);
            }
        } else if let Some(run) = self.open.remove(&covers)
            && run.is_whole(checksum)
        {
            let above = self.open.split_off(&covers);
            self.passed.append(&mut self.open);
            self.open = above;
            self.last = Some(covers);
            self.start = None;
            seen.taken.push((covers, run.orders));
        }
    }
}

#[cfg(test)]
mod tests;
