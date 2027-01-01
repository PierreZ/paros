//! The system: the journal of journal-sim with many writers, and the members
//! above it and the registers in two groups of processes of their own.
//!
//! The members and the registers hold nothing on a disk, so the fault engine takes any of
//! them, all at once too (`GroupFaults::Random`), with the kinds of fault
//! that the level gives.

use std::time::Duration;

use async_trait::async_trait;
use journal_sim::campaign::Campaign;
use journal_sim::event::JournalRef;
use journal_sim::level::Level;
use journal_sim::operation::Writers;
use journal_sim::system::{Connection, System};
use journal_sim::under_test::ParosJournal;
use journal_sim::workload::work::FAULTS_FOR;
use moonpool_sim::{GroupFaults, SimContext, SimulationBuilder, SimulationResult};

use crate::candidate::{CandidateProcess, GROUP, RECORD_FLOOR};
use crate::planted::Break;
use crate::register::{self, RegisterProcess};
use crate::workload::ElectionWorkload;

/// How many members a seed may run. One of them can stop for good, and two
/// candidates are left then.
const MEMBERS: std::ops::RangeInclusive<usize> = 3..=5;

/// How many registers a seed runs.
const REGISTERS: std::ops::RangeInclusive<usize> = 3..=6;

/// The members of one election on one journal.
#[derive(Clone, Copy, Debug)]
pub struct Candidates {
    journal: ParosJournal,
    level: Level,
    planted: Option<Break>,
}

/// A campaign of the election at `level`, with a planted break or none.
#[must_use]
pub fn campaign(level: Level, planted: Option<Break>) -> Campaign {
    let candidates = Candidates {
        journal: ParosJournal::of_program(Writers::Many, RECORD_FLOOR),
        level: Level::default(),
        planted,
    };
    let campaign = Campaign::new(candidates, level).faults_for(FAULTS_FOR);
    campaign.workload(move |_, level, tally| {
        let mut journal = candidates.journal;
        journal.at_level(level);
        Box::new(ElectionWorkload::new(journal, planted, tally))
    })
}

#[async_trait]
impl System for Candidates {
    fn name(&self) -> &'static str {
        "the election of paros-client on paros-journal"
    }

    fn journal(&self) -> JournalRef {
        self.journal.journal()
    }

    fn survives_rot(&self) -> bool {
        self.journal.survives_rot()
    }

    fn at_level(&mut self, level: Level) {
        self.level = level;
        self.journal.at_level(level);
    }

    fn groups(&self) -> Vec<&'static str> {
        let mut groups = System::groups(&self.journal);
        groups.push(GROUP);
        groups.push(register::GROUP);
        groups
    }

    fn processes(&self, builder: SimulationBuilder) -> SimulationBuilder {
        let Self {
            journal,
            level,
            planted,
        } = *self;
        journal
            .processes(builder)
            .processes(MEMBERS, move || {
                Box::new(CandidateProcess::new(journal, planted))
            })
            .faults(GroupFaults::Random)
            .only(&level.kinds())
            .processes(REGISTERS, move || Box::new(RegisterProcess::new(planted)))
            .faults(GroupFaults::Random)
            .only(&level.kinds())
    }

    fn window(&self) -> Duration {
        self.journal.window()
    }

    fn silent_windows(&self, ctx: &SimContext) -> u64 {
        self.journal.silent_windows(ctx)
    }

    async fn connect(&self, ctx: &SimContext) -> SimulationResult<Connection> {
        self.journal.connect(ctx).await
    }
}
