//! The system: the journal of journal-sim with one writer or many, and the members
//! above it in a group of processes of their own.
//!
//! The members hold nothing on a disk, so the fault engine takes any of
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

use crate::member::{GROUP, MemberProcess, RECORD_FLOOR};
use crate::planted::Break;
use crate::workload::MembersWorkload;

/// How many members a seed may run.
const MEMBERS: std::ops::RangeInclusive<usize> = 2..=4;

/// The members of one state machine on one journal.
#[derive(Clone, Copy, Debug)]
pub struct Members {
    journal: ParosJournal,
    level: Level,
    writers: Writers,
    planted: Option<Break>,
}

impl Members {
    /// The members of a journal in the writer mode `writers`, with a
    /// planted break or none.
    #[must_use]
    pub fn new(writers: Writers, planted: Option<Break>) -> Self {
        Self {
            journal: ParosJournal::of_program(writers, RECORD_FLOOR),
            level: Level::default(),
            writers,
            planted,
        }
    }
}

/// A campaign of the members at `level` on a journal in the writer mode
/// `writers`, with a planted break or none.
#[must_use]
pub fn campaign(level: Level, writers: Writers, planted: Option<Break>) -> Campaign {
    let members = Members::new(writers, planted);
    Campaign::new(members, level)
        .faults_for(FAULTS_FOR)
        .workload(move |_, level, tally| {
            let mut journal = members.journal;
            journal.at_level(level);
            Box::new(MembersWorkload::new(journal, writers, planted, tally))
        })
}

#[async_trait]
impl System for Members {
    fn name(&self) -> &'static str {
        "paros-replicated-state-machine on paros-journal"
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
        groups
    }

    fn processes(&self, builder: SimulationBuilder) -> SimulationBuilder {
        let Self {
            journal,
            level,
            writers,
            planted,
        } = *self;
        journal
            .processes(builder)
            .processes(MEMBERS, move || {
                Box::new(MemberProcess::new(journal, level, writers, planted))
            })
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
