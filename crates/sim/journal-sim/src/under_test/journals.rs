//! Several journals on the same machines, each judged alone.
//!
//! The run draws one topology, and the runner starts each task of it once
//! for each journal, in the same process ([`Tasks::journals`]): a machine
//! carries one node of every journal on one disk, as in a cell. So one
//! wipe, one crash or one cut hits all of them at once, and the fault
//! engine must keep a majority of each. The tasks of two journals have the
//! same ids, so only the journal id tells their stores, their shards and
//! their events apart. The write limits, the pages of the core, the pace of
//! the controllers and the stall of a handover are one draw for the run, so
//! every journal of a seed has the same ones.
//!
//! One [`JournalWorkload`] drives every journal at the same time, waits
//! until each one settled, and judges each stream alone
//! ([`crate::judge::reds_of_run`]).

use std::sync::Arc;

use async_trait::async_trait;
use moonpool_sim::{SimContext, SimulationBuilder, SimulationResult};

use super::{ParosJournal, nemeses, publish_quorum, quorum_of};
use crate::campaign::Campaign;
use crate::event::JournalRef;
use crate::level::Level;
use crate::runner::{self, Recorder, Stop, Tasks};
use crate::system::{Connection, System};
use crate::topology::{Group, Shape, Task, Topology};
use crate::workload::JournalWorkload;

/// Several journals of `paros-journal` on one set of machines.
#[derive(Clone, Debug)]
pub struct ParosJournals {
    level: Level,
    /// The journals, numbered from one in this order.
    journals: Vec<ParosJournal>,
}

impl ParosJournals {
    /// The journals `journals` on the same machines, numbered from one in
    /// this order. Each one may have a planted break of its own.
    ///
    /// # Panics
    ///
    /// When `journals` is empty.
    #[must_use]
    pub fn new(journals: impl IntoIterator<Item = ParosJournal>) -> Self {
        let journals: Vec<ParosJournal> = (1..)
            .zip(journals)
            .map(|(number, journal)| journal.numbered(JournalRef(number)))
            .collect();
        assert!(!journals.is_empty(), "a run has a journal");
        Self {
            level: Level::default(),
            journals,
        }
    }

    /// Two journals with no planted break.
    #[must_use]
    pub fn two() -> Self {
        Self::new([ParosJournal::default(); 2])
    }

    /// A campaign of the journals at `level`: its workload drives and
    /// judges every one of them.
    #[must_use]
    pub fn campaign(self, level: Level) -> Campaign {
        let journals = self.journals.clone();
        Campaign::new(self, level).workload(move |_, level, tally| {
            let systems = journals
                .iter()
                .map(|journal| {
                    let mut journal = *journal;
                    journal.at_level(level);
                    Arc::new(journal) as Arc<dyn System>
                })
                .collect();
            Box::new(JournalWorkload::of_journals(systems, level, tally))
        })
    }

    /// The first journal: it draws the tasks for all of them.
    fn first(&self) -> &ParosJournal {
        &self.journals[0]
    }
}

#[async_trait]
impl Tasks for ParosJournals {
    fn groups(&self) -> Vec<Group> {
        Tasks::groups(self.first())
    }

    /// The first journal draws the tasks, and its quorum system, for all
    /// of them: every journal of the run has the same shape.
    fn draw(&self, ctx: &SimContext) -> Shape {
        let shape = self.first().draw(ctx);
        let quorum = quorum_of(ctx, self.first().journal());
        for journal in &self.journals[1..] {
            publish_quorum(ctx, journal.journal(), quorum);
        }
        shape
    }

    fn journals(&self) -> Vec<JournalRef> {
        self.journals.iter().map(System::journal).collect()
    }

    async fn run(
        &self,
        task: &Task,
        topology: &Topology,
        ctx: &SimContext,
        recorder: Recorder,
    ) -> Result<(), Stop> {
        let journal = self
            .journals
            .iter()
            .find(|journal| journal.journal() == recorder.journal())
            .expect("the runner starts the tasks of the journals of the run");
        journal.run(task, topology, ctx, recorder).await
    }
}

/// The processes that carry every journal, for a [`Campaign`]. The workload
/// of [`ParosJournals::campaign`] asks each journal itself about its pool,
/// its members and its writers; this value answers only for the machines. A
/// workload that drives one journal of the run is red
/// (`JournalWorkload` fails a run with a journal that it does not judge).
#[async_trait]
impl System for ParosJournals {
    fn name(&self) -> &'static str {
        "journals of paros-journal on the same machines"
    }

    fn journal(&self) -> JournalRef {
        self.first().journal()
    }

    fn survives_rot(&self) -> bool {
        self.first().survives_rot()
    }

    fn at_level(&mut self, level: Level) {
        self.level = level;
        for journal in &mut self.journals {
            journal.at_level(level);
        }
    }

    fn groups(&self) -> Vec<&'static str> {
        System::groups(self.first())
    }

    fn processes(&self, builder: SimulationBuilder) -> SimulationBuilder {
        let builder = runner::processes(builder, &Arc::new(self.clone()), self.level);
        nemeses(builder, self.level, &self.journals(), false)
    }

    async fn connect(&self, ctx: &SimContext) -> SimulationResult<Connection> {
        self.first().connect(ctx).await
    }
}
