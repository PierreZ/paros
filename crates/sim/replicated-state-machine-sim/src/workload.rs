//! The phases of a run. The members do the work in their own processes
//! ([`crate::member`]); the workload says when the faults stop and what the
//! quiet tail asks, and its end runs the judges.
//!
//! The seed draws the work of the run, and the run does not end before the members did all of
//! it ([`journal_sim::workload::work`]). Work that is left when the faults of the
//! journal stop goes on without them.
//! The quiet tail then waits until the journal settled, as journal-sim does
//! ([`journal_sim::workload::settle`]). Each member in turn then takes the
//! writer (on a journal with one), applies one transfer, writes a checkpoint and truncates. Once
//! the journal settled again, nobody writes any more, and a new member
//! starts from the checkpoint at the floor. Every member must reach the end
//! that the new one read.

use std::time::Duration;

use async_trait::async_trait;
use journal_sim::event::Registry as JournalRegistry;
use journal_sim::judge;
use journal_sim::operation::{Answer, Block, Digest, LeaderUuid, Operation, Seq, Writers};
use journal_sim::system::{Connection, JournalClient, System};
use journal_sim::under_test::{Opened, ParosJournal};
use journal_sim::workload::{
    OneWrite, Tail, Tally, record_drawn, settle,
    work::{self, ATTACKS_FOR, until_done},
};
use moonpool_sim::{
    RandomProvider, SimContext, SimulationError, SimulationResult, TimeProvider, Workload, in_chaos,
};

use crate::DONE_UNDER_FAULTS;
use crate::event::{Event, Registry};
use crate::judge as judges;
use crate::line::Line;
use crate::member::{GROUP, Limits, Pace, Program, call_timeout};
use crate::planted::{Break, Planted};

/// The time between two looks at the event stream in the quiet tail.
const POLL: Duration = Duration::from_millis(200);

/// The far limit of the quiet tail of a run that did not end its work: the run
/// is red, and the judges say what else is wrong.
const TAIL_FOR: Duration = Duration::from_secs(105);

/// How much longer than its limit the quiet tail runs, so that the last
/// calls of a journal that did not settle end.
const LATE: Duration = Duration::from_secs(10);

/// The workload of the members.
pub struct MembersWorkload {
    journal: ParosJournal,
    writers: Writers,
    planted: Option<Break>,
    tally: Tally,
    /// Why the run failed: the judges run all the same.
    early: Option<SimulationError>,
}

impl MembersWorkload {
    /// A workload for members on `journal`, in the writer mode `writers`. At the
    /// end of each seed it adds
    /// what the members did to `tally`.
    #[must_use]
    pub fn new(
        journal: ParosJournal,
        writers: Writers,
        planted: Option<Break>,
        tally: Tally,
    ) -> Self {
        Self {
            journal,
            writers,
            planted,
            tally,
            early: None,
        }
    }

    /// The quiet tail, until `end`. An error says what did not end; a member
    /// that never ends its part is left to the judge `converge`.
    async fn tail(
        &self,
        ctx: &SimContext,
        registry: &Registry,
        count: usize,
        end: u64,
    ) -> SimulationResult<()> {
        let Connection { client, driver } = self.journal.connect(ctx).await?;
        let journal = async {
            let below = JournalRegistry::of(ctx.state(), self.journal.journal());
            let mut tail = Tail::default();
            let mut one = OneBlock {
                ctx,
                journal: client.as_ref(),
                writers: self.writers,
            };
            let system: &dyn System = &self.journal;
            settle(
                ctx,
                &below,
                system,
                client.as_ref(),
                &mut one,
                &mut tail,
                end,
            )
            .await?;
            for member in 0..count {
                registry.record(Event::Turn(member));
                while registry.phase().turn.is_some() {
                    let _ = ctx.time().sleep(POLL).await;
                }
            }
            while registry.phase().joining != 0 {
                let _ = ctx.time().sleep(POLL).await;
            }
            settle(
                ctx,
                &below,
                system,
                client.as_ref(),
                &mut one,
                &mut tail,
                end,
            )
            .await
        };
        moonpool_sim::select! {
            () = driver => return Err(SimulationError::IoError(
                "the network runtime of the workload stopped".into(),
            )),
            settled = journal => settled?,
        }
        self.new_member(ctx, registry, count).await
    }

    /// Starts the new member, and waits until every member reached the end
    /// of the journal that it read.
    async fn new_member(
        &self,
        ctx: &SimContext,
        registry: &Registry,
        count: usize,
    ) -> SimulationResult<()> {
        let Opened {
            handle,
            config,
            driver,
            ..
        } = self.journal.open(ctx, call_timeout(ctx)).await?;
        let limits = Limits {
            records: config.tunables.write_records,
            bytes: config.tunables.write_bytes,
        };
        let slowest_runs = Pace::of(ctx, self.writers, self.planted).slowest_runs;
        let journal = Planted::new(
            Line::new(handle, count, limits, slowest_runs, ctx),
            self.planted,
            count,
            ctx,
        );
        let mut program = Program::new(ctx, &journal, limits, self.writers, self.planted, count);
        let reads = async {
            while !program.sync().await {
                let _ = ctx.time().sleep(POLL).await;
            }
            if program.started_from_a_checkpoint() {
                registry.record(Event::Count("new member from a checkpoint"));
            }
            let tail = program.position();
            registry.record(Event::Tail(tail));
            program.end_at(tail);
            while judges::converge(&registry.events()).is_err() {
                let _ = ctx.time().sleep(POLL).await;
            }
        };
        moonpool_sim::select! {
            () = driver => Err(SimulationError::IoError(
                "the network runtime of the new member stopped".into(),
            )),
            () = reads => Ok(()),
        }
    }
}

/// The write that the journal asks for while it settles
/// ([`OneWrite`]): a block of journal-sim, under a new writer on a journal
/// with one. It is a
/// foreign record for the members.
struct OneBlock<'a> {
    ctx: &'a SimContext,
    journal: &'a dyn JournalClient,
    writers: Writers,
}

impl OneBlock<'_> {
    /// Writes one block at `seq` as `leader`.
    async fn write(&self, leader: LeaderUuid, seq: Seq, timeout: Duration) {
        let block = Block {
            n: seq.0 + 1,
            prev: Digest::EMPTY,
            nonce: self.ctx.random().random(),
            pad: 0,
        };
        let write = Operation::Write {
            leader,
            seq,
            blocks: vec![block],
        };
        self.journal.call(&write, timeout).await;
    }
}

#[async_trait]
impl OneWrite for OneBlock<'_> {
    async fn try_write(&mut self, end: u64) {
        let timeout = Duration::from_millis(end.saturating_sub(now_ms(self.ctx)));
        if self.writers == Writers::Many {
            // Zero is the unset uuid. The journal takes the write at its
            // end, whatever position it names.
            return self.write(LeaderUuid(0), Seq(0), timeout).await;
        }
        let new = LeaderUuid(self.ctx.random().random::<u128>().max(1));
        // The refusal names the writer, and the next call replaces it.
        let mut old = None;
        for _ in 0..2 {
            let lead = Operation::SetLeader {
                new: Some(new),
                old,
            };
            match self.journal.call(&lead, timeout).await {
                Answer::LeaderRefused(view) => old = view.leader,
                Answer::Leader(view) => {
                    return self.write(new, view.next_seq, timeout).await;
                }
                _ => return,
            }
        }
    }
}

/// The time now, in milliseconds of simulated time.
fn now_ms(ctx: &SimContext) -> u64 {
    u64::try_from(ctx.time().now().as_millis()).unwrap_or(u64::MAX)
}

#[async_trait]
impl Workload for MembersWorkload {
    fn name(&self) -> &'static str {
        "members workload"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        record_drawn(ctx, &self.journal);
        // The first handle of a run declares the journal to the fault
        // engine, before the first fault.
        let Opened { driver, .. } = self.journal.open(ctx, None).await?;
        let registry = Registry::of(ctx.state());
        registry.record(Event::Asked(
            Pace::of(ctx, self.writers, self.planted).work(ctx),
        ));
        // Members that take the writer from each other for ever never end
        // the work, so the attacks stop too.
        let attacks = async {
            while in_chaos() {
                let _ = ctx.time().sleep(POLL).await;
            }
            let _ = ctx.time().sleep(ATTACKS_FOR).await;
            registry.record(Event::Finish);
            std::future::pending::<()>().await;
        };
        let done = moonpool_sim::select! {
            () = attacks => unreachable!("the attacks end no run"),
            () = driver => Err(SimulationError::IoError(
                "the network runtime of the workload stopped".into(),
            )),
            done = until_done(ctx, &self.journal, || registry.phase().work.left()) => {
                done.map_err(|error| SimulationError::InvalidState(format!("judge work: {error}")))
            }
        };
        match done {
            Ok(true) => registry.record(Event::Count(DONE_UNDER_FAULTS)),
            Ok(false) => {}
            // `check` does not run after an error.
            Err(error) => self.early = Some(error),
        }
        Ok(())
    }

    async fn check(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let registry = Registry::of(ctx.state());
        let below = JournalRegistry::of(ctx.state(), self.journal.journal());
        work::quiet(ctx, &self.journal);
        let count = ctx.topology().ips_in_group(GROUP).len();
        registry.record(Event::Members(count));
        // The time that the work took after the faults counts for the tail too.
        // After a run that failed, the members still get their turns, so the
        // judges say more.
        let end = if self.early.is_some() {
            work::end_of(ctx, TAIL_FOR)
        } else {
            work::settled_by()
        };
        let left = Duration::from_millis(end).saturating_sub(ctx.time().now());
        registry.record(Event::Quiet);
        let ended = moonpool_sim::select! {
            ended = self.tail(ctx, &registry, count, end) => ended,
            // A settle that fails says why just after its end. The judge
            // `converge` names the member that is missing.
            _ = ctx.time().sleep(left + LATE) => Ok(()),
        };
        let events = registry.events();
        for event in &events {
            if let Event::Count(kind) = event {
                self.tally.count(kind, 1);
            }
        }
        let boots = events
            .iter()
            .filter(|event| matches!(event, Event::Boot(_)))
            .count();
        let ends = events
            .iter()
            .filter(|event| matches!(event, Event::Ends(_)))
            .count();
        // The boots left over are those after a fault of the process.
        self.tally.count("member stopped by itself", ends as u64);
        self.tally.count(
            "member restarted",
            boots.saturating_sub(count + ends) as u64,
        );
        // The promises, the votes, the stores and the client table of the
        // journal below: a break there explains a red judge above it.
        let journal: Vec<Box<dyn judge::Judge>> = vec![
            Box::new(judge::votes::Votes::default()),
            Box::new(judge::stores::Stores::default()),
            Box::new(judge::once::Once::default()),
        ];
        let mut red = judges::reds(&events);
        for (name, verdict) in judge::judge(journal, &below.since(0)) {
            if let judge::Verdict::Red { at, why } = verdict {
                red.push(format!(
                    "judge {name} of the journal: red at event {at}: {why}"
                ));
            }
        }
        if let Some(error) = self.early.take() {
            red.push(error.to_string());
        }
        if let Err(error) = ended {
            red.push(error.to_string());
        }
        if red.is_empty() {
            Ok(())
        } else {
            Err(SimulationError::InvalidState(red.join("; ")))
        }
    }
}
