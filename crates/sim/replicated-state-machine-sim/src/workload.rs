//! The phases of a run. The members do the work in their own processes
//! ([`crate::member`]); the workload says when the faults stop and what the
//! quiet tail asks, and its end runs the judges.
//!
//! The seed draws the work of the run, and the run does not end before the members did all of
//! it ([`journal_sim::workload::work`]). Work that is left when the faults of the
//! journal stop goes on without them.
//! The quiet tail then waits until the journal settled, as journal-sim does
//! ([`journal_sim::end`]). Each member in turn then takes the
//! writer (on a journal with one), applies one transfer, writes a checkpoint and truncates. Once
//! the journal settled again, nobody writes any more, and a new member
//! starts from the checkpoint at the floor. Every member must reach the end
//! that the new one read.

use std::pin::pin;
use std::time::Duration;

use async_trait::async_trait;
use futures::FutureExt;
use futures::future::FusedFuture;
use journal_sim::end::journals::{Journal, OneWrite};
use journal_sim::end::{Budget, During, End, Left, Open, Settled};
use journal_sim::event::{CallId, Registry as JournalRegistry};
use journal_sim::judge;
use journal_sim::longest::{SETTLED, WHOLE_END};
use journal_sim::operation::{Answer, Block, Digest, LeaderUuid, Operation, Seq, Writers};
use journal_sim::system::{Connection, JournalClient, System};
use journal_sim::under_test::{Opened, ParosJournal};
use journal_sim::workload::{
    Tally, record_drawn,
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

    /// The quiet tail, within the one budget of the end of the run. It ends with a
    /// journal that is settled.
    async fn tail(
        &self,
        ctx: &SimContext,
        registry: &Registry,
        count: usize,
    ) -> SimulationResult<()> {
        let budget = Budget::from_last_fault(ctx);
        let Connection { client, driver } = self.journal.connect(ctx).await?;
        let journal = client.as_ref();
        let mut one = OneBlock {
            ctx,
            journal,
            writers: self.writers,
            calls: 0,
        };
        let below = Journal::new(ctx, &self.journal, journal, &mut one, below_judges());
        let mut settled = Members {
            journal: below,
            registry,
            red: Ok(()),
        };
        let mut end = End::new(ctx, &mut settled, &budget);
        let left = Left::new(ctx, &budget);
        let mut last = pin!(self.new_member(ctx, registry, count, &left).fuse());
        let steps = async {
            let ended = async {
                end.settle().await?;
                self.tally.since_last_fault(ctx, SETTLED);
                end.writes(&left, turns(ctx, registry, count, &left))
                    .await?;
                end.settle().await?;
                end.reads(&left, last.as_mut()).await?;
                end.settle().await
            }
            .await;
            if ended.is_err() && !last.is_terminated() {
                // The run is red. The new member still reads the journal in the time that is
                // left, so that the judge `once` gets the last state of each member.
                let left = budget.end().saturating_sub(ctx.time().now());
                moonpool_sim::select! {
                    _ = last => {}
                    _ = ctx.time().sleep(left) => {}
                }
            }
            ended
        };
        moonpool_sim::select! {
            () = driver => Err(SimulationError::IoError(
                "the network runtime of the workload stopped".into(),
            )),
            ended = steps => ended,
        }
    }

    /// Starts the new member, and waits until every member reached the end
    /// of the journal that it read.
    async fn new_member(
        &self,
        ctx: &SimContext,
        registry: &Registry,
        count: usize,
        left: &Left<'_>,
    ) -> SimulationResult<()> {
        left.says("the new member", "it did not read the journal");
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
            while let Err(open) = judges::converge(&registry.events()) {
                left.says("the new member", open);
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

/// Gives each member its turn, and waits until no member joins.
async fn turns(
    ctx: &SimContext,
    registry: &Registry,
    count: usize,
    left: &Left<'_>,
) -> SimulationResult<()> {
    for member in 0..count {
        left.says("the turns", format!("member {member} did not end its turn"));
        registry.record(Event::Turn(member));
        while registry.phase().turn.is_some() {
            let _ = ctx.time().sleep(POLL).await;
        }
    }
    left.says("the turns", "a member still joins");
    while registry.phase().joining != 0 {
        let _ = ctx.time().sleep(POLL).await;
    }
    left.done("the turns");
    Ok(())
}

/// The journal of a run, and the judges of the safety of its members.
struct Members<'a> {
    journal: Journal<'a>,
    registry: &'a Registry,
    red: Result<(), String>,
}

#[async_trait]
impl Settled for Members<'_> {
    async fn look(&mut self, ctx: &SimContext, during: During) -> Vec<Open> {
        self.red = judges::broken(&self.registry.events());
        self.journal.look(ctx, during).await
    }

    fn broken(&self) -> Result<(), String> {
        self.journal.broken()?;
        self.red.clone()
    }

    fn pace(&self) -> Duration {
        self.journal.pace()
    }

    async fn help(&mut self, ctx: &SimContext, end: Duration) {
        self.journal.help(ctx, end).await;
    }

    async fn rest(&mut self, ctx: &SimContext, time: Duration, during: During) {
        self.journal.rest(ctx, time, during).await;
    }
}

/// The judges of the promises, the votes, the stores and the client table of the journal
/// below: a break there explains a red judge above it.
fn below_judges() -> Vec<Box<dyn judge::Judge>> {
    vec![
        Box::new(judge::votes::Votes::default()),
        Box::new(judge::stores::Stores::default()),
        Box::new(judge::once::Once::default()),
    ]
}

/// The write that the journal asks for while it settles
/// ([`OneWrite`]): a block of journal-sim, under a new writer on a journal
/// with one. It is a
/// foreign record for the members.
struct OneBlock<'a> {
    ctx: &'a SimContext,
    journal: &'a dyn JournalClient,
    writers: Writers,
    /// The calls that it sent. It sends none again.
    calls: u64,
}

impl OneBlock<'_> {
    async fn call(&mut self, op: &Operation) -> Answer {
        self.calls += 1;
        self.journal.call(CallId(self.calls), op).await
    }

    /// Writes one block at `seq` as `leader`.
    async fn write(&mut self, leader: LeaderUuid, seq: Seq) {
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
        self.call(&write).await;
    }
}

#[async_trait]
impl OneWrite for OneBlock<'_> {
    async fn try_write(&mut self, end: Duration) {
        if self.writers == Writers::Many {
            // Zero is the unset uuid. The journal takes the write at its
            // end, whatever position it names.
            return self.write(LeaderUuid(0), Seq(0)).await;
        }
        let new = LeaderUuid(self.ctx.random().random::<u128>().max(1));
        // The refusal names the writer, and the next call replaces it.
        let mut old = None;
        for _ in 0..2 {
            if self.ctx.time().now() >= end {
                return;
            }
            let lead = Operation::SetLeader {
                new: Some(new),
                old,
            };
            match self.call(&lead).await {
                Answer::LeaderRefused(view) => old = view.leader,
                Answer::Leader(view) => {
                    return self.write(new, view.next_seq).await;
                }
                _ => return,
            }
        }
    }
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
        registry.record(Event::Quiet);
        let ended = self.tail(ctx, &registry, count).await;
        if ended.is_ok() {
            self.tally.since_last_fault(ctx, WHOLE_END);
        }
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
        let mut red = judges::reds(&events);
        for (name, verdict) in judge::judge(below_judges(), &below.since(0)) {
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
