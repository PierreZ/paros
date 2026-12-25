//! The phases of a run. The members do the work in their own processes
//! ([`crate::candidate`]); the workload says when the faults stop, and its
//! end runs the judges.
//!
//! The faults of the journal stop first, and the members go on for a while.
//! Then the quiet tail starts: every candidate only leads when it has the
//! turn. The tail waits until the journal settled, as journal-sim does
//! ([`journal_sim::workload::settle`]), and starts a new candidate. It ends
//! when one leader stayed, the journal got shorter and no record is missing
//! below one that a read showed ([`judge::may_end`]), or at its last second.

use std::time::Duration;

use async_trait::async_trait;
use journal_sim::event::Registry as JournalRegistry;
use journal_sim::judge as below_judge;
use journal_sim::operation::{Block, Digest, LeaderUuid, Operation, Seq};
use journal_sim::system::{Connection, JournalClient, System};
use journal_sim::under_test::{Opened, ParosJournal};
use journal_sim::workload::{
    OneWrite, QUIET_FOR, RUN_FOR, Tail, Tally, record_drawn, record_quiet, settle,
};
use moonpool_sim::{
    RandomProvider, SimContext, SimulationError, SimulationResult, TimeProvider, Workload,
};

use crate::candidate::{self, GROUP, Pace, call_timeout};
use crate::event::{Event, Registry};
use crate::judge::{self, Run};
use crate::planted::Break;
use crate::truth::Truth;

/// The time between two looks at the event stream in the quiet tail.
const POLL: Duration = Duration::from_millis(500);

/// How long the members go on with their moves after the faults of the
/// journal stop. A journal under the highest fault levels answers few calls,
/// so the moves that need many of them happen here on every level. It is a
/// part of [`QUIET_FOR`]: the tail gets no more time for it.
const BUSY_FOR: Duration = Duration::from_secs(15);

/// How much longer than [`QUIET_FOR`] the quiet tail runs, so that the last
/// calls of a journal that did not settle end.
const LATE: Duration = Duration::from_secs(10);

/// The workload of the election.
pub struct ElectionWorkload {
    journal: ParosJournal,
    planted: Option<Break>,
    tally: Tally,
}

impl ElectionWorkload {
    /// A workload for members on `journal`. At the end of each seed it adds
    /// what the members did to `tally`.
    #[must_use]
    pub fn new(journal: ParosJournal, planted: Option<Break>, tally: Tally) -> Self {
        Self {
            journal,
            planted,
            tally,
        }
    }

    /// The quiet tail, until `end`. An error says why the journal did not
    /// settle; an election that does not settle is left to the judges.
    async fn tail(
        &self,
        ctx: &SimContext,
        registry: &Registry,
        count: usize,
        end: u64,
    ) -> SimulationResult<()> {
        let Connection { client, driver } = self.journal.connect(ctx).await?;
        let below = JournalRegistry::of(ctx.state(), self.journal.journal());
        let mut tail = Tail::default();
        let mut one = OneBlock {
            ctx,
            journal: client.as_ref(),
        };
        moonpool_sim::select! {
            () = driver => return Err(SimulationError::IoError(
                "the network runtime of the workload stopped".into(),
            )),
            settled = settle(
                ctx,
                &below,
                &self.journal,
                client.as_ref(),
                &mut one,
                &mut tail,
                end,
            ) => settled?,
        }
        // A new candidate learns more from a journal that let records go.
        while registry.floor() == 0 {
            let _ = ctx.time().sleep(POLL).await;
        }
        let first = registry.floor();
        let opened = self.journal.open(ctx, call_timeout(ctx)).await?;
        let ends = async {
            let learned =
                |event: &Event| matches!(event, Event::Leader { member, .. } if *member == count);
            while !registry.events().iter().any(learned) {
                let _ = ctx.time().sleep(POLL).await;
            }
            registry.record(Event::NewCandidate { first });
            loop {
                let (events, records) = (registry.events(), registry.records());
                let seen = registry.seen();
                let run = Run {
                    events: &events,
                    records: &records,
                    seen: &seen,
                };
                if judge::may_end(run) {
                    return;
                }
                let _ = ctx.time().sleep(POLL).await;
            }
        };
        moonpool_sim::select! {
            () = candidate::run(ctx, opened, self.planted, count) => {},
            () = ends => {},
        }
        Ok(())
    }
}

/// The time of the world, in milliseconds: a workload has no other clock.
fn now_ms(ctx: &SimContext) -> u64 {
    u64::try_from(ctx.time().now().as_millis()).unwrap_or(u64::MAX)
}

/// The write that the journal asks for while it settles ([`OneWrite`]): a
/// block of journal-sim. It is a foreign record for the election.
struct OneBlock<'a> {
    ctx: &'a SimContext,
    journal: &'a dyn JournalClient,
}

#[async_trait]
impl OneWrite for OneBlock<'_> {
    async fn try_write(&mut self, end: u64) {
        let timeout = Duration::from_millis(end.saturating_sub(now_ms(self.ctx)));
        let block = Block {
            n: 1,
            prev: Digest::EMPTY,
            nonce: self.ctx.random().random(),
            pad: 0,
        };
        let write = Operation::Write {
            leader: LeaderUuid(0),
            seq: Seq(0),
            blocks: vec![block],
        };
        self.journal.call(&write, timeout).await;
    }
}

#[async_trait]
impl Workload for ElectionWorkload {
    fn name(&self) -> &'static str {
        "election workload"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        record_drawn(ctx, &self.journal);
        // The first handle of a run declares the journal to the fault
        // engine, before the first fault.
        let Opened { driver, config, .. } = self.journal.open(ctx, None).await?;
        let pace = Pace::of(ctx, config.tunables.write_bytes).config;
        let millis = |time: Duration| u64::try_from(time.as_millis()).unwrap_or(u64::MAX);
        let registry = Registry::of(ctx.state());
        registry.start(ctx.time().clone());
        registry.record(Event::Election {
            count: ctx.topology().ips_in_group(GROUP).len(),
            lease: millis(pace.lease),
            timeout: millis(pace.timeout),
            checkpoint_every: pace.checkpoint_every,
        });
        moonpool_sim::select! {
            () = driver => Err(SimulationError::IoError(
                "the network runtime of the workload stopped".into(),
            )),
            _ = ctx.time().sleep(RUN_FOR) => Ok(()),
        }
    }

    async fn check(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let registry = Registry::of(ctx.state());
        let below = JournalRegistry::of(ctx.state(), self.journal.journal());
        record_quiet(ctx, &self.journal);
        let count = ctx.topology().ips_in_group(GROUP).len();
        let end = now_ms(ctx) + u64::try_from(QUIET_FOR.as_millis()).unwrap_or(u64::MAX);
        let _ = ctx.time().sleep(BUSY_FOR).await;
        registry.record(Event::Quiet);
        let ended = moonpool_sim::select! {
            ended = self.tail(ctx, &registry, count, end) => ended,
            // A settle that fails says why just after its end. The judges
            // `stays` and `short` say what the election did not do.
            _ = ctx.time().sleep(QUIET_FOR.saturating_sub(BUSY_FOR) + LATE) => Ok(()),
        };
        let (events, records) = (registry.events(), registry.records());
        let seen = registry.seen();
        for event in &events {
            match event {
                Event::Count(kind) => self.tally.count(kind, 1),
                Event::Won { .. } => self.tally.count("won", 1),
                Event::Resigned { turn, .. } => {
                    let kind = if turn.is_some() {
                        "leader resigned"
                    } else {
                        "resigned while it waited"
                    };
                    self.tally.count(kind, 1);
                }
                Event::Gone(_) => self.tally.count("gone for good", 1),
                _ => {}
            }
        }
        if let Ok(truth) = Truth::of(&records) {
            for (kind, count) in truth.counts {
                self.tally.count(kind, count);
            }
        }
        let boots = events
            .iter()
            .filter(|event| matches!(event, Event::Boot(_)))
            .count();
        let restarts = boots.saturating_sub(count) as u64;
        self.tally.count("candidate restarted", restarts);
        // The promises, the votes and the client table of the journal
        // below: a break there explains a red judge above it.
        let journal: Vec<Box<dyn below_judge::Judge>> = vec![
            Box::new(below_judge::votes::Votes::default()),
            Box::new(below_judge::once::Once::default()),
        ];
        let mut red = judge::reds(Run {
            events: &events,
            records: &records,
            seen: &seen,
        });
        for (name, verdict) in below_judge::judge(journal, &below.since(0)) {
            if let below_judge::Verdict::Red { at, why } = verdict {
                red.push(format!(
                    "judge {name} of the journal: red at event {at}: {why}"
                ));
            }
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
