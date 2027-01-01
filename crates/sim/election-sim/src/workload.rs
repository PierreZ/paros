//! The phases of a run. The members do the work in their own processes
//! ([`crate::candidate`]); the workload says when the faults stop, and its
//! end runs the judges.
//!
//! The seed draws the work of the run: some terms and some truncates. The faults
//! of the journal stop first, and the members go on for a while, and until that
//! work is done ([`journal_sim::workload::work`]). Then the quiet tail starts:
//! every candidate only leads when it has the turn. The tail waits until the journal
//! settled, as journal-sim does ([`journal_sim::end`]), and starts a new candidate. It ends
//! when the election and the journal are settled ([`crate::settled`]).

use std::time::Duration;

use async_trait::async_trait;
use journal_sim::end::journals::{Journal, OneWrite};
use journal_sim::end::{Budget, End, Left};
use journal_sim::event::{CallId, Registry as JournalRegistry};
use journal_sim::judge as below_judge;
use journal_sim::longest::{SETTLED, WHOLE_END};
use journal_sim::operation::{Block, Digest, LeaderUuid, Operation, Seq};
use journal_sim::system::{Connection, JournalClient, System};
use journal_sim::under_test::{JournalHandle, Opened, ParosJournal};
use journal_sim::workload::{
    Tally, record_drawn,
    work::{self, ATTACKS_FOR, until_done},
};
use moonpool_sim::{
    RandomProvider, SimContext, SimulationError, SimulationResult, TimeProvider, Workload, in_chaos,
};
use paros_client::election::command::{CandidateId, Command, RegisterSet, Session};
use paros_consensus::journal::Seq as JournalSeq;
use paros_journal::handle::CallError;
use paros_replicated_state_machine::record::Record;

use crate::candidate::{self, GROUP, Pace, call_timeout};
use crate::event::{Event, OLD_LEADER, Registry};
use crate::judge::{self, Run};
use crate::planted::Break;
use crate::register;
use crate::settled::Elected;
use crate::truth::Truth;
use crate::{CUT_UNDER_FAULTS, DONE_UNDER_FAULTS, WON_UNDER_FAULTS};

/// The time between two looks at the event stream in the quiet tail.
const POLL: Duration = Duration::from_millis(500);

/// The odds that a run starts with a small set of registers in force.
const SMALL: f64 = 0.4;

/// The size of that set: the least one that a leader writes.
const SMALL_SIZE: usize = 3;

/// The work of a run, drawn once for each seed.
#[derive(Clone, Copy, Debug)]
struct Work {
    /// How often a candidate wins the turn.
    terms: u64,
    /// How often the journal lets records go, after a checkpoint of a leader.
    cuts: u64,
}

impl Work {
    fn of(ctx: &SimContext) -> Self {
        let random = ctx.random();
        // One truncate at most: the records up to the next
        // checkpoint take about 30 s, and the quiet tail waits for two more.
        Self {
            terms: random.random_range(1..5u64),
            cuts: u64::from(random.random_bool(0.75)),
        }
    }

    /// What the members did not do so far, for a person.
    fn left(self, registry: &Registry) -> Vec<String> {
        let (won, cuts) = registry.done();
        [(won, self.terms, "terms"), (cuts, self.cuts, "truncates")]
            .into_iter()
            .filter(|(done, asked, _)| done < asked)
            .map(|(done, asked, name)| format!("{done} of {asked} {name}"))
            .collect()
    }
}

/// The workload of the election.
pub struct ElectionWorkload {
    journal: ParosJournal,
    planted: Option<Break>,
    tally: Tally,
    /// Why the run failed: the judges run all the same.
    early: Option<SimulationError>,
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
            early: None,
        }
    }

    /// The quiet tail, within the one budget of the end of the run. It ends when the
    /// election and the journal are settled.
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
            calls: 0,
        };
        let mut below = Journal::new(ctx, &self.journal, journal, &mut one);
        let steps = async {
            let left = Left::new(ctx, &budget);
            let mut end = End::new(ctx, &mut below, &budget);
            end.settle().await?;
            self.tally.since_last_fault(ctx, SETTLED);
            // A new candidate learns more from a journal that let records go.
            left.says("the journal", "it let no record go");
            let shorter = async {
                while registry.floor() == 0 {
                    let _ = ctx.time().sleep(POLL).await;
                }
                left.done("the journal");
                Ok(())
            };
            end.writes(&left, shorter).await?;
            let first = registry.floor();
            left.says("the new candidate", "it did not open the journal");
            let mut opened = None;
            let opens = async {
                opened = Some(self.journal.open(ctx, call_timeout(ctx)).await?);
                Ok(())
            };
            end.reads(&left, opens).await?;
            let opened = opened.expect("the work that opens the journal ended");
            let pace = Pace::of(ctx, opened.config.tunables.write_bytes).config;
            let mut elected = Elected::new(below, registry, pace.timeout);
            let mut end = End::new(ctx, &mut elected, &budget);
            let ends = async {
                left.says("the new candidate", "it did not learn who leads");
                let learned = |event: &Event| matches!(event, Event::Leader { member, .. } if *member == count);
                let learns = async {
                    while !registry.events().iter().any(learned) {
                        let _ = ctx.time().sleep(POLL).await;
                    }
                    registry.record(Event::NewCandidate { first });
                    Ok(())
                };
                end.reads(&left, learns).await?;
                end.settle().await
            };
            moonpool_sim::select! {
                ended = candidate::run(ctx, opened, self.planted, count) => ended,
                ended = ends => ended,
            }
        };
        moonpool_sim::select! {
            () = driver => Err(SimulationError::IoError(
                "the network runtime of the workload stopped".into(),
            )),
            ended = steps => ended,
        }
    }
}

/// The judges of the promises, the votes and the client table of the journal below: a
/// break there explains a red judge above it.
fn below_judges() -> Vec<Box<dyn below_judge::Judge>> {
    vec![
        Box::new(below_judge::votes::Votes::default()),
        Box::new(below_judge::once::Once::default()),
    ]
}

/// At times, a leader from before the run put a small set of registers in force, and the
/// others are back. The leaders of the run take them in.
///
/// It ends when the journal took both records: one that lands late would end the session of
/// a member.
///
/// # Errors
///
/// The journal refuses a record: it is empty, and each seed can write one of
/// [`candidate::RECORD_FLOOR`] bytes.
async fn small_set(
    ctx: &SimContext,
    journal: &JournalHandle,
    registry: &Registry,
) -> SimulationResult<()> {
    let random = ctx.random();
    let count = ctx.topology().ips_in_group(register::GROUP).len();
    if count <= SMALL_SIZE || !random.random_bool(SMALL) {
        return Ok(());
    }
    let mut places: Vec<u32> = (0..).take(count).collect();
    while places.len() > SMALL_SIZE {
        places.remove(random.random_range(0..places.len()));
    }
    let set = RegisterSet::new(places).expect("a set of three");
    registry.starts_small();
    let join = Command::Join {
        candidate: CandidateId(OLD_LEADER),
        sent: 0,
        data: registry.new_life().to_le_bytes().to_vec(),
    };
    // The journal is empty, so the join is its first record.
    let session = Session(JournalSeq(0));
    let refused = |error: CallError| {
        SimulationError::InvalidState(format!("the journal refused the small set: {error:?}"))
    };
    for command in [join, Command::Hand { session, set }] {
        let record = Record::Command(command.encode()).encode();
        let ticket = journal.append_ticket(vec![record]).map_err(refused)?;
        loop {
            match ticket.wait().await {
                Ok(_) => break,
                Err(CallError::Unknown) => {}
                Err(error) => return Err(refused(error)),
            }
        }
    }
    Ok(())
}

/// The write that the journal asks for while it settles ([`OneWrite`]): a
/// block of journal-sim. It is a foreign record for the election.
struct OneBlock<'a> {
    ctx: &'a SimContext,
    journal: &'a dyn JournalClient,
    /// The calls that it sent. It sends none again.
    calls: u64,
}

#[async_trait]
impl OneWrite for OneBlock<'_> {
    async fn try_write(&mut self, _end: Duration) {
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
        self.calls += 1;
        let call = CallId(self.calls);
        self.journal.call(call, &write).await;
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
        let Opened {
            handle,
            driver,
            config,
            ..
        } = self.journal.open(ctx, None).await?;
        let pace = Pace::of(ctx, config.tunables.write_bytes).config;
        let millis = |time: Duration| u64::try_from(time.as_millis()).unwrap_or(u64::MAX);
        let registry = Registry::of(ctx.state());
        let work = Work::of(ctx);
        // The members start after this. It is a part of the work: a journal that lost
        // its only batcher may take no record before the faults stop, and `until_done`
        // says when they did.
        let starts = async {
            // This break shows only when every register is in force at the start.
            if self.planted != Some(Break::NoNewSet) {
                small_set(ctx, &handle, &registry).await?;
            }
            registry.start(ctx.time().clone());
            registry.record(Event::Election {
                count: ctx.topology().ips_in_group(GROUP).len(),
                registers: ctx.topology().ips_in_group(register::GROUP).len(),
                lease: millis(pace.lease),
                timeout: millis(pace.timeout),
                checkpoint_every: pace.checkpoint_every,
                clock: ctx.clock_error().expect("the simulation runs"),
            });
            registry.ask(work.terms);
            std::future::pending::<SimulationResult<()>>().await
        };
        // Attacks for ever let no truncate land.
        let attacks = async {
            let mut under_faults = (0, 0);
            while in_chaos() {
                under_faults = registry.done();
                let _ = ctx.time().sleep(POLL).await;
            }
            let (won, cuts) = under_faults;
            for (count, kind) in [(won, WON_UNDER_FAULTS), (cuts, CUT_UNDER_FAULTS)] {
                if count > 0 {
                    registry.record(Event::Count(kind));
                }
            }
            let _ = ctx.time().sleep(ATTACKS_FOR).await;
            registry.record(Event::Finish);
            std::future::pending::<()>().await;
        };
        let done = moonpool_sim::select! {
            () = attacks => unreachable!("the attacks end no run"),
            refused = starts => Err(refused.expect_err("the start ends no run")),
            () = driver => Err(SimulationError::IoError(
                "the network runtime of the workload stopped".into(),
            )),
            done = until_done(ctx, &self.journal, || work.left(&registry)) => {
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
        registry.record(Event::Quiet);
        let ended = Box::pin(self.tail(ctx, &registry, count)).await;
        if ended.is_ok() {
            self.tally.since_last_fault(ctx, WHOLE_END);
        }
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
                Event::RegisterAway { is_gone, .. } => {
                    let kind = if *is_gone {
                        "register gone for good"
                    } else {
                        "register away"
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
        let mut red = judge::reds(Run {
            events: &events,
            records: &records,
            seen: &seen,
        });
        for (name, verdict) in below_judge::judge(below_judges(), &below.since(0)) {
            if let below_judge::Verdict::Red { at, why } = verdict {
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
