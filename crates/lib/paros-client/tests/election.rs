//! The election on a journal in memory, on the clock of a simulation with no
//! fault: the promises of its calls that a program meets when it drops a
//! call, or when the journal is slow or away. The simulation `election-sim`
//! judges the rules of the election under faults.

use std::future::pending;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use async_trait::async_trait;
use futures::FutureExt;
use moonpool_sim::{
    SimContext, SimProviders, SimulationBuilder, SimulationResult, TimeProvider, Workload,
};
use paros_client::Election;
use paros_client::election::command::Command;
use paros_client::election::{Config, Lost};
use paros_consensus::Value;
use paros_consensus::journal::{JournalView, LeaderUuid, Seq, WriterMode};
use paros_journal_port::mem::MemJournal;
use paros_replicated_state_machine::journal::{CallError, Journal, Page, Written};
use paros_replicated_state_machine::record::Record;

/// The largest drift of the timer of moonpool.
const DRIFT: Duration = Duration::from_millis(150);

/// How the journal answers now.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    /// At once.
    Well,
    /// A write lands at once, and its answer takes this long.
    Slow(Duration),
    /// No write lands, and reads answer.
    ReadOnly,
    /// No call ever ends.
    Hangs,
    /// A truncate gets no answer, and does nothing.
    NoTruncate,
}

struct Inner {
    journal: MemJournal,
    mode: Mode,
    written: Vec<Value>,
}

/// A journal in memory that a test makes slow. Each clone is the same one.
#[derive(Clone)]
struct TestJournal {
    inner: Arc<Mutex<Inner>>,
    ctx: SimContext,
}

impl TestJournal {
    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().expect("no test panics with the lock")
    }

    fn set(&self, mode: Mode) {
        self.lock().mode = mode;
    }

    /// How many records of the journal are a `kind`.
    fn count(&self, kind: impl Fn(&Record) -> bool) -> usize {
        let inner = self.lock();
        let records = inner
            .written
            .iter()
            .filter_map(|bytes| Record::decode(bytes));
        records.filter(kind).count()
    }

    /// A candidate that `name` names.
    fn election(&self, name: &str) -> Election<SimProviders, Self> {
        let data = name.as_bytes().to_vec();
        Election::new(self.ctx.providers().clone(), self.clone(), data, config())
    }

    async fn sleep(&self, time: Duration) {
        self.ctx.time().sleep(time).await.expect("the run goes on");
    }

    /// Never ends while the journal hangs.
    async fn hangs(&self) {
        if self.lock().mode == Mode::Hangs {
            pending::<()>().await;
        }
    }

    /// The time since `start`.
    fn since(&self, start: Duration) -> Duration {
        self.ctx.time().now().saturating_sub(start)
    }

    /// The name of the leader, by the answer of a new program.
    async fn leader(&self) -> Option<String> {
        let leader = self.election("").leader().await.expect("an answer");
        leader.map(|leader| String::from_utf8(leader.data).expect("a name"))
    }
}

/// [`MemJournal`] answers at once.
fn now<T>(call: impl Future<Output = T>) -> T {
    call.now_or_never().expect("the journal answers at once")
}

impl Journal for TestJournal {
    async fn write(
        &self,
        leader: LeaderUuid,
        seq: Seq,
        records: Vec<Value>,
    ) -> Result<Written, CallError> {
        self.hangs().await;
        let mode = self.lock().mode;
        if mode == Mode::ReadOnly {
            return Err(CallError::Unknown);
        }
        let answer = {
            let mut inner = self.lock();
            inner.written.extend(records.iter().cloned());
            now(inner.journal.write(leader, seq, records))
        };
        if let Mode::Slow(time) = mode {
            self.sleep(time).await;
        }
        answer
    }

    async fn read(&self, from: Seq, max: usize) -> Result<Page, CallError> {
        self.hangs().await;
        now(self.lock().journal.read(from, max))
    }

    async fn set_leader(
        &self,
        new: LeaderUuid,
        old: Option<LeaderUuid>,
    ) -> Result<JournalView, CallError> {
        self.hangs().await;
        now(self.lock().journal.set_leader(new, old))
    }

    async fn truncate(
        &self,
        leader: LeaderUuid,
        up_to: Seq,
        seen: Seq,
    ) -> Result<JournalView, CallError> {
        self.hangs().await;
        if self.lock().mode == Mode::NoTruncate {
            return Err(CallError::Unknown);
        }
        now(self.lock().journal.truncate(leader, up_to, seen))
    }
}

fn config() -> Config {
    Config {
        poll: Duration::from_millis(50),
        heartbeat: Duration::from_millis(200),
        lease: Duration::from_secs(4),
        timeout: Duration::from_secs(5),
        checkpoint_every: 16,
        ..Config::DEFAULT
    }
}

type Scenario = fn(TestJournal) -> Pin<Box<dyn Future<Output = ()> + Send>>;

struct Run(Scenario);

#[async_trait]
impl Workload for Run {
    fn name(&self) -> &'static str {
        "scenario"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let inner = Inner {
            journal: MemJournal::new(WriterMode::Multi),
            mode: Mode::Well,
            written: Vec::new(),
        };
        let journal = TestJournal {
            inner: Arc::new(Mutex::new(inner)),
            ctx: ctx.clone(),
        };
        (self.0)(journal).await;
        Ok(())
    }
}

/// Runs `scenario` on the clock of a simulation.
#[track_caller]
fn run(scenario: Scenario) {
    let report = SimulationBuilder::new()
        .workload(Run(scenario))
        .set_iterations(1)
        .run()
        .expect("the simulation is configured");
    assert!(
        report.seeds_failing.is_empty(),
        "{:?}",
        report.failure_causes
    );
}

/// The case: the program drops `lead` after the join landed and before its
/// answer came. The candidate does not know its session.
#[test]
fn a_candidate_that_dropped_its_lead_gives_up_the_session_that_it_does_not_know() {
    run(|journal| {
        Box::pin(async move {
            let mut a = journal.election("a");
            journal.set(Mode::Slow(Duration::from_secs(1)));
            let time = journal.ctx.time();
            let led = time.timeout(Duration::from_millis(500), a.lead()).await;
            assert!(led.is_err(), "the answer of the join is on its way");
            journal.set(Mode::Well);
            assert_eq!(journal.leader().await.as_deref(), Some("a"));
            a.resign().await.expect("the journal answers");
            assert_eq!(journal.leader().await, None);
        })
    });
}

#[test]
fn a_candidate_with_no_session_resigns_with_no_write() {
    run(|journal| {
        Box::pin(async move {
            let mut a = journal.election("a");
            a.resign().await.expect("there is nothing to give up");
            assert_eq!(journal.count(|_| true), 0);
        })
    });
}

#[test]
fn the_lease_ends_before_the_resignation_is_on_its_way() {
    run(|journal| {
        Box::pin(async move {
            let mut a = journal.election("a");
            let term = a.lead().await.expect("nobody else leads");
            let lease = term.lease();
            assert!(lease.held());
            journal.set(Mode::Slow(Duration::from_secs(1)));
            let resigned = journal
                .ctx
                .time()
                .timeout(Duration::from_millis(10), term.resign())
                .await;
            assert!(resigned.is_err(), "the answer is on its way");
            assert!(!lease.held(), "the next one can lead already");
        })
    });
}

/// The turn is still with the candidate, but no renewal lands: nothing says
/// that it leads for some time more.
#[test]
fn lead_gives_no_term_whose_lease_is_over() {
    run(|journal| {
        Box::pin(async move {
            let mut a = journal.election("a");
            let number = a.lead().await.expect("nobody else leads").number();
            journal.set(Mode::ReadOnly);
            journal.sleep(config().lease + DRIFT).await;
            let time = journal.ctx.time();
            assert!(time.timeout(config().lease, a.lead()).await.is_err());
            // The session is still open, so the same term comes back.
            journal.set(Mode::Well);
            let term = a.lead().await.expect("the journal answers");
            assert_eq!(term.number(), number);
            assert!(term.lease().held());
        })
    });
}

#[test]
fn a_term_is_lost_at_the_end_of_its_lease_when_no_call_ends() {
    run(|journal| {
        Box::pin(async move {
            let mut a = journal.election("a");
            let mut term = a.lead().await.expect("nobody else leads");
            let lease = term.lease();
            journal.set(Mode::Hangs);
            let start = journal.ctx.time().now();
            assert_eq!(term.lost().await, Ok(Lost::Silent));
            assert!(journal.since(start) <= config().lease + DRIFT);
            assert!(!lease.held());
        })
    });
}

/// The worker of the first term may still run.
#[test]
fn the_lease_of_an_old_term_stays_over_when_the_same_term_comes_back() {
    run(|journal| {
        Box::pin(async move {
            let mut a = journal.election("a");
            let mut term = a.lead().await.expect("nobody else leads");
            let old = term.lease();
            journal.set(Mode::ReadOnly);
            assert_eq!(term.lost().await, Ok(Lost::Silent));
            journal.set(Mode::Well);
            let term = a.lead().await.expect("the journal answers");
            assert!(term.lease().held());
            assert!(!old.held());
        })
    });
}

#[test]
fn a_leader_whose_truncate_gets_no_answer_does_not_repeat_its_checkpoint() {
    run(|journal| {
        Box::pin(async move {
            journal.set(Mode::NoTruncate);
            let mut a = journal.election("a");
            let mut term = a.lead().await.expect("nobody else leads");
            let time = journal.ctx.time();
            let lost = time.timeout(Duration::from_secs(60), term.lost()).await;
            assert!(lost.is_err(), "the renewals land");
            let begins = journal.count(|record| matches!(record, Record::Begin { .. }));
            let records = journal.count(|_| true);
            assert!(begins >= 2, "{begins} checkpoints");
            assert!(begins <= records / 16, "{begins} for {records} records");
        })
    });
}

/// The join of a candidate that left lands late: its session ends after the
/// timeout.
#[test]
fn a_join_that_lands_after_its_candidate_left_holds_the_turn_for_a_timeout() {
    run(|journal| {
        Box::pin(async move {
            let candidate = paros_client::election::command::CandidateId(7);
            let data = b"gone".to_vec();
            let join = Record::Command(Command::Join { candidate, data }.encode()).encode();
            let written = journal.write(LeaderUuid::UNSET, Seq(0), vec![join]).await;
            written.expect("the journal answers");
            let start = journal.ctx.time().now();
            let mut b = journal.election("b");
            b.lead().await.expect("the journal answers");
            let took = journal.since(start);
            assert!(took + DRIFT >= config().timeout, "{took:?}");
            assert!(
                took <= config().timeout + Duration::from_secs(1),
                "{took:?}"
            );
        })
    });
}
