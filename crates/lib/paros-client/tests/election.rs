//! The election on a journal in memory, on the clock of a simulation with no
//! fault: the promises of its calls that a program meets when it drops a
//! call, or when the journal is slow or away. The simulation `election-sim`
//! judges the rules of the election under faults.

use std::future::pending;
use std::pin::{Pin, pin};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use async_trait::async_trait;
use futures::FutureExt;
use futures::channel::mpsc::{UnboundedReceiver, unbounded};
use moonpool_sim::{
    SimContext, SimProviders, SimulationBuilder, SimulationResult, TimeProvider, Workload,
};
use paros_client::election::command::{CandidateId, Command};
use paros_client::election::{Config, Error, Lost, State};
use paros_client::{Election, Leader, Term};
use paros_consensus::Value;
use paros_consensus::journal::{JournalView, LeaderUuid, Seq};
use paros_journal_port::mem::MemJournal;
use paros_replicated_state_machine::journal::{CallError, Journal, Page, Written};
use paros_replicated_state_machine::record::Record;
use paros_replicated_state_machine::{Member, Tunables, WriterMode};

/// The largest drift of the timer of moonpool.
const DRIFT: Duration = Duration::from_millis(150);

/// How the journal answers now.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    /// At once.
    Well,
    /// A write lands at once, and its answer takes this long.
    Slow(Duration),
    /// A write lands at once, and its caller learns after this long that it
    /// has no answer.
    SlowAndLost(Duration),
    /// Each second write has no answer, and its caller learns that after this
    /// long. Each other call takes three quarters of it. A write lands at
    /// once.
    Crawls(Duration),
    /// No write lands, and reads answer.
    ReadOnly,
    /// No call ever ends.
    Hangs,
    /// A truncate gets no answer, and does nothing.
    NoTruncate,
    /// The journal refuses each write for good.
    Refuses,
    /// This many reads answer, and then none does.
    Reads(usize),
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

    /// Writes `command` beside every candidate.
    async fn command(&self, command: Command) {
        let record = Record::Command(command.encode()).encode();
        let written = self.write(LeaderUuid::UNSET, Seq(0), vec![record]).await;
        written.expect("the journal answers");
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

    /// How many commands of the journal are a `kind`.
    fn commands(&self, kind: impl Fn(&Command) -> bool) -> usize {
        self.count(|record| match record {
            Record::Command(bytes) => Command::decode(bytes).is_some_and(|c| kind(&c)),
            _ => false,
        })
    }

    fn joins(&self) -> usize {
        self.commands(|command| matches!(command, Command::Join { .. }))
    }

    /// A candidate that `name` names.
    fn election(&self, name: &str) -> Election<SimProviders, Self> {
        self.election_with(name, config())
    }

    fn election_with(&self, name: &str, config: Config) -> Election<SimProviders, Self> {
        let data = name.as_bytes().to_vec();
        Election::new(self.ctx.providers().clone(), self.clone(), data, config)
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
        // Each record of a checkpoint goes in a write of its own.
        if records.len() > 1 || mode == Mode::Refuses {
            return Err(CallError::TooLarge);
        }
        let (answer, lost) = {
            let mut inner = self.lock();
            inner.written.extend(records.iter().cloned());
            let lost = inner.written.len().is_multiple_of(2);
            (now(inner.journal.write(leader, seq, records)), lost)
        };
        match mode {
            Mode::Slow(time) => self.sleep(time).await,
            Mode::SlowAndLost(time) => {
                self.sleep(time).await;
                return Err(CallError::Unknown);
            }
            Mode::Crawls(call) => {
                self.sleep(if lost { call } else { call * 3 / 4 }).await;
                if lost {
                    return Err(CallError::Unknown);
                }
            }
            _ => {}
        }
        answer
    }

    async fn read(&self, from: Seq, max: usize) -> Result<Page, CallError> {
        self.hangs().await;
        let mode = self.lock().mode;
        if let Mode::Crawls(call) = mode {
            self.sleep(call * 3 / 4).await;
        }
        let mut inner = self.lock();
        if let Mode::Reads(left) = inner.mode {
            inner.mode = Mode::Reads(left.checked_sub(1).ok_or(CallError::Unknown)?);
        }
        now(inner.journal.read(from, max))
    }

    async fn set_leader(
        &self,
        new: Option<LeaderUuid>,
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
            journal: MemJournal::new(),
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
            let candidate = CandidateId(7);
            let data = b"gone".to_vec();
            journal.command(Command::Join { candidate, data }).await;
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

/// Ends the only session of the journal of `term`, as a candidate whose clock
/// runs fast does it.
fn expire(term: &Term<'_, SimProviders, TestJournal>) -> (CandidateId, Command) {
    let state = term.election().state().expect("a leader knows the state");
    let (session, row) = state.sessions().next().expect("the session of the leader");
    let last = row.last;
    (row.candidate, Command::Expire { session, last })
}

/// The work of the first term can still run and ask its lease.
#[test]
fn no_lease_of_a_session_outlives_its_resignation() {
    run(|journal| {
        Box::pin(async move {
            let mut a = journal.election("a");
            let old = a.lead().await.expect("nobody else leads").lease();
            let term = a.lead().await.expect("the turn is still here");
            assert!(old.held());
            term.resign().await.expect("the journal answers");
            assert!(!old.held());
        })
    });
}

#[test]
fn no_lease_of_a_session_outlives_its_end_by_another() {
    run(|journal| {
        Box::pin(async move {
            let mut a = journal.election("a");
            let old = a.lead().await.expect("nobody else leads").lease();
            let mut term = a.lead().await.expect("the turn is still here");
            journal.command(expire(&term).1).await;
            assert_eq!(term.lost().await, Ok(Lost::Ended));
            assert!(!old.held());
        })
    });
}

/// The case: a join with no answer lands after a later join of the same
/// candidate got its answer and its session ended.
#[test]
fn a_resignation_gives_up_a_session_that_an_older_join_opened() {
    run(|journal| {
        Box::pin(async move {
            let mut a = journal.election("a");
            let term = a.lead().await.expect("nobody else leads");
            let (candidate, expire) = expire(&term);
            journal.command(expire).await;
            let data = b"a".to_vec();
            journal.command(Command::Join { candidate, data }).await;
            term.resign().await.expect("the journal answers");
            assert_eq!(journal.leader().await, None);
        })
    });
}

/// The answer of a later join says nothing about the first one.
#[test]
fn a_resignation_reads_the_journal_while_a_join_has_no_answer() {
    run(|journal| {
        Box::pin(async move {
            let mut a = journal.election("a");
            journal.set(Mode::ReadOnly);
            let time = journal.ctx.time();
            let led = time.timeout(config().poll / 2, a.lead()).await;
            assert!(led.is_err(), "the join got no answer");
            journal.set(Mode::Well);
            let term = a.lead().await.expect("nobody else leads");
            let (candidate, expire) = expire(&term);
            journal.command(expire).await;
            assert_eq!(a.leader().await, Ok(None));
            // Now the first join lands.
            let data = b"a".to_vec();
            journal.command(Command::Join { candidate, data }).await;
            a.resign().await.expect("the journal answers");
            assert_eq!(journal.leader().await, None);
        })
    });
}

/// A round that writes a renewal and a checkpoint of three records starts
/// late in the lease. It takes longer than what is left then, and less than a
/// whole lease.
#[test]
fn a_slow_leader_ends_its_checkpoints() {
    run(|journal| {
        Box::pin(async move {
            let heartbeat = Duration::from_millis(2_500);
            let slow = Config {
                heartbeat,
                ..config()
            };
            let mut a = journal.election_with("a", slow);
            let mut term = a.lead().await.expect("nobody else leads");
            journal.set(Mode::Slow(slow.lease / 8));
            let time = journal.ctx.time();
            let lost = time.timeout(Duration::from_secs(300), term.lost()).await;
            assert!(lost.is_err(), "the renewals land");
            let begins = journal.count(|record| matches!(record, Record::Begin { .. }));
            let ends = journal.count(|record| matches!(record, Record::End { .. }));
            assert!(begins >= 2, "{begins} checkpoints");
            assert!(ends + 1 >= begins, "{ends} of {begins} checkpoints ended");
        })
    });
}

/// The fold of a candidate starts again from the checkpoint at the floor,
/// and the reads stop inside it. It knows no session then, and its own is
/// still open.
#[test]
fn a_candidate_inside_a_checkpoint_opens_no_session() {
    run(|journal| {
        Box::pin(async move {
            let member = Tunables {
                read_max: 1,
                ..Tunables::DEFAULT
            };
            let mut a = journal.election_with("a", Config { member, ..config() });
            let term = a.lead().await.expect("nobody else leads");
            let expire = expire(&term).1;
            // A record that does nothing puts the floor past the fold of `a`.
            let Command::Expire { session, .. } = expire else {
                unreachable!("{expire:?}");
            };
            journal.command(Command::Renew { session, number: 0 }).await;
            let many = WriterMode::Multi;
            let mut other = Member::new(journal.clone(), many, State::default(), member);
            other.checkpoint().await.expect("nobody else writes");
            other.truncate().await.expect("the journal answers");
            let mut inside = 0;
            for reads in [1, 2, 1, 1, 1] {
                journal.set(Mode::Reads(reads));
                let time = journal.ctx.time();
                let _ = time.timeout(config().poll, a.lead()).await;
                inside += usize::from(a.state().is_none());
            }
            assert!(inside > 0, "a read stops inside the checkpoint");
            journal.set(Mode::Well);
            a.lead().await.expect("the journal answers");
            assert_eq!(journal.joins(), 1);
        })
    });
}

#[test]
fn a_config_leaves_time_for_the_renewals() {
    let valid = config();
    assert!(valid.valid() && Config::DEFAULT.valid());
    // A leader renews once in this time, at worst.
    let heartbeat = valid.lease.saturating_sub(2 * valid.poll);
    assert!(!Config { heartbeat, ..valid }.valid());
    // A candidate that waits renews at half of the lease.
    let poll = Duration::from_millis(1_850);
    let heartbeat = Duration::from_millis(100);
    let timeout = valid.lease + Duration::from_millis(100);
    let slow = Config {
        poll,
        heartbeat,
        timeout,
        ..valid
    };
    assert!(!slow.valid());
    assert!(
        Config {
            timeout: 2 * valid.lease,
            ..slow
        }
        .valid()
    );
}

/// The lease follows the call timeout of the journal: a longer one needs a
/// longer lease.
#[test]
fn the_default_lease_outlives_the_calls_of_the_journal() {
    let config = Config::DEFAULT;
    let call = paros_journal::config::Tunables::DEFAULT.call_timeout;
    assert!(config.outlives(call));
    // The heartbeat of the leader does not make the lease longer.
    assert_eq!(
        Config::lease_for(config.poll, config.heartbeat, call),
        Config::lease_for(config.poll, Duration::ZERO, call)
    );
    assert!(!config.outlives(call + Duration::from_millis(1)));
    let lease = config.lease.mul_f64(0.999);
    assert!(!Config { lease, ..config }.outlives(call));
    // A heartbeat above the calls of one renewal moves the next one.
    let heartbeat = call * 3 / 2 + Duration::from_millis(1);
    assert!(
        !Config {
            heartbeat,
            ..config
        }
        .outlives(call)
    );
}

/// Every call is slow, and each second renewal has no answer. A leader keeps
/// its term for as long as it renews with the lease of the rule. It loses it
/// with a lease that is a little shorter, which leaves less than the pauses take.
#[test]
fn a_term_outlives_slow_calls_and_a_renewal_with_no_answer() {
    run(|journal| {
        Box::pin(async move {
            let call = Duration::from_secs(1);
            let Config {
                poll, heartbeat, ..
            } = config();
            let time = journal.ctx.time().clone();
            for (heartbeat, lease, keeps) in [
                (heartbeat, Config::lease_for(poll, heartbeat, call), true),
                (2 * call, Config::lease_for(poll, 2 * call, call), true),
                (
                    heartbeat,
                    Config::lease_for(poll, heartbeat, call)
                        .checked_sub(3 * poll)
                        .expect("the rule has four times `poll`"),
                    false,
                ),
            ] {
                let slow = Config {
                    heartbeat,
                    lease,
                    timeout: 2 * lease,
                    checkpoint_every: 1_000,
                    ..config()
                };
                let mut a = journal.election_with("a", slow);
                let mut term = a.lead().await.expect("nobody else leads");
                journal.set(Mode::Crawls(call));
                let lost = time.timeout(Duration::from_secs(300), term.lost()).await;
                if keeps {
                    assert!(lost.is_err(), "a lease of {lease:?}: {lost:?}");
                } else {
                    let silent = matches!(lost, Ok(Ok(Lost::Silent)));
                    assert!(silent, "a lease of {lease:?}: {lost:?}");
                }
                journal.set(Mode::Well);
                term.resign().await.expect("the journal answers");
            }
        })
    });
}

/// Nobody polled the first term to its end: `lead` alone sees the old lease.
#[test]
fn the_lease_of_a_dropped_term_stays_over_when_the_same_term_comes_back() {
    run(|journal| {
        Box::pin(async move {
            let mut a = journal.election("a");
            let old = a.lead().await.expect("nobody else leads").lease();
            journal.sleep(config().lease + DRIFT).await;
            assert!(!old.held());
            let term = a.lead().await.expect("the journal answers");
            assert!(term.lease().held());
            assert!(!old.held());
        })
    });
}

/// A renewal landed, and the program dropped the term before its answer came.
#[test]
fn a_question_does_not_renew_the_lease_of_a_dropped_term() {
    run(|journal| {
        Box::pin(async move {
            let heartbeat = config().lease / 2;
            let mut a = journal.election_with(
                "a",
                Config {
                    heartbeat,
                    ..config()
                },
            );
            let mut term = a.lead().await.expect("nobody else leads");
            let old = term.lease();
            journal.set(Mode::Slow(config().lease));
            let time = journal.ctx.time();
            let lost = time.timeout(config().lease * 3 / 4, term.lost()).await;
            assert!(lost.is_err(), "the answer of the renewal is on its way");
            journal.set(Mode::Well);
            journal.sleep(config().lease / 4 + DRIFT).await;
            assert!(!old.held());
            let leader = a.leader().await.expect("the journal answers");
            assert!(leader.is_some(), "the session is still open");
            assert!(!old.held());
        })
    });
}

#[test]
fn a_term_that_ends_with_an_error_has_no_lease() {
    run(|journal| {
        Box::pin(async move {
            let mut a = journal.election("a");
            let mut term = a.lead().await.expect("nobody else leads");
            let lease = term.lease();
            journal.set(Mode::Refuses);
            assert!(matches!(term.lost().await, Err(Error::Journal(_))));
            assert!(!lease.held());
        })
    });
}

/// The first `resign` looked before the join landed.
#[test]
fn a_second_resignation_looks_again_for_a_join_with_no_answer() {
    run(|journal| {
        Box::pin(async move {
            // One term, to know the name of the candidate.
            let mut a = journal.election("a");
            let term = a.lead().await.expect("nobody else leads");
            let (candidate, _) = expire(&term);
            term.resign().await.expect("the journal answers");
            journal.set(Mode::ReadOnly);
            let time = journal.ctx.time();
            let led = time.timeout(config().poll / 2, a.lead()).await;
            assert!(led.is_err(), "the join got no answer");
            journal.set(Mode::Well);
            a.resign().await.expect("the journal answers");
            let data = b"a".to_vec();
            journal.command(Command::Join { candidate, data }).await;
            assert_eq!(journal.leader().await.as_deref(), Some("a"));
            a.resign().await.expect("the journal answers");
            assert_eq!(journal.leader().await, None);
        })
    });
}

/// A new candidate does not know what its join did, and only the checkpoint at
/// the floor still shows the session.
#[test]
fn a_resignation_finds_its_session_in_a_checkpoint() {
    run(|journal| {
        Box::pin(async move {
            let member = Tunables {
                read_max: 1,
                ..Tunables::DEFAULT
            };
            let mut a = journal.election_with("a", Config { member, ..config() });
            journal.set(Mode::Slow(Duration::from_secs(1)));
            let time = journal.ctx.time();
            let led = time.timeout(Duration::from_millis(500), a.lead()).await;
            assert!(led.is_err(), "the answer of the join is on its way");
            journal.set(Mode::Well);
            let many = WriterMode::Multi;
            let mut other = Member::new(journal.clone(), many, State::default(), member);
            other.checkpoint().await.expect("nobody else writes");
            other.truncate().await.expect("the journal answers");
            a.resign().await.expect("the journal answers");
            assert_eq!(journal.leader().await, None);
        })
    });
}

/// The writes land and no read answers: a second join would be one more
/// record that every candidate must read.
#[test]
fn a_candidate_that_cannot_read_joins_once() {
    run(|journal| {
        Box::pin(async move {
            let mut a = journal.election("a");
            journal.set(Mode::Reads(0));
            let time = journal.ctx.time();
            let led = time.timeout(Duration::from_secs(2), a.lead()).await;
            assert!(led.is_err(), "nothing shows the turn");
            assert_eq!(journal.joins(), 1);
        })
    });
}

/// Its writes land, and would keep the turn that it cannot use.
#[test]
fn a_candidate_that_cannot_read_stops_its_renewals() {
    run(|journal| {
        Box::pin(async move {
            let lease = config().lease;
            let mut a = journal.election("a");
            a.lead().await.expect("nobody else leads");
            let time = journal.ctx.time();
            let renewals = || journal.commands(|c| matches!(c, Command::Renew { .. }));
            let before = renewals();
            journal.set(Mode::Reads(0));
            let led = time.timeout(lease + config().poll, a.lead()).await;
            assert!(led.is_err(), "nothing shows the turn");
            let stopped = renewals();
            assert!(stopped > before, "one read that fails is no reason to stop");
            let led = time.timeout(2 * lease, a.lead()).await;
            assert!(led.is_err(), "nothing shows the turn");
            assert_eq!(renewals(), stopped);
            journal.set(Mode::Well);
            a.lead().await.expect("the journal answers");
        })
    });
}

/// The turn comes to a candidate just before its next renewal.
#[test]
fn a_candidate_with_little_lease_left_renews_before_it_leads() {
    run(|journal| {
        Box::pin(async move {
            let lease = config().lease;
            let mut a = journal.election("a");
            let expire = expire(&a.lead().await.expect("nobody else leads")).1;
            let mut b = journal.election("b");
            let time = journal.ctx.time();
            let led = time.timeout(lease * 3 / 8, b.lead()).await;
            assert!(led.is_err(), "a leads");
            journal.command(expire).await;
            journal.set(Mode::ReadOnly);
            journal.sleep(lease / 4).await;
            let led = time.timeout(lease / 8, b.lead()).await;
            assert!(led.is_err(), "b has the turn, and little of its lease");
            journal.set(Mode::Well);
            let term = b.lead().await.expect("the journal answers");
            assert!(term.lease().left() >= lease / 2);
        })
    });
}

/// The turn comes to a candidate on a journal in `mode`. It leads after
/// `most` renewals, with less than half of its lease left.
async fn leads_on_a_slow_journal(journal: TestJournal, mode: Mode, most: usize) {
    let lease = config().lease;
    let mut a = journal.election("a");
    let expire = expire(&a.lead().await.expect("nobody else leads")).1;
    let mut b = journal.election("b");
    let time = journal.ctx.time();
    let led = time.timeout(lease / 8, b.lead()).await;
    assert!(led.is_err(), "a leads");
    journal.command(expire).await;
    let renewals = || journal.commands(|c| matches!(c, Command::Renew { .. }));
    let before = renewals();
    journal.set(mode);
    let led = time.timeout(2 * lease, b.lead()).await;
    let term = led.expect("a slow journal is no reason to wait for ever");
    assert_eq!(renewals() - before, most);
    let left = term.expect("the journal answers").lease().left();
    assert!(!left.is_zero() && left < lease / 2, "{left:?}");
}

#[test]
fn a_candidate_on_a_slow_journal_leads_after_one_renewal() {
    run(|journal| {
        let slow = Mode::Slow(config().lease * 5 / 8);
        Box::pin(leads_on_a_slow_journal(journal, slow, 1))
    });
}

/// Only the read of the next round shows that the renewal landed, and that
/// round sends another one.
#[test]
fn a_renewal_that_a_later_round_shows_is_enough_to_lead() {
    run(|journal| {
        let slow = Mode::SlowAndLost(config().lease * 7 / 16);
        Box::pin(leads_on_a_slow_journal(journal, slow, 2))
    });
}

/// Each call has the time for one write, and not for two.
#[test]
fn a_candidate_that_repeats_a_short_call_leads_on_a_slow_journal() {
    run(|journal| {
        Box::pin(async move {
            let write = config().lease * 5 / 8;
            journal.set(Mode::Slow(write));
            let mut a = journal.election("a");
            let time = journal.ctx.time();
            let mut leads = false;
            for _ in 0..4 {
                let led = time.timeout(write + 2 * DRIFT, a.lead()).await;
                leads |= led.is_ok();
            }
            assert!(leads, "nobody else is there");
        })
    });
}

/// Only the leader needs a fresh lease.
#[test]
fn a_candidate_that_waits_renews_less_often_than_the_leader() {
    run(|journal| {
        Box::pin(async move {
            let mut a = journal.election("a");
            a.lead().await.expect("nobody else leads");
            let mut b = journal.election("b");
            let time = journal.ctx.time();
            let led = time.timeout(config().poll / 2, b.lead()).await;
            assert!(led.is_err(), "a leads");
            assert_eq!(journal.joins(), 2);
            let renewals = || journal.commands(|c| matches!(c, Command::Renew { .. }));
            let before = renewals();
            let led = time.timeout(config().lease, b.lead()).await;
            assert!(led.is_err(), "a leads");
            let renewed = renewals() - before;
            assert!((1..=2).contains(&renewed), "{renewed} renewals in a lease");
        })
    });
}

/// The names in the messages that `told` holds: `None` for no leader.
fn heard(told: &mut UnboundedReceiver<Option<Leader>>) -> Vec<Option<String>> {
    let all = std::iter::from_fn(|| told.try_recv().ok());
    all.map(|leader| leader.map(|leader| String::from_utf8(leader.data).expect("a name")))
        .collect()
}

/// The case: each write takes longer than the time between two reads. The
/// candidate must join, wait and win, and its program hears of each leader
/// meanwhile.
#[test]
fn a_program_hears_of_each_leader_on_a_slow_journal() {
    run(|journal| {
        Box::pin(async move {
            let mut a = journal.election("a");
            let mut b = journal.election("b");
            let (tell, mut told) = unbounded();
            b.tell(tell);
            let term = a.lead().await.expect("nobody else leads");
            journal.set(Mode::Slow(Duration::from_secs(1)));
            let time = journal.ctx.time();
            {
                let mut waits = pin!(b.lead());
                assert!(
                    time.timeout(Duration::from_secs(3), waits.as_mut())
                        .await
                        .is_err()
                );
                assert_eq!(heard(&mut told), [Some("a".to_owned())]);
                term.resign().await.expect("the journal answers");
                let led = time.timeout(Duration::from_secs(5), waits).await;
                assert!(led.is_ok(), "the candidate goes on");
                assert_eq!(heard(&mut told), [Some("b".to_owned())]);
            }
            b.resign().await.expect("the journal answers");
            assert_eq!(heard(&mut told), [None]);
            // A read that shows no change tells nothing.
            assert_eq!(b.leader().await, Ok(None));
            assert_eq!(heard(&mut told), []);
        })
    });
}

#[test]
fn a_lease_names_the_last_renewal_that_landed() {
    run(|journal| {
        Box::pin(async move {
            let mut a = journal.election("a");
            let mut term = a.lead().await.expect("nobody else leads");
            let lease = term.lease();
            let time = journal.ctx.time().clone();
            let won = time.timer();
            assert!(lease.sent() <= won);
            assert!(
                time.timeout(Duration::from_secs(1), term.lost())
                    .await
                    .is_err()
            );
            assert!(lease.sent() > won, "a renewal landed");
            // Renewals that do not land say nothing.
            journal.set(Mode::ReadOnly);
            let last = lease.sent();
            assert!(
                time.timeout(Duration::from_secs(1), term.lost())
                    .await
                    .is_err()
            );
            assert_eq!(lease.sent(), last);
            assert!(lease.held());
        })
    });
}
