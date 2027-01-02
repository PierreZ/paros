//! The election on a journal and registers in memory, on the clock of a simulation with no
//! fault: the promises of its calls that a program meets when it drops a
//! call, or when the journal is slow or away. The simulation `election-sim`
//! judges the rules of the election under faults.

use std::collections::BTreeSet;
use std::future::pending;
use std::pin::{Pin, pin};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use async_trait::async_trait;
use futures::FutureExt;
use futures::channel::mpsc::{UnboundedReceiver, unbounded};
use futures::future::{join, select};
use moonpool_sim::{
    SimContext, SimProviders, SimulationBuilder, SimulationResult, TimeProvider, Workload,
};
use paros_client::election::command::{CandidateId, Command, Session};
use paros_client::election::register::Register;
use paros_client::election::{Config, Error, Lost, Registers, State};
use paros_client::{CellId, Election, Leader, Term};
use paros_consensus::Value;
use paros_consensus::journal::{JournalView, LeaderUuid, Seq};
use paros_journal_port::mem::MemJournal;
use paros_protocol::{BeatReply, BeatRequest, SessionBeat, ToCell};
use paros_replicated_state_machine::journal::{CallError, Journal, Page, Written};
use paros_replicated_state_machine::record::Record;
use paros_replicated_state_machine::{Member, Tunables, WriterMode};

const CELL: CellId = CellId(1);

/// The time of a candidate that starts to send its join: the registers answer it
/// first.
const JOINS: Duration = Duration::from_millis(150);

/// How the journal answers now.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    /// At once.
    Well,
    /// A write lands at once, and its answer takes this long.
    Slow(Duration),
    /// A write answers at once, and each read takes this long.
    SlowReads(Duration),
    /// Each second read has no answer, and its caller learns that after this
    /// long. Each other read takes three quarters of it.
    Crawls(Duration),
    /// No write lands, and reads answer.
    ReadOnly,
    /// No call of the journal ever ends.
    Hangs,
    /// A truncate gets no answer, and does nothing.
    NoTruncate,
    /// The journal refuses each write for good.
    Refuses,
    /// This many reads answer, and then none does.
    Reads(usize),
}

/// How the registers answer now.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Line {
    /// At once.
    Well,
    /// Not at all.
    Cut,
    /// Each call takes this long, and gets its answer.
    Slow(Duration),
    /// Each second call of a register gets no answer, and its caller learns that
    /// after this long. Each other call takes three quarters of it.
    Crawls(Duration),
}

struct Inner {
    journal: MemJournal,
    mode: Mode,
    written: Vec<Value>,
    line: Line,
    registers: Vec<Register>,
    /// The calls that each register got, and how many calls had a beat.
    calls: Vec<usize>,
    beats: usize,
    /// The registers that answer nothing.
    gone: BTreeSet<usize>,
    /// The reads of [`Mode::Crawls`].
    reads: usize,
}

/// A journal and three registers in memory that a test makes slow. Each clone is
/// the same one.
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

    fn line(&self, line: Line) {
        self.lock().line = line;
    }

    /// How many beats the candidates sent.
    fn beats(&self) -> usize {
        self.lock().beats
    }

    /// Writes `command` beside every candidate, at once.
    fn command(&self, command: &Command) {
        let records = vec![Record::Command(command.encode()).encode()];
        let mut inner = self.lock();
        inner.written.extend(records.iter().cloned());
        now(inner.journal.write(LeaderUuid::UNSET, Seq(0), records)).expect("the journal answers");
    }

    /// Writes a record that does nothing.
    fn nothing(&self) {
        let session = Session(Seq(u64::MAX));
        self.command(&Command::Resign { session });
    }

    /// Writes a record that does nothing each 200 ms.
    async fn grows(&self) {
        loop {
            self.nothing();
            self.sleep(Duration::from_millis(200)).await;
        }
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
    fn election(&self, name: &str) -> Election<SimProviders, Self, Self> {
        self.election_with(name, config())
    }

    fn election_with(&self, name: &str, config: Config) -> Election<SimProviders, Self, Self> {
        let data = name.as_bytes().to_vec();
        Election::new(
            self.ctx.providers().clone(),
            self.clone(),
            self.clone(),
            data,
            config,
        )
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

    /// The longest time that `time` takes on a clock of this run.
    fn longest(&self, time: Duration) -> Duration {
        let clock = self.ctx.clock_error().expect("the run goes on");
        *clock.world(time).end()
    }

    /// The shortest time that `time` takes on a clock of this run.
    fn shortest(&self, time: Duration) -> Duration {
        let clock = self.ctx.clock_error().expect("the run goes on");
        *clock.world(time).start()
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

impl Registers for TestJournal {
    fn count(&self) -> usize {
        self.lock().registers.len()
    }

    async fn beat(&self, register: usize, request: BeatRequest) -> Option<BeatReply> {
        let (line, is_lost, reply) = {
            let mut inner = self.lock();
            inner.beats += usize::from(request.beat.is_some());
            inner.calls[register] += 1;
            let is_lost = inner.calls[register].is_multiple_of(2);
            let is_there = inner.line != Line::Cut && !inner.gone.contains(&register);
            let reply = is_there.then(|| {
                let request = request.to_cell(CELL.0);
                inner.registers[register].answer(Some(CELL), &request)
            });
            (inner.line, is_lost, reply)
        };
        if let Line::Slow(call) = line {
            self.sleep(call).await;
        }
        if let Line::Crawls(call) = line {
            self.sleep(if is_lost { call } else { call * 3 / 4 }).await;
            return reply.filter(|_| !is_lost);
        }
        reply
    }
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
        let mode = self.lock().mode;
        match mode {
            Mode::SlowReads(time) => self.sleep(time).await,
            Mode::Crawls(call) => {
                let is_lost = {
                    let mut inner = self.lock();
                    inner.reads += 1;
                    inner.reads.is_multiple_of(2)
                };
                self.sleep(if is_lost { call } else { call * 3 / 4 }).await;
                if is_lost {
                    return Err(CallError::Unknown);
                }
            }
            _ => {}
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
            line: Line::Well,
            registers: (1..=3).map(Register::new).collect(),
            calls: vec![0; 3],
            beats: 0,
            gone: BTreeSet::new(),
            reads: 0,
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

/// The turn is still with the candidate, but no read shows it: nothing says that
/// it leads for some time more.
#[test]
fn lead_gives_no_term_whose_lease_is_over() {
    run(|journal| {
        Box::pin(async move {
            let mut a = journal.election("a");
            let mut term = a.lead().await.expect("nobody else leads");
            let number = term.number();
            journal.set(Mode::Reads(0));
            assert_eq!(term.lost().await, Ok(Lost::Silent));
            let time = journal.ctx.time();
            assert!(time.timeout(config().lease / 2, a.lead()).await.is_err());
            // The beats went on for a while, so the same term comes back.
            journal.set(Mode::Well);
            let term = a.lead().await.expect("the journal answers");
            assert_eq!(term.number(), number);
            assert!(term.lease().held());
        })
    });
}

/// The registers forget nothing here, and the journal shows the turn all the time.
#[test]
fn a_leader_that_no_register_answers_gives_its_session_up() {
    run(|journal| {
        Box::pin(async move {
            let mut a = journal.election("a");
            let mut term = a.lead().await.expect("nobody else leads");
            let (number, lease) = (term.number(), term.lease());
            journal.line(Line::Cut);
            let start = journal.ctx.time().now();
            assert_eq!(term.lost().await, Ok(Lost::Silent));
            assert!(journal.since(start) <= journal.longest(config().lease));
            let time = journal.ctx.time();
            assert!(time.timeout(config().lease, a.lead()).await.is_err());
            assert_eq!(journal.leader().await, None, "a lapse is final");
            assert_eq!(journal.joins(), 1, "a session would lapse again");
            journal.line(Line::Well);
            assert!(a.lead().await.expect("the registers answer").number() > number);
            assert!(!lease.held());
        })
    });
}

/// One register of three is enough for nothing, and two are enough for all.
#[test]
fn a_leader_goes_on_without_one_register() {
    run(|journal| {
        Box::pin(async move {
            let mut a = journal.election("a");
            let mut term = a.lead().await.expect("nobody else leads");
            // A machine with no plan answers that it holds no register.
            let cell = Some(CELL);
            let none = journal.lock().registers[0].answer(cell, &BeatRequest::default());
            assert_ne!(none.status(), paros_protocol::Status::Done);
            let time = journal.ctx.time();
            let restarts = async {
                let mut birth = 10;
                loop {
                    birth += 1;
                    journal.lock().registers[0] = Register::new(birth);
                    journal.sleep(Duration::from_millis(300)).await;
                }
            };
            let lost = select(Box::pin(term.lost()), Box::pin(restarts));
            let lost = time.timeout(4 * config().timeout, lost).await;
            assert!(lost.is_err(), "a majority keeps the session");
        })
    });
}

/// A leader and a candidate that waits: no record says that they live.
#[test]
fn an_election_where_nothing_happens_writes_nothing() {
    run(|journal| {
        Box::pin(async move {
            let (mut a, mut b) = (journal.election("a"), journal.election("b"));
            let mut term = a.lead().await.expect("nobody else leads");
            let both = select(Box::pin(term.lost()), Box::pin(b.lead()));
            let time = journal.ctx.time();
            assert!(time.timeout(10 * config().timeout, both).await.is_err());
            assert_eq!(journal.count(|_| true), 2, "the two joins");
            assert!(journal.beats() > 100);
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
            assert!(journal.since(start) <= journal.longest(config().lease));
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
            let (number, old) = (term.number(), term.lease());
            journal.set(Mode::Reads(0));
            assert_eq!(term.lost().await, Ok(Lost::Silent));
            journal.set(Mode::Well);
            let term = a.lead().await.expect("the journal answers");
            assert_eq!(term.number(), number);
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
            let lost = select(Box::pin(term.lost()), Box::pin(journal.grows()));
            let lost = time.timeout(Duration::from_secs(60), lost).await;
            assert!(lost.is_err(), "the reads and the registers answer");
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
            journal.command(&Command::Join {
                candidate,
                sent: 0,
                data,
            });
            let start = journal.ctx.time().now();
            let mut b = journal.election("b");
            b.lead().await.expect("the journal answers");
            let took = journal.since(start);
            assert!(took >= journal.shortest(config().timeout), "{took:?}");
            assert!(
                took <= config().timeout + Duration::from_secs(1),
                "{took:?}"
            );
        })
    });
}

/// Ends the only session of the journal of `term`, as a candidate whose clock
/// runs fast does it.
fn expire(term: &Term<'_, SimProviders, TestJournal, TestJournal>) -> (CandidateId, Command) {
    let state = term.election().state().expect("a leader knows the state");
    let (session, row) = state.sessions().next().expect("the session of the leader");
    let by = CandidateId(0);
    (row.candidate, Command::Expire { session, by })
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
            journal.command(&expire(&term).1);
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
            journal.command(&expire);
            let data = b"a".to_vec();
            journal.command(&Command::Join {
                candidate,
                sent: 0,
                data,
            });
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
            let led = time.timeout(JOINS, a.lead()).await;
            assert!(led.is_err(), "the join got no answer");
            journal.set(Mode::Well);
            let term = a.lead().await.expect("nobody else leads");
            let (candidate, expire) = expire(&term);
            journal.command(&expire);
            assert_eq!(a.leader().await, Ok(None));
            // Now the first join lands.
            let data = b"a".to_vec();
            journal.command(&Command::Join {
                candidate,
                sent: 0,
                data,
            });
            a.resign().await.expect("the journal answers");
            assert_eq!(journal.leader().await, None);
        })
    });
}

/// The journal grows so fast that each round writes a checkpoint of three
/// records. The next round starts late in the lease, and takes longer than what
/// is left then.
#[test]
fn a_slow_leader_ends_its_checkpoints() {
    run(|journal| {
        Box::pin(async move {
            let mut a = journal.election("a");
            let mut term = a.lead().await.expect("nobody else leads");
            journal.set(Mode::Slow(config().lease / 4));
            let time = journal.ctx.time();
            let lost = select(Box::pin(term.lost()), Box::pin(journal.grows()));
            let lost = time.timeout(Duration::from_secs(300), lost).await;
            assert!(lost.is_err(), "the reads and the registers answer");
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
            a.lead().await.expect("nobody else leads");
            // A record that does nothing puts the floor past the fold of `a`.
            journal.nothing();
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
fn a_config_leaves_time_for_the_calls() {
    let valid = config();
    assert!(valid.valid() && Config::DEFAULT.valid());
    // Two calls start this far from each other, at worst.
    let poll = valid.lease / 2;
    assert!(!Config { poll, ..valid }.valid());
    let timeout = valid.lease;
    assert!(!Config { timeout, ..valid }.valid());
}

/// The lease follows the call timeout of the cell: a longer one needs a
/// longer lease.
#[test]
fn the_default_lease_outlives_the_calls_of_the_cell() {
    let config = Config::DEFAULT;
    let call = paros_journal::config::Tunables::DEFAULT.call_timeout;
    assert!(config.outlives(call));
    let lease = Config::lease_for(config.poll, call);
    assert!(Config { lease, ..config }.outlives(call));
    let lease = lease.mul_f64(0.999);
    assert!(!Config { lease, ..config }.outlives(call));
}

/// A register answers each beat after most of a lease. The next beats do not wait
/// for that answer, so a leader keeps its term.
#[test]
fn a_slow_answer_delays_no_beat() {
    run(|journal| {
        Box::pin(async move {
            let mut a = journal.election("a");
            let mut term = a.lead().await.expect("nobody else leads");
            journal.line(Line::Slow(config().lease * 3 / 4));
            let time = journal.ctx.time().clone();
            let lost = time.timeout(20 * config().timeout, term.lost()).await;
            assert!(lost.is_err(), "{lost:?}");
        })
    });
}

/// Every call is slow, and each second one has no answer. A leader keeps
/// its term with the lease of the rule. It loses it with a lease that is a
/// little shorter, which leaves less than the pauses take.
#[test]
fn a_term_outlives_slow_calls_and_a_call_with_no_answer() {
    run(|journal| {
        Box::pin(async move {
            let call = Duration::from_secs(1);
            let Config { poll, .. } = config();
            let rule = Config::lease_for(poll, call);
            let short = rule.checked_sub(3 * poll).expect("four times `poll`");
            let time = journal.ctx.time().clone();
            for (lease, keeps) in [(rule, true), (short, false)] {
                let slow = Config {
                    lease,
                    timeout: 2 * lease,
                    ..config()
                };
                let mut a = journal.election_with("a", slow);
                let mut term = a.lead().await.expect("nobody else leads");
                journal.line(Line::Crawls(call));
                journal.set(Mode::Crawls(call));
                let lost = time.timeout(Duration::from_secs(300), term.lost()).await;
                if keeps {
                    assert!(lost.is_err(), "a lease of {lease:?}: {lost:?}");
                } else {
                    let silent = matches!(lost, Ok(Ok(Lost::Silent)));
                    assert!(silent, "a lease of {lease:?}: {lost:?}");
                }
                journal.line(Line::Well);
                journal.set(Mode::Well);
                term.resign().await.expect("the journal answers");
            }
        })
    });
}

/// Nobody polled the first term to its end: `lead` alone sees the old lease.
#[test]
fn the_lease_of_a_dropped_term_stays_over_when_the_candidate_leads_again() {
    run(|journal| {
        Box::pin(async move {
            let mut a = journal.election("a");
            let old = a.lead().await.expect("nobody else leads").lease();
            journal.sleep(journal.longest(config().lease)).await;
            assert!(!old.held());
            let term = a.lead().await.expect("the journal answers");
            assert!(term.lease().held());
            assert!(!old.held());
        })
    });
}

/// The registers answered for longer than the reads, so the session is still
/// open, and a new read shows the turn.
#[test]
fn a_question_does_not_renew_the_lease_of_a_dropped_term() {
    run(|journal| {
        Box::pin(async move {
            let lease = config().lease;
            let mut a = journal.election("a");
            let mut term = a.lead().await.expect("nobody else leads");
            let old = term.lease();
            journal.set(Mode::Reads(0));
            let time = journal.ctx.time();
            let lost = time.timeout(lease / 2, term.lost()).await;
            assert!(lost.is_err(), "half of the lease is left");
            journal.set(Mode::Well);
            journal.sleep(journal.longest(lease / 2)).await;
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
            // Its next round writes a checkpoint.
            (0..config().checkpoint_every).for_each(|_| journal.nothing());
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
            let led = time.timeout(JOINS, a.lead()).await;
            assert!(led.is_err(), "the join got no answer");
            journal.set(Mode::Well);
            a.resign().await.expect("the journal answers");
            let data = b"a".to_vec();
            journal.command(&Command::Join {
                candidate,
                sent: 0,
                data,
            });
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

/// The writes land and no read answers. Each more resignation would be one more
/// record of a journal that is already slow.
#[test]
fn a_candidate_that_cannot_read_resigns_once() {
    run(|journal| {
        Box::pin(async move {
            let resigns = |command: &Command| matches!(command, Command::Resign { .. });
            let mut a = journal.election("a");
            a.lead().await.expect("nobody else leads");
            let time = journal.ctx.time();
            journal.set(Mode::Reads(0));
            let led = time.timeout(4 * config().lease, a.lead()).await;
            assert!(led.is_err(), "nothing shows the turn");
            assert_eq!(journal.commands(resigns), 1);
            let left = time.timeout(4 * config().lease, a.resign()).await;
            assert!(left.is_err(), "nothing shows the end of the session");
            assert_eq!(journal.commands(resigns), 1);
            journal.set(Mode::Well);
            a.resign().await.expect("the journal answers");
            assert_eq!(journal.commands(resigns), 1);
            assert_eq!(journal.leader().await, None);
        })
    });
}

/// Its beats would keep the turn that it cannot use.
#[test]
fn a_candidate_that_cannot_read_stops_its_beats() {
    run(|journal| {
        Box::pin(async move {
            let lease = config().lease;
            let mut a = journal.election("a");
            a.lead().await.expect("nobody else leads");
            let time = journal.ctx.time();
            let before = journal.beats();
            journal.set(Mode::Reads(0));
            let led = time.timeout(lease + config().poll, a.lead()).await;
            assert!(led.is_err(), "nothing shows the turn");
            let stopped = journal.beats();
            assert!(stopped > before, "one read that fails is no reason to stop");
            let led = time.timeout(2 * lease, a.lead()).await;
            assert!(led.is_err(), "nothing shows the turn");
            assert_eq!(journal.beats(), stopped);
            journal.set(Mode::Well);
            a.lead().await.expect("the journal answers");
        })
    });
}

/// The turn comes to a candidate that the registers did not answer for a while.
#[test]
fn a_candidate_with_little_lease_left_waits_for_a_beat_before_it_leads() {
    run(|journal| {
        Box::pin(async move {
            let lease = config().lease;
            let mut a = journal.election("a");
            let expire = expire(&a.lead().await.expect("nobody else leads")).1;
            let mut b = journal.election("b");
            let time = journal.ctx.time();
            let led = time.timeout(lease / 4, b.lead()).await;
            assert!(led.is_err(), "a leads");
            journal.command(&expire);
            journal.line(Line::Cut);
            journal.sleep(lease * 5 / 8).await;
            let led = time.timeout(lease / 8, b.lead()).await;
            assert!(led.is_err(), "b has the turn, and little of its lease");
            journal.line(Line::Well);
            let term = b.lead().await.expect("the registers answer");
            assert_eq!(journal.joins(), 2, "its session did not lapse");
            assert!(term.lease().left() >= lease / 2);
        })
    });
}

/// Each read takes more than half of the lease, so no lease is ever fresh.
#[test]
fn a_candidate_on_a_slow_journal_leads() {
    run(|journal| {
        Box::pin(async move {
            let lease = config().lease;
            let mut a = journal.election("a");
            let expire = expire(&a.lead().await.expect("nobody else leads")).1;
            let mut b = journal.election("b");
            let time = journal.ctx.time();
            let led = time.timeout(lease / 8, b.lead()).await;
            assert!(led.is_err(), "a leads");
            journal.command(&expire);
            journal.set(Mode::SlowReads(lease * 5 / 8));
            let led = time.timeout(2 * lease, b.lead()).await;
            let term = led.expect("a slow journal is no reason to wait for ever");
            let left = term.expect("the journal answers").lease().left();
            assert!(!left.is_zero() && left < lease / 2, "{left:?}");
        })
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
                let led = time.timeout(write + 2 * JOINS, a.lead()).await;
                leads |= led.is_ok();
            }
            assert!(leads, "nobody else is there");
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
fn a_lease_names_the_earlier_of_the_last_read_and_the_last_beat() {
    run(|journal| {
        Box::pin(async move {
            let mut a = journal.election("a");
            let mut term = a.lead().await.expect("nobody else leads");
            let lease = term.lease();
            let time = journal.ctx.time().clone();
            let some = Duration::from_secs(1);
            let won = time.timer();
            assert!(lease.sent() <= won);
            assert!(time.timeout(some, term.lost()).await.is_err());
            assert!(lease.sent() > won, "a read and a beat came later");
            // A read says nothing without the beats, and a beat nothing without a read.
            for (mode, line) in [(Mode::Well, Line::Cut), (Mode::Reads(0), Line::Well)] {
                journal.set(mode);
                journal.line(line);
                let last = time.timer();
                assert!(time.timeout(some, term.lost()).await.is_err());
                assert!(lease.sent() <= last);
                assert!(lease.held());
                journal.set(Mode::Well);
                journal.line(Line::Well);
                assert!(time.timeout(some, term.lost()).await.is_err());
                assert!(lease.sent() > last);
            }
            assert!(lease.held());
        })
    });
}

/// Six registers, and three of them go, one after the other. Each time that one more
/// loss would stop the election, the leader names a smaller set, in a new term.
#[test]
fn an_election_lives_through_three_lost_registers_of_six() {
    run(|journal| {
        Box::pin(async move {
            {
                let mut inner = journal.lock();
                inner.registers = (1..=6).map(Register::new).collect();
                inner.calls = vec![0; 6];
            }
            let mut a = journal.election("a");
            let mut number = a.lead().await.expect("nobody else leads").number();
            for (lost, set) in [
                (5, None),
                (4, Some(vec![0, 1, 2, 3])),
                (3, Some(vec![0, 1, 2])),
            ] {
                journal.lock().gone.insert(lost);
                let mut term = a.lead().await.expect("a majority answers");
                let time = journal.ctx.time();
                let ended = time.timeout(3 * config().timeout, term.lost()).await;
                assert_eq!(ended.is_err(), set.is_none(), "after the loss of {lost}");
                if set.is_some() {
                    assert!(!term.lease().held());
                    let next = a.lead().await.expect("the new set answers").number();
                    assert!(next > number);
                    number = next;
                }
                let registers = a.state().expect("a state").registers();
                assert_eq!(registers.map(|set| set.places().collect::<Vec<_>>()), set);
            }
        })
    });
}

/// A candidate hears a register that is back while another one leads. When it gets the
/// turn, it still waits for four timeouts before it takes that register in.
#[test]
fn a_new_leader_waits_before_it_takes_a_register_in() {
    run(|journal| {
        Box::pin(async move {
            {
                let mut inner = journal.lock();
                inner.registers = (1..=4).map(Register::new).collect();
                inner.calls = vec![0; 4];
                inner.gone.insert(3);
            }
            let (mut a, mut b) = (journal.election("a"), journal.election("b"));
            let time = journal.ctx.time();
            let mut term = a.lead().await.expect("a majority answers");
            assert_eq!(term.lost().await, Ok(Lost::Silent));
            let mut term = a.lead().await.expect("the new set answers");
            journal.lock().gone.clear();
            let long = 3 * config().timeout;
            let first = async move {
                assert!(time.timeout(long, term.lost()).await.is_err());
                term.resign().await.expect("the journal answers");
            };
            let (mut term, ()) = join(async { b.lead().await.expect("a resigned") }, first).await;
            assert!(time.timeout(long, term.lost()).await.is_err());
            let ended = time.timeout(2 * config().timeout, term.lost()).await;
            assert!(ended.is_ok(), "the register is back for four timeouts");
            b.lead().await.expect("the new set answers");
            let set = b.state().expect("a state").registers().cloned();
            let set = set.expect("a set is in force");
            assert_eq!(set.places().collect::<Vec<_>>(), vec![0, 1, 2, 3]);
        })
    });
}

/// The leader stops before its record is on its way, and with no answer it gives the
/// session up.
#[test]
fn a_new_set_with_no_answer_leaves_no_leader_behind() {
    run(|journal| {
        Box::pin(async move {
            {
                let mut inner = journal.lock();
                inner.registers = (1..=4).map(Register::new).collect();
                inner.calls = vec![0; 4];
            }
            let mut a = journal.election("a");
            let mut term = a.lead().await.expect("nobody else leads");
            let lease = term.lease();
            journal.lock().gone.insert(1);
            journal.set(Mode::ReadOnly);
            assert_eq!(term.lost().await, Ok(Lost::Silent));
            assert!(!lease.held());
            let time = journal.ctx.time();
            let led = time.timeout(config().lease, a.lead()).await;
            assert!(led.is_err(), "no record lands");
            journal.set(Mode::Well);
            let next = a.lead().await.expect("the journal answers").number();
            assert!(next.0 > Seq(0) && !lease.held());
            let resigns = |command: &Command| matches!(command, Command::Resign { .. });
            assert_eq!(journal.commands(resigns), 1);
        })
    });
}

/// A leader that gives up its turn for other registers hears it at once, also when the
/// journal is slow to take the record. Else its program works on with no lease.
#[test]
fn a_leader_that_changes_the_registers_stops_with_its_lease() {
    run(|journal| {
        Box::pin(async move {
            {
                let mut inner = journal.lock();
                inner.registers = (1..=4).map(Register::new).collect();
                inner.calls = vec![0; 4];
            }
            let mut a = journal.election("a");
            let mut term = a.lead().await.expect("nobody else leads");
            let lease = term.lease();
            journal.lock().gone.insert(1);
            journal.set(Mode::Slow(config().lease / 8));
            let ends = async {
                while lease.held() {
                    journal.sleep(Duration::from_millis(1)).await;
                }
                journal.ctx.time().now()
            };
            let (lost, ended) = join(term.lost(), ends).await;
            assert_eq!(lost, Ok(Lost::Silent));
            assert!(journal.since(ended) <= Duration::from_millis(1));
            let next = a.lead().await.expect("the new set answers").number();
            assert!(next.0 > Seq(0));
            let registers = a.state().expect("a state").registers();
            let places = registers.map(|set| set.places().collect::<Vec<_>>());
            assert_eq!(places, Some(vec![0, 2, 3]));
        })
    });
}

/// Somebody sends the highest beat in the name of the leader. The others cannot see
/// its session die any more, so the leader takes a new one.
#[test]
fn a_beat_with_the_highest_number_ends_the_session_of_its_candidate() {
    run(|journal| {
        Box::pin(async move {
            let mut a = journal.election("a");
            let mut term = a.lead().await.expect("nobody else leads");
            let number = term.number();
            let state = term.election().state().expect("a leader knows the state");
            let (session, _) = state.sessions().next().expect("its own session");
            let forged = BeatRequest {
                cell: CELL.0,
                beat: Some(SessionBeat {
                    session: session.0.0,
                    number: u64::MAX,
                }),
                ..BeatRequest::default()
            };
            for register in &mut journal.lock().registers {
                register.answer(Some(CELL), &forged);
            }
            assert_eq!(term.lost().await, Ok(Lost::Silent));
            assert!(a.lead().await.expect("a new session").number() > number);
        })
    });
}

/// The answer of the join is lost, and the candidate finds its session much later. The
/// others saw it silent since the join, so it leads no longer than from there.
#[test]
fn a_session_of_a_join_with_no_answer_gives_no_lease_from_the_read() {
    run(|journal| {
        Box::pin(async move {
            let mut a = journal.election("a");
            journal.set(Mode::Slow(Duration::from_mins(1)));
            let time = journal.ctx.time();
            let led = time.timeout(Duration::from_millis(500), a.lead()).await;
            assert!(led.is_err(), "the answer of the join is on its way");
            assert_eq!(journal.joins(), 1);
            journal.sleep(config().lease).await;
            journal.set(Mode::ReadOnly);
            let led = time.timeout(config().lease / 2, a.lead()).await;
            assert!(led.is_err(), "its session is over");
            journal.set(Mode::Well);
            assert!(a.lead().await.expect("a new session").number().0 > Seq(0));
        })
    });
}
