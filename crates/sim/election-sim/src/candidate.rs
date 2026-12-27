//! The program of one member, in a process of its own: a candidate, and an
//! observer beside it on the same handle.
//!
//! Until the attacks stop, the candidate waits for its turn, leads for a
//! while, and then resigns, waits again with the same session, or forgets all
//! it knew and starts again as a new candidate, as after a crash. It also
//! gives up a wait, and its whole program stops at times and starts again. A
//! leader is cut from the journal or from the registers, or blind, at times, for
//! longer than the timeout too. On some seeds one member stops for good. The observer asks
//! who leads, and writes what the fold must survive: it ends a session that is
//! alive, and writes garbage and records of a session that is not there.
//!
//! Once the attacks stop ([`Event::Finish`]), a leader hands the turn on only
//! while the work of the run asks for more terms. In the quiet tail the
//! candidate only leads when it has the turn, and the
//! observer asks, and writes records that do nothing.

use std::hash::{DefaultHasher, Hash, Hasher};
use std::time::Duration;

use async_trait::async_trait;
use journal_sim::under_test::{JournalHandle, Opened, ParosJournal};
use moonpool_sim::{
    Process, RandomProvider, SimContext, SimProviders, SimTimeProvider, SimulationResult,
    TimeProvider, swarm_op_enabled,
};
use paros_client::election::command::{CandidateId, Command, Session};
use paros_client::election::{Config, Error, Leader, Lease, Lost, RpcRegisters, State};
use paros_client::{Election, Term};
use paros_consensus::journal::{LeaderUuid, Seq};
use paros_replicated_state_machine::Tunables;
use paros_replicated_state_machine::record::Record;

use crate::event::{self, Event, Life, MemberId, Registry, Turn};
use crate::line::Line;
use crate::planted::Break;
use crate::register;

/// The group of the processes of the members, and the name of each one.
pub const GROUP: &str = "candidate";

/// The least size of a record that every seed must be able to write: a chunk
/// of a checkpoint with [`CHUNK_FLOOR`] bytes of the state.
pub const RECORD_FLOOR: u64 = 160;

/// The least size of a chunk.
const CHUNK_FLOOR: usize = 128;

/// The bytes of a chunk record that are not the state.
const CHUNK_HEADER: usize = 22;

/// The swarm ids of the moves that a seed may turn off, after the ids of the
/// line ([`crate::line`]).
const NEMESIS: u8 = 12;
const CUT: u8 = 13;
const GONE: u8 = 14;
const BLIND: u8 = 15;
const AWAY: u8 = 17;

/// The time between two looks of a leader at its lease.
const LOOK: Duration = Duration::from_millis(100);

/// The longest time between two questions of an observer, in milliseconds.
const ASK_MS: u64 = 600;

/// The odds that another candidate, whose clock runs fast, ends a new leader
/// that is cut from the journal.
const ENDED_WHILE_CUT: f64 = 0.15;

/// The odds that a program stops by itself some time after its start.
const STOPS: f64 = 0.3;

/// The odds that a cut from the registers takes one of them.
const CUT_FROM_ONE: f64 = 0.6;

/// The odds that an observer writes a record that does nothing before a question.
const GROWS: f64 = 0.4;

/// A record of a session that is not there: it does nothing.
const VOID: Command = Command::Resign {
    session: Session(Seq(u64::MAX)),
};

/// The longest life of such a program, in milliseconds.
const LIFE_MS: u64 = 40_000;

/// The move of a program that stops by itself and starts again.
pub(crate) const STOPPED: &str = "candidate stopped by itself";

/// The key of the pace of a seed in its state.
const PACE: &str = "election-sim pace";

/// The key of the call timeout of a seed in its state.
const CALL_TIMEOUT: &str = "election-sim call timeout";

/// How the members of a seed run, drawn once per seed.
#[derive(Clone, Copy, Debug)]
pub struct Pace {
    /// The times and the sizes of the election.
    pub config: Config,
    /// The odds of a write of the observer that is no part of the election.
    nemesis: f64,
    /// The odds that a leader is cut from the journal.
    cut: f64,
    /// The odds that a leader is blind for a while.
    blind: f64,
    /// The odds that a leader is cut from the registers.
    away: f64,
    /// The member that stops for good, and when, in milliseconds.
    gone: Option<(MemberId, u64)>,
}

impl Pace {
    /// The pace of the seed of `ctx`, whose journal takes `write_bytes` in
    /// one write.
    #[must_use]
    pub fn of(ctx: &SimContext, write_bytes: usize) -> Self {
        if let Some(pace) = ctx.state().get::<Self>(PACE) {
            return pace;
        }
        let random = ctx.random();
        let millis = |range| Duration::from_millis(random.random_range(range));
        let odds = |id: u8, most: f64| {
            if swarm_op_enabled(id) {
                most * random.random::<f64>()
            } else {
                0.0
            }
        };
        let call =
            call_timeout(ctx).unwrap_or(paros_journal::config::Tunables::DEFAULT.call_timeout);
        // Up to the pause of `Config::DEFAULT`.
        let poll = millis(50..501);
        let read_max = if random.random_bool(0.5) {
            Tunables::DEFAULT.read_max
        } else {
            random.random_range(1..9usize)
        };
        // Two call timeouts, and in each half the time to read a record of
        // every candidate. That is below `Config::lease_for` on purpose: a
        // short lease is as safe, and a run then sees more terms. One more candidate
        // comes in the quiet tail. A call that the journal answers takes
        // less than the re-send period.
        let candidates = ctx.topology().ips_in_group(GROUP).len() + 1;
        let reads = u32::try_from(candidates.div_ceil(read_max)).unwrap_or(u32::MAX);
        let to_read = 2 * reads * paros_journal::config::Tunables::DEFAULT.resend;
        let lease = 2 * poll + (2 * call).max(to_read) + millis(0..1_000);
        let chunk_max = write_bytes.min(4 * 1024) - CHUNK_HEADER;
        let pace = Self {
            config: Config {
                poll,
                lease,
                // The clocks of two machines run up to 5 % fast or slow.
                timeout: lease + lease / 8 + millis(300..1_500),
                checkpoint_every: random.random_range(16..48u64),
                member: Tunables {
                    read_max,
                    chunk_bytes: random.random_range(CHUNK_FLOOR..chunk_max + 1),
                },
            },
            nemesis: 0.05 + odds(NEMESIS, 0.3),
            cut: 0.2 + odds(CUT, 0.6),
            blind: 0.2 + odds(BLIND, 0.6),
            away: 0.2 + odds(AWAY, 0.6),
            gone: swarm_op_enabled(GONE).then(|| {
                (
                    random.random_range(0..3usize),
                    random.random_range(5_000..30_000),
                )
            }),
        };
        ctx.state().publish(PACE, pace);
        pace
    }
}

/// How long the handle of a member waits for an answer: the default of the
/// journal on some seeds, and on most from the floor of
/// `Tunables::call_timeout` (just above the re-send period) to twice that, so
/// that a run has time for many terms.
#[must_use]
pub fn call_timeout(ctx: &SimContext) -> Option<Duration> {
    if let Some(timeout) = ctx.state().get::<Option<Duration>>(CALL_TIMEOUT) {
        return timeout;
    }
    let random = ctx.random();
    let timeout = random.random_bool(0.8).then(|| {
        let resend = paros_journal::config::Tunables::DEFAULT.resend;
        let above = u64::try_from(resend.as_millis()).unwrap_or(u64::MAX);
        resend + Duration::from_millis(random.random_range(1..above))
    });
    ctx.state().publish(CALL_TIMEOUT, timeout);
    timeout
}

/// The record of a candidate whose clock runs fast: it ends `session` before
/// the timeout.
fn forge(session: Session) -> Vec<u8> {
    let by = CandidateId(event::NEMESIS);
    Command::Expire { session, by }.encode()
}

/// The process of one member. moonpool creates a new one at each boot.
pub struct CandidateProcess {
    journal: ParosJournal,
    planted: Option<Break>,
}

impl CandidateProcess {
    /// A process on `journal`, with a planted break or none.
    #[must_use]
    pub fn new(journal: ParosJournal, planted: Option<Break>) -> Self {
        Self { journal, planted }
    }
}

#[async_trait]
impl Process for CandidateProcess {
    fn name(&self) -> &str {
        GROUP
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let me = place_in(ctx, GROUP);
        let registry = Registry::of(ctx.state());
        while registry.time().is_none() {
            let _ = ctx.time().sleep(LOOK).await;
        }
        registry.record(Event::Boot(me));
        while !registry.gone(me) {
            let opened = self.journal.open(ctx, call_timeout(ctx)).await?;
            let pace = Pace::of(ctx, opened.config.tunables.write_bytes);
            moonpool_sim::select! {
                () = ctx.shutdown().cancelled() => return Ok(()),
                ended = run(ctx, opened, self.planted, me) => ended?,
                () = until_gone(ctx, &registry, pace, me) => registry.record(Event::Gone(me)),
                () = life(ctx, &registry) => registry.record(Event::Count(STOPPED)),
            }
        }
        // The machine is up, and the program never runs again.
        ctx.shutdown().cancelled().await;
        Ok(())
    }
}

/// The place of the process of `ctx` in its `group`.
pub(crate) fn place_in(ctx: &SimContext, group: &str) -> usize {
    let mut ips = ctx.topology().ips_in_group(group);
    // As the addresses that the registers of a candidate have.
    ips.sort_by_key(|ip| ip.parse::<std::net::IpAddr>().ok());
    let place = ips.iter().position(|ip| ip == ctx.my_ip());
    place.expect("a process runs in its group")
}

/// Ends when member `me` stops for good. It never does after the attacks
/// stopped.
async fn until_gone(ctx: &SimContext, registry: &Registry, pace: Pace, me: MemberId) {
    if let Some((member, at)) = pace.gone
        && member == me
    {
        let wait = Duration::from_millis(at.saturating_sub(registry.now()));
        let _ = ctx.time().sleep(wait).await;
        if !registry.calm() {
            return;
        }
    }
    std::future::pending::<()>().await;
}

/// The life of a program. It ends only before the attacks stop: the program
/// then starts again with an empty memory and a new handle, as after a crash
/// of its process. The faults of the low levels crash few processes.
async fn life(ctx: &SimContext, registry: &Registry) {
    let random = ctx.random();
    if random.random_bool(STOPS) {
        let life = Duration::from_millis(random.random_range(1_000..LIFE_MS));
        let _ = ctx.time().sleep(life).await;
        if !registry.calm() {
            return;
        }
    }
    std::future::pending::<()>().await;
}

/// Runs member `me` on `opened`, for ever.
///
/// # Errors
///
/// The network runtime that calls the registers does not start.
///
/// # Panics
///
/// When the network of the handle stops: the seed is red.
pub async fn run(
    ctx: &SimContext,
    opened: Opened,
    planted: Option<Break>,
    me: MemberId,
) -> SimulationResult<()> {
    let Opened {
        handle,
        config,
        driver,
        ..
    } = opened;
    let (calls, registers) = register::reach(ctx, config.tunables.call_timeout).await?;
    let line = Line::new((handle, registers), me, planted, ctx);
    let program = Program {
        ctx,
        registry: Registry::of(ctx.state()),
        me,
        line: &line,
        pace: Pace::of(ctx, config.tunables.write_bytes),
        planted,
    };
    moonpool_sim::select! {
        () = driver => panic!("the network runtime of member {me} stopped"),
        error = calls.run() => panic!("the runtime of the beats of member {me} stopped: {error}"),
        () = program.candidate() => Ok(()),
        () = program.observer() => Ok(()),
    }
}

type OnLine<'a> = &'a Line<JournalHandle, RpcRegisters<SimProviders>>;

/// One candidate of the simulation.
type Candidate<'a> = Election<SimProviders, OnLine<'a>, OnLine<'a>>;

/// The turn of one.
type Reign<'a, 'e> = Term<'e, SimProviders, OnLine<'a>, OnLine<'a>>;

/// The lease of a leader of the simulation.
type Held = Lease<SimTimeProvider>;

/// What a candidate does after one try to lead.
#[derive(PartialEq, Eq)]
enum Next {
    /// It tries again, with the session that it has.
    Again,
    /// It forgets all it knew.
    Forget,
}

/// One member.
struct Program<'a> {
    ctx: &'a SimContext,
    registry: Registry,
    me: MemberId,
    line: OnLine<'a>,
    pace: Pace,
    planted: Option<Break>,
}

impl<'a> Program<'a> {
    fn draws(&self, odds: f64) -> bool {
        !self.registry.calm() && self.ctx.random().random_bool(odds)
    }

    /// A random time below `most`.
    fn below(&self, most: Duration) -> Duration {
        most.mul_f64(self.ctx.random().random::<f64>())
    }

    async fn sleep(&self, time: Duration) {
        // The sleep fails only when the process stops, which drops this
        // future.
        let _ = self.ctx.time().sleep(time).await;
    }

    fn count(&self, kind: &'static str) {
        self.registry.record(Event::Count(kind));
    }

    /// A new `Election`, whose data is the life that it gets.
    fn new_election(&self) -> (Candidate<'a>, Life) {
        let life = self.registry.new_life();
        let mut config = self.pace.config;
        if self.me == 0 && self.planted == Some(Break::LongLease) {
            config.lease = 10 * config.timeout;
            config.timeout = 11 * config.timeout;
        }
        if self.me == 0 && self.planted == Some(Break::Hasty) {
            config.poll /= 4;
            config.lease /= 4;
            config.timeout /= 4;
        }
        let data = life.to_le_bytes().to_vec();
        let providers = self.ctx.providers().clone();
        (
            Election::new(providers, self.line, self.line, data, config),
            life,
        )
    }

    /// Records the error of `call`, which no contract permits here.
    async fn broken(&self, call: &str, error: &Error) {
        if *error != Error::Shutdown {
            self.registry
                .record(Event::Broken(self.me, format!("{call} ended: {error}")));
        }
        self.sleep(LOOK).await;
    }

    /// Records the state of `election`.
    fn state(&self, election: &Candidate<'_>) {
        if let Some(state) = election.state() {
            let mut hasher = DefaultHasher::new();
            format!("{state:?}").hash(&mut hasher);
            self.registry.record(Event::State {
                member: self.me,
                position: election.position().0,
                digest: hasher.finish(),
            });
        }
    }

    /// The candidate, for ever.
    async fn candidate(&self) {
        loop {
            let (mut election, life) = self.new_election();
            let mut leases = Vec::new();
            while self.reign(&mut election, life, &mut leases).await == Next::Again {}
            self.count("forgot its session");
        }
    }

    /// Tries to lead once, and leads. `leases` are the leases that `election`
    /// gave so far: the work of an old term can still run and ask its lease.
    async fn reign(
        &self,
        election: &mut Candidate<'a>,
        life: Life,
        leases: &mut Vec<(Turn, Held)>,
    ) -> Next {
        let since = self.registry.len();
        let patience = if self.draws(0.5) {
            self.below(3 * self.pace.config.timeout)
        } else {
            Duration::MAX
        };
        let gives_up = async {
            if patience == Duration::MAX {
                std::future::pending::<()>().await;
            }
            self.sleep(patience).await;
        };
        let led = moonpool_sim::select! {
            led = election.lead() => Some(led),
            () = gives_up => None,
        };
        let mut term = match led {
            Some(Ok(term)) => term,
            Some(Err(error)) => {
                self.broken("a lead", &error).await;
                return Next::Forget;
            }
            None => {
                self.count("gave up a wait");
                return match self.ctx.random().random_range(0..4u8) {
                    _ if self.registry.quiet() => Next::Again,
                    0 | 1 => {
                        let known = self.registry.end();
                        let resigned = election.resign().await;
                        self.all_over(leases, "a resignation");
                        self.resigned(election, resigned, known, life, None).await
                    }
                    2 => Next::Forget,
                    _ => Next::Again,
                };
            }
        };
        let turn = (term.number().0.0, life);
        if !term.lease().held() {
            let why = format!("term {} started with no lease", turn.0);
            self.registry.record(Event::Broken(self.me, why));
        }
        if leases.iter().any(|(_, lease)| lease.held()) {
            self.count("led again while the old lease held");
        }
        leases.push((turn, term.lease()));
        self.state(term.election());
        self.registry.record(Event::Won {
            at: self.registry.now(),
            since,
            turn,
            position: term.election().position().0,
        });
        if self.draws(ENDED_WHILE_CUT) {
            self.ended_while_cut(&term, turn).await;
            return Next::Again;
        }
        self.hold(&mut term, turn, leases).await;
        if self.is_sure() {
            return Next::Again;
        }
        // Once the attacks stopped, a leader hands the turn on only while the
        // work of the run asks for more terms.
        if self.registry.needs_terms() || self.draws(0.6) {
            let known = self.registry.end();
            let resigned = term.resign().await;
            self.all_over(leases, "a resignation");
            return self
                .resigned(election, resigned, known, life, Some(turn))
                .await;
        }
        if self.draws(0.5) {
            Next::Forget
        } else {
            Next::Again
        }
    }

    /// Another candidate, whose clock runs fast, ends the session of this
    /// leader, and the leader is cut from the journal just then. It stops to
    /// lead once the next term is known, while its own lease still holds: its
    /// next call must not name the old term.
    async fn ended_while_cut(&self, term: &Reign<'a, '_>, turn: Turn) {
        let leader = term.election().state().and_then(|s| s.sessions().next());
        if let Some((session, _)) = leader {
            self.write(forge(session)).await;
        }
        self.line.cut(self.pace.config.timeout);
        let lease = term.lease();
        while lease.held() {
            if self.registry.term() > turn.0 {
                self.count("leader ended while cut");
                return;
            }
            self.sleep(LOOK / 2).await;
        }
    }

    /// Writes the command in `bytes` beside the election, which learns from
    /// the journal what it did.
    async fn write(&self, bytes: Vec<u8>) {
        let record = Record::Command(bytes).encode();
        let _ = self
            .line
            .send(LeaderUuid::UNSET, Seq(0), vec![record])
            .await;
    }

    /// Does the planted break [`Break::BlindAndSure`] hold? Its leaders are
    /// blind for long and keep their session, so that a late beat shows.
    fn is_sure(&self) -> bool {
        self.planted == Some(Break::BlindAndSure)
    }

    /// Leads until the term is lost, or until the leader has enough.
    async fn hold(&self, term: &mut Reign<'a, '_>, turn: Turn, leases: &[(Turn, Held)]) {
        let timeout = self.pace.config.timeout;
        // The lease that is too long shows only when its leader is cut for
        // longer than the timeout, and does not leave.
        let long = self.me == 0 && self.planted == Some(Break::LongLease);
        let sure = self.is_sure();
        // The register that member 0 trusts is the only one that a leader loses.
        let one = self.planted == Some(Break::OneRegister);
        let up_to = |most: Duration| {
            if long || sure || one {
                most
            } else {
                self.below(most)
            }
        };
        let cut = async {
            if !sure && self.draws(if long || one { 1.0 } else { self.pace.away }) {
                self.sleep(self.below(timeout / 2)).await;
                let time = up_to(4 * timeout);
                if long {
                    self.line.away(time, false, |_| true);
                } else if one {
                    self.line.away(time, false, |register| register == 0);
                } else {
                    let random = self.ctx.random();
                    let is_deaf = random.random_bool(0.3);
                    self.line
                        .away(time, is_deaf, |_| random.random_bool(CUT_FROM_ONE));
                }
                self.count("leader cut from the registers");
            }
            if !sure && !one && self.draws(if long { 1.0 } else { self.pace.cut }) {
                self.sleep(if long {
                    Duration::ZERO
                } else {
                    self.below(timeout / 2)
                })
                .await;
                self.line.cut(up_to(4 * timeout));
                self.count("leader cut");
            }
            if !long && !one && self.draws(if sure { 1.0 } else { self.pace.blind }) {
                self.sleep(self.below(timeout / 2)).await;
                self.line.blind(up_to(4 * timeout));
            }
            std::future::pending::<()>().await;
        };
        // A term that a cut ends takes more than one timeout.
        let enough = self.ctx.time().now() + up_to(3 * timeout);
        let leads = || {
            if self.registry.calm() {
                !self.registry.needs_terms()
            } else {
                self.ctx.time().now() < enough
            }
        };
        let work = async {
            while leads() {
                for (turn, _) in leases.iter().filter(|(_, lease)| lease.held()) {
                    self.registry.record(Event::Believes {
                        at: self.registry.now(),
                        turn: *turn,
                    });
                }
                self.sleep(LOOK).await;
            }
        };
        let lost = moonpool_sim::select! {
            lost = term.lost() => lost,
            () = work => return,
            () = cut => return,
        };
        match lost {
            Ok(Lost::Ended) => self.count("term ended by another"),
            Ok(Lost::Silent) => self.count("term lost by silence"),
            Err(error) => self.broken("a term", &error).await,
        }
        self.all_over(leases, &format!("the loss of term {}", turn.0));
    }

    /// Records each lease that holds after `end`: none outlives its session.
    fn all_over(&self, leases: &[(Turn, Held)], end: &str) {
        for ((term, _), lease) in leases {
            if lease.held() {
                let why = format!("a lease of term {term} holds after {end}");
                self.registry.record(Event::Broken(self.me, why));
            }
        }
    }

    /// Records the end `resigned` of a resignation that started when the
    /// journal was known up to `known`, of the leader `turn` or of a candidate
    /// that waited.
    async fn resigned(
        &self,
        election: &Candidate<'_>,
        resigned: Result<(), Error>,
        known: u64,
        life: Life,
        turn: Option<Turn>,
    ) -> Next {
        if let Err(error) = resigned {
            self.broken("a resignation", &error).await;
            return Next::Forget;
        }
        self.registry.record(Event::Resigned {
            life,
            turn,
            known,
            position: election.position().0,
        });
        Next::Again
    }

    /// The observer, for ever.
    async fn observer(&self) {
        let (mut election, life) = self.new_election();
        let mut answered: Option<Duration> = None;
        loop {
            let pause = Duration::from_millis(self.ctx.random().random_range(50..ASK_MS));
            self.sleep(pause).await;
            if self.draws(self.pace.nemesis) {
                self.nemesis(&election).await;
            }
            // An election where nothing happens writes nothing, and the rules of the
            // checkpoints need records. A program that got no answer for one lease
            // does not lead, and stops its writes.
            let now = self.ctx.time().now();
            let reads = answered.is_some_and(|at| now.saturating_sub(at) < self.pace.config.lease);
            if reads && self.ctx.random().random_bool(GROWS) {
                self.write(VOID.encode()).await;
            }
            let since = self.registry.len();
            match election.leader().await {
                Ok(leader) => {
                    answered = Some(self.ctx.time().now());
                    self.learned(&election, leader.as_ref(), since, life);
                }
                Err(Error::NoAnswer) => self.count("question with no answer"),
                Err(error) => {
                    self.broken("a question", &error).await;
                    (election, _) = self.new_election();
                }
            }
        }
    }

    /// Records the answer `leader` of a question that started at `since`.
    fn learned(&self, election: &Candidate<'_>, leader: Option<&Leader>, since: usize, life: Life) {
        let turn = leader.map(|leader| {
            let data = <[u8; 8]>::try_from(leader.data.as_slice());
            (leader.term.0.0, data.map_or(0, Life::from_le_bytes))
        });
        let at = self.registry.now();
        let position = election.position().0;
        self.state(election);
        self.registry.record(Event::Leader {
            at,
            member: self.me,
            since,
            turn,
            position,
        });
        if self.planted == Some(Break::TakesAnyTerm)
            && let Some((term, _)) = turn
        {
            self.registry.record(Event::Won {
                at,
                since,
                turn: (term, life),
                position,
            });
        }
    }

    /// Writes a record that a correct candidate can write at a bad time, a
    /// record of a session that is not there, or garbage.
    async fn nemesis(&self, election: &Candidate<'_>) {
        let random = self.ctx.random();
        let sessions: Vec<_> = election
            .state()
            .into_iter()
            .flat_map(State::sessions)
            .collect();
        // The leader on half of the writes.
        let any = random.random_range(0..2 * sessions.len().max(1));
        let Some((session, _)) = sessions.get(any).or(sessions.first()) else {
            return;
        };
        let bytes = match random.random_range(0..4u8) {
            3 => {
                self.line.forges_beats(session.0.0).await;
                self.count("beat of the nemesis");
                return;
            }
            // Its clock runs fast.
            0 => forge(*session),
            1 => VOID.encode(),
            _ => {
                let byte = || random.random::<u8>();
                (0..random.random_range(0..40usize))
                    .map(|_| byte())
                    .collect()
            }
        };
        self.write(bytes).await;
        self.count("write of the nemesis");
    }
}
