//! The event stream of a run: what each candidate did, what it learned, and
//! every record that a read of the journal showed.
//!
//! The stream lives in the state of the iteration, outside the simulated
//! processes, so it survives every crash. `at` is the time of the world in
//! milliseconds ([`Registry::now`]): each process has a clock of its own,
//! which starts again at each boot and runs fast or slow, and a judge cannot
//! compare two of them. A process reads the time of the world in the same poll as
//! its own clock, so `at` is the time of that reading also while its CPU is busy
//! ([`ClockError`]). The types are the simulation's own.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use moonpool_sim::{ClockError, SimTimeProvider, StateHandle, TimeProvider};

/// The number of a process. The new candidate at the end of the run takes the
/// next one.
pub type MemberId = usize;

/// One candidate: one `Election` of one process. A process that starts
/// again, or that makes a new `Election`, is a new one.
pub type Life = u64;

/// Who leads: the number of the term, and the candidate.
pub type Turn = (u64, Life);

/// The name that the nemesis writes in its `Expire`: it is no candidate, and
/// its clock runs fast.
pub const NEMESIS: u128 = u128::MAX;

/// The name of a leader from before the run: it put a small set of registers in force
/// ([`crate::workload`]).
pub const OLD_LEADER: u128 = u128::MAX - 1;

/// What one record of the journal asks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Act {
    /// The candidate opens a session.
    Join {
        /// The random name of the candidate.
        candidate: u128,
        /// The life that it carries as its data.
        life: Life,
    },
    /// The session ends by its own candidate.
    Resign {
        /// The position of the join of the session.
        session: u64,
    },
    /// The session ends by another candidate.
    Expire {
        /// The position of the join of the session.
        session: u64,
        /// The random name of the writer, or [`NEMESIS`].
        by: u128,
    },
    /// The leader puts new registers in force, and every session ends.
    Hand {
        /// The position of the join of the session of the leader.
        session: u64,
        /// The registers, one bit for each place.
        set: u64,
    },
    /// A checkpoint starts, at position `covers` or later.
    Begin {
        /// The checkpoint covers every position below this one.
        covers: u64,
    },
    /// The checkpoint that started at `covers` is whole.
    End {
        /// The position of its start.
        covers: u64,
    },
    /// A piece of a checkpoint, or a foreign record.
    Other,
}

/// One event of a run. `since` is the place in the stream where a call
/// started ([`Registry::len`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    /// The run has members `0..count`, the election has these times (in
    /// milliseconds) and this size, and the clocks of the run have this error.
    Election {
        /// How many members run.
        count: usize,
        /// How many registers there are.
        registers: usize,
        /// How long a leader leads after its last beat that counted.
        lease: u64,
        /// How long a session is silent before it is ended.
        timeout: u64,
        /// The leader writes a checkpoint at this many records.
        checkpoint_every: u64,
        /// How wrong the clock of a process can be.
        clock: ClockError,
    },
    /// The candidate has the turn: `lead` ended.
    Won {
        /// The time.
        at: u64,
        /// Where the call started.
        since: usize,
        /// The term and the candidate.
        turn: Turn,
        /// The position after the last record that the candidate folded.
        position: u64,
    },
    /// The lease of the candidate says that it leads.
    Believes {
        /// The time.
        at: u64,
        /// The term and the candidate.
        turn: Turn,
    },
    /// A candidate gave up its session: `resign` ended.
    Resigned {
        /// The candidate.
        life: Life,
        /// The term that it gave up, or `None` when it waited.
        turn: Option<Turn>,
        /// The end of the journal that was known when the call started.
        known: u64,
        /// The position after the last record that the candidate folded.
        position: u64,
    },
    /// The member asked who leads, and got an answer.
    Leader {
        /// The time.
        at: u64,
        /// The member.
        member: MemberId,
        /// Where the call started.
        since: usize,
        /// The answer.
        turn: Option<Turn>,
        /// The position after the last record that the member folded.
        position: u64,
    },
    /// The candidate of the member sent a beat of its session to a register.
    Beats {
        /// The time.
        at: u64,
        /// The member.
        member: MemberId,
        /// The position of the join of the session.
        session: u64,
        /// The register.
        register: usize,
        /// When a read of the member last got an answer: a read of its
        /// candidate or of its observer, to the end of the journal or not.
        read: Option<u64>,
    },
    /// The candidate got the answer of a register to a beat.
    Answered {
        /// The time.
        at: u64,
        /// The position of the join of the session.
        session: u64,
        /// The register.
        register: usize,
        /// When the beat was sent.
        sent: u64,
    },
    /// The digest of the state of a member at a position.
    State {
        /// The member.
        member: MemberId,
        /// The position after the last record that it folded.
        position: u64,
        /// The digest.
        digest: u64,
    },
    /// The journal holds the records from `first` to below `next`.
    Journal {
        /// The time.
        at: u64,
        /// Its first position.
        first: u64,
        /// Its next position.
        next: u64,
    },
    /// A register answers nothing from here on.
    RegisterAway {
        /// The register.
        register: usize,
        /// It never comes back.
        is_gone: bool,
    },
    /// The process of the member started.
    Boot(MemberId),
    /// The program of the member stops, and never runs again.
    Gone(MemberId),
    /// The attacks of the members and of their lines stop. The members do the
    /// work that is left, and then the quiet tail starts.
    Finish,
    /// The faults of the journal stopped, and the candidates do nothing now
    /// but lead when they can.
    Quiet,
    /// A new candidate, member `count`, learned who leads from the journal of
    /// the quiet tail.
    NewCandidate {
        /// The first position of the journal before its first read.
        first: u64,
    },
    /// A call ended in a way that its contract excludes.
    Broken(MemberId, String),
    /// Something else happened that a campaign counts, and no judge reads.
    Count(&'static str),
}

/// The key of the registry in the state of the iteration.
const REGISTRY: &str = "election-sim registry";

#[derive(Default)]
struct Stream {
    events: Vec<Event>,
    records: BTreeMap<u64, Act>,
    seen: BTreeMap<u64, u64>,
    quiet: bool,
    /// The attacks stopped.
    calm: bool,
    /// The last first and next position of the journal that a read showed.
    journal: (u64, u64),
    next_life: Life,
    /// The network runtimes that call the registers.
    callers: u64,
    /// The registers that answer nothing, and until when: `None` for good.
    away: BTreeMap<usize, Option<u64>>,
    /// The journal starts with a small set of registers in force.
    is_small: bool,
    /// The highest term that an answer named.
    term: u64,
    /// How often a candidate won the turn.
    won: u64,
    /// How often the run asks a candidate to win it.
    terms: u64,
    /// How often a read showed that the journal let records go.
    cuts: u64,
    /// The clock of a workload: it reads the time of the world.
    world: Option<SimTimeProvider>,
}

/// The event stream of a run. A clone shares the same stream.
#[derive(Clone, Default)]
pub struct Registry(Arc<Mutex<Stream>>);

impl Registry {
    /// The registry of this iteration, created on the first call.
    #[must_use]
    pub fn of(state: &StateHandle) -> Self {
        if let Some(registry) = state.get::<Registry>(REGISTRY) {
            return registry;
        }
        let registry = Registry::default();
        state.publish(REGISTRY, registry.clone());
        registry
    }

    /// Takes the clock of a workload as the time of the world.
    pub fn start(&self, world: SimTimeProvider) {
        self.lock().world = Some(world);
    }

    /// The time of the world in milliseconds, or `None` before the workload
    /// started.
    #[must_use]
    pub fn time(&self) -> Option<u64> {
        let now = self.lock().world.as_ref()?.now();
        Some(u64::try_from(now.as_millis()).unwrap_or(u64::MAX))
    }

    /// The time of the world in milliseconds.
    ///
    /// # Panics
    ///
    /// Before the workload started: no member runs then.
    #[must_use]
    pub fn now(&self) -> u64 {
        self.time().expect("the workload started first")
    }

    /// Adds `event` to the stream.
    pub fn record(&self, event: Event) {
        let mut stream = self.lock();
        stream.quiet |= event == Event::Quiet;
        stream.calm |= matches!(event, Event::Finish | Event::Quiet);
        stream.won += u64::from(matches!(event, Event::Won { .. }));
        if let Event::Won { turn, .. }
        | Event::Leader {
            turn: Some(turn), ..
        } = &event
        {
            stream.term = stream.term.max(turn.0);
        }
        stream.events.push(event);
    }

    /// Keeps the record at `seq` that a read showed at `at`. False when an
    /// earlier read showed another record there. Of two reads, the one that comes
    /// first here can have the later time: the clock of a process with a busy CPU is
    /// ahead. So the earliest time counts.
    #[must_use]
    pub fn saw(&self, at: u64, seq: u64, act: Act) -> bool {
        let mut stream = self.lock();
        let seen = stream.seen.entry(seq).or_insert(at);
        *seen = at.min(*seen);
        *stream.records.entry(seq).or_insert(act) == act
    }

    /// Adds the end and the floor of the journal, when one of them moved.
    pub fn journal(&self, at: u64, first: u64, next: u64) {
        let mut stream = self.lock();
        let (known_first, known_next) = stream.journal;
        // An answer that comes late shows an older journal.
        let now = (known_first.max(first), known_next.max(next));
        if now != stream.journal {
            stream.cuts += u64::from(now.0 > known_first);
            stream.journal = now;
            stream.events.push(Event::Journal {
                at,
                first: now.0,
                next: now.1,
            });
        }
    }

    /// The place of the next event.
    #[must_use]
    pub fn len(&self) -> usize {
        self.lock().events.len()
    }

    /// Is the stream empty?
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.lock().events.is_empty()
    }

    /// Did the faults stop?
    #[must_use]
    pub fn quiet(&self) -> bool {
        self.lock().quiet
    }

    /// Did the attacks of the members and of their lines stop?
    #[must_use]
    pub fn calm(&self) -> bool {
        self.lock().calm
    }

    /// The next position of the journal that a read showed.
    #[must_use]
    pub fn end(&self) -> u64 {
        self.lock().journal.1
    }

    /// The first position of the journal that a read showed.
    #[must_use]
    pub fn floor(&self) -> u64 {
        self.lock().journal.0
    }

    /// The highest term that an answer named.
    #[must_use]
    pub fn term(&self) -> u64 {
        self.lock().term
    }

    /// How often a candidate won the turn, and how often the journal let records
    /// go.
    #[must_use]
    pub fn done(&self) -> (u64, u64) {
        let stream = self.lock();
        (stream.won, stream.cuts)
    }

    /// Asks for `terms` won turns.
    pub fn ask(&self, terms: u64) {
        self.lock().terms = terms;
    }

    /// Did the attacks stop, with terms left in the work of the run?
    #[must_use]
    pub fn needs_terms(&self) -> bool {
        let stream = self.lock();
        stream.calm && !stream.quiet && stream.won < stream.terms
    }

    /// Did the program of `member` stop for good?
    #[must_use]
    pub fn gone(&self, member: MemberId) -> bool {
        self.lock().events.contains(&Event::Gone(member))
    }

    /// A name for a candidate that no other one of the run has.
    #[must_use]
    pub fn new_life(&self) -> Life {
        let mut stream = self.lock();
        stream.next_life += 1;
        stream.next_life
    }

    /// Is `register` away now? One that is not gone for good comes back when the
    /// attacks stop.
    #[must_use]
    pub fn is_away(&self, register: usize) -> bool {
        let now = self.now();
        let stream = self.lock();
        let until = stream.away.get(&register);
        until.is_some_and(|until| until.is_none_or(|until| now < until && !stream.calm))
    }

    /// The journal starts with a small set of registers in force.
    pub fn starts_small(&self) {
        self.lock().is_small = true;
    }

    /// Did no read show the small set yet with which the journal starts?
    #[must_use]
    pub fn hides_a_set(&self) -> bool {
        let stream = self.lock();
        let is_shown = |act: &Act| matches!(act, Act::Hand { .. });
        stream.is_small && !stream.records.values().any(is_shown)
    }

    /// Takes `register` away until a time, or for good.
    pub fn takes(&self, register: usize, until: Option<u64>) {
        self.lock().away.insert(register, until);
        let is_gone = until.is_none();
        self.record(Event::RegisterAway { register, is_gone });
    }

    /// A number for a network runtime that no other one of the run has.
    #[must_use]
    pub fn new_caller(&self) -> u64 {
        let mut stream = self.lock();
        stream.callers += 1;
        stream.callers
    }

    /// Every event so far.
    #[must_use]
    pub fn events(&self) -> Vec<Event> {
        self.lock().events.clone()
    }

    /// Every record that a read showed, by its position.
    #[must_use]
    pub fn records(&self) -> BTreeMap<u64, Act> {
        self.lock().records.clone()
    }

    /// The earliest time at which a read showed the record at each position.
    #[must_use]
    pub fn seen(&self) -> BTreeMap<u64, u64> {
        self.lock().seen.clone()
    }

    fn lock(&self) -> MutexGuard<'_, Stream> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
