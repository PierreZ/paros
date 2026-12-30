//! The election of one leader, on a journal with many writers.
//!
//! ```text
//! let mut election = Election::new(providers, journal, registers, my_address, Config::DEFAULT);
//! loop {
//!     let mut term = election.lead().await?;      // waits for the turn
//!     let lease = term.lease();
//!     select! {
//!         lost = term.lost() => { lost?; }        // keeps the turn, until it is lost
//!         () = work(term.number(), lease) => term.resign().await?,
//!     }
//! }
//! ```
//!
//! **The journal is the server.** Every candidate writes to one journal, and
//! every candidate folds the same records into the same [`State`]
//! ([`state`] has the rules). A candidate opens a **session**. The oldest open
//! session has the turn. The leader writes a checkpoint and truncates the journal
//! ([`Config::checkpoint_every`]).
//!
//! **A session lives in the registers.** "I am alive" is no record. It is a
//! **beat**, a message to a [`register`] in the memory of some machines, so a slow
//! disk delays none. A beat of a session counts when a majority of the registers
//! answered it. A session whose beats a majority did not get for
//! [`Config::timeout`] is ended by any other candidate, with a record. The
//! registers say who is alive, and never who leads.
//!
//! **A term is not a lock.** A leader can be slow, and a new one can start
//! before the old one knows it. So what a leader changes outside this journal
//! needs a fence of its own: for a journal with one writer it is
//! `SetLeader`. The number of a term ([`Term::number`]) grows with each
//! leader and names one leader only, so a receiver can also use it as a
//! fence.
//!
//! **When a term is lost.** [`Term::lost`] keeps the session alive, so the
//! program polls it for as long as it leads. It ends when the journal shows
//! that the turn moved, or one [`Config::lease`] after the earlier of two times:
//! the last beat that counted was sent, and the last read that showed the turn
//! began. So a leader that is cut from the registers, or from the journal, stops.
//! One that cannot read for a lease also stops its beats: another candidate can
//! then take the turn. A [`Lease`] says the same with no call, from the clock:
//! a leader that was stopped for a while asks it before it goes on.
//!
//! **The registers follow the losses.** The journal holds the set of registers whose
//! majority counts. When just a majority of the set answers, the leader
//! writes a smaller one of those that answer it once more, and it takes a register in again that is back for long. Such a
//! record also ends every session, so all who watch a session use one set for it.
//! The price is a new term.
//!
//! **A lapse is final.** A session whose beats did not count for one lease is over
//! for its own candidate, which gives it up and joins again. The timeout of the
//! others is longer. So a leader stops before the others replace it, while its
//! clock and theirs run at the same speed and no candidate ends its session early.
//! Nothing that must be safe rests on this.
//!
//! **A write with no answer** can land later, or never. The election never
//! asks what became of one: it reads the state again. Each command but the
//! join names its session, which has a name that is never used again. A join
//! that lands after its candidate left opens a session that gets no beat, and the
//! others end it after [`Config::timeout`].
//!
//! **Precondition: only the election writes to its journal and truncates
//! it, and nobody claims it.** While a claim holds, the journal refuses every
//! command of every candidate, until somebody releases it. A foreign record
//! is void. A foreign truncate can take the
//! checkpoint away: then every new candidate gets [`Error::Journal`].

pub mod command;
pub mod register;
pub mod registers;
pub mod state;

mod beats;
mod pulse;

use std::fmt;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use futures::channel::mpsc::UnboundedSender;
use futures::future::{Either, select};
use moonpool_core::{LocalProviders, LocalTimeProvider, RandomProvider, TimeError};
use paros_consensus::journal::Seq;
use paros_replicated_state_machine::journal::{CallError, Journal};
use paros_replicated_state_machine::{Applied, Error as MemberError, Member, Tunables, WriterMode};

use beats::Beats;
use command::{CandidateId, Command, RegisterSet, Session};
pub use registers::{Registers, RpcRegisters};
use state::Outcome;
pub use state::{Leader, State, TermNumber};

/// The times and the sizes of an election. Every candidate of one election
/// uses the same ones.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Config {
    /// The shortest pause between two reads of the journal, and between two calls of
    /// one register. The pause is random, up to two times this, so that candidates
    /// do not call all at once. Floor: above zero.
    pub poll: Duration,
    /// How long a leader leads after the last beat that counted, and after the last
    /// read that showed its turn. Floor: above two times `poll`, the longest
    /// time between two calls on a cell that answers at once. Keep it
    /// at or above [`Config::lease_for`] the call timeout
    /// ([`Config::outlives`] checks that): below it, one lost
    /// answer can end a term on a slow cell.
    pub lease: Duration,
    /// How long a session is silent before another candidate ends it.
    /// Floor: above `lease`, by more than the clocks of two machines drift
    /// apart in this time.
    pub timeout: Duration,
    /// The leader writes a checkpoint at this many records after the last
    /// one, and then truncates to it. Floor: 8, more than the records of the
    /// checkpoint of a small state.
    pub checkpoint_every: u64,
    /// How the election reads the journal and cuts its checkpoints.
    pub member: Tunables,
}

impl Config {
    /// A read and a beat each 500 ms to 1 s, a lease of 14 seconds, a timeout of 17
    /// seconds, a checkpoint each 256 records. The lease is above
    /// [`Config::lease_for`] a call timeout of 3 seconds, the default of the journal.
    pub const DEFAULT: Self = Self {
        poll: Duration::from_millis(500),
        lease: Duration::from_secs(14),
        timeout: Duration::from_secs(17),
        checkpoint_every: 256,
        member: Tunables::DEFAULT,
    };

    /// Is each value at or above its floor?
    #[must_use]
    pub fn valid(&self) -> bool {
        !self.poll.is_zero()
            && 2 * self.poll < self.lease
            && self.lease < self.timeout
            && self.checkpoint_every >= 8
    }

    /// The lease that outlives one lost answer on a slow cell: that call takes all of
    /// `call`, the call timeout, and each other call takes up to three quarters
    /// of it.
    ///
    /// A leader leads for one lease from the start of the last read that showed its
    /// turn, and from the last beat that counted. The reads need the longer lease,
    /// because a candidate makes one after the other:
    ///
    /// 1. The call from which the lease runs.
    /// 2. A pause of at most two times `poll`, and the call whose answer is lost.
    /// 3. A pause, and the call that renews the lease.
    ///
    /// The beats need less: none waits for the answer to the one before.
    ///
    /// A call timeout is a time of silence: a call whose data moves, or that shares
    /// its link with other large data, can take longer (D22 of
    /// `docs/design/paper-departures.md`). The lease does not cover that: a leader
    /// on such a link can lose its turn, and never leads beside another one.
    ///
    /// The calls that end the session of a silent candidate, write a
    /// checkpoint and truncate are not in it: they stand between two reads. A leader
    /// can still lose its turn when each call takes all of `call`.
    #[must_use]
    pub fn lease_for(poll: Duration, call: Duration) -> Duration {
        let slow = call * 3 / 4;
        4 * poll + 2 * slow + call
    }

    /// Is the lease at or above [`Config::lease_for`] a cell whose call
    /// timeout is `call`? A shorter one is as safe, but a live leader loses
    /// its turn more often.
    #[must_use]
    pub fn outlives(&self, call: Duration) -> bool {
        self.lease >= Self::lease_for(self.poll, call)
    }

    /// Waits between two calls.
    async fn pause<P: LocalProviders>(&self, providers: &P) -> Result<(), Error> {
        let more = providers.random().random_ratio();
        let pause = self.poll + self.poll.mul_f64(more);
        let slept = providers.time().sleep(pause).await;
        slept.map_err(|_| Error::Shutdown)
    }
}

impl Default for Config {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// Why the election cannot go on. A call of the journal with no answer is
/// no error: the election tries again.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Error {
    /// The journal had no answer for [`Election::leader`]: the leader is
    /// not known now.
    NoAnswer,
    /// The journal refuses the election: it has one writer, its records are
    /// too small for the data of the candidate, or something else truncated
    /// it.
    Journal(MemberError),
    /// The runtime of the program shuts down.
    Shutdown,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoAnswer => f.write_str("the journal of the election did not answer"),
            Self::Journal(error) => {
                write!(f, "the journal refuses the election: {error:?}")
            }
            Self::Shutdown => f.write_str("the runtime shuts down"),
        }
    }
}

impl std::error::Error for Error {}

/// Lets a call with no answer pass.
fn answered<T>(result: Result<T, MemberError>) -> Result<Option<T>, Error> {
    match result {
        Ok(value) => Ok(Some(value)),
        // The next read finds what an unknown or a passed write did.
        Err(MemberError::Journal(CallError::Unknown) | MemberError::Jumped { .. }) => Ok(None),
        Err(error) => Err(Error::Journal(error)),
    }
}

/// How a term was lost.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lost {
    /// The journal shows that the turn moved: another candidate ended the
    /// session.
    Ended,
    /// For one [`Config::lease`] no beat counted, or no read showed the turn. When
    /// only the reads failed, the session can still be open: then
    /// [`Election::lead`] can win the same term again.
    /// Or the leader gave its turn up to put other registers in force, which the next
    /// call of [`Election::lead`] does.
    Silent,
}

/// The time until which a leader leads, read from its clock. Each clone
/// shows the same lease, also while [`Term::lost`] renews it.
#[derive(Clone, Debug)]
pub struct Lease<T> {
    time: T,
    /// Microseconds on the clock of the leader. Zero once the term ended.
    until: Arc<AtomicU64>,
    /// The time from which the lease runs, in microseconds on the same clock.
    sent: Arc<AtomicU64>,
    /// How long the leader leads after `sent`.
    length: Duration,
    /// The session is over. Every lease of one session shares this, so none
    /// outlives it.
    over: Arc<AtomicBool>,
}

impl<T: LocalTimeProvider> Lease<T> {
    fn new(time: T, length: Duration) -> Self {
        Self {
            time,
            length,
            until: Arc::new(AtomicU64::new(0)),
            sent: Arc::new(AtomicU64::new(0)),
            over: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Does the leader still lead, by its clock? Once false, it can be true
    /// again only inside [`Term::lost`], when a late answer shows the turn and the
    /// beats still count. After the end of a term it stays false: a new
    /// term, also with the same number, has a new lease.
    #[must_use]
    pub fn held(&self) -> bool {
        !self.left().is_zero()
    }

    /// How long the leader leads if no other call gets an answer.
    #[must_use]
    pub fn left(&self) -> Duration {
        if self.over.load(Ordering::Relaxed) {
            return Duration::ZERO;
        }
        Duration::from_micros(self.until.load(Ordering::Relaxed)).saturating_sub(self.time.timer())
    }

    /// The time from which the lease runs, a time of
    /// [`LocalTimeProvider::timer`]: the earlier of the start of the last read that
    /// showed the turn, and of the last beat that counted. The journal showed that the
    /// leader had its turn at some time after this one. So a leader that has a doubt at a time
    /// `t`, such as a refusal of another journal, waits until this is above
    /// `t`: it then still has the turn, or [`Term::lost`] ends.
    #[must_use]
    pub fn sent(&self) -> Duration {
        Duration::from_micros(self.sent.load(Ordering::Relaxed))
    }

    /// The leader leads for one lease from `sent` on.
    fn renew(&self, sent: Duration) {
        self.sent.store(micros(sent), Ordering::Relaxed);
        self.until
            .store(micros(sent + self.length), Ordering::Relaxed);
    }

    /// The leader leads no more, until the lease is renewed.
    fn stop(&self) {
        self.until.store(0, Ordering::Relaxed);
    }

    /// Ends every lease of the session.
    fn end_session(&self) {
        self.over.store(true, Ordering::Relaxed);
    }

    /// A lease of the same session that ends at the same time, and that is
    /// renewed apart from this one.
    fn renew_apart(&self) -> Self {
        Self {
            time: self.time.clone(),
            length: self.length,
            until: Arc::new(AtomicU64::new(self.until.load(Ordering::Relaxed))),
            sent: Arc::new(AtomicU64::new(self.sent.load(Ordering::Relaxed))),
            over: Arc::clone(&self.over),
        }
    }
}

fn micros(time: Duration) -> u64 {
    u64::try_from(time.as_micros()).unwrap_or(u64::MAX)
}

/// The session that this candidate holds, as its last read shows it.
#[derive(Debug)]
struct Own<T> {
    session: Session,
    /// The term of the session, once it has the turn.
    term: Option<(TermNumber, Lease<T>)>,
}

/// One candidate of an election, or a program that only asks who leads.
///
/// It keeps nothing on a disk. A process that starts again is a new
/// candidate, and its old session ends after [`Config::timeout`].
///
/// A dropped call leaves the candidate as it is: its session stays open until
/// the timeout, and the next call goes on with it. A program that asks who
/// leads while it waits for its own turn calls [`Election::tell`] first.
pub struct Election<P: LocalProviders, J, R> {
    providers: P,
    config: Config,
    member: Member<J, State>,
    me: CandidateId,
    data: Vec<u8>,
    beats: Beats<P, R>,
    own: Option<Own<P::Time>>,
    /// A join got no answer. It can be in the journal, or land at any later
    /// time, also when a later join of this candidate got its answer.
    joining: bool,
    /// The last read did not reach the end of the journal.
    behind: bool,
    /// The session that the candidate gives up: it gets no beat any more.
    leaving: Option<Session>,
    /// The last session that this candidate tried to end with a record.
    left: Option<Session>,
    /// The registers that go in force with the record that ends the session it
    /// leaves, once: with no answer, the candidate resigns.
    handing: Option<(Session, RegisterSet)>,
    /// Who hears of each new leader, and the last one that it heard of.
    told: Option<Told>,
}

/// See [`Election::tell`].
struct Told {
    to: UnboundedSender<Option<Leader>>,
    /// `None` before the first leader.
    last: Option<Leader>,
}

impl Told {
    fn hears(&mut self, leader: Option<Leader>) {
        if self.last != leader {
            self.last.clone_from(&leader);
            // The program stopped listening.
            let _ = self.to.unbounded_send(leader);
        }
    }
}

impl<P: LocalProviders, J: Journal, R: Registers> Election<P, J, R> {
    /// A candidate on `journal`, which nobody claims and which belongs to
    /// this election alone, with its `registers`. The others learn `data` when it
    /// leads: its address, for example. It makes no call and is in no session yet.
    ///
    /// # Panics
    ///
    /// When `config` is not valid ([`Config::valid`]), or there is no register.
    #[must_use]
    pub fn new(providers: P, journal: J, registers: R, data: Vec<u8>, config: Config) -> Self {
        assert!(config.valid(), "each value of the config is at its floor");
        let me = CandidateId(providers.random().random());
        let beats = Beats::new(providers.clone(), registers, config);
        Self {
            providers,
            config,
            member: Member::new(journal, WriterMode::Multi, State::default(), config.member),
            me,
            data,
            beats,
            own: None,
            joining: false,
            behind: false,
            leaving: None,
            left: None,
            handing: None,
            told: None,
        }
    }

    /// From here on, `to` gets who has the turn each time that a read shows
    /// a change: `None` when nobody has it any more. It works while
    /// [`Election::lead`] waits and while [`Term::lost`] runs, with no call
    /// more to the journal.
    pub fn tell(&mut self, to: UnboundedSender<Option<Leader>>) {
        self.told = Some(Told { to, last: None });
    }

    /// The state at the last read, or `None` while a read is inside a
    /// checkpoint.
    #[must_use]
    pub fn state(&self) -> Option<&State> {
        self.member.state()
    }

    /// The position after the last record that the state holds.
    #[must_use]
    pub fn position(&self) -> Seq {
        self.member.position()
    }

    /// Reads the journal to its end, and says who has the turn. The leader
    /// may be dead: its session ends after [`Config::timeout`]. The program
    /// does not become a candidate.
    ///
    /// # Errors
    ///
    /// [`Error::NoAnswer`] or [`Error::Journal`].
    pub async fn leader(&mut self) -> Result<Option<Leader>, Error> {
        self.leave_the_old_lease();
        self.read().await?.ok_or(Error::NoAnswer)?;
        // A read that ended inside a checkpoint shows no state yet.
        Ok(self.state().ok_or(Error::NoAnswer)?.leader())
    }

    /// Becomes a candidate, and waits until it has the turn. It waits for as
    /// long as another candidate leads, and while the journal does not
    /// answer.
    ///
    /// A candidate that waited can have little of its lease left when the turn
    /// comes. With less than half of [`Config::lease`], it first waits until
    /// a beat counts that it sent in the round that shows the turn, or later.
    ///
    /// # Errors
    ///
    /// [`Error::Journal`] or [`Error::Shutdown`].
    pub async fn lead(&mut self) -> Result<Term<'_, P, J, R>, Error> {
        self.leave_the_old_lease();
        let beats = self.beats.clone();
        let (number, lease) = match select(Box::pin(self.wait()), Box::pin(beats.run())).await {
            Either::Left((won, _)) => won?,
            Either::Right((stopped, _)) => match stopped? {},
        };
        Ok(Term {
            election: self,
            number,
            lease,
        })
    }

    /// Waits for the turn, while the beats go beside it.
    async fn wait(&mut self) -> Result<(TermNumber, Lease<P::Time>), Error> {
        let mut turn_since = None;
        loop {
            // Only a read of this call shows the turn: an older one can be
            // wrong by now.
            let start = self.now();
            let read = self.round().await?;
            turn_since = self.turn().and(turn_since.or(Some(start)));
            if read
                && self.state().is_some()
                && let Some((number, lease)) = self.turn()
                && lease.held()
                && (lease.left() >= self.config.lease / 2 || self.beats.counts_from() >= turn_since)
            {
                return Ok((number, lease));
            }
            self.pause().await?;
        }
    }

    /// Gives up the session of this candidate, with the turn or without it,
    /// and waits until the journal took that. A dropped call can be made
    /// again. Without this call, the others wait for the timeout.
    ///
    /// A join of a dropped [`Election::lead`] can still be on its way, and
    /// land after this call. Then the others wait for the timeout too.
    ///
    /// # Errors
    ///
    /// [`Error::Journal`] or [`Error::Shutdown`].
    pub async fn resign(&mut self) -> Result<(), Error> {
        // A read shows the session that a join with no answer opened, and the end
        // of the one that it left.
        let mut looked = !self.joining && !self.is_leaving();
        loop {
            // The lease ends before the resignation is on its way.
            if let Some(own) = &self.own {
                own.end();
                self.leaving = Some(own.session);
                self.beats.give_up();
            }
            if !looked {
                looked = self.read().await?.is_some() && self.state().is_some();
                if !looked {
                    self.pause().await?;
                }
                continue;
            }
            let Some(session) = self.leaving else {
                return Ok(());
            };
            // The answer can show one more session: an older join landed.
            self.left = Some(session);
            if self.propose(&Command::Resign { session }).await?.is_none() {
                self.pause().await?;
                looked = self.read().await?.is_some();
            }
        }
    }

    /// Nothing renews the lease of an earlier term again: it runs out, or
    /// ends with the session.
    fn leave_the_old_lease(&mut self) {
        if let Some(Own {
            term: Some((_, lease)),
            ..
        }) = &mut self.own
        {
            *lease = lease.renew_apart();
            self.beats.keep_to(lease.clone());
        }
    }

    /// One round of a candidate: it reads the journal, opens a session or leaves the
    /// one that is over, ends one silent session, and makes the journal
    /// shorter when it leads. True when the read got its answer.
    async fn round(&mut self) -> Result<bool, Error> {
        let read = self.read().await?.is_some();
        self.stay().await?;
        // A candidate that cannot read does not know who is silent.
        if read && !self.hand_on() {
            self.end_a_silent_one().await?;
            self.shorten().await?;
        }
        Ok(read)
    }

    /// Reads the journal to its end. `None` when it did not answer.
    async fn read(&mut self) -> Result<Option<Seq>, Error> {
        let began = self.now();
        let read = answered(self.member.sync().await);
        self.behind = !matches!(read, Ok(Some(_)));
        self.learn((!self.behind).then_some(began), true);
        read
    }

    /// Writes `command`, and learns what it did when the journal answers.
    async fn propose(&mut self, command: &Command) -> Result<Option<Applied<Outcome>>, Error> {
        let began = self.now();
        let joins = matches!(command, Command::Join { .. });
        let before = self.joining;
        // Before the write: the caller can drop this call.
        self.joining |= joins;
        let applied = answered(self.member.propose(command).await);
        if joins && matches!(applied, Ok(Some(_))) {
            self.joining = before;
        }
        // The record landed after the call began, and the state holds it.
        let landed = matches!(applied, Ok(Some(_)));
        self.learn(landed.then_some(began), false);
        applied
    }

    /// Leaves the session of this candidate when it is over, and opens one when
    /// there is none.
    async fn stay(&mut self) -> Result<(), Error> {
        // A lapse is final: an answer that comes now brings no session back.
        if let Some(own) = &self.own
            && self.beats.is_over()
        {
            own.end();
            self.leaving = Some(own.session);
        }
        if let Some(session) = self.leaving {
            if self.is_leaving() {
                return Ok(());
            }
            self.left = Some(session);
            let handed = self.handing.take().filter(|(of, _)| *of == session);
            let command = match handed {
                Some((session, set)) => Command::Hand { session, set },
                None => Command::Resign { session },
            };
            self.propose(&command).await?;
            return Ok(());
        }
        // A fold that restarted from the floor does not know the session of
        // this candidate yet, and the last join can be in the part that this
        // candidate did not read.
        let is_known = self.state().is_some() && !(self.joining && self.behind);
        if self.own.is_some() || !is_known || !self.beats.is_heard() {
            return Ok(());
        }
        let join = Command::Join {
            candidate: self.me,
            sent: micros(self.now()),
            data: self.data.clone(),
        };
        self.propose(&join).await.map(|_| ())
    }

    /// Can the end of the session that it leaves be in the part of the journal that
    /// this candidate did not read? One more record would only make a slow journal
    /// slower.
    fn is_leaving(&self) -> bool {
        self.behind && self.left.is_some() && self.left == self.leaving
    }

    /// Gives up the turn when the registers of now are not good: the next round puts
    /// others in force with the record that ends the session ([`Self::stay`]), and every
    /// candidate joins again. Whether it did.
    ///
    /// The lease ends before the record is on its way, which can land at any later
    /// time. The record waits for the next round, so [`Term::lost`] ends with the
    /// lease, and not after a call of a slow journal.
    fn hand_on(&mut self) -> bool {
        let Some((_, lease)) = self.turn().filter(|(_, lease)| lease.held()) else {
            return false;
        };
        let (Some(own), Some(set)) = (&self.own, self.beats.next_set()) else {
            return false;
        };
        lease.end_session();
        self.leaving = Some(own.session);
        self.handing = Some((own.session, set));
        self.beats.give_up();
        true
    }

    /// Ends the first session that was silent for the timeout.
    async fn end_a_silent_one(&mut self) -> Result<(), Error> {
        if let Some(session) = self.beats.silent() {
            let by = self.me;
            self.propose(&Command::Expire { session, by }).await?;
        }
        Ok(())
    }

    /// Writes a checkpoint when the journal is long, and truncates to it.
    /// Only the leader does it, so that two checkpoints seldom mix.
    async fn shorten(&mut self) -> Result<(), Error> {
        if self.turn().is_none() {
            return Ok(());
        }
        if self.checkpoint_is_due() {
            let written = match self.member.checkpoint().await {
                // The checkpoint of another leader got in its way. The next
                // round looks again.
                Err(MemberError::NotTaken) => Ok(None),
                written => answered(written),
            };
            self.learn(None, false);
            written?;
        }
        // A truncate with no answer goes again: it needs no new checkpoint.
        if self.member.checkpoint_taken() > Some(self.floor()) {
            answered(self.member.truncate().await)?;
        }
        Ok(())
    }

    /// The first position of the journal, as the last answer shows it.
    fn floor(&self) -> Seq {
        self.member.view().map_or(Seq(0), |view| view.first_seq)
    }

    /// Did [`Config::checkpoint_every`] records land after the last
    /// checkpoint?
    fn checkpoint_is_due(&self) -> bool {
        let last = self.member.checkpoint_taken().unwrap_or(self.floor());
        self.position().0.saturating_sub(last.0) >= self.config.checkpoint_every
    }

    /// The term of this candidate, when its last read shows that it has the
    /// turn.
    fn turn(&self) -> Option<(TermNumber, Lease<P::Time>)> {
        self.own.as_ref()?.term.clone()
    }

    /// Takes what the fold shows. `began` is when the call began that showed it,
    /// or `None` when no new answer did. `read` says that it was a read to the end
    /// of the journal.
    fn learn(&mut self, began: Option<Duration>, read: bool) {
        // A fold that starts again from a checkpoint shows nothing until it
        // read all of it. What this candidate knew stays until then.
        let Some(state) = self.member.state() else {
            return;
        };
        if let Some(told) = &mut self.told {
            told.hears(state.leader());
        }
        let session = state.session_of(self.me).map(|(session, _)| session);
        if self.leaving != session {
            self.leaving = None;
        }
        if self.own.as_ref().map(|own| own.session) != session {
            if let Some(own) = self.own.take() {
                own.end();
            }
            self.own = session.map(|session| Own {
                session,
                term: None,
            });
        }
        if let Some(own) = &mut self.own
            && own.term.is_none()
            && let Some(leader) = state.leader()
            && leader.candidate == self.me
        {
            let lease = Lease::new(self.providers.time().clone(), self.config.lease);
            own.term = Some((leader.term, lease));
        }
        let term = self.own.as_ref().and_then(|own| own.term.as_ref());
        let lease = term.map(|(_, lease)| lease.clone());
        let seen = (state, self.member.position());
        self.beats.follow(began, read, seen, session, lease);
    }

    async fn pause(&self) -> Result<(), Error> {
        self.config.pause(&self.providers).await
    }

    /// The clock for times that two machines compare: it can drift.
    fn now(&self) -> Duration {
        self.providers.time().timer()
    }
}

impl<T: LocalTimeProvider> Own<T> {
    /// The session is over for its own candidate.
    fn end(&self) {
        if let Some((_, lease)) = &self.term {
            lease.end_session();
        }
    }
}

/// The turn of a leader ([`Election::lead`]).
///
/// A dropped term is not given up: the session stays open until the timeout.
/// [`Term::resign`] gives it up at once.
pub struct Term<'a, P: LocalProviders, J, R> {
    election: &'a mut Election<P, J, R>,
    number: TermNumber,
    lease: Lease<P::Time>,
}

impl<P: LocalProviders, J: Journal, R: Registers> Term<'_, P, J, R> {
    /// The number of the term. No other candidate ever has it, and the next
    /// leader has a higher one.
    #[must_use]
    pub fn number(&self) -> TermNumber {
        self.number
    }

    /// The lease of the term, for the work that runs beside
    /// [`Term::lost`].
    #[must_use]
    pub fn lease(&self) -> Lease<P::Time> {
        self.lease.clone()
    }

    /// The candidate that leads, to look at its state.
    #[must_use]
    pub fn election(&self) -> &Election<P, J, R> {
        self.election
    }

    /// Keeps the turn, and ends when it is lost. A program polls it for as
    /// long as it leads: nothing else sends the beats of the session.
    ///
    /// # Errors
    ///
    /// [`Error::Journal`] or [`Error::Shutdown`]. The term is then lost too.
    pub async fn lost(&mut self) -> Result<Lost, Error> {
        let beats = self.election.beats.clone();
        match select(Box::pin(self.follow()), Box::pin(beats.run())).await {
            Either::Left((lost, _)) => lost,
            Either::Right((stopped, _)) => match stopped? {},
        }
    }

    /// Follows the journal until the turn is lost, while the beats go beside it.
    async fn follow(&mut self) -> Result<Lost, Error> {
        loop {
            if self.election.turn().map(|(number, _)| number) != Some(self.number) {
                return Ok(Lost::Ended);
            }
            if !self.lease.held() {
                return Ok(Lost::Silent);
            }
            let time = self.election.providers.time().clone();
            let ended = {
                let mut round = pin!(async {
                    self.election.round().await?;
                    if self.lease.held() {
                        self.election.pause().await?;
                    }
                    Ok(())
                });
                // A read inside the round moves the end of the lease. So
                // a checkpoint on a slow journal comes to its end.
                loop {
                    let left = self.lease.left();
                    if left.is_zero() {
                        // The round is cut short. A write of it has no answer.
                        break Ok(());
                    }
                    match time.timeout(left, round.as_mut()).await {
                        Ok(ended) => break ended,
                        Err(TimeError::Elapsed) => {}
                        Err(TimeError::Shutdown) => break Err(Error::Shutdown),
                    }
                }
            };
            if let Err(error) = ended {
                self.lease.stop();
                return Err(error);
            }
            self.election.learn(None, false);
        }
    }

    /// Gives up the turn, so that the next candidate leads at once
    /// ([`Election::resign`]).
    ///
    /// # Errors
    ///
    /// [`Error::Journal`] or [`Error::Shutdown`].
    pub async fn resign(self) -> Result<(), Error> {
        self.election.resign().await
    }
}
