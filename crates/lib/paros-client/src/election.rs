//! The election of one leader, on a journal with many writers.
//!
//! ```text
//! let mut election = Election::new(providers, journal, my_address, Config::DEFAULT);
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
//! ([`state`] has the rules). A candidate opens a **session**, and renews it.
//! The oldest open session has the turn. A session that is silent for
//! [`Config::timeout`] is ended by any other candidate. The leader writes a
//! checkpoint and truncates the journal ([`Config::checkpoint_every`]).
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
//! that the turn moved, or when no renewal of the leader landed for
//! [`Config::lease`]. A leader also stops its renewals when no read of it
//! reached the end of the journal for that time: another candidate can then
//! take the turn. A [`Lease`] says the same with no call, from the clock:
//! a leader that was stopped for a while asks it before it goes on. The lease
//! is shorter than the timeout of the others. So a leader stops before the
//! others replace it, while its clock and theirs run at the same speed and no
//! candidate ends its session early. Nothing that must be safe rests on this.
//!
//! **A write with no answer** can land later, or never. The election never
//! asks what became of one: it reads the state again. Each command but the
//! join names its session, which has a name that is never used again, and
//! each renewal has a number. A join that lands after its candidate left
//! opens a session that nobody renews, and the others end it after
//! [`Config::timeout`].
//!
//! **Precondition: only the election writes to its journal and truncates
//! it, and nobody claims it.** While a claim holds, the journal refuses every
//! command of every candidate, until somebody releases it. A foreign record
//! is void. A foreign truncate can take the
//! checkpoint away: then every new candidate gets [`Error::Journal`].

pub mod command;
pub mod state;

mod clock;

use std::fmt;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use futures::channel::mpsc::UnboundedSender;
use moonpool_core::{LocalProviders, LocalTimeProvider, RandomProvider, TimeError};
use paros_consensus::journal::Seq;
use paros_replicated_state_machine::journal::{CallError, Journal};
use paros_replicated_state_machine::{Applied, Error as MemberError, Member, Tunables, WriterMode};

use clock::{Renewals, Silence};
use command::{CandidateId, Command, Session};
pub use state::{Leader, State, TermNumber};
use state::{Outcome, Row};

/// The times and the sizes of an election. Every candidate of one election
/// uses the same ones.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Config {
    /// The shortest pause between two reads of the journal. The pause is
    /// random, up to two times this, so that candidates do not write all at
    /// once. Floor: above zero.
    pub poll: Duration,
    /// The time between two renewals of the leader. A candidate that waits
    /// renews at half of `lease`, or at this time when it is longer. Floor:
    /// above zero.
    pub heartbeat: Duration,
    /// How long a leader leads after the last renewal of its own that
    /// landed. Floor: above `heartbeat` and two times `poll`, the longest
    /// time between two renewals on a journal that answers at once. Keep it
    /// at or above [`Config::lease_for`] the call timeout of the journal
    /// ([`Config::outlives`] checks that): below it, one lost
    /// answer can end a term on a slow journal. The leader
    /// does not renew inside a checkpoint, so keep it also above the time to
    /// write one, `heartbeat`, two times `poll` and one write. And a candidate
    /// must read faster than all of them write. Each one that waits writes a
    /// record in each half of `lease`, and the leader at most one for each
    /// read and write of its own. So keep that half well above the time of the
    /// calls that read one record of each candidate, `member.read_max` in a
    /// call.
    pub lease: Duration,
    /// How long a session is silent before another candidate ends it.
    /// Floor: above `lease`, by more than the clocks of two machines drift
    /// apart in this time, and above half of `lease` and two times `poll`,
    /// the longest time between two renewals of a candidate that waits. One
    /// that loses a renewal can lose its place, when `timeout` is below
    /// `lease` and four times `poll` or the journal is slow: then it joins
    /// again.
    pub timeout: Duration,
    /// The leader writes a checkpoint at this many records after the last
    /// one, and then truncates to it. Floor: 8, more than the records of the
    /// checkpoint of a small state.
    pub checkpoint_every: u64,
    /// How the election reads the journal and cuts its checkpoints.
    pub member: Tunables,
}

impl Config {
    /// A read each 500 ms to 1 s, a renewal of the leader each 4 seconds, a
    /// lease of 14 seconds, a timeout of 17 seconds, a checkpoint each 256
    /// records. The lease is [`Config::lease_for`] a call timeout of 3
    /// seconds, the default of the journal. The heartbeat is the longest that
    /// leaves that lease as it is (it stays below the two slow calls of step
    /// 2 of [`Config::lease_for`]): each renewal is a write on every member of
    /// the journal, and a cell on a slow disk has no time to spare for more.
    pub const DEFAULT: Self = Self {
        poll: Duration::from_millis(500),
        heartbeat: Duration::from_secs(4),
        lease: Duration::from_secs(14),
        timeout: Duration::from_secs(17),
        checkpoint_every: 256,
        member: Tunables::DEFAULT,
    };

    /// Is each value at or above its floor?
    #[must_use]
    pub fn valid(&self) -> bool {
        !self.poll.is_zero()
            && !self.heartbeat.is_zero()
            && self.heartbeat + 2 * self.poll < self.lease
            && self.lease < self.timeout
            // A candidate that waits renews at half of the lease.
            && self.lease / 2 + 2 * self.poll < self.timeout
            && self.checkpoint_every >= 8
    }

    /// The lease that outlives one renewal that landed and whose answer was
    /// lost, on a slow journal: that write takes all of `call`, the call
    /// timeout of the journal, and each other call takes up to three quarters
    /// of it.
    ///
    /// A leader makes one call after the other, and it leads for one lease
    /// from the time when it sent the last renewal that it saw land:
    ///
    /// 1. The write of this renewal, and the read that shows what it did.
    /// 2. A pause of at most two times `poll`, and the read of the next
    ///    round. When `heartbeat` is longer than step 1, the next renewal
    ///    waits for it.
    /// 3. The next renewal: it lands, and its answer is lost.
    /// 4. A pause, and the read that shows that it landed.
    ///
    /// The calls that end the session of a silent candidate, write a
    /// checkpoint and truncate are not in it. A leader can still lose its turn
    /// when each call takes all of `call`, or when the renewal did not land.
    #[must_use]
    pub fn lease_for(poll: Duration, heartbeat: Duration, call: Duration) -> Duration {
        let slow = call * 3 / 4;
        4 * poll + (2 * slow).max(heartbeat) + slow + call + slow
    }

    /// Is the lease at or above [`Config::lease_for`] a journal whose call
    /// timeout is `call`? A shorter one is as safe, but a live leader loses
    /// its turn more often.
    #[must_use]
    pub fn outlives(&self, call: Duration) -> bool {
        self.lease >= Self::lease_for(self.poll, self.heartbeat, call)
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
    /// No renewal landed for [`Config::lease`], or the leader sent none,
    /// because it could not read the journal. The session may still be
    /// open: then [`Election::lead`] can win the same term again.
    Silent,
}

/// The time until which a leader leads, read from its clock. Each clone
/// shows the same lease, also while [`Term::lost`] renews it.
#[derive(Clone, Debug)]
pub struct Lease<T> {
    time: T,
    /// Microseconds on the clock of the leader. Zero once the term ended.
    until: Arc<AtomicU64>,
    /// When the last write that landed was sent, in microseconds on the same
    /// clock.
    sent: Arc<AtomicU64>,
    /// The session is over. Every lease of one session shares this, so none
    /// outlives it.
    over: Arc<AtomicBool>,
}

impl<T: LocalTimeProvider> Lease<T> {
    fn new(time: T) -> Self {
        Self {
            time,
            until: Arc::new(AtomicU64::new(0)),
            sent: Arc::new(AtomicU64::new(0)),
            over: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Does the leader still lead, by its clock? Once false, it can be true
    /// again only inside [`Term::lost`], when a late answer shows a renewal
    /// that landed in time. After the end of a term it stays false: a new
    /// term, also with the same number, has a new lease.
    #[must_use]
    pub fn held(&self) -> bool {
        !self.left().is_zero()
    }

    /// How long the leader leads if no other renewal lands.
    #[must_use]
    pub fn left(&self) -> Duration {
        if self.over.load(Ordering::Relaxed) {
            return Duration::ZERO;
        }
        Duration::from_micros(self.until.load(Ordering::Relaxed)).saturating_sub(self.time.timer())
    }

    /// When the leader sent the last renewal that landed, or its join: a
    /// time of [`LocalTimeProvider::timer`]. The journal showed that the
    /// leader had its turn at some time after this one. So a leader that has a doubt at a time
    /// `t`, such as a refusal of another journal, waits until this is above
    /// `t`: it then still has the turn, or [`Term::lost`] ends.
    #[must_use]
    pub fn sent(&self) -> Duration {
        Duration::from_micros(self.sent.load(Ordering::Relaxed))
    }

    /// The write that was sent at `sent` landed: the leader leads for
    /// `lease` from then on.
    fn renew(&self, sent: Duration, lease: Duration) {
        self.sent.store(micros(sent), Ordering::Relaxed);
        self.until.store(micros(sent + lease), Ordering::Relaxed);
    }

    /// The leader leads no more, until a renewal lands.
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
    renewals: Renewals,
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
pub struct Election<P: LocalProviders, J> {
    providers: P,
    config: Config,
    member: Member<J, State>,
    me: CandidateId,
    data: Vec<u8>,
    silence: Silence,
    own: Option<Own<P::Time>>,
    /// A join got no answer. It can be in the journal, or land at any later
    /// time, also when a later join of this candidate got its answer.
    joining: bool,
    /// The last read did not reach the end of the journal.
    behind: bool,
    /// When a read last reached the end of the journal.
    read_at: Option<Duration>,
    /// The session that the candidate gives up: it is never renewed again.
    leaving: Option<Session>,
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

impl<P: LocalProviders, J: Journal> Election<P, J> {
    /// A candidate on `journal`, which nobody claims and which belongs to
    /// this election alone. The others learn `data` when it leads: its address,
    /// for example. It makes no call and is in no session yet.
    ///
    /// # Panics
    ///
    /// When `config` is not valid ([`Config::valid`]).
    #[must_use]
    pub fn new(providers: P, journal: J, data: Vec<u8>, config: Config) -> Self {
        assert!(config.valid(), "each value of the config is at its floor");
        let me = CandidateId(providers.random().random());
        Self {
            providers,
            config,
            member: Member::new(journal, WriterMode::Multi, State::default(), config.member),
            me,
            data,
            silence: Silence::default(),
            own: None,
            joining: false,
            behind: false,
            read_at: None,
            leaving: None,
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
    /// a renewal lands that it sent in the round that shows the turn, or
    /// later.
    ///
    /// # Errors
    ///
    /// [`Error::Journal`] or [`Error::Shutdown`].
    pub async fn lead(&mut self) -> Result<Term<'_, P, J>, Error> {
        self.leave_the_old_lease();
        let mut turn_since = None;
        loop {
            // Only a read of this call shows the turn: an older one can be
            // wrong by now.
            let start = self.now();
            let read = self.round().await?;
            // The round that shows the turn counts: it reads before it renews.
            turn_since = self.turn().and(turn_since.or(Some(start)));
            if read
                && self.state().is_some()
                && let Some((number, lease)) = self.turn()
                && lease.held()
                && (lease.left() >= self.config.lease / 2 || self.renewed_since(turn_since))
            {
                return Ok(Term {
                    election: self,
                    number,
                    lease,
                });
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
        // A read shows the session that a join with no answer opened.
        let mut looked = !self.joining;
        loop {
            // The lease ends before the resignation is on its way.
            if let Some(own) = &self.own {
                own.end();
                self.leaving = Some(own.session);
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
            if self.propose(&Command::Resign { session }).await?.is_none() {
                self.pause().await?;
                self.read().await?;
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
        }
    }

    /// One round of a candidate: it reads the journal, writes what keeps or
    /// opens its session, ends one silent session, and makes the journal
    /// shorter when it leads. True when the read got its answer.
    async fn round(&mut self) -> Result<bool, Error> {
        let read = self.read().await?.is_some();
        self.stay().await?;
        // A candidate that cannot read does not know who is silent.
        if read {
            self.end_a_silent_one().await?;
            self.shorten().await?;
        }
        Ok(read)
    }

    /// Reads the journal to its end. `None` when it did not answer.
    async fn read(&mut self) -> Result<Option<Seq>, Error> {
        let read = answered(self.member.sync().await);
        self.behind = !matches!(read, Ok(Some(_)));
        if !self.behind {
            self.read_at = Some(self.now());
        }
        self.learn(None);
        read
    }

    /// Writes `command`, and learns what it did when the journal answers.
    async fn propose(&mut self, command: &Command) -> Result<Option<Applied<Outcome>>, Error> {
        let sent = self.now();
        let joins = matches!(command, Command::Join { .. });
        let before = self.joining;
        // Before the write: the caller can drop this call.
        self.joining |= joins;
        let applied = answered(self.member.propose(command).await);
        let opened = match (&applied, command) {
            (Ok(Some(applied)), Command::Join { .. }) if applied.outcome == Outcome::Done => {
                Some((Session(applied.seq), sent))
            }
            _ => None,
        };
        if joins && matches!(applied, Ok(Some(_))) {
            self.joining = before;
        }
        self.learn(opened);
        applied
    }

    /// Keeps the session of this candidate open, or opens one.
    async fn stay(&mut self) -> Result<(), Error> {
        let now = self.now();
        if let Some(session) = self.leaving {
            self.propose(&Command::Resign { session }).await?;
        }
        // A fold that restarted from the floor does not know the session of
        // this candidate yet.
        if self.leaving.is_some() || self.state().is_none() {
            return Ok(());
        }
        let landed = self.row().map(|(_, row)| row.number);
        let waits = self.turn().is_none();
        let heartbeat = clock::heartbeat(&self.config, waits);
        let reads = self
            .read_at
            .is_some_and(|at| now.saturating_sub(at) <= self.config.lease);
        let command = match (&mut self.own, landed) {
            (Some(own), Some(landed)) => {
                // Only a read to the end of the journal gives a term. The
                // writes alone would keep the turn for a candidate that
                // cannot lead.
                if !reads || !own.renewals.due(now, heartbeat) {
                    return Ok(());
                }
                Command::Renew {
                    session: own.session,
                    number: own.renewals.send(landed, now, self.config.lease),
                }
            }
            // The last join can be in the part that this candidate did not
            // read.
            _ if self.joining && self.behind => return Ok(()),
            _ => Command::Join {
                candidate: self.me,
                data: self.data.clone(),
            },
        };
        self.propose(&command).await.map(|_| ())
    }

    /// Ends the first session that was silent for the timeout.
    async fn end_a_silent_one(&mut self) -> Result<(), Error> {
        let own = self.own.as_ref().map(|own| own.session);
        let over = self.silence.over(own, self.now(), self.config.timeout);
        if let Some((session, last)) = over {
            self.propose(&Command::Expire { session, last }).await?;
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
            self.learn(None);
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

    /// The open session of this candidate in the state.
    fn row(&self) -> Option<(Session, &Row)> {
        self.state()?.session_of(self.me)
    }

    /// The term of this candidate, when its last read shows that it has the
    /// turn.
    fn turn(&self) -> Option<(TermNumber, Lease<P::Time>)> {
        self.own.as_ref()?.term.clone()
    }

    /// Did a renewal land that this candidate sent at `since` or later?
    fn renewed_since(&self, since: Option<Duration>) -> bool {
        let landed = self.own.as_ref().and_then(|own| own.renewals.landed());
        since.is_some_and(|since| landed >= Some(since))
    }

    /// Takes what the fold shows. `opened` is the session that a join opened,
    /// and the time just before the join was sent.
    fn learn(&mut self, opened: Option<(Session, Duration)>) {
        let now = self.now();
        // A fold that starts again from a checkpoint shows nothing until it
        // read all of it. What this candidate knew stays until then.
        let Some(state) = self.member.state() else {
            return;
        };
        self.silence.look(state, now);
        if let Some(told) = &mut self.told {
            told.hears(state.leader());
        }
        let row = state.session_of(self.me);
        let session = row.map(|(session, _)| session);
        if self.leaving != session {
            self.leaving = None;
        }
        if self.own.as_ref().map(|own| own.session) != session {
            if let Some(own) = self.own.take() {
                own.end();
            }
            self.own = session.map(|session| Own {
                session,
                renewals: Renewals::of_join(
                    opened
                        .filter(|(opened, _)| *opened == session)
                        .map(|(_, sent)| sent),
                ),
                term: None,
            });
        }
        let (Some(own), Some((_, row))) = (&mut self.own, row) else {
            return;
        };
        own.renewals.land(row.number);
        let leader = state.leader().filter(|leader| leader.candidate == self.me);
        if let Some(leader) = leader
            && own.term.is_none()
        {
            own.term = Some((leader.term, Lease::new(self.providers.time().clone())));
        }
        if let (Some((_, lease)), Some(sent), None) =
            (&own.term, own.renewals.landed(), self.leaving)
        {
            lease.renew(sent, self.config.lease);
        }
    }

    async fn pause(&self) -> Result<(), Error> {
        let more = self.providers.random().random_ratio();
        let pause = self.config.poll + self.config.poll.mul_f64(more);
        let slept = self.providers.time().sleep(pause).await;
        slept.map_err(|_| Error::Shutdown)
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
pub struct Term<'a, P: LocalProviders, J> {
    election: &'a mut Election<P, J>,
    number: TermNumber,
    lease: Lease<P::Time>,
}

impl<P: LocalProviders, J: Journal> Term<'_, P, J> {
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
    pub fn election(&self) -> &Election<P, J> {
        self.election
    }

    /// Keeps the turn, and ends when it is lost. A program polls it for as
    /// long as it leads: nothing else renews the session.
    ///
    /// # Errors
    ///
    /// [`Error::Journal`] or [`Error::Shutdown`]. The term is then lost too.
    pub async fn lost(&mut self) -> Result<Lost, Error> {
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
                    self.election.pause().await
                });
                // A renewal inside the round moves the end of the lease. So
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
            self.election.learn(None);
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
