//! The beats of one candidate: a loop for each register, beside every call of
//! the journal.
//!
//! The candidate reads the journal and the loops call the registers, and both
//! write what they learn in one [`Beats`]. So a slow journal delays no beat, and
//! each side moves the lease at once.

use std::convert::Infallible;
use std::fmt;
use std::pin::pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use futures::FutureExt;
use futures::future::select_all;
use futures::stream::{FuturesUnordered, StreamExt};
use moonpool_core::{LocalProviders, LocalTimeProvider};
use paros_consensus::journal::Seq;
use paros_protocol::{BeatRequest, OpenSessions, SessionBeat, Status};

use super::command::{RegisterSet, Session};
use super::pulse::{Pulse, Shown};
use super::registers::Registers;
use super::state::State;
use super::{Config, Error, Lease};

/// What a candidate learned from the journal and from the registers. A clone
/// shares it.
pub(super) struct Beats<P: LocalProviders, R> {
    providers: P,
    registers: R,
    config: Config,
    known: Arc<Mutex<Known<P::Time>>>,
}

impl<P: LocalProviders, R: Clone> Clone for Beats<P, R> {
    fn clone(&self) -> Self {
        Self {
            providers: self.providers.clone(),
            registers: self.registers.clone(),
            config: self.config,
            known: Arc::clone(&self.known),
        }
    }
}

impl<P: LocalProviders, R> fmt::Debug for Beats<P, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Beats").finish_non_exhaustive()
    }
}

struct Known<T> {
    pulse: Pulse,
    /// What the last whole state showed.
    open: Option<OpenSessions>,
    /// When the last read that came to the end of the journal began.
    read: Option<Duration>,
    /// When the last call that showed the turn of this candidate began.
    turn: Option<Duration>,
    /// The lease of the current term.
    lease: Option<Lease<T>>,
    /// The session that leads in that term, and when this candidate learned of it.
    leads_from: Option<(Session, Duration)>,
}

impl<P: LocalProviders, R: Registers> Beats<P, R> {
    pub(super) fn new(providers: P, registers: R, config: Config) -> Self {
        let known = Known {
            pulse: Pulse::new(registers.count(), config.lease, config.timeout),
            open: None,
            read: None,
            turn: None,
            lease: None,
            leads_from: None,
        };
        Self {
            providers,
            registers,
            config,
            known: Arc::new(Mutex::new(known)),
        }
    }

    fn known(&self) -> MutexGuard<'_, Known<P::Time>> {
        // Each change of it is whole, so a panic beside it breaks nothing.
        self.known.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn now(&self) -> Duration {
        self.providers.time().timer()
    }

    /// Sends the beats, until the runtime shuts down.
    pub(super) async fn run(&self) -> Result<Infallible, Error> {
        let loops = (0..self.registers.count()).map(|register| Box::pin(self.keep(register)));
        select_all(loops).await.0
    }

    /// Calls one register again and again. A call does not wait for the answer to the
    /// one before, so a slow answer delays no beat.
    async fn keep(&self, register: usize) -> Result<Infallible, Error> {
        let mut open = FuturesUnordered::new();
        loop {
            open.push(self.call(register));
            let mut pause = pin!(self.config.pause(&self.providers).fuse());
            loop {
                futures::select_biased! {
                    () = open.select_next_some() => {}
                    slept = pause => break slept?,
                }
            }
        }
    }

    /// Sends one beat to `register`, and takes the answer. After one timeout an
    /// answer counts for nothing, so the call ends then.
    async fn call(&self, register: usize) {
        let sent = self.now();
        let request = self.next(sent);
        let beat = request.beat.map(|beat| Session(Seq(beat.session)));
        let asked = self.registers.beat(register, request);
        let reply = self.providers.time().timeout(self.config.timeout, asked);
        // A machine with no plan holds no register.
        let reply = reply.await.ok().flatten();
        let Some(reply) = reply.filter(|reply| reply.status() == Status::Done) else {
            self.known().pulse.misses(register, sent);
            return;
        };
        let beats = reply.beats.iter();
        let shown = Shown {
            sent,
            beat,
            birth: reply.birth,
            beats: beats
                .map(|beat| (Session(Seq(beat.session)), beat.number))
                .collect(),
        };
        let mut known = self.known();
        known.pulse.answers(self.now(), register, &shown);
        known.renew(self.now());
    }

    /// The next call of a register, sent just after `now`.
    fn next(&self, now: Duration) -> BeatRequest {
        let mut known = self.known();
        // The beats alone would keep the turn for a candidate that cannot read, and
        // so cannot lead.
        let reads = known
            .read
            .is_some_and(|read| now.saturating_sub(read) < self.config.lease);
        let beat = reads.then(|| known.pulse.beat(now)).flatten();
        known.renew(now);
        BeatRequest {
            cell: 0,
            election: 0,
            beat: beat.map(|(session, number)| SessionBeat {
                session: session.0.0,
                number,
            }),
            open: known.open.clone(),
        }
    }

    /// A call of the journal that began at `began` showed `state`, at `position`.
    /// `to_the_end` says that it was a read that came to the end. `own` is the
    /// session of this candidate, and `lease` the one of its term, when it has the
    /// turn.
    pub(super) fn follow(
        &self,
        began: Option<Duration>,
        to_the_end: bool,
        (state, position): (&State, Seq),
        own: Option<Session>,
        lease: Option<Lease<P::Time>>,
    ) {
        let mut known = self.known();
        let sessions = || state.sessions().map(|(session, _)| session);
        let joined = state
            .sessions()
            .find(|(session, _)| Some(*session) == own)
            .map(|(session, row)| (session, Duration::from_micros(row.sent)));
        known.pulse.follow(sessions(), joined, state.registers());
        known.open = Some(OpenSessions {
            position: position.0,
            sessions: sessions().map(|session| session.0.0).collect(),
        });
        if to_the_end {
            known.read = known.read.max(began);
        }
        known.turn = if lease.is_some() {
            known.turn.max(began)
        } else {
            None
        };
        let leader = own.filter(|_| lease.is_some());
        if known.leads_from.map(|(session, _)| session) != leader {
            known.leads_from = leader.map(|session| (session, self.now()));
        }
        known.lease = lease;
        known.renew(self.now());
    }

    /// The answers of the registers renew `lease` from now on, and no older one.
    pub(super) fn keep_to(&self, lease: Lease<P::Time>) {
        self.known().lease = Some(lease);
    }

    /// The candidate gives its session up: no beat keeps it any more.
    pub(super) fn give_up(&self) {
        self.known().pulse.give_up();
    }

    /// Is the session over for its candidate?
    pub(super) fn is_over(&self) -> bool {
        self.known().pulse.is_over(self.now())
    }

    /// Does a majority of the registers answer?
    pub(super) fn is_heard(&self) -> bool {
        self.known().pulse.is_heard(self.now())
    }

    /// The registers that the leader puts in force, when others are better.
    pub(super) fn next_set(&self) -> Option<RegisterSet> {
        let mut known = self.known();
        let (_, leads_from) = known.leads_from?;
        known.pulse.next_set(self.now(), leads_from)
    }

    /// The first session of another candidate that is silent.
    pub(super) fn silent(&self) -> Option<Session> {
        self.known().pulse.silent()
    }

    /// From when the beats of the session count.
    pub(super) fn counts_from(&self) -> Option<Duration> {
        self.known().pulse.counts_from()
    }
}

impl<T: LocalTimeProvider> Known<T> {
    /// The lease ends one lease after the earlier of the time from which the beats
    /// count and the start of the last call that showed the turn.
    fn renew(&mut self, now: Duration) {
        let Some(lease) = &self.lease else {
            return;
        };
        if self.pulse.is_over(now) {
            lease.end_session();
        } else if let (Some(beats), Some(turn)) = (self.pulse.counts_from(), self.turn) {
            lease.renew(beats.min(turn));
        }
    }
}
