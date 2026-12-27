//! The line between a member and the registers of the election.
//!
//! It brings the faults of a network, more often than the simulated one does by
//! itself: a call or its answer is lost, an old call comes again, and the member
//! is cut from some registers, or from all, for a while. A cut has one direction. When it
//! loses the answers alone, a register holds beats whose candidate knows of no
//! answer.

use std::sync::PoisonError;
use std::time::Duration;

use moonpool_sim::RandomProvider;
use paros_client::election::Registers;
use paros_protocol::{BeatReply, BeatRequest, SessionBeat, Status};
use paros_replicated_state_machine::journal::Journal;

use super::{LANDS, Line, WAITING};
use crate::event::Event;
use crate::planted::Break;

/// The cut of a member from one register.
#[derive(Clone, Copy, Default)]
pub(super) struct Away {
    /// It ends at this time of the world, in milliseconds.
    until: u64,
    /// The calls come to the register, and their answers are lost.
    is_deaf: bool,
}

/// What a message to a register, or its answer, meets.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Fate {
    Lands,
    CallLost,
    AnswerLost,
}

impl<J: Journal, R: Registers> Line<J, R> {
    /// Cuts the member for `long` from the registers that `takes` names: no call
    /// comes to one, or with `is_deaf` no answer comes back.
    pub fn away(&self, long: Duration, is_deaf: bool, takes: impl Fn(usize) -> bool) {
        let until = self.after(long);
        let hit = self.away.iter().enumerate().filter(|(at, _)| takes(*at));
        for (_, away) in hit {
            *away.lock().unwrap_or_else(PoisonError::into_inner) = Away { until, is_deaf };
        }
    }

    fn fate(&self, register: usize) -> Fate {
        let away = *self.away[register]
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let is_cut = self.registry.now() < away.until && !self.registry.calm();
        let is_deaf = if is_cut {
            away.is_deaf
        } else if self.strikes(self.lose_beats) {
            self.random.random_bool(0.5)
        } else {
            return Fate::Lands;
        };
        self.registry.record(Event::Count("beat lost"));
        if is_deaf {
            Fate::AnswerLost
        } else {
            Fate::CallLost
        }
    }

    /// Sends the highest beat in the name of `session` to every register.
    pub async fn forges_beats(&self, session: u64) {
        for register in 0..self.registers.count() {
            let request = BeatRequest {
                beat: Some(SessionBeat {
                    session,
                    number: u64::MAX,
                }),
                ..BeatRequest::default()
            };
            // Nobody waits for this answer.
            let _ = self.registers.beat(register, request).await;
        }
    }

    /// Sends an old call to `register` again, at times, and keeps `request` as one.
    async fn again(&self, register: usize, request: &BeatRequest) {
        let old = {
            let lands = self.strikes(LANDS);
            let mut old = self.old[register]
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            old.push_back(request.clone());
            let full = old.len() > WAITING;
            if lands || full { old.pop_front() } else { None }.filter(|_| lands)
        };
        if let Some(old) = old {
            let is_beat = old.beat.is_some() && old.beat != request.beat;
            // Nobody waits for this answer.
            let _ = self.registers.beat(register, old).await;
            if is_beat {
                self.registry.record(Event::Count("old beat came again"));
            }
        }
    }
}

impl<J: Journal, R: Registers> Registers for &Line<J, R> {
    fn count(&self) -> usize {
        if self.me == 0 && self.planted == Some(Break::OneRegister) {
            1
        } else {
            self.registers.count()
        }
    }

    async fn beat(&self, register: usize, mut request: BeatRequest) -> Option<BeatReply> {
        if self.planted == Some(Break::Mute) {
            request.beat = None;
        }
        let sent = self.registry.now();
        let session = request.beat.map(|beat| beat.session);
        let number = request.beat.map_or(0, |beat| beat.number);
        if let Some(session) = session {
            self.registry.record(Event::Beats {
                at: sent,
                member: self.me,
                session,
                register,
                read: self.last_read().map(|(at, _)| at),
            });
        }
        let fate = self.fate(register);
        if fate == Fate::CallLost {
            let _ = self.no_answer().await;
            return None;
        }
        let reply = self.registers.beat(register, request.clone()).await;
        self.again(register, &request).await;
        if fate == Fate::AnswerLost {
            let _ = self.no_answer().await;
            return None;
        }
        let reply = reply?;
        if let Some(session) = session
            && reply.status() == Status::Done
            // A higher number is of the nemesis, and the answer counts for nothing.
            && (reply.beats.iter()).any(|held| held.session == session && held.number <= number)
        {
            self.registry.record(Event::Answered {
                at: self.registry.now(),
                session,
                register,
                sent,
            });
        }
        Some(reply)
    }
}
