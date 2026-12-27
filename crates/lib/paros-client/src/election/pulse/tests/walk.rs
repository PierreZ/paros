//! A random walk of candidates and registers. The messages are slow, lost, late
//! and cut in one direction. The registers start again or are gone for long, the candidates stop, and
//! each clock runs up to 5 % fast or slow.
//!
//! Five rules are judged. **Alone**: a new set of registers ends a session only when
//! its own candidate gave it up, or when it only waits. **Healthy**: a candidate ends the session of another one
//! only when that one is over for its own candidate, at the moment of the
//! decision and at any later one. **Steady**: a leader takes a register in only after
//! it led for [`BACK`] timeouts, also when one candidate never reaches that register. **Answers**: each register of a new set
//! answered a call that its leader sent after it found a better set. **Settles**: after the faults stop, each session
//! has a live candidate, and none ends any more.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use moonpool_sim::{
    RandomProvider, SimContext, SimRandomProvider, SimulationBuilder, SimulationError,
    SimulationResult, Workload,
};
use paros_control::cell::CellId;
use paros_protocol::{BeatReply, BeatRequest, OpenSessions, SessionBeat};

use super::*;
use crate::election::register::Register;

const CELL: CellId = CellId(1);

/// The faults stop at this time of the world, in milliseconds.
const CALM: u64 = 60_000;

/// The candidates and the registers have this time to settle.
const SETTLES: u64 = 15_000;

/// The end of the walk.
const END: u64 = CALM + SETTLES + 10_000;

/// A new set of registers can end every session just before [`END`], and the candidates then
/// join again. A journal with no session until this time means that they never do.
const NEVER: u64 = END + SETTLES;

/// How long a candidate waits for an answer.
const CALL: u64 = 1_200;

/// A rule that a candidate breaks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Break {
    /// It waits for less than the lease.
    Hasty,
    /// One silent register is enough to end a session.
    OneRegister,
    /// One answer keeps its lease.
    OneAnswer,
    /// An answer that comes after the lapse brings its session back.
    Revives,
    /// Each second candidate has a newer list, which names one machine again and
    /// again. The others have it once, so two majorities can share no register.
    CountsTwice,
    /// A new set of registers ends no session, so a session can live under two sets.
    KeepsSessions,
    /// The leader leads on after it sent a new set.
    LeadsOn,
    /// A beat counts from its answer, not from its send.
    FromAnswer,
    /// A session that a read finds counts from that read, not from its join.
    FromRead,
    /// Each candidate can put a new set in force, also one with no turn.
    AnyoneHands,
    /// A new leader counts the time for which it heard a register before its term.
    TakesInAtOnce,
    /// The leader writes the better set and asks nobody.
    NamesSilent,
}

impl Break {
    /// Does it change which registers a candidate counts? Then no set is written.
    fn counts_others(self) -> bool {
        matches!(
            self,
            Self::OneRegister | Self::OneAnswer | Self::CountsTwice
        )
    }
}

/// What happens next.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Next {
    /// The candidate sends a call to the register.
    Send(usize, usize),
    /// A call comes to the register.
    Arrives(usize),
    /// An answer comes to its candidate.
    Answers(usize),
    /// The time of the call is over.
    Ends(usize),
    /// The candidate reads the journal, and writes what it must.
    Reads(usize),
    /// The new set of this place of [`World::hands`] lands.
    Lands(usize),
    /// No call of the candidate comes to a register for a while.
    Cut(usize),
    /// A fault strikes.
    Fault,
}

/// A call on its way.
#[derive(Clone, Debug)]
struct Call {
    candidate: usize,
    /// The place of the register in the list of the candidate.
    place: usize,
    /// When it was sent, on the clock of the candidate and of the world.
    sent: (Duration, u64),
    request: BeatRequest,
    reply: Option<BeatReply>,
}

struct Candidate {
    /// It keeps the session of the candidate.
    pulse: Pulse,
    /// It watches the sessions of the others. Only a break makes it another one
    /// than `pulse`.
    watch: Pulse,
    /// Its clock: the offset, and the speed in thousandths.
    clock: (u64, u64),
    is_alive: bool,
    /// It does nothing until this time.
    stopped: u64,
    /// It cannot read the journal until this time.
    blind: u64,
    /// Each answer to it takes almost [`CALL`] until this time.
    slow: u64,
    session: Option<Session>,
    joined: Duration,
    /// The session that it last led with, and since when.
    led: Option<(Session, Duration)>,
    /// The better set that it found, with its session, and since when on its clock.
    found: Option<(Session, BTreeSet<usize>, Duration)>,
    /// When the last call that each place answered was sent, on its clock.
    heard: BTreeMap<usize, Duration>,
}

impl Candidate {
    fn now(&self, at: u64) -> Duration {
        ms(self.clock.0 + at * self.clock.1 / 1_000)
    }
}

struct World {
    random: SimRandomProvider,
    planted: Option<Break>,
    at: u64,
    next: BinaryHeap<Reverse<(u64, u64, Next)>>,
    order: u64,
    registers: Vec<Register>,
    /// Each register is down until this time.
    down: Vec<u64>,
    /// The registers in force, and the new ones on their way, each with the session
    /// of its writer.
    set: Option<RegisterSet>,
    hands: Vec<(Session, RegisterSet)>,
    handed: u64,
    /// The calls that got an answer: the candidate, the place, and when it was sent.
    answered: BTreeSet<(usize, usize, u64)>,
    candidates: Vec<Candidate>,
    calls: Vec<Call>,
    /// The open sessions of the journal, with their candidates.
    journal: BTreeMap<Session, usize>,
    /// The session that has the turn, and since when.
    turn: Option<(Session, u64)>,
    /// When each join was sent, on the clock of its candidate.
    joins: BTreeMap<Session, Duration>,
    position: u64,
    /// No message goes from the first to the second until this time. The
    /// registers come after the candidates.
    cuts: BTreeMap<(usize, usize), u64>,
    /// The two ends of a link that is cut until the faults stop.
    lasting: Option<(usize, usize)>,
    /// The sessions that another candidate decided to end.
    decided: BTreeSet<Session>,
    ended_by_another: u64,
}

impl World {
    fn new(random: SimRandomProvider, planted: Option<Break>) -> Self {
        let registers = random.random_range(3..7usize);
        let count = random.random_range(2..5usize);
        let candidates = (0..count).map(|candidate| {
            let timeout = if planted == Some(Break::Hasty) {
                LEASE / 2
            } else {
                TIMEOUT
            };
            let counted = |one: Break| match planted {
                Some(Break::CountsTwice) if candidate % 2 == 1 => 2 * registers - 1,
                planted if planted == Some(one) => 1,
                _ => registers,
            };
            Candidate {
                pulse: Pulse::new(counted(Break::OneAnswer), LEASE, timeout),
                watch: Pulse::new(counted(Break::OneRegister), LEASE, timeout),
                clock: (
                    random.random_range(1..100_000),
                    random.random_range(950..1_051),
                ),
                is_alive: true,
                stopped: 0,
                blind: 0,
                slow: 0,
                session: None,
                joined: Duration::ZERO,
                led: None,
                found: None,
                heard: BTreeMap::new(),
            }
        });
        // The journal can hold a small set from before, with registers that are back.
        let old = (registers > 4).then(|| RegisterSet::new(0..3)).flatten();
        let counts_others = planted.is_some_and(Break::counts_others);
        let mut world = Self {
            candidates: candidates.collect(),
            registers: (0..registers)
                .map(|_| Register::new(random.random()))
                .collect(),
            down: vec![0; registers],
            set: old.filter(|_| random.random_bool(0.5) && !counts_others),
            hands: Vec::new(),
            handed: 0,
            answered: BTreeSet::new(),
            random,
            planted,
            at: 0,
            next: BinaryHeap::new(),
            order: 0,
            calls: Vec::new(),
            journal: BTreeMap::new(),
            turn: None,
            joins: BTreeMap::new(),
            position: 0,
            cuts: BTreeMap::new(),
            lasting: None,
            decided: BTreeSet::new(),
            ended_by_another: 0,
        };
        for candidate in 0..count {
            world.after(0, Next::Reads(candidate));
            for place in 0..world.places(candidate) {
                world.after(0, Next::Send(candidate, place));
            }
        }
        // One candidate and one register do not reach each other until the faults stop.
        if world.random.random_bool(0.3) {
            let one = world.random.random_range(0..count);
            let to = count + world.random.random_range(0..registers);
            world.lasting = Some((one, to));
        }
        world.after(0, Next::Fault);
        world
    }

    /// How many registers `candidate` calls.
    fn places(&self, candidate: usize) -> usize {
        match self.planted {
            Some(Break::CountsTwice) if candidate % 2 == 1 => 2 * self.registers.len() - 1,
            _ => self.registers.len(),
        }
    }

    fn register(&self, place: usize) -> usize {
        // The places past the end are the first register again.
        if place < self.registers.len() {
            place
        } else {
            0
        }
    }

    /// The place under which a candidate keeps what the register at `place` answers.
    fn kept(&self, place: usize) -> usize {
        if self.planted == Some(Break::OneAnswer) {
            0
        } else {
            place
        }
    }

    fn is_calm(&self) -> bool {
        self.at >= CALM
    }

    fn draws(&self, odds: f64) -> bool {
        self.random.random_bool(odds)
    }

    fn after(&mut self, wait: u64, next: Next) {
        self.order += 1;
        self.next.push(Reverse((self.at + wait, self.order, next)));
    }

    /// Sends a message of `call` from one end to the other, or loses it.
    fn carries(&mut self, from: usize, to: usize, call: &Call, next: fn(usize) -> Next) {
        let is_cut = self
            .cuts
            .get(&(from, to))
            .is_some_and(|until| self.at < *until)
            || self.lasting == Some((from, to));
        let mut copies = 1;
        if !self.is_calm() {
            if is_cut || self.draws(0.05) {
                return;
            }
            copies += u32::from(self.draws(0.05));
        }
        for _ in 0..copies {
            let slow = !self.is_calm() && self.draws(0.05);
            let mut wait = self.random.random_range(1..if slow { 5_000 } else { 50 });
            if self
                .candidates
                .get(to)
                .is_some_and(|one| self.at < one.slow)
            {
                wait = self.random.random_range(CALL * 3 / 4..CALL - 50);
            }
            self.calls.push(call.clone());
            self.after(wait, next(self.calls.len() - 1));
        }
    }

    fn run(&mut self) -> Result<(), String> {
        while let Some(Reverse((at, _, next))) = self.next.pop()
            && (at < END || self.journal.is_empty() && at < NEVER)
        {
            self.at = at;
            if let Next::Send(candidate, _) | Next::Reads(candidate) = next {
                let one = &self.candidates[candidate];
                let stopped = match next {
                    Next::Reads(_) if !self.is_calm() => one.stopped.max(one.blind),
                    _ => one.stopped,
                };
                if !self.candidates[candidate].is_alive {
                    continue;
                }
                if at < stopped {
                    self.after(stopped - at, next);
                    continue;
                }
            }
            match next {
                Next::Send(candidate, place) => self.sends(candidate, place),
                Next::Arrives(call) => self.arrives(call),
                Next::Answers(call) => self.answers(call),
                Next::Ends(call) => self.ends(call),
                Next::Reads(candidate) => self.reads(candidate)?,
                Next::Lands(hand) => self.lands(hand)?,
                Next::Cut(one) => {
                    for register in 0..self.registers.len() {
                        let to = self.candidates.len() + register;
                        self.cuts.insert((one, to), at + 6_000);
                    }
                }
                Next::Fault => self.fault(),
            }
            self.healthy()?;
            let first = self.journal.keys().next().copied();
            if self.turn.map(|(session, _)| session) != first {
                self.turn = first.map(|first| (first, at));
            }
        }
        self.settled()
    }

    fn sends(&mut self, candidate: usize, place: usize) {
        let (at, position) = (self.at, self.position);
        let one = &mut self.candidates[candidate];
        let now = one.now(at);
        let beat = one.pulse.beat(now);
        let sessions = self.journal.keys().map(|session| session.0.0).collect();
        let call = Call {
            candidate,
            place,
            sent: (now, at),
            request: BeatRequest {
                cell: CELL.0,
                election: 0,
                beat: beat.map(|(session, number)| SessionBeat {
                    session: session.0.0,
                    number,
                }),
                open: Some(OpenSessions { position, sessions }),
            },
            reply: None,
        };
        let to = self.candidates.len() + self.register(place);
        self.carries(candidate, to, &call, Next::Arrives);
        // The call ends with no answer at the end of its time, whatever came.
        self.calls.push(call);
        self.after(CALL, Next::Ends(self.calls.len() - 1));
        let pause = self.random.random_range(150..300);
        self.after(pause, Next::Send(candidate, place));
    }

    fn arrives(&mut self, call: usize) {
        let mut call = self.calls[call].clone();
        let register = self.register(call.place);
        if !self.is_calm() && self.at < self.down[register] {
            return;
        }
        let reply = self.registers[register].answer(Some(CELL), &call.request);
        call.reply = Some(reply);
        let (from, to) = (self.candidates.len() + register, call.candidate);
        self.carries(from, to, &call, Next::Answers);
    }

    fn answers(&mut self, call: usize) {
        let at = self.at;
        let call = &self.calls[call];
        let kept = self.kept(call.place);
        let one = &mut self.candidates[call.candidate];
        if !one.is_alive || at < one.stopped || at > call.sent.1 + CALL {
            return;
        }
        self.answered
            .insert((call.candidate, call.place, call.sent.1));
        let heard = one.heard.entry(call.place).or_default();
        *heard = call.sent.0.max(*heard);
        let reply = call.reply.as_ref().expect("an answer");
        let shown = Shown {
            sent: if self.planted == Some(Break::FromAnswer) {
                one.now(at)
            } else {
                call.sent.0
            },
            beat: call.request.beat.map(|beat| Session(Seq(beat.session))),
            birth: reply.birth,
            beats: (reply.beats.iter())
                .map(|beat| (Session(Seq(beat.session)), beat.number))
                .collect(),
        };
        let now = one.now(at);
        if self.planted == Some(Break::Revives) && one.pulse.is_over(now) {
            // The candidate takes the time of the call for the one of its answer.
            one.pulse.follow([], None, None);
            let own = one.session.map(|session| (session, shown.sent));
            one.pulse
                .follow(self.journal.keys().copied(), own, self.set.as_ref());
        }
        one.pulse.answers(now, kept, &shown);
        if self.planted != Some(Break::OneRegister) || call.place == 0 {
            one.watch.answers(now, call.place, &shown);
        }
    }

    /// The candidate reads the journal, gives up a session that is over, opens
    /// one, and ends one that is silent.
    fn reads(&mut self, candidate: usize) -> Result<(), String> {
        let at = self.at;
        let one = &mut self.candidates[candidate];
        let now = one.now(at);
        let own = self.journal.iter().find(|(_, of)| **of == candidate);
        let own = own.map(|(session, _)| *session);
        if one.session != own {
            one.session = own;
            one.joined = match own {
                Some(session) if self.planted != Some(Break::FromRead) => self.joins[&session],
                _ => now,
            };
        }
        let own = one.session.map(|session| (session, one.joined));
        let set = self.set.as_ref();
        one.pulse.follow(self.journal.keys().copied(), own, set);
        one.watch.follow(self.journal.keys().copied(), own, set);
        match one.session {
            Some(session) if one.pulse.is_over(now) && self.planted != Some(Break::Revives) => {
                self.journal.remove(&session);
                one.session = None;
            }
            None if one.pulse.is_heard(now) => {
                let session = Session(Seq(self.position));
                self.journal.insert(session, candidate);
                self.joins.insert(session, now);
                self.position += 1;
                // The next read shows the session. At times it comes much later.
                if self.draws(0.1) {
                    let late = self.random.random_range(100..4_000);
                    self.candidates[candidate].blind = at + late;
                }
            }
            _ => {}
        }
        self.hands_on(candidate, now)?;
        if let Some(session) = self.candidates[candidate].watch.silent() {
            if self.is_calm() && self.at > CALM + SETTLES {
                return Err(format!("settles: {session:?} ends at {at}"));
            }
            self.decided.insert(session);
            self.healthy()?;
            // Its record can land at any later time.
            if self.is_calm() || self.draws(0.8) {
                self.journal.remove(&session);
                self.ended_by_another += 1;
            }
        }
        let pause = self.random.random_range(50..300);
        self.after(pause, Next::Reads(candidate));
        Ok(())
    }

    /// The leader writes a new set of registers when it needs one.
    fn hands_on(&mut self, candidate: usize, now: Duration) -> Result<(), String> {
        let one = &mut self.candidates[candidate];
        let has_turn = one.session.as_ref() == self.journal.keys().next();
        let Some(session) = one.session.filter(|_| {
            !one.pulse.is_over(now) && (has_turn || self.planted == Some(Break::AnyoneHands))
        }) else {
            return Ok(());
        };
        if self.planted.is_some_and(Break::counts_others) {
            return Ok(());
        }
        let led = one.led.filter(|(led, _)| *led == session);
        let (_, leads_from) = *one.led.insert(led.unwrap_or((session, now)));
        let leads_from = match self.planted {
            Some(Break::TakesInAtOnce) => Duration::ZERO,
            _ => leads_from,
        };
        let better = one.pulse.better_set(leads_from);
        let before = one.found.take();
        one.found = better.clone().map(|better| {
            let same = before.filter(|(of, set, _)| *of == session && *set == better);
            same.unwrap_or((session, better, now))
        });
        let next = match self.planted {
            Some(Break::NamesSilent) => better.and_then(|better| {
                RegisterSet::new(better.into_iter().filter_map(|one| u32::try_from(one).ok()))
            }),
            _ => one.pulse.next_set(now, leads_from),
        };
        let Some(set) = next else {
            return Ok(());
        };
        self.answered_since(candidate, &set)?;
        let one = &mut self.candidates[candidate];
        let is_new = |place| {
            let before = self.set.as_ref();
            before.is_some_and(|before| !before.places().any(|one| one == place))
        };
        // The clocks run up to 5 % fast.
        let least = u64::try_from((BACK * TIMEOUT).as_millis()).expect("a short time") * 9 / 10;
        if let Some((first, from)) = self.turn
            && first == session
            && self.at - from < least
            && set.places().any(is_new)
        {
            return Err(format!(
                "steady: {session:?} leads since {from} and takes a register in at {}",
                self.at
            ));
        }
        if self.planted != Some(Break::LeadsOn) {
            one.pulse.give_up();
        }
        self.hands.push((session, set));
        // The record can land much later.
        let late = self
            .random
            .random_range(0..if self.draws(0.3) { 4_000 } else { 20 });
        self.after(late, Next::Lands(self.hands.len() - 1));
        Ok(())
    }

    /// Each register of `set` answered a call that `candidate` sent after it found a
    /// better set: it did not stop before.
    fn answered_since(&self, candidate: usize, set: &RegisterSet) -> Result<(), String> {
        let one = &self.candidates[candidate];
        let since = one.found.as_ref().map(|(.., since)| *since);
        for place in set.places() {
            let of = usize::try_from(place).expect("a small number");
            if one.heard.get(&of).copied() < since {
                return Err(format!(
                    "answers: a new set at {} names register {place}, which answered no call since {since:?}",
                    self.at
                ));
            }
        }
        Ok(())
    }

    fn lands(&mut self, hand: usize) -> Result<(), String> {
        let (session, set) = self.hands[hand].clone();
        let first = self
            .journal
            .first_key_value()
            .map(|(first, of)| (*first, *of));
        let Some((first, leader)) = first else {
            return Ok(());
        };
        let can_write = first == session
            || self.planted == Some(Break::AnyoneHands) && self.journal.contains_key(&session);
        if !can_write {
            return Ok(());
        }
        self.position += 1;
        self.leaves_one_behind(session, &set);
        self.set = Some(set);
        self.handed += 1;
        if self.planted == Some(Break::KeepsSessions) {
            self.journal.remove(&session);
            return Ok(());
        }
        self.journal.clear();
        let one = &mut self.candidates[leader];
        let now = one.now(self.at);
        if one.is_alive && one.session == Some(first) && !one.pulse.is_over(now) {
            return Err(format!(
                "alone: {first:?} leads at {} after a new set",
                self.at
            ));
        }
        Ok(())
    }

    /// At times, one candidate that waits does not read of the new set `next`. It
    /// reaches a bare majority of the set before it, and as few of `next` as it can.
    fn leaves_one_behind(&mut self, writer: Session, next: &RegisterSet) {
        let places = |set: &RegisterSet| -> BTreeSet<usize> {
            let places = set.places().map(usize::try_from);
            places.map(|place| place.expect("a small number")).collect()
        };
        let waits = self.journal.iter().find(|(session, _)| **session != writer);
        let (Some((_, &one)), Some(before)) = (waits, &self.set) else {
            return;
        };
        if self.is_calm() || self.draws(0.2) {
            return;
        }
        let (before, next) = (places(before), places(next));
        let left = before.difference(&next).chain(before.intersection(&next));
        let reached: BTreeSet<usize> = left.take(before.len() / 2 + 1).copied().collect();
        let until = self.at + 2 * u64::try_from(TIMEOUT.as_millis()).expect("a short time");
        self.candidates[one].blind = until;
        for register in next.difference(&reached) {
            let to = self.candidates.len() + register;
            self.cuts.insert((one, to), until);
        }
    }

    /// The time of a call is over: it can have no answer.
    fn ends(&mut self, call: usize) {
        let call = &self.calls[call];
        let name = (call.candidate, call.place, call.sent.1);
        let kept = self.kept(call.place);
        let one = &mut self.candidates[call.candidate];
        if one.is_alive && self.at >= one.stopped && !self.answered.contains(&name) {
            one.pulse.misses(kept, call.sent.0);
        }
    }

    /// No session that another candidate decided to end is alive for its own.
    fn healthy(&mut self) -> Result<(), String> {
        for one in self.candidates.iter_mut().filter(|one| one.is_alive) {
            let now = one.now(self.at);
            if let Some(session) = one.session
                && self.decided.contains(&session)
                && !one.pulse.clone().is_over(now)
            {
                return Err(format!(
                    "healthy: {session:?} ended at {} and its candidate lives",
                    self.at
                ));
            }
        }
        Ok(())
    }

    fn settled(&self) -> Result<(), String> {
        let dead = |candidate: &usize| !self.candidates[*candidate].is_alive;
        if self.journal.is_empty() || self.journal.values().any(dead) {
            return Err(format!("settles: the journal has {:?}", self.journal));
        }
        Ok(())
    }

    fn fault(&mut self) {
        if self.is_calm() {
            return;
        }
        let long = self.random.random_range(100..6_000);
        let (ends, registers) = (self.candidates.len(), self.registers.len());
        match self.random.random_range(0..8u8) {
            0 => {
                let register = self.random.random_range(0..registers);
                self.registers[register] = Register::new(self.random.random());
            }
            1 => {
                for register in &mut self.registers {
                    *register = Register::new(self.random.random());
                }
            }
            2 => {
                let one = self.random.random_range(0..ends);
                self.candidates[one].stopped = self.at + long;
            }
            // Two candidates stay.
            3 if self.candidates.iter().filter(|one| one.is_alive).count() > 2 => {
                let one = self.random.random_range(0..ends);
                self.candidates[one].is_alive = false;
            }
            // One or two registers are gone for long.
            4 => {
                for _ in 0..2 {
                    let register = self.random.random_range(0..registers);
                    self.registers[register] = Register::new(self.random.random());
                    self.down[register] = self.at + 5 * long;
                }
            }
            // The answers to one candidate are slow, and then it is cut from all.
            5 => {
                let one = self.random.random_range(0..ends);
                let slow = self.at + long.min(3_000);
                self.candidates[one].slow = slow;
                self.after(slow - self.at, Next::Cut(one));
            }
            // Some registers get nothing from one candidate, or do not answer it.
            _ => {
                let one = self.random.random_range(0..ends);
                let there = self.draws(0.5);
                for register in 0..registers {
                    if self.draws(0.6) {
                        let to = ends + register;
                        let pair = if there { (one, to) } else { (to, one) };
                        self.cuts.insert(pair, self.at + long);
                    }
                }
            }
        }
        let wait = self.random.random_range(100..3_000);
        self.after(wait, Next::Fault);
    }
}

/// A walk, and how many sessions it ends for another candidate.
struct Walk(Option<Break>, Arc<[AtomicU64; 2]>);

#[async_trait]
impl Workload for Walk {
    fn name(&self) -> &'static str {
        "walk"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let mut world = World::new(ctx.random().clone(), self.0);
        let done = world.run();
        for (sum, one) in self.1.iter().zip([world.ended_by_another, world.handed]) {
            sum.fetch_add(one, Ordering::Relaxed);
        }
        done.map_err(SimulationError::InvalidState)
    }
}

/// The causes of the red walks of `count` new seeds, and how many sessions the
/// walks ended for another candidate, and how many new sets they wrote.
fn reds(planted: Option<Break>, count: usize) -> (Vec<String>, [u64; 2]) {
    let ended = Arc::<[AtomicU64; 2]>::default();
    let report = SimulationBuilder::new()
        .workload(Walk(planted, ended.clone()))
        .set_iterations(count)
        .run()
        .expect("the simulation is configured");
    let causes = report.failure_causes.iter();
    let causes = causes.map(|(seed, cause)| format!("seed {seed}: {cause}"));
    let sums = ended.each_ref().map(|sum| sum.load(Ordering::Relaxed));
    (causes.collect(), sums)
}

#[test]
fn no_candidate_ends_a_session_that_is_alive() {
    let (red, [ended, handed]) = reds(None, 200);
    assert!(red.is_empty(), "{red:#?}");
    assert!(ended > 0, "a walk with no expiry proves nothing");
    assert!(
        handed > 0,
        "a walk with no new set of registers proves nothing"
    );
}

/// Walks the break `planted` with new seeds until one is red by `rule`. Some breaks
/// need a rare schedule.
fn turns_red(planted: Break, rule: &str) {
    for _ in 0..20 {
        let (red, _) = reds(Some(planted), 50);
        if red.iter().any(|cause| cause.contains(rule)) {
            return;
        }
    }
    panic!("{planted:?}: no walk is red by {rule}");
}

#[test]
fn a_short_timeout_turns_the_walk_red() {
    turns_red(Break::Hasty, "healthy:");
}

#[test]
fn a_candidate_that_trusts_one_silent_register_turns_the_walk_red() {
    turns_red(Break::OneRegister, "healthy:");
}

#[test]
fn a_lease_of_one_answer_turns_the_walk_red() {
    turns_red(Break::OneAnswer, "healthy:");
}

#[test]
fn a_session_that_comes_back_after_its_lapse_turns_the_walk_red() {
    turns_red(Break::Revives, "healthy:");
}

#[test]
fn a_machine_that_counts_twice_turns_the_walk_red() {
    turns_red(Break::CountsTwice, "healthy:");
}

#[test]
fn a_session_that_lives_under_two_sets_turns_the_walk_red() {
    turns_red(Break::KeepsSessions, "healthy:");
}

#[test]
fn a_leader_that_leads_on_after_a_new_set_turns_the_walk_red() {
    turns_red(Break::LeadsOn, "alone:");
}

#[test]
fn a_new_set_of_a_candidate_with_no_turn_turns_the_walk_red() {
    turns_red(Break::AnyoneHands, "alone:");
}

#[test]
fn a_new_leader_that_takes_a_register_in_at_once_turns_the_walk_red() {
    turns_red(Break::TakesInAtOnce, "steady:");
}

#[test]
fn a_new_set_with_a_silent_register_turns_the_walk_red() {
    turns_red(Break::NamesSilent, "answers:");
}

#[test]
fn a_beat_that_counts_from_its_answer_turns_the_walk_red() {
    turns_red(Break::FromAnswer, "healthy:");
}

#[test]
fn a_session_that_counts_from_the_read_that_found_it_turns_the_walk_red() {
    turns_red(Break::FromRead, "healthy:");
}
