//! The judges: pure functions of the event stream and of the records.
//!
//! - **agreement**: two members that read to the same position hold the same
//!   state.
//! - **truth**: a member names the leader and the term that the records below
//!   its position give, by the rules written again in [`crate::truth`]. A
//!   candidate that resigned has no open session.
//! - **terms**: a term has one holder, and terms only grow: a call that
//!   starts after a term is known never names a lower one, nor a term that
//!   its holder gave up.
//! - **learns**: a leader whose turn went to a higher term stops to believe
//!   that it leads at most one lease later, also when it is cut from the
//!   journal or frozen.
//! - **alone**: two candidates never believe at once that they lead, unless the
//!   nemesis ended the session of the first one.
//! - **patient**: a candidate ends the session of another one only when no beat
//!   of it counted for the timeout.
//! - **reads**: a candidate sends beats of its session only while the journal answers
//!   its reads: no later than one lease after the last answer.
//! - **contract**: no call ends in a way that its contract excludes.
//! - **whole**: after the faults stop, each register that is there is in force.
//! - **stays**: after the faults stop, one live candidate leads, believes it,
//!   and keeps its term; every live member and a new candidate name it, and
//!   nobody else believes that it leads.
//! - **short**: after the faults stop, the journal lets its first records go
//!   again and again, stays short, and a new candidate starts above its first
//!   position. On the whole run, the leaders write no more checkpoints than
//!   the records ask for.
//!
//! A process measures the lease and the timeout on its own clock, and an event has
//! the time of the world. So **learns**, **patient** and **reads** allow the error that
//! the clocks of the run have ([`ClockError`]), and nothing more: with exact clocks one
//! lease is one lease.
//!
//! The judges use no paros crate.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use moonpool_sim::ClockError;

use crate::event::{Act, Event, Life, NEMESIS, Turn};
use crate::truth::{Session, Truth};

/// What a judge reads.
#[derive(Clone, Copy)]
pub struct Run<'a> {
    /// The event stream.
    pub events: &'a [Event],
    /// The records of the journal.
    pub records: &'a BTreeMap<u64, Act>,
    /// The earliest time at which a read showed each record, in milliseconds.
    pub seen: &'a BTreeMap<u64, u64>,
}

/// A judge: the rule that the run breaks, if any.
type Judge = fn(Run<'_>) -> Result<(), String>;

/// Every judge, with its name.
pub const ALL: [(&str, Judge); 11] = [
    ("agreement", agreement),
    ("truth", truth),
    ("terms", terms),
    ("learns", learns),
    ("alone", alone),
    ("patient", patient),
    ("reads", reads),
    ("contract", contract),
    ("whole", whole),
    ("stays", stays),
    ("short", |run| {
        short(run).and_then(|()| few_checkpoints(run))
    }),
];

/// The error of the clocks of the run.
fn clock(events: &[Event]) -> Result<ClockError, String> {
    let clock = |event: &Event| match event {
        Event::Election { clock, .. } => Some(*clock),
        _ => None,
    };
    let clock = events.iter().find_map(clock);
    clock.ok_or_else(|| "the run names no election".into())
}

/// The longest time of the world that `time` takes on the clock of a process, both in
/// milliseconds. The times of two events are rounded down, so the time between them is
/// at most this limit, rounded up.
fn longest(clock: ClockError, time: u64) -> u64 {
    let world = clock.world(Duration::from_millis(time));
    let millis = world.end().as_nanos().div_ceil(1_000_000);
    u64::try_from(millis).unwrap_or(u64::MAX)
}

/// The shortest time of the world that `time` takes on the clock of a process, both in
/// milliseconds. The time between two events is at least this limit, rounded down.
fn shortest(clock: ClockError, time: u64) -> u64 {
    let world = clock.world(Duration::from_millis(time));
    u64::try_from(world.start().as_millis()).unwrap_or(u64::MAX)
}

/// Runs every judge, and returns one line for each red one, `judge <name>:
/// <rule>`. Empty when every judge is green.
#[must_use]
pub fn reds(run: Run<'_>) -> Vec<String> {
    ALL.iter()
        .filter_map(|(name, judge)| {
            let why = judge(run).err()?;
            Some(format!("judge {name}: {why}"))
        })
        .collect()
}

fn agreement(run: Run<'_>) -> Result<(), String> {
    let mut seen: BTreeMap<u64, (usize, u64)> = BTreeMap::new();
    for event in run.events {
        if let Event::State {
            member,
            position,
            digest,
        } = event
        {
            let (first, held) = *seen.entry(*position).or_insert((*member, *digest));
            if held != *digest {
                return Err(format!(
                    "members {first} and {member} hold two states at position {position}"
                ));
            }
        }
    }
    Ok(())
}

/// The turn that an answer names, the position of its reader, and the place
/// in the stream where its call started.
fn answer(event: &Event) -> Option<(Option<Turn>, u64, usize)> {
    match event {
        Event::Won {
            turn,
            position,
            since,
            ..
        } => Some((Some(*turn), *position, *since)),
        Event::Leader {
            turn,
            position,
            since,
            ..
        } => Some((*turn, *position, *since)),
        _ => None,
    }
}

fn truth(run: Run<'_>) -> Result<(), String> {
    let truth = Truth::of(run.records)?;
    for (named, position, _) in run.events.iter().filter_map(answer) {
        let held = usize::try_from(position)
            .ok()
            .and_then(|position| truth.turns.get(position))
            .ok_or_else(|| format!("nobody read the records below position {position}"))?;
        if named != *held {
            return Err(format!(
                "a member at position {position} names {named:?} as the leader, and the records \
                 give {held:?}"
            ));
        }
    }
    for event in run.events {
        let Event::Resigned {
            life,
            known,
            position,
            ..
        } = event
        else {
            continue;
        };
        // A join that lands after the call started can open a session again.
        let open = truth.sessions.iter().find(|one| {
            one.life == *life && one.join < *known && one.end.is_none_or(|end| end >= *position)
        });
        if let Some(open) = open {
            return Err(format!(
                "candidate {life} resigned, and its session {} is open at position {position}",
                open.join
            ));
        }
    }
    Ok(())
}

fn terms(run: Run<'_>) -> Result<(), String> {
    let mut holders: BTreeMap<u64, Life> = BTreeMap::new();
    // For each place in the stream, the highest term known before it.
    let mut known = Vec::with_capacity(run.events.len());
    let mut highest = 0;
    let mut given_up: BTreeMap<Turn, usize> = BTreeMap::new();
    for (at, event) in run.events.iter().enumerate() {
        known.push(highest);
        if let Event::Resigned {
            turn: Some(turn), ..
        } = event
        {
            given_up.entry(*turn).or_insert(at);
        }
        let Some((Some((term, life)), _, since)) = answer(event) else {
            continue;
        };
        let holder = *holders.entry(term).or_insert(life);
        if holder != life {
            return Err(format!("term {term} has two holders, {holder} and {life}"));
        }
        let before = known.get(since).copied().unwrap_or(highest);
        if term < before {
            return Err(format!(
                "a call named term {term}, and term {before} was known before it started"
            ));
        }
        if given_up.get(&(term, life)).is_some_and(|at| *at < since) {
            return Err(format!(
                "a call named term {term}, and its holder had given it up before the call"
            ));
        }
        highest = highest.max(term);
    }
    Ok(())
}

/// The times of the election of the run: the lease, the timeout, and the
/// size of a checkpoint; and the number of members.
fn election(events: &[Event]) -> Result<(u64, u64, u64, usize), String> {
    events
        .iter()
        .find_map(|event| match event {
            Event::Election {
                count,
                lease,
                timeout,
                checkpoint_every,
                ..
            } => Some((*lease, *timeout, *checkpoint_every, *count)),
            _ => None,
        })
        .ok_or_else(|| "the run names no election".into())
}

fn learns(run: Run<'_>) -> Result<(), String> {
    let (lease, ..) = election(run.events)?;
    let longest = longest(clock(run.events)?, lease);
    // The earliest time at which each term was known. The first event can have a later one:
    // the clock of a process with a busy CPU is ahead.
    let mut known: BTreeMap<u64, u64> = BTreeMap::new();
    for event in run.events {
        match event {
            Event::Won { at, turn, .. }
            | Event::Leader {
                at,
                turn: Some(turn),
                ..
            } => {
                let first = known.entry(turn.0).or_insert(*at);
                *first = (*first).min(*at);
            }
            Event::Believes { at, turn } => {
                let higher = known.range(turn.0 + 1..).map(|(_, first)| *first).min();
                if let Some(first) = higher
                    && *at > first + longest
                {
                    return Err(format!(
                        "candidate {} still believes in term {} at {at} ms, and a higher term \
                         was known at {first} ms, more than a lease of {lease} ms before",
                        turn.1, turn.0
                    ));
                }
            }
            _ => {}
        }
    }
    Ok(())
}

/// Did the nemesis end the session that had `turn`?
fn was_forged(run: Run<'_>, truth: &Truth, turn: Turn) -> bool {
    let (term, life) = turn;
    let held = truth
        .sessions
        .iter()
        .find(|one| one.life == life && one.join <= term && one.end.is_none_or(|end| end > term));
    let end = held.and_then(|one| one.end);
    let act = end.and_then(|end| run.records.get(&end));
    matches!(act, Some(Act::Expire { by: NEMESIS, .. }))
}

fn alone(run: Run<'_>) -> Result<(), String> {
    let truth = Truth::of(run.records)?;
    // The highest term whose leader believed that it leads.
    let mut highest: Option<Turn> = None;
    for event in run.events {
        let Event::Believes { at, turn } = event else {
            continue;
        };
        if let Some(later) = highest
            && later.0 > turn.0
            && !was_forged(run, &truth, *turn)
        {
            return Err(format!(
                "candidate {} believes in term {} at {at} ms, after candidate {} led in term {}",
                turn.1, turn.0, later.1, later.0
            ));
        }
        highest = highest.max(Some(*turn));
    }
    Ok(())
}

/// When the last beat of `session` that counted was sent: a majority of the
/// registers in force each answered a beat that was sent then or later. A candidate
/// sends no beat after a lapse, so an answer counts only when a later beat followed it.
fn counted(events: &[Event], session: &Session) -> Result<Option<u64>, String> {
    let registers = events
        .iter()
        .find_map(|event| match event {
            Event::Election { registers, .. } => Some(*registers),
            _ => None,
        })
        .ok_or("the run names no election")?;
    let join = session.join;
    let last = events
        .iter()
        .rposition(|event| matches!(event, Event::Beats { session: of, .. } if *of == join));
    let set = session.set;
    let is_in_force = |place: usize| set.is_none_or(|set| set >> place & 1 == 1);
    let mut answered: BTreeMap<usize, Option<u64>> = (0..registers)
        .filter(|place| is_in_force(*place))
        .map(|place| (place, None))
        .collect();
    for event in &events[..last.unwrap_or(0)] {
        if let Event::Answered {
            session: of,
            register,
            sent,
            ..
        } = event
            && *of == join
        {
            if *register >= registers {
                return Err(format!("there is no register {register}"));
            }
            // One that is out of the set counts for nothing.
            if let Some(newest) = answered.get_mut(register) {
                *newest = (*newest).max(Some(*sent));
            }
        }
    }
    let mut answered: Vec<_> = answered.into_values().collect();
    answered.sort_unstable();
    // Below the sent times of a majority.
    let highest = answered
        .len()
        .checked_sub(1)
        .ok_or("no register is in force")?;
    Ok(answered[highest / 2])
}

fn patient(run: Run<'_>) -> Result<(), String> {
    let (_, timeout, ..) = election(run.events)?;
    let shortest = shortest(clock(run.events)?, timeout);
    let truth = Truth::of(run.records)?;
    for session in &truth.sessions {
        let (join, Some(end)) = (session.join, session.end) else {
            continue;
        };
        let Some(Act::Expire { by, .. }) = run.records.get(&end) else {
            continue;
        };
        if *by == NEMESIS {
            continue;
        }
        let (Some(joined), Some(to)) = (run.seen.get(&join), run.seen.get(&end)) else {
            return Err(format!("nobody saw the records {join} and {end}"));
        };
        // The writer knew the session when its join was first seen, or later.
        let from = counted(run.events, session)?.map_or(*joined, |sent| sent.max(*joined));
        let silent = to.saturating_sub(from);
        if silent < shortest {
            return Err(format!(
                "a candidate ended session {join} {silent} ms after its last beat that counted, \
                 before the timeout of {timeout} ms"
            ));
        }
    }
    Ok(())
}

fn reads(run: Run<'_>) -> Result<(), String> {
    let (lease, ..) = election(run.events)?;
    let longest = longest(clock(run.events)?, lease);
    for event in run.events {
        if let Event::Beats {
            at, member, read, ..
        } = event
            && read.is_none_or(|read| *at > read + longest)
        {
            return Err(format!(
                "member {member} sends a beat at {at} ms, and its last read that got an answer was at \
                 {read:?} ms, more than a lease of {lease} ms before"
            ));
        }
    }
    Ok(())
}

fn contract(run: Run<'_>) -> Result<(), String> {
    run.events
        .iter()
        .find_map(|event| match event {
            Event::Broken(member, why) => Some(Err(format!("member {member}: {why}"))),
            _ => None,
        })
        .unwrap_or(Ok(()))
}

/// The events after the faults stopped.
fn quiet(events: &[Event]) -> Result<&[Event], String> {
    let start = events
        .iter()
        .position(|event| *event == Event::Quiet)
        .ok_or("the faults never stopped")?;
    Ok(&events[start..])
}

/// How long one leader must lead with no change, in timeouts of a session: a
/// candidate that is wrongly silent is ended in this time. The looks of the quiet tail
/// that count span as much ([`crate::settled`]).
pub const STEADY: u64 = 2;

/// Why a rule is broken, all of it, or nothing.
fn all(why: &[String]) -> Result<(), String> {
    if why.is_empty() {
        Ok(())
    } else {
        Err(why.join("; "))
    }
}

/// The leader that every answer names since some time after the faults stopped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Reign {
    /// The turn of the leader.
    pub turn: Turn,
    /// The time of the first answer that names it, with no other answer after it.
    pub since: u64,
    /// The time of the last answer.
    pub until: u64,
}

/// The answers after the faults stopped: the time, the member that asked, and the turn.
fn answers(events: &[Event]) -> Result<Vec<(u64, usize, Option<Turn>)>, String> {
    let answers = quiet(events)?.iter().filter_map(|event| match event {
        Event::Leader {
            at, member, turn, ..
        } => Some((*at, *member, *turn)),
        _ => None,
    });
    Ok(answers.collect())
}

/// The leader of the end of `run`.
///
/// # Errors
///
/// Nobody leads.
pub fn reign(run: Run<'_>) -> Result<Reign, String> {
    let answers = answers(run.events)?;
    let (until, _, leader) = *answers
        .last()
        .ok_or("nobody learned who leads after the faults stopped")?;
    let turn = leader.ok_or("nobody leads at the end")?;
    // The same leader in every answer of the last part of the run.
    let since = answers
        .iter()
        .rev()
        .take_while(|(_, _, named)| *named == Some(turn))
        .last()
        .map_or(until, |(at, _, _)| *at);
    Ok(Reign { turn, since, until })
}

fn stays(run: Run<'_>) -> Result<(), String> {
    let (_, timeout, ..) = election(run.events)?;
    let Reign { turn, since, until } = reign(run)?;
    let mut why = Vec::new();
    let steady = until - since;
    if steady < STEADY * timeout {
        why.push(format!(
            "the leader {turn:?} of the end led for {steady} ms with no change, less than \
             {STEADY} timeouts of {timeout} ms"
        ));
    }
    why.extend(leads(run).err());
    all(&why)
}

/// Does one leader lead now: every member that is there names it, and it alone believes
/// that it leads?
fn leads(run: Run<'_>) -> Result<(), String> {
    let (_, timeout, _, count) = election(run.events)?;
    let Reign { turn, until, .. } = reign(run)?;
    let gone: BTreeSet<usize> = run
        .events
        .iter()
        .filter_map(|event| match event {
            Event::Gone(member) => Some(*member),
            _ => None,
        })
        .collect();
    let heard: BTreeSet<usize> = answers(run.events)?
        .iter()
        .filter(|(at, _, _)| *at + timeout >= until)
        .map(|(_, member, _)| *member)
        .collect();
    let mut why: Vec<String> = (0..=count)
        .filter(|member| !gone.contains(member) && !heard.contains(member))
        .map(|member| format!("member {member} does not learn who leads any more"))
        .collect();
    let mut believers = BTreeSet::new();
    for event in quiet(run.events)? {
        if let Event::Believes { at, turn } = event
            && *at + timeout >= until
        {
            believers.insert(*turn);
        }
    }
    if believers != BTreeSet::from([turn]) {
        why.push(format!(
            "the last answer names {turn:?} as the leader, and {believers:?} believe that they lead"
        ));
    }
    all(&why)
}

/// The registers that went for good need not be in force. Each other one answers
/// after the faults stop, so the leader takes it in.
fn whole(run: Run<'_>) -> Result<(), String> {
    let registers = run.events.iter().find_map(|event| match event {
        Event::Election { registers, .. } => Some(*registers),
        _ => None,
    });
    let gone: BTreeSet<usize> = run
        .events
        .iter()
        .filter_map(|event| match event {
            Event::RegisterAway {
                register,
                is_gone: true,
            } => Some(*register),
            _ => None,
        })
        .collect();
    let Some(set) = Truth::of(run.records)?.set else {
        return Ok(());
    };
    let is_out = |place: &usize| set >> place & 1 == 0 && !gone.contains(place);
    let out: Vec<String> = (0..registers.ok_or("the run names no election")?)
        .filter(is_out)
        .map(|place| {
            format!("register {place} answers after the faults stopped, and it is not in force")
        })
        .collect();
    all(&out)
}

/// What is open now in the quiet tail, by the name of its judge. Nothing is open when one
/// leader leads, the registers that are there are in force, the journal got shorter, and
/// no record is missing below one that a read showed. A member reads
/// several pages at once, so a later record can show first: the read of the
/// others is still under way. How long the leader led is not said here.
#[must_use]
pub fn unsettled(run: Run<'_>) -> Vec<(&'static str, String)> {
    let truth = |run: Run<'_>| Truth::of(run.records).map(drop);
    let rules: [(&'static str, Judge); 4] = [
        ("stays", leads),
        ("whole", whole),
        ("short", short),
        ("truth", truth),
    ];
    let open = rules.into_iter();
    open.filter_map(|(name, rule)| Some((name, rule(run).err()?)))
        .collect()
}

/// How often the journal lets records go in the quiet tail.
const CUTS: usize = 2;

fn short(run: Run<'_>) -> Result<(), String> {
    let (_, _, every, _) = election(run.events)?;
    let quiet = quiet(run.events)?;
    let mut why = Vec::new();
    let mut floors: Vec<u64> = Vec::new();
    let mut length = 0;
    for event in quiet {
        if let Event::Journal { first, next, .. } = event {
            floors.push(*first);
            length = next - first;
        }
    }
    floors.dedup();
    let cuts = floors.len().saturating_sub(1);
    if cuts < CUTS {
        why.push(format!(
            "the journal let records go {cuts} times after the faults stopped, less than {CUTS}"
        ));
    }
    if length > 3 * every {
        why.push(format!(
            "the journal ends with {length} records, more than three checkpoints of {every}"
        ));
    }
    let first = quiet.iter().find_map(|event| match event {
        Event::NewCandidate { first } => Some(*first),
        _ => None,
    });
    match first {
        None => why.push("no new candidate joined after the faults stopped".into()),
        Some(0) => why.push("the new candidate did not start from a checkpoint".into()),
        Some(_) => {}
    }
    all(&why)
}

/// A leader writes a checkpoint at `checkpoint_every` records after the last
/// one. At the change of a term two leaders can each write one.
fn few_checkpoints(run: Run<'_>) -> Result<(), String> {
    let (_, _, every, _) = election(run.events)?;
    let truth = Truth::of(run.records)?;
    let taken = truth.counts.get("checkpoint taken").copied().unwrap_or(0);
    let terms: BTreeSet<u64> = truth.turns.iter().flatten().map(|turn| turn.0).collect();
    let most = run.records.len() as u64 / every + terms.len() as u64 + 1;
    if taken > most {
        return Err(format!(
            "{taken} checkpoints for {} records in {} terms, more than {most}",
            run.records.len(),
            terms.len()
        ));
    }
    Ok(())
}
