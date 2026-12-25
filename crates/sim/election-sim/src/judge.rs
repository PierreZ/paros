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
//! - **patient**: a candidate ends the session of another one only when no
//!   record of that session came for the timeout.
//! - **reads**: a candidate renews its session only while the journal answers
//!   its reads: no later than one lease after the last answer.
//! - **contract**: no call ends in a way that its contract excludes.
//! - **stays**: after the faults stop, one live candidate leads, believes it,
//!   and keeps its term; every live member and a new candidate name it, and
//!   nobody else believes that it leads.
//! - **short**: after the faults stop, the journal lets its first records go
//!   again and again, stays short, and a new candidate starts above its first
//!   position. On the whole run, the leaders write no more checkpoints than
//!   the records ask for.
//!
//! The judges use no paros crate.

use std::collections::{BTreeMap, BTreeSet};

use crate::event::{Act, Event, Life, Turn};
use crate::truth::Truth;

/// What a judge reads.
#[derive(Clone, Copy)]
pub struct Run<'a> {
    /// The event stream.
    pub events: &'a [Event],
    /// The records of the journal.
    pub records: &'a BTreeMap<u64, Act>,
    /// When a read first showed each record, in milliseconds.
    pub seen: &'a BTreeMap<u64, u64>,
}

/// A judge: the rule that the run breaks, if any.
type Judge = fn(Run<'_>) -> Result<(), String>;

/// Every judge, with its name.
pub const ALL: [(&str, Judge); 9] = [
    ("agreement", agreement),
    ("truth", truth),
    ("terms", terms),
    ("learns", learns),
    ("patient", patient),
    ("reads", reads),
    ("contract", contract),
    ("stays", stays),
    ("short", |run| {
        short(run).and_then(|()| few_checkpoints(run))
    }),
];

/// How far the timer of a process runs ahead of its clock, in milliseconds:
/// the largest drift of moonpool.
const DRIFT: u64 = 150;

/// The longest time of the world that `time` takes on the clock of a
/// process: the slowest one of moonpool runs 5 % slow.
fn slowest(time: u64) -> u64 {
    time * 20 / 19 + 1 + DRIFT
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
            } => Some((*lease, *timeout, *checkpoint_every, *count)),
            _ => None,
        })
        .ok_or_else(|| "the run names no election".into())
}

fn learns(run: Run<'_>) -> Result<(), String> {
    let (lease, ..) = election(run.events)?;
    // When each term was first known.
    let mut known: BTreeMap<u64, u64> = BTreeMap::new();
    for event in run.events {
        match event {
            Event::Won { at, turn, .. }
            | Event::Leader {
                at,
                turn: Some(turn),
                ..
            } => {
                known.entry(turn.0).or_insert(*at);
            }
            Event::Believes { at, turn } => {
                let higher = known.range(turn.0 + 1..).map(|(_, first)| *first).min();
                if let Some(first) = higher
                    && *at > first + slowest(lease)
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

/// The shortest time of the world that `time` takes on the clock of a
/// process: the fastest one of moonpool runs 5 % fast.
fn fastest(time: u64) -> u64 {
    (time * 20 / 21).saturating_sub(DRIFT)
}

fn patient(run: Run<'_>) -> Result<(), String> {
    let (_, timeout, ..) = election(run.events)?;
    let forged: BTreeSet<(u64, u64)> = run
        .events
        .iter()
        .filter_map(|event| match event {
            Event::Forged { session, last } => Some((*session, *last)),
            _ => None,
        })
        .collect();
    let truth = Truth::of(run.records)?;
    for end in truth.sessions.iter().filter_map(|one| one.end) {
        let Some(Act::Expire { session, last }) = run.records.get(&end) else {
            continue;
        };
        if forged.contains(&(*session, *last)) {
            continue;
        }
        let (Some(from), Some(to)) = (run.seen.get(last), run.seen.get(&end)) else {
            return Err(format!("nobody saw the records {last} and {end}"));
        };
        // The writer saw `last` when it was first seen, or later.
        let silent = to.saturating_sub(*from);
        if silent < fastest(timeout) {
            return Err(format!(
                "a candidate ended session {session} {silent} ms after its last record, before \
                 the timeout of {timeout} ms"
            ));
        }
    }
    Ok(())
}

fn reads(run: Run<'_>) -> Result<(), String> {
    let (lease, ..) = election(run.events)?;
    for event in run.events {
        if let Event::Renews { at, member, read } = event
            && read.is_none_or(|read| *at > read + slowest(lease))
        {
            return Err(format!(
                "member {member} renews at {at} ms, and its last read that got an answer was at \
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
/// candidate that is wrongly silent is ended in this time.
const STEADY: u64 = 2;

fn stays(run: Run<'_>) -> Result<(), String> {
    let (_, timeout, _, count) = election(run.events)?;
    let gone: BTreeSet<usize> = run
        .events
        .iter()
        .filter_map(|event| match event {
            Event::Gone(member) => Some(*member),
            _ => None,
        })
        .collect();
    let quiet = quiet(run.events)?;
    let answers: Vec<(u64, usize, Option<Turn>)> = quiet
        .iter()
        .filter_map(|event| match event {
            Event::Leader {
                at, member, turn, ..
            } => Some((*at, *member, *turn)),
            _ => None,
        })
        .collect();
    let (end, _, leader) = *answers
        .last()
        .ok_or("nobody learned who leads after the faults stopped")?;
    let leader = leader.ok_or("nobody leads at the end")?;
    // The same leader in every answer of the last part of the run.
    let start = answers
        .iter()
        .rev()
        .take_while(|(_, _, turn)| *turn == Some(leader))
        .last()
        .map_or(end, |(at, _, _)| *at);
    let steady = end - start;
    if steady < STEADY * timeout {
        return Err(format!(
            "the leader {leader:?} of the end led for {steady} ms with no change, less than \
             {STEADY} timeouts of {timeout} ms"
        ));
    }
    let heard: BTreeSet<usize> = answers
        .iter()
        .filter(|(at, _, _)| *at + timeout >= end)
        .map(|(_, member, _)| *member)
        .collect();
    if let Some(member) = (0..=count).find(|m| !gone.contains(m) && !heard.contains(m)) {
        return Err(format!("member {member} does not learn who leads any more"));
    }
    let mut believers = BTreeSet::new();
    for event in quiet {
        if let Event::Believes { at, turn } = event
            && *at + timeout >= end
        {
            believers.insert(*turn);
        }
    }
    if believers != BTreeSet::from([leader]) {
        return Err(format!(
            "every member names {leader:?} as the leader, and {believers:?} believe that they lead"
        ));
    }
    Ok(())
}

/// May the quiet tail end now? One leader stayed, the journal got shorter,
/// and no record is missing below one that a read showed. A member reads
/// several pages at once, so a later record can show first: the read of the
/// others is still under way. A record that is lost keeps the tail open to its
/// last second, and the judges are red then.
#[must_use]
pub fn may_end(run: Run<'_>) -> bool {
    stays(run).is_ok() && short(run).is_ok() && Truth::of(run.records).is_ok()
}

/// How often the journal lets records go in the quiet tail.
const CUTS: usize = 2;

fn short(run: Run<'_>) -> Result<(), String> {
    let (_, _, every, _) = election(run.events)?;
    let quiet = quiet(run.events)?;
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
        return Err(format!(
            "the journal let records go {cuts} times after the faults stopped, less than {CUTS}"
        ));
    }
    if length > 3 * every {
        return Err(format!(
            "the journal ends with {length} records, more than three checkpoints of {every}"
        ));
    }
    let first = quiet
        .iter()
        .find_map(|event| match event {
            Event::NewCandidate { first } => Some(*first),
            _ => None,
        })
        .ok_or("no new candidate joined after the faults stopped")?;
    if first == 0 {
        return Err("the new candidate did not start from a checkpoint".into());
    }
    Ok(())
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
