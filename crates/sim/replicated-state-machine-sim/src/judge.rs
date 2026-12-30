//! The judges: pure functions of the event stream of a run.
//!
//! - **agreement**: every member holds the same state at the same position.
//! - **once**: the final history holds each transfer once at most. It holds
//!   each transfer that a member learned the place of, at that place and
//!   with that outcome. It holds no transfer that nobody proposed, and none
//!   that a member learned never applies. It holds each transfer that the
//!   journal took, also when its member could not read the outcome. A second ledger, written here,
//!   replays the history and gets the same accounts and outcomes.
//! - **fresh**: a member that read to the end of the journal, or won the
//!   writer, holds every transfer whose place a member learned before the
//!   call started. A transfer applies after each one whose place was learned
//!   before it was proposed.
//! - **contract**: no call of a member ends in a way that its contract
//!   excludes.
//! - **converge**: after the faults stop, each member in turn takes the
//!   writer, applies a transfer, writes a checkpoint and truncates; then
//!   every member, and a new one, reaches the end of the journal and holds
//!   one state.
//!
//! The judges use no paros crate.

use std::collections::{BTreeMap, BTreeSet};

use crate::event::{Entry, Event, Outcome, Snapshot, Transfer};
use crate::ledger::{ACCOUNTS, START};

/// A judge: the rule that the stream breaks, if any.
type Judge = fn(&[Event]) -> Result<(), String>;

/// Every judge, with its name.
pub const ALL: [(&str, Judge); 5] = [
    ("agreement", agreement),
    ("once", once),
    ("fresh", fresh),
    ("contract", contract),
    ("converge", converge),
];

/// Runs every judge, and returns one line for each red one, `judge <name>:
/// <rule>`. Empty when every judge is green.
#[must_use]
pub fn reds(events: &[Event]) -> Vec<String> {
    ALL.iter()
        .filter_map(|(name, judge)| {
            let why = judge(events).err()?;
            Some(format!("judge {name}: {why}"))
        })
        .collect()
}

/// Is a judge of the safety of the members red now? It asks the ones whose answer cannot
/// turn green again.
///
/// # Errors
///
/// The first judge that is red.
pub fn broken(events: &[Event]) -> Result<(), String> {
    let rules: [(&str, Judge); 3] = [
        ("agreement", agreement),
        ("fresh", fresh),
        ("contract", contract),
    ];
    for (name, rule) in rules {
        rule(events).map_err(|why| format!("judge {name}: {why}"))?;
    }
    Ok(())
}

fn agreement(events: &[Event]) -> Result<(), String> {
    let mut seen: BTreeMap<u64, (usize, u64)> = BTreeMap::new();
    for event in events {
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
    let mut last: BTreeMap<u64, (usize, &Snapshot)> = BTreeMap::new();
    for event in events {
        if let Event::Final {
            member,
            position,
            state,
        } = event
        {
            let (first, held) = *last.entry(*position).or_insert((*member, state));
            if held != state {
                return Err(format!(
                    "members {first} and {member} end with two states at position {position}"
                ));
            }
        }
    }
    Ok(())
}

/// The ledger of the judges: what each transfer of `history` does.
fn replay(
    proposed: &BTreeMap<u64, Transfer>,
    history: &[Entry],
) -> Result<(Vec<u64>, BTreeMap<u64, Outcome>), String> {
    let mut accounts: BTreeMap<u32, u64> = (0..).zip([START; ACCOUNTS]).collect();
    let mut outcomes = BTreeMap::new();
    for (nth, entry) in (1..).zip(history) {
        let transfer = proposed
            .get(&entry.id)
            .ok_or_else(|| format!("transfer {} applied, and nobody proposed it", entry.id))?;
        let pays = accounts
            .get(&transfer.from)
            .is_some_and(|balance| *balance >= transfer.amount);
        let taken = pays && accounts.contains_key(&transfer.to);
        if taken {
            *accounts.entry(transfer.from).or_default() -= transfer.amount;
            *accounts.entry(transfer.to).or_default() += transfer.amount;
        }
        if entry.taken != taken {
            return Err(format!("transfer {} has a wrong outcome", entry.id));
        }
        if outcomes
            .insert(
                entry.id,
                Outcome {
                    taken,
                    nth,
                    at: entry.seq,
                },
            )
            .is_some()
        {
            return Err(format!("transfer {} applied two times", entry.id));
        }
    }
    Ok((accounts.into_values().collect(), outcomes))
}

fn once(events: &[Event]) -> Result<(), String> {
    let proposed: BTreeMap<u64, Transfer> = events
        .iter()
        .filter_map(|event| match event {
            Event::Proposed(_, transfer) => Some((transfer.id, *transfer)),
            _ => None,
        })
        .collect();
    for event in events {
        let Event::Final { member, state, .. } = event else {
            continue;
        };
        let (accounts, outcomes) = replay(&proposed, &state.history)?;
        if accounts != state.accounts {
            return Err(format!(
                "member {member} ends with accounts {:?}, and its history gives {accounts:?}",
                state.accounts
            ));
        }
        if !state.history.is_sorted_by_key(|entry| entry.seq) {
            return Err(format!("the history of member {member} is out of order"));
        }
        let places: BTreeMap<u64, u64> = state
            .history
            .iter()
            .map(|entry| (entry.id, entry.seq))
            .collect();
        for event in events {
            match event {
                Event::Applied {
                    id, seq, outcome, ..
                } => {
                    if places.get(id) != Some(seq) {
                        return Err(format!(
                            "transfer {id} was answered at position {seq}, and member {member} \
                             ends with it at {:?}",
                            places.get(id)
                        ));
                    }
                    if outcome.is_some_and(|outcome| outcomes.get(id) != Some(&outcome)) {
                        return Err(format!(
                            "transfer {id} was answered {outcome:?}, and the history gives {:?}",
                            outcomes.get(id)
                        ));
                    }
                }
                Event::Landed(_, id) if !places.contains_key(id) => {
                    return Err(format!(
                        "the journal took transfer {id}, and member {member} ends without it"
                    ));
                }
                Event::NeverApplies(_, id) if places.contains_key(id) => {
                    return Err(format!(
                        "transfer {id} was refused, and it applied at position {:?}",
                        places.get(id)
                    ));
                }
                _ => {}
            }
        }
    }
    Ok(())
}

fn fresh(events: &[Event]) -> Result<(), String> {
    // For each place in the stream, the end of the last transfer whose
    // place a member learned before it.
    let mut known = Vec::with_capacity(events.len());
    let mut end = 0;
    let mut proposed_at = BTreeMap::new();
    for (at, event) in events.iter().enumerate() {
        known.push(end);
        match event {
            Event::Proposed(_, transfer) => {
                proposed_at.insert(transfer.id, at);
            }
            Event::Applied { id, seq, .. } => {
                let before = proposed_at.get(id).map_or(0, |at| known[*at]);
                if *seq < before {
                    return Err(format!(
                        "transfer {id} applied at position {seq}, before a transfer below \
                         {before} that was answered before it was proposed"
                    ));
                }
                end = end.max(seq + 1);
            }
            Event::Synced {
                member,
                since,
                position,
            }
            | Event::Led {
                member,
                since,
                position,
            } => {
                let before = known.get(*since).copied().unwrap_or(end);
                if *position < before {
                    return Err(format!(
                        "member {member} read to the end of the journal and folds next at \
                         {position}, below {before} that was answered before its call"
                    ));
                }
            }
            _ => {}
        }
    }
    Ok(())
}

fn contract(events: &[Event]) -> Result<(), String> {
    events
        .iter()
        .find_map(|event| match event {
            Event::Broken(member, why) => Some(Err(format!("member {member}: {why}"))),
            _ => None,
        })
        .unwrap_or(Ok(()))
}

pub(crate) fn converge(events: &[Event]) -> Result<(), String> {
    let count = events
        .iter()
        .find_map(|event| match event {
            Event::Members(count) => Some(*count),
            _ => None,
        })
        .ok_or("the run names no members")?;
    let quiet = events
        .iter()
        .position(|event| *event == Event::Quiet)
        .ok_or("the faults never stopped")?;
    let quiet = &events[quiet..];
    // A turn counts only with a transfer that the member proposed and saw
    // applied inside it.
    let (mut done, mut open, mut transferred) = (BTreeSet::new(), BTreeSet::new(), false);
    let mut turn = None;
    for event in quiet {
        match event {
            Event::Turn(member) => {
                turn = Some(member);
                open.clear();
                transferred = false;
            }
            Event::Proposed(member, transfer) if turn == Some(member) => {
                open.insert(transfer.id);
            }
            Event::Applied {
                member,
                id,
                outcome: Some(_),
                ..
            } if turn == Some(member) && open.contains(id) => transferred = true,
            Event::TurnDone(member) if turn == Some(member) && transferred => {
                done.insert(*member);
            }
            _ => {}
        }
    }
    let mut why: Vec<String> = (0..count)
        .filter(|member| !done.contains(member))
        .map(|member| {
            format!(
                "member {member} did not take the writer, apply a transfer, write a checkpoint \
                 and truncate after the faults stopped"
            )
        })
        .collect();
    let tail = quiet.iter().find_map(|event| match event {
        Event::Tail(tail) => Some(*tail),
        _ => None,
    });
    if let Some(tail) = tail {
        let reached = |of: usize| {
            quiet.iter().any(|event| {
                matches!(event, Event::Final { member, position, .. }
                    if *member == of && *position == tail)
            })
        };
        let behind = (0..=count).filter(|member| !reached(*member));
        why.extend(behind.map(|member| {
            format!(
                "member {member} did not reach the end {tail} of the journal after the faults \
                 stopped"
            )
        }));
    } else {
        why.push("the new member did not read the journal after the faults stopped".into());
    }
    if why.is_empty() {
        Ok(())
    } else {
        Err(why.join("; "))
    }
}
