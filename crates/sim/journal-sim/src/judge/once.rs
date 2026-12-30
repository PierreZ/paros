//! The judge of one run per request: a request of the client table runs
//! once, however many copies of it reach the leaders.
//!
//! A handle sends a request again when no result came in time, with the
//! same client and the same id, to another batcher or node; a batcher
//! sends a refused batch again to a new leader; two leaders can both choose
//! a copy. The client table of the journal (Compartmentalized Paxos §3.3)
//! runs the first copy and answers every later one with the outcome of that
//! run. So every result that a task sends for one request names the same
//! outcome. A second run would not: a write that runs again finds its own
//! records at its position (a duplicate) or the journal moved on (a
//! refusal).
//!
//! The judge reads each result as it leaves a node or an unbatcher
//! ([`Event::Reply`]), whether it reaches its client or not.

use std::collections::BTreeMap;

use crate::event::{Event, Stamped};
use crate::judge::{Judge, Verdict, red};

/// Turns red when two results of one request name two outcomes.
#[derive(Debug, Default)]
pub struct Once {
    /// The first outcome of each request, and the event that sent it.
    first: BTreeMap<(u64, u64), (String, u64)>,
    verdict: Option<Verdict>,
}

impl Judge for Once {
    fn name(&self) -> &'static str {
        "once"
    }

    fn observe(&mut self, event: &Stamped) -> Verdict {
        if let Some(verdict) = &self.verdict {
            return verdict.clone();
        }
        if let Event::Reply {
            client,
            request,
            outcome,
            ..
        } = &event.event
        {
            let (first, at) = self
                .first
                .entry((*client, *request))
                .or_insert_with(|| (outcome.clone(), event.seq));
            if first != outcome {
                let verdict = red(
                    event.seq,
                    format!(
                        "request {request} of client {client} ran two times: event {at} \
                         sent {first}, event {} sent {outcome}",
                        event.seq
                    ),
                );
                self.verdict = Some(verdict.clone());
                return verdict;
            }
        }
        Verdict::Green
    }

    fn finish(&mut self) -> Verdict {
        self.verdict.clone().unwrap_or(Verdict::Green)
    }
}
