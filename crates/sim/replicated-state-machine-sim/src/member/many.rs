//! The moves of a member on a journal with many writers.
//!
//! Every member writes, and none holds the journal. The journal takes each
//! write at its end and knows no repeated one, so a proposal with no answer
//! goes again as a new write of the same transfer, and the ledger applies
//! the transfer once by its id ([`Ledger::by_id`]). The records of the others
//! land before a checkpoint, inside it and across it, and it counts all the
//! same. Only too many open runs, or other bytes under its position, make the
//! fold drop it: the member then writes a later one.

use moonpool_sim::{RandomProvider, in_chaos};
use paros_consensus::journal::LeaderUuid;
use paros_replicated_state_machine::journal::CallError;
use paros_replicated_state_machine::{Applied, Error, Settled, StateMachine};

use super::{Program, WORKS};
use crate::event::Event;
use crate::foreign;
use crate::ledger::Ledger;

/// What a member does on a journal with many writers, and waits for.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Many {
    /// The transfer whose proposal got no answer: it goes again.
    again: Option<<Ledger as StateMachine>::Command>,
    /// The fold dropped the last checkpoint that the member wrote.
    dropped: bool,
}

impl Program<'_> {
    /// One move before the attacks stop.
    pub(super) async fn many_move(&mut self) {
        if self.draws(self.pace.odd) {
            self.many_odd().await;
        } else if self.another_stopped() && self.draws(0.3) {
            // Another member stopped, maybe inside its checkpoint: a foreign
            // program makes the fold drop that one.
            let line = self.journal.inner();
            line.set_foreign(true);
            let answer = foreign::write_crowd(line, line.part()).await;
            line.set_foreign(false);
            self.foreign_wrote(&answer);
        } else if self.another_stopped() && self.draws(0.5) {
            // This one moves the floor above the write of the stopped member.
            if self.checkpoint().await {
                self.truncate().await;
            }
        } else if self.many.dropped && self.draws(0.3) {
            // It writes a later checkpoint in place of the dropped one.
            self.checkpoint().await;
        } else if self.has_work() && self.draws(WORKS) {
            self.work().await;
        } else if self.draws(self.checkpoint_odds()) {
            self.checkpoint().await;
        } else if self.draws(self.pace.truncate) {
            self.truncate().await;
        } else if self.draws(0.4) {
            self.sync().await;
        } else {
            self.propose_or_read().await;
        }
    }

    /// The odds of a checkpoint. They are high once the faults stopped: the
    /// journal answers then, and a stop of the member inside the run lets the
    /// others make the fold drop it.
    fn checkpoint_odds(&self) -> f64 {
        if in_chaos() {
            self.pace.checkpoint
        } else {
            self.pace.checkpoint.max(0.3)
        }
    }

    /// A call that a careful program never makes: a record around the write
    /// limit, or a lead.
    async fn many_odd(&mut self) {
        if self.many.again.is_none() && self.draws(0.7) {
            let pad = self.pad_at_the_limit();
            self.propose(pad).await;
            return;
        }
        let new = LeaderUuid(self.ctx.random().random::<u128>().max(1));
        match self.member.lead(new).await {
            Err(Error::ManyWriters) => self.count("lead with many writers"),
            other => self.broken("a lead with many writers", &other),
        }
    }

    /// Proposes the transfer that got no answer again, or else a new one
    /// whose record carries `pad` bytes of padding. True when it applied.
    pub(super) async fn many_propose(&mut self, pad: usize) -> bool {
        let again = self.many.again.take();
        let command = again.unwrap_or_else(|| self.command(pad));
        let id = command.transfer.id;
        if again.is_none() {
            self.registry
                .record(Event::Proposed(self.me, command.transfer));
        }
        match self.member.propose(&command).await {
            Ok(Applied { seq, outcome }) => {
                let first = outcome.at == seq.0;
                self.count(match (again.is_some(), first) {
                    (false, _) if outcome.taken => "applied",
                    (false, _) => "refused by the ledger",
                    (true, true) => "sent again, applied now",
                    (true, false) => "sent again, applied before",
                });
                if outcome.at > seq.0 || (again.is_none() && !first) {
                    self.broken("a proposal", &(seq, outcome));
                }
                self.applied(
                    id,
                    &Settled {
                        seq: paros_consensus::journal::Seq(outcome.at),
                        outcome: Some(outcome),
                    },
                );
                return true;
            }
            // The write landed, and a checkpoint above it came first.
            Err(Error::Jumped { seq }) => {
                self.count("outcome jumped");
                if again.is_none() {
                    self.applied(id, &Settled { seq, outcome: None });
                } else {
                    // An earlier write of the transfer may have landed too.
                    self.registry.record(Event::Landed(self.me, id));
                }
            }
            // The write may land later, or never, or it landed and the read
            // of its outcome got no answer.
            Err(Error::Journal(CallError::Unknown)) => {
                self.count("write with no answer");
                self.many.again = Some(command);
            }
            Err(Error::Journal(CallError::TooLarge)) if self.above_the_limit(&command) => {
                self.count("record too large");
                self.registry.record(Event::NeverApplies(self.me, id));
            }
            Err(error) => self.broken("a proposal", &error),
        }
        false
    }

    /// Does a transfer whose proposal got no answer wait to go again?
    pub(super) fn many_waits(&self) -> bool {
        self.many.again.is_some()
    }

    /// Reads to the end of the journal, and says whether the transfer whose
    /// proposal got no answer applied: the ledger holds it by its id.
    pub(super) async fn many_found(&mut self) -> bool {
        let Some(command) = self.many.again else {
            return false;
        };
        let id = command.transfer.id;
        if !self.sync().await {
            return false;
        }
        let Some(outcome) = self.member.state().and_then(|ledger| ledger.outcome(id)) else {
            return false;
        };
        self.many.again = None;
        self.applied(
            id,
            &Settled {
                seq: paros_consensus::journal::Seq(outcome.at),
                outcome: Some(outcome),
            },
        );
        true
    }

    /// The fold took a checkpoint of the member.
    pub(super) fn many_taken(&mut self) {
        if std::mem::take(&mut self.many.dropped) {
            self.count("checkpoint taken after a dropped one");
        }
    }

    /// The fold dropped a checkpoint of the member.
    pub(super) fn many_dropped(&mut self) {
        self.count("checkpoint dropped");
        self.many.dropped = true;
    }
}
