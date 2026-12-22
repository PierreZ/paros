//! The line between a machine and a journal of its cell.
//!
//! It notes every call for the judges ([`crate::reigns`], [`crate::ledger`]).
//! It holds two planted breaks. And it brings one fault, which the contract
//! of [`Journal::set_leader`] allows and which is rare without help: the call
//! of a machine that takes the control journal is **late**. That machine gets
//! no answer, until it gives its turn up. On half of the tries it hears
//! nothing from the journal of the election either, until it loses its turn.
//! Then the call lands just before the one of the next controller, which has
//! the turn and is refused.

use std::time::Duration;

use election_sim::event::Life;
use moonpool_sim::{RandomProvider, SimContext, TimeProvider, swarm_op_enabled};
use paros_consensus::Value;
use paros_consensus::journal::{JournalView, LeaderUuid, Seq};
use paros_control::cell::Step;
use paros_replicated_state_machine::journal::{CallError, Journal, Page, Written};

use crate::ledger::Ledger;
use crate::planted::Break;
use crate::record::Record;
use crate::reigns::{Taking, other_request};

/// The swarm id of the late call.
const LATE: u8 = 14;

/// The odds that a call which takes the control journal is late.
const ODDS: f64 = 0.4;

/// How long a call waits that gets no answer.
const NO_ANSWER: Duration = Duration::from_millis(500);

/// The journal of a machine, behind the line.
pub struct Line<J> {
    pub(crate) inner: J,
    pub(crate) ctx: SimContext,
    pub(crate) record: Record,
    pub(crate) ledger: Ledger,
    /// The start of the machine.
    pub(crate) life: Life,
    /// The control journal, or else the one of the election.
    pub(crate) is_control: bool,
    pub(crate) planted: Option<Break>,
}

impl<J: Journal> Line<J> {
    fn judge(&self, judged: Result<(), String>) {
        if let Err(why) = judged {
            self.record.red(why);
        }
    }

    /// Counts a refusal that names another writer than the caller, which has
    /// the turn.
    fn refused(&self, view: &JournalView, me: LeaderUuid) {
        let reigns = self.record.reigns();
        self.judge(reigns.sees(view));
        if view.leader == Some(me) || !reigns.has_turn(self.life) {
            return;
        }
        self.record.count(if reigns.came_late(view.leader) {
            "holder of the turn refused by a late call"
        } else {
            "holder of the turn refused with no steer"
        });
    }

    /// Sends `taking` to the journal.
    async fn take(&self, taking: Taking) -> Result<JournalView, CallError> {
        self.record.reigns().sends(taking);
        let answer = self.inner.set_leader(taking.new, taking.old).await;
        match &answer {
            Ok(view) => {
                self.judge(self.record.reigns().sees(view));
                let what = format_args!("writer {:?} takes the control journal", taking.new);
                self.record.note(&self.ctx, what);
            }
            Err(CallError::LeaderRefused(view)) => self.refused(view, taking.new),
            Err(_) => {}
        }
        answer
    }

    /// Whether `taking` gets no answer now, because it is late.
    fn is_late(&self, taking: Taking) -> bool {
        let reigns = self.record.reigns();
        if self.record.is_quiet() {
            return false;
        }
        if self.planted == Some(Break::StopsOnRefusal) {
            // The break shows only after a refusal, so each seed brings some.
            return reigns.is_late(taking) || reigns.delay(taking, true);
        }
        reigns.is_late(taking)
            || (swarm_op_enabled(LATE)
                && self.ctx.random().random_bool(ODDS)
                && reigns.delay(taking, self.ctx.random().random_bool(0.5)))
    }
}

impl<J: Journal> Line<J> {
    /// Waits, and answers whether the machine is cut from the election.
    async fn is_cut(&self) -> bool {
        let reigns = self.record.reigns();
        if self.is_control || self.record.is_quiet() || !reigns.is_cut(self.life) {
            return false;
        }
        self.record
            .count("holder of the turn cut from the election");
        self.no_answer().await;
        true
    }

    async fn no_answer(&self) {
        // The sleep fails only when the process stops, which drops this
        // future.
        let _ = self.ctx.time().sleep(NO_ANSWER).await;
    }
}

impl<J: Journal> Journal for Line<J> {
    async fn write(
        &self,
        leader: LeaderUuid,
        seq: Seq,
        mut records: Vec<Value>,
    ) -> Result<Written, CallError> {
        if self.is_cut().await {
            return Err(CallError::Unknown);
        }
        let reigns = self.record.reigns();
        for record in &mut records {
            if self.planted == Some(Break::NewIdOnRepeat)
                && self.is_control
                && let Some(other) = other_request(record.as_bytes())
            {
                *record = Value::from(other);
            }
            if self.is_control {
                self.ledger.sends(record.as_bytes());
            } else {
                self.ledger.sends_one_more(record.as_bytes());
                reigns.joins(self.life, record.as_bytes());
            }
        }
        let answer = self.inner.write(leader, seq, records.clone()).await;
        match &answer {
            Ok(written) => {
                for (at, record) in (written.seq.0..).zip(&records) {
                    self.judge(self.ledger.acknowledge(at, record.as_bytes()));
                    if self.is_control {
                        reigns.owes(self.life, record.as_bytes());
                    }
                }
                if self.is_control {
                    self.record.count("control write");
                    self.judge(reigns.control(written.seq, &records));
                    self.judge(reigns.wrote(leader, written.seq));
                } else {
                    self.record.count("election write");
                }
            }
            Err(CallError::Refused(view)) if self.is_control => self.refused(view, leader),
            Err(_) => {}
        }
        answer
    }

    async fn read(&self, from: Seq, max: usize) -> Result<Page, CallError> {
        if self.is_cut().await {
            return Err(CallError::Unknown);
        }
        let page = self.inner.read(from, max).await?;
        let reigns = self.record.reigns();
        if !self.is_control {
            self.judge(reigns.election(page.from, &page.records));
            return Ok(page);
        }
        self.judge(reigns.control(page.from, &page.records));
        self.judge(reigns.sees(&page.view));
        if self.planted == Some(Break::LeadsWithoutTerm)
            && !reigns.has_turn(self.life)
            && self.ctx.random().random_bool(0.1)
        {
            let taking = Taking {
                life: self.life,
                new: LeaderUuid(u128::from(self.ctx.random().random::<u64>()) + 1),
                old: page.view.leader,
            };
            // One time as a step of the controller, one time beside its steps.
            if self.ctx.random().random_bool(0.5) {
                self.judge(reigns.step(self.life, Step::Lead(taking.new)));
            }
            // The next writer sees what this one did.
            let _ = self.set_leader(taking.new, taking.old).await;
        }
        Ok(page)
    }

    async fn set_leader(
        &self,
        new: LeaderUuid,
        old: Option<LeaderUuid>,
    ) -> Result<JournalView, CallError> {
        let life = self.life;
        let taking = Taking { life, new, old };
        let reigns = self.record.reigns();
        self.judge(reigns.takes(taking));
        if let Some(late) = reigns.comes_before(taking) {
            self.record.count("late call of an old controller");
            // Its machine hears no answer.
            let _ = self.take(late).await;
        } else if self.is_late(taking) {
            self.no_answer().await;
            return Err(CallError::Unknown);
        }
        reigns.leaves(taking);
        self.take(taking).await
    }

    async fn truncate(
        &self,
        leader: LeaderUuid,
        up_to: Seq,
        seen: Seq,
    ) -> Result<JournalView, CallError> {
        self.ledger.truncates(up_to.0);
        let view = self.inner.truncate(leader, up_to, seen).await?;
        self.record.count("truncate");
        Ok(view)
    }
}
