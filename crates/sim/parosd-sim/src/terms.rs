//! How a controller tries to serve in one term. Three rules are judged here, at
//! each step of the controller:
//!
//! - **The refusal.** After the control journal refused the controller, it takes
//!   the journal again only after a call of the journal of the election that it sent
//!   after that. An answer from before says nothing about who has the turn now.
//! - **The silence.** After a write of the control journal had no answer, the
//!   controller settles it before it serves again: only then it knows whether
//!   the write landed. A truncate that lands twice changes nothing, so it is
//!   not judged.
//! - **The resignation.** A controller whose calls of the control journal get no
//!   answer gives its turn up after [`ROW`] of them in a row, so that another machine
//!   can try. A step can make several calls. They count as one, and the last of them says
//!   if it had an answer. Of the pages that the controller reads at the same time, only
//!   the first one counts: it asks for the others again. A read that does not find the
//!   write that the controller settles is no answer either. A refusal is one, and the row
//!   begins again after it.
//!
//! The judge compares times of one machine only: each machine has its own
//! clock.

use std::time::Duration;

use paros_consensus::journal::LeaderUuid;
use paros_control::cell::Step;

/// After how many steps in a row with no answer a controller gives its turn up.
pub const ROW: u32 = 2;

/// The end of a call of the controller to the control journal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Heard {
    /// It had no answer.
    Silence,
    /// It had an answer.
    Answer,
    /// It read a position with no record, in a journal that this writer has.
    Nothing(Option<LeaderUuid>),
}

/// What one start of a machine did in the term that it has now.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Tries {
    /// The number of the term.
    term: u64,
    /// The steps in a row whose calls had no answer.
    row: u32,
    /// Whether the last call of the last step had an answer. `None` when none ended.
    heard: Option<bool>,
    /// The reads that run now.
    reads: usize,
    /// The writer of the last takeover.
    writer: Option<LeaderUuid>,
    /// The last refusal, while the controller did not take the journal again.
    refused: Option<Duration>,
    /// When a write of the control journal had no answer, until the
    /// controller settles it.
    silent: Option<Duration>,
    /// The controller settles now. It sends the write again, and reads the
    /// journal when this copy has no answer either.
    settles: bool,
}

impl Tries {
    /// The control journal refused a call of the controller `now`.
    pub fn refused(&mut self, now: Duration) {
        self.refused = Some(now);
        self.row = 0;
    }

    /// A write that the controller sent to the control journal has no answer
    /// `now`.
    pub fn silent(&mut self, now: Duration) {
        if !self.settles {
            self.silent = Some(now);
        }
    }

    /// A read of the controller begins. Answers whether it counts: no other one runs.
    pub fn reads(&mut self) -> bool {
        self.reads += 1;
        self.reads == 1
    }

    /// A read of the controller ended with `heard`, and it `counts` ([`Self::reads`]).
    pub fn read(&mut self, counts: bool, heard: Heard) {
        self.reads = self.reads.saturating_sub(1);
        if counts {
            self.called(heard);
        }
    }

    /// A call of the controller to the control journal ended.
    pub fn called(&mut self, heard: Heard) {
        self.heard = Some(match heard {
            Heard::Silence => false,
            Heard::Answer => true,
            // The write with no answer before this read can still land.
            Heard::Nothing(writer) => {
                !self.settles || self.heard != Some(false) || writer != self.writer
            }
        });
    }

    /// The controller is about to do `step`, in `term`. It sent its last
    /// answered call of the journal of the election at `sent`.
    ///
    /// # Errors
    ///
    /// The step breaks one of the three rules.
    pub fn step(&mut self, step: Step, term: u64, sent: Duration) -> Result<(), String> {
        if self.term != term {
            *self = Self {
                term,
                ..Self::default()
            };
        }
        self.reads = 0;
        if let Step::Lead(writer) = step {
            self.writer = Some(writer);
        }
        self.settles = step == Step::Settle;
        if self.settles {
            self.silent = None;
        }
        if step == Step::Serve
            && let Some(silent) = self.silent
        {
            return Err(format!(
                "reign: a write had no answer at {silent:?}, and the controller serves before it \
                 settles"
            ));
        }
        if let Some(is_answered) = self.heard.take() {
            self.row = if is_answered { 0 } else { self.row + 1 };
        }
        if self.row >= ROW && step != Step::Resign {
            return Err(format!(
                "reign: {} calls in a row had no answer, and the controller does {step:?} and keeps \
                 its turn",
                self.row
            ));
        }
        // A refusal can still stand here: a late call of an older term of this start
        // was refused, and the controller had no answer to it.
        if matches!(step, Step::Unbook | Step::Serve | Step::Resign) {
            self.refused = None;
            return Ok(());
        }
        // The clock of a machine can stand still between a refusal and the call
        // after it, so equal times break no rule.
        if matches!(step, Step::Lead(_))
            && let Some(refused) = self.refused.take()
            && sent < refused
        {
            return Err(format!(
                "reign: refused at {refused:?}, a controller takes the control journal again on a \
                 call of {sent:?}"
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::Heard::{Answer, Nothing, Silence};
    use super::*;

    const LEAD: Step = Step::Lead(LeaderUuid(1));

    fn at(secs: u64) -> Duration {
        Duration::from_secs(secs)
    }

    #[test]
    fn a_takeover_after_a_refusal_needs_a_later_call() {
        let mut tries = Tries::default();
        tries.refused(at(2));
        assert!(tries.step(LEAD, 0, at(1)).is_err());
        tries.refused(at(2));
        assert!(tries.step(LEAD, 0, at(3)).is_ok());
        tries.refused(at(4));
        assert!(tries.step(LEAD, 0, at(4)).is_ok());
        // A new term asks for nothing of the one before.
        tries.refused(at(4));
        assert!(tries.step(LEAD, 1, at(3)).is_ok());
    }

    #[test]
    fn a_write_with_no_answer_is_settled_before_the_controller_serves() {
        let mut tries = Tries::default();
        tries.silent(at(2));
        assert!(tries.step(Step::Serve, 0, at(1)).is_err());
        assert!(tries.step(Step::Settle, 0, at(1)).is_ok());
        assert!(tries.step(Step::Serve, 0, at(1)).is_ok());
        // The copy that the controller sends while it settles owes nothing.
        assert!(tries.step(Step::Settle, 0, at(1)).is_ok());
        tries.silent(at(4));
        assert!(tries.step(Step::Serve, 0, at(1)).is_ok());
        // A new term reads the whole journal.
        tries.silent(at(5));
        assert!(tries.step(Step::Serve, 1, at(5)).is_ok());
    }

    #[test]
    fn a_controller_with_no_answers_gives_its_turn_up() {
        let mut tries = Tries::default();
        assert!(tries.step(Step::Sync, 0, at(0)).is_ok());
        tries.called(Silence);
        tries.called(Silence);
        assert!(tries.step(Step::Settle, 0, at(0)).is_ok());
        // This step made no call.
        assert!(tries.step(Step::Sync, 0, at(0)).is_ok());
        tries.called(Silence);
        let mut gives_up = tries.clone();
        assert!(gives_up.step(Step::Resign, 0, at(0)).is_ok());
        for step in [Step::Sync, Step::Wait, Step::Serve, LEAD] {
            assert!(tries.clone().step(step, 0, at(0)).is_err(), "{step:?}");
        }
        // A new term counts its own calls.
        assert!(tries.step(LEAD, 1, at(0)).is_ok());
    }

    #[test]
    fn an_answer_ends_the_row() {
        let mut tries = Tries::default();
        for _ in 0..4 {
            tries.called(Silence);
            assert!(tries.step(Step::Settle, 0, at(0)).is_ok());
            tries.called(Silence);
            tries.called(Answer);
            assert!(tries.step(Step::Sync, 0, at(0)).is_ok());
        }
    }

    /// A takeover reads the journal first. The answer of that read says nothing about the
    /// call that takes the journal.
    #[test]
    fn a_read_that_is_answered_does_not_hide_a_takeover_with_no_answer() {
        let mut tries = Tries::default();
        for _ in 0..2 {
            assert!(tries.step(LEAD, 0, at(0)).is_ok());
            tries.called(Answer);
            tries.called(Silence);
        }
        assert!(tries.clone().step(LEAD, 0, at(0)).is_err());
        assert!(tries.step(Step::Resign, 0, at(0)).is_ok());
    }

    #[test]
    fn a_refusal_ends_when_the_controller_serves() {
        let mut tries = Tries::default();
        tries.refused(at(1));
        assert!(tries.step(Step::Serve, 0, at(0)).is_ok());
        assert!(tries.step(LEAD, 0, at(0)).is_ok());
    }

    /// The controller reads pages at the same time, and the first one says how it goes on.
    #[test]
    fn only_the_first_page_of_a_round_counts() {
        for (first, others) in [(Answer, Silence), (Silence, Answer)] {
            let mut tries = Tries::default();
            for _ in 0..2 {
                assert!(tries.step(Step::Sync, 0, at(0)).is_ok());
                let counts: Vec<bool> = (0..3).map(|_| tries.reads()).collect();
                assert_eq!(counts, [true, false, false]);
                // They end in any order.
                tries.read(false, others);
                tries.read(true, first);
                tries.read(false, others);
            }
            let is_silent = first == Silence;
            assert_eq!(tries.step(Step::Sync, 0, at(0)).is_err(), is_silent);
        }
    }

    /// The round after an answered page has no answer, so the step has none.
    #[test]
    fn an_answered_page_does_not_hide_a_silent_round() {
        let mut tries = Tries::default();
        for _ in 0..2 {
            assert!(tries.step(Step::Sync, 0, at(0)).is_ok());
            for heard in [Answer, Silence] {
                let counts = tries.reads();
                tries.read(counts, heard);
            }
        }
        assert!(tries.step(Step::Sync, 0, at(0)).is_err());
    }

    /// The journal answers reads and no write. The controller cannot serve so.
    #[test]
    fn a_write_that_never_lands_is_silence() {
        for (writer, is_err) in [(LeaderUuid(1), true), (LeaderUuid(2), false)] {
            let mut tries = Tries::default();
            assert!(tries.step(LEAD, 0, at(0)).is_ok());
            for _ in 0..2 {
                assert!(tries.step(Step::Settle, 0, at(0)).is_ok());
                tries.called(Silence);
                let counts = tries.reads();
                tries.read(counts, Nothing(Some(writer)));
            }
            assert_eq!(tries.step(Step::Settle, 0, at(0)).is_err(), is_err);
        }
        // A read at the end of the journal finds nothing, and that is an answer.
        let mut tries = Tries::default();
        for _ in 0..3 {
            assert!(tries.step(Step::Sync, 0, at(0)).is_ok());
            tries.called(Nothing(None));
        }
    }

    /// A step that is refused, and whose last read has no answer, is the first of a row.
    #[test]
    fn a_refusal_begins_the_row_again() {
        let mut tries = Tries::default();
        tries.called(Silence);
        assert!(tries.step(Step::Settle, 0, at(0)).is_ok());
        tries.refused(at(1));
        tries.called(Answer);
        tries.called(Silence);
        assert!(tries.step(Step::Wait, 0, at(0)).is_ok());
        tries.called(Silence);
        assert!(tries.step(Step::Wait, 0, at(0)).is_err());
    }
}
