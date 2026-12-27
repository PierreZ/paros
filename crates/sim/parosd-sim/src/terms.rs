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
//! - **The resignation.** A controller that cannot serve gives its turn up after
//!   a time, so that another machine can try.
//!
//! The judge compares times of one machine only: each machine has its own
//! clock.

use std::time::Duration;

use paros_control::cell::Step;

/// How long after its limit a controller can still try: the judge sees each step
/// a little later than the controller drew it.
const SLACK: Duration = Duration::from_secs(1);

/// What one start of a machine did in the term that it has now.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Tries {
    /// The number of the term.
    term: u64,
    /// The first step since the controller served, or since the term began.
    since: Option<Duration>,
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
    }

    /// A write that the controller sent to the control journal has no answer
    /// `now`.
    pub fn silent(&mut self, now: Duration) {
        if !self.settles {
            self.silent = Some(now);
        }
    }

    /// The controller is about to do `step` `now`, in `term`. It sent its last
    /// answered call of the journal of the election at `sent`, and gives its turn up
    /// after `takeover`.
    ///
    /// # Errors
    ///
    /// The step breaks one of the three rules.
    pub fn step(
        &mut self,
        step: Step,
        term: u64,
        now: Duration,
        sent: Duration,
        takeover: Duration,
    ) -> Result<(), String> {
        if self.term != term {
            *self = Self {
                term,
                ..Self::default()
            };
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
        // After `Unbook` the controller only has to serve: it tries no more. A
        // refusal can still stand here: a late call of an older term of this start
        // was refused, and the controller had no answer to it.
        if matches!(step, Step::Unbook | Step::Serve | Step::Resign) {
            self.since = None;
            self.refused = None;
            return Ok(());
        }
        // It served, and its lease ran out: it waits for an answer that
        // renews it, or for the record that takes the turn. It keeps nobody from the turn.
        if step == Step::Wait && self.since.is_none() && self.refused.is_none() {
            return Ok(());
        }
        let tried = now.saturating_sub(*self.since.get_or_insert(now));
        if tried > takeover.saturating_add(SLACK) {
            return Err(format!(
                "reign: a controller tries for {tried:?} and keeps its turn, above {takeover:?}"
            ));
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
    use paros_consensus::journal::LeaderUuid;

    use super::*;

    const LEAD: Step = Step::Lead(LeaderUuid(1));
    const TAKEOVER: Duration = Duration::from_secs(5);

    fn at(secs: u64) -> Duration {
        Duration::from_secs(secs)
    }

    #[test]
    fn a_takeover_after_a_refusal_needs_a_later_call() {
        let mut tries = Tries::default();
        tries.refused(at(2));
        assert!(tries.step(LEAD, 0, at(3), at(1), TAKEOVER).is_err());
        tries.refused(at(2));
        assert!(tries.step(LEAD, 0, at(4), at(3), TAKEOVER).is_ok());
        tries.refused(at(4));
        assert!(tries.step(LEAD, 0, at(4), at(4), TAKEOVER).is_ok());
        // A new term asks for nothing of the one before.
        tries.refused(at(4));
        assert!(tries.step(LEAD, 1, at(5), at(3), TAKEOVER).is_ok());
    }

    #[test]
    fn a_write_with_no_answer_is_settled_before_the_controller_serves() {
        let mut tries = Tries::default();
        tries.silent(at(2));
        assert!(tries.step(Step::Serve, 0, at(3), at(1), TAKEOVER).is_err());
        assert!(tries.step(Step::Settle, 0, at(3), at(1), TAKEOVER).is_ok());
        assert!(tries.step(Step::Serve, 0, at(4), at(1), TAKEOVER).is_ok());
        // The copy that the controller sends while it settles owes nothing.
        assert!(tries.step(Step::Settle, 0, at(4), at(1), TAKEOVER).is_ok());
        tries.silent(at(4));
        assert!(tries.step(Step::Serve, 0, at(5), at(1), TAKEOVER).is_ok());
        // A new term reads the whole journal.
        tries.silent(at(5));
        assert!(tries.step(Step::Serve, 1, at(6), at(5), TAKEOVER).is_ok());
    }

    #[test]
    fn a_controller_that_cannot_serve_gives_its_turn_up() {
        let mut tries = Tries::default();
        assert!(tries.step(Step::Sync, 0, at(0), at(0), TAKEOVER).is_ok());
        assert!(tries.step(Step::Wait, 0, at(6), at(6), TAKEOVER).is_ok());
        assert!(tries.step(Step::Settle, 0, at(7), at(6), TAKEOVER).is_err());
        assert!(tries.step(Step::Serve, 0, at(8), at(6), TAKEOVER).is_ok());
        assert!(tries.step(Step::Settle, 0, at(9), at(6), TAKEOVER).is_ok());
    }

    #[test]
    fn a_controller_whose_lease_ran_out_does_not_try() {
        let mut tries = Tries::default();
        assert!(tries.step(Step::Serve, 0, at(0), at(0), TAKEOVER).is_ok());
        assert!(tries.step(Step::Wait, 0, at(1), at(0), TAKEOVER).is_ok());
        assert!(tries.step(Step::Wait, 0, at(9), at(0), TAKEOVER).is_ok());
        // Also when it ran out just after the controller read the journal.
        assert!(tries.step(Step::Sync, 1, at(10), at(9), TAKEOVER).is_ok());
        assert!(tries.step(Step::Unbook, 1, at(11), at(9), TAKEOVER).is_ok());
        assert!(tries.step(Step::Wait, 1, at(12), at(9), TAKEOVER).is_ok());
        assert!(tries.step(Step::Wait, 1, at(20), at(9), TAKEOVER).is_ok());
    }

    #[test]
    fn a_refusal_ends_when_the_controller_serves() {
        let mut tries = Tries::default();
        tries.refused(at(1));
        assert!(tries.step(Step::Serve, 0, at(2), at(0), TAKEOVER).is_ok());
        assert!(tries.step(Step::Wait, 0, at(3), at(0), TAKEOVER).is_ok());
        assert!(tries.step(Step::Wait, 0, at(12), at(0), TAKEOVER).is_ok());
    }

    #[test]
    fn a_controller_that_waits_after_a_refusal_has_a_limit() {
        let mut tries = Tries::default();
        tries.refused(at(9));
        assert!(tries.step(Step::Wait, 0, at(9), at(0), TAKEOVER).is_ok());
        assert!(tries.step(Step::Wait, 0, at(16), at(0), TAKEOVER).is_err());
    }
}
