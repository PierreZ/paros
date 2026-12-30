//! The reign: when the controller of a cell may write the control journal.
//!
//! The election gives a machine a term, and [`Reign`] says what the machine
//! does with it, one call of its copy of the control journal at a time:
//!
//! ```text
//! let mut reign = Reign::new(rules);
//! loop {
//!     match reign.next(turn, drawn) {
//!         Step::Lead(uuid) => {
//!             let answer = Answer::of(&member.lead(uuid).await);
//!             reign.ended(answer?, now);
//!         }
//!         ...
//!     }
//! }
//! ```
//!
//! ```text
//! Lead --> Sync --> Unbook --> Serve
//!  ^         ^                   |  no answer
//!  |         +----- Settle <-----+
//!  |                             |  refused
//!  +-- an answer after it <------+
//! ```
//!
//! The rules:
//!
//! - **R1. A call needs the term.** While the lease is not held, the step is
//!   [`Step::Wait`]. The program asks for a step just before each call.
//! - **R2. A refusal sends the controller back to the election.** Another
//!   machine wrote its uuid in the control journal. It may have a newer term,
//!   or it is slow and had an older one. Only the election knows. So the
//!   controller waits until the election shows the turn with calls that it sent **after**
//!   the refusal. Then it still has the term, and takes the journal again
//!   with a new uuid. When it does not, the term ends.
//! - **R3. A call with no answer is settled first.** The write can be in the
//!   journal. The controller settles it and reads to the end before it looks
//!   at the state again. A [`Step::Lead`] with no answer goes again with the
//!   same uuid.
//! - **R4. A holder that cannot work resigns.** When
//!   [`Rules::silent_calls`] calls in a row had no answer, another machine gets
//!   its turn: maybe it reaches the control journal. A call counts silence
//!   itself, so a read that is slow, and whose data moves, takes no turn. A step that
//!   ends without its last call, because the lease ran out before it, counts too:
//!   the controller could not work either.
//!
//! Two more rules are not here. A new controller knows nothing: that is
//! [`View`](super::View). And the controller serves one request at a time:
//! its loop does one call for each step.
//!
//! The fence of the control journal keeps it safe, not these rules: the
//! journal refuses every write of an older uuid. The rules make one
//! controller stay.

use std::time::Duration;

use paros_consensus::journal::LeaderUuid;
use paros_replicated_state_machine::Error;
use paros_replicated_state_machine::journal::CallError;

/// The times of a reign.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Rules {
    /// After how many calls in a row with no answer the controller resigns.
    /// Floor: one.
    pub silent_calls: u32,
    /// How long after a refusal the election must send the calls that end
    /// the wait. Floor: zero, which is enough. A longer pause leaves another
    /// writer more time.
    pub pause: Duration,
}

impl Rules {
    /// Two calls, so that one lost answer takes no turn, and no pause.
    pub const DEFAULT: Self = Self {
        silent_calls: 2,
        pause: Duration::ZERO,
    };
}

impl Default for Rules {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// What the election says about the term now, on the clock of the machine.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Turn {
    /// Whether the machine holds its lease.
    pub held: bool,
    /// The time from which the lease runs: the election showed the turn after it.
    pub sent: Duration,
}

/// What the controller does next.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Step {
    /// No call now. Ask again a moment later.
    Wait,
    /// Call `Member::lead` with this uuid.
    Lead(LeaderUuid),
    /// Call `Member::settle`.
    Settle,
    /// Call `Member::sync`.
    Sync,
    /// Take back each declaration of a journal that the control journal does
    /// not hold. The state shows every record that was written, and no
    /// creation is on its way.
    Unbook,
    /// Do one thing for the cell: at most one write, checkpoint or truncate.
    /// When other work comes before that call, ask for the step again just
    /// before it, and make the call only when the step is still this one.
    Serve,
    /// Give the term up, and be a candidate again. This reign is over.
    Resign,
}

/// How a call ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Answer {
    /// It did what it asked.
    Done,
    /// It is not known what it did, or it did nothing while the controller
    /// still holds the journal.
    Unknown,
    /// Another writer holds the control journal.
    Refused,
}

impl Answer {
    /// The answer in `result`, of any call of `Member`. `None` for an error
    /// that a correct journal never gives to a correct controller.
    #[must_use]
    pub fn of<T>(result: &Result<T, Error>) -> Option<Self> {
        let Err(error) = result else {
            return Some(Self::Done);
        };
        match error {
            Error::Deposed(_)
            | Error::Found { .. }
            | Error::NotWriter
            | Error::Journal(CallError::LeaderRefused(_)) => Some(Self::Refused),
            // A refusal under the uuid of the member itself: `Member` names
            // each other one `Deposed`.
            Error::Journal(
                CallError::Unknown
                | CallError::Refused(_)
                | CallError::Truncated(_)
                | CallError::TruncateRefused(_),
            )
            | Error::Unsettled { .. }
            | Error::Jumped { .. }
            | Error::NotTaken
            | Error::NoCheckpoint => Some(Self::Unknown),
            Error::Journal(CallError::TooLarge | CallError::Unexpected)
            | Error::Fold(_)
            | Error::ManyWriters => None,
        }
    }
}

/// The part of a reign.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    /// It takes the journal, with this uuid once it has one.
    Take(Option<LeaderUuid>),
    /// It was refused at this time.
    Refused(Duration),
    Settle,
    Read,
    Unbook,
    Serve,
}

/// One term of one machine as the controller. See the module.
#[derive(Clone, Debug)]
pub struct Reign {
    rules: Rules,
    phase: Phase,
    /// The uuid of the last [`Step::Lead`]. A refused one never goes again.
    last: LeaderUuid,
    /// The calls in a row that had no answer, up to now.
    silent: u32,
}

impl Reign {
    /// The reign of a term that begins.
    #[must_use]
    ///
    /// # Panics
    ///
    /// [`Rules::silent_calls`] is zero: a programmer error.
    pub fn new(rules: Rules) -> Self {
        assert!(rules.silent_calls > 0, "a reign makes one call at least");
        Self {
            rules,
            phase: Phase::Take(None),
            last: LeaderUuid::UNSET,
            silent: 0,
        }
    }

    /// What to do now. `drawn` is a new random uuid for each call: the
    /// reign keeps it when it needs one, and never takes zero or the last one
    /// again.
    #[must_use]
    pub fn next(&mut self, turn: Turn, drawn: LeaderUuid) -> Step {
        if self.silent >= self.rules.silent_calls {
            return Step::Resign;
        }
        if !turn.held {
            return Step::Wait;
        }
        if let Phase::Refused(at) = self.phase
            && turn.sent > at.saturating_add(self.rules.pause)
        {
            self.phase = Phase::Take(None);
        }
        match self.phase {
            Phase::Take(Some(uuid)) => Step::Lead(uuid),
            Phase::Take(None) if drawn != LeaderUuid::UNSET && drawn != self.last => {
                self.phase = Phase::Take(Some(drawn));
                self.last = drawn;
                Step::Lead(drawn)
            }
            Phase::Take(None) | Phase::Refused(_) => Step::Wait,
            Phase::Settle => Step::Settle,
            Phase::Read => Step::Sync,
            Phase::Unbook => Step::Unbook,
            Phase::Serve => Step::Serve,
        }
    }

    /// No write waited for [`Step::Settle`], so it made no call. That says
    /// nothing about the journal.
    pub fn settled_nothing(&mut self) {
        if self.phase == Phase::Settle {
            self.phase = Phase::Read;
        }
    }

    /// The call of the last step ended with `answer` at `now`. A step that
    /// makes no call, such as [`Step::Unbook`], ends with [`Answer::Done`].
    pub fn ended(&mut self, answer: Answer, now: Duration) {
        self.silent = match answer {
            Answer::Unknown => self.silent.saturating_add(1),
            Answer::Done | Answer::Refused => 0,
        };
        self.phase = match (answer, self.phase) {
            (Answer::Refused, _) => Phase::Refused(now),
            // Nothing ran: the wait for the election goes on.
            (_, Phase::Refused(at)) => Phase::Refused(at),
            (Answer::Unknown, Phase::Take(uuid)) => Phase::Take(uuid),
            (Answer::Unknown, _) => Phase::Settle,
            (Answer::Done, Phase::Take(_) | Phase::Settle) => Phase::Read,
            (Answer::Done, Phase::Read) => Phase::Unbook,
            (Answer::Done, Phase::Unbook | Phase::Serve) => Phase::Serve,
        };
    }
}
