//! The reign: when the controller of a cell may write the control journal.
//!
//! The election gives a machine a term, and [`Reign`] says what the machine
//! does with it, one call of its copy of the control journal at a time:
//!
//! ```text
//! let mut reign = Reign::new(rules, now);
//! loop {
//!     match reign.next(now, turn, drawn) {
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
//!  +-- a renewal after it <------+
//! ```
//!
//! The rules:
//!
//! - **R1. A call needs the term.** While the lease is not held, the step is
//!   [`Step::Wait`]. The program asks for a step just before each call.
//! - **R2. A refusal sends the controller back to the election.** Another
//!   machine wrote its uuid in the control journal. It may have a newer term,
//!   or it is slow and had an older one. Only the election knows. So the
//!   controller waits until a renewal lands that the election sent **after**
//!   the refusal. Then it still has the term, and takes the journal again
//!   with a new uuid. When no such renewal lands, the term ends.
//! - **R3. A call with no answer is settled first.** The write can be in the
//!   journal. The controller settles it and reads to the end before it looks
//!   at the state again. A [`Step::Lead`] with no answer goes again with the
//!   same uuid.
//! - **R4. A holder that cannot work resigns.** When the controller does not
//!   come back to [`Step::Serve`] within [`Rules::takeover`], another machine
//!   gets its turn: maybe it reaches the control journal.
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
    /// How long the controller tries to come to [`Step::Serve`], from the
    /// start of its term, or from the first call that failed. Then it
    /// resigns. Floor: above the time to take the control journal, and to read
    /// and fold it from its last checkpoint. Nothing else runs on the machine
    /// while it folds the records of one read.
    pub takeover: Duration,
    /// How long after a refusal the election must send the renewal that ends
    /// the wait. Floor: zero, which is enough. A longer pause leaves another
    /// writer more time.
    pub pause: Duration,
}

impl Rules {
    /// Eight seconds, which is shorter than the default lease of the election,
    /// and no pause.
    pub const DEFAULT: Self = Self {
        takeover: Duration::from_secs(8),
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
    /// When the election sent the last renewal that landed.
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
            Error::Journal(
                CallError::WrongMode(_) | CallError::TooLarge | CallError::Unexpected,
            )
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
    /// Since when the controller tries to come to [`Step::Serve`].
    since: Option<Duration>,
}

impl Reign {
    /// The reign of a term that begins at `now`.
    #[must_use]
    pub fn new(rules: Rules, now: Duration) -> Self {
        Self {
            rules,
            phase: Phase::Take(None),
            last: LeaderUuid::UNSET,
            since: Some(now),
        }
    }

    /// What to do at `now`. `drawn` is a new random uuid for each call: the
    /// reign keeps it when it needs one, and never takes zero or the last one
    /// again.
    #[must_use]
    pub fn next(&mut self, now: Duration, turn: Turn, drawn: LeaderUuid) -> Step {
        let tried = self.since.map(|since| now.saturating_sub(since));
        if tried.is_some_and(|tried| tried >= self.rules.takeover) {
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

    /// The call of the last step ended with `answer` at `now`. A step that
    /// makes no call, such as [`Step::Unbook`], ends with [`Answer::Done`].
    pub fn ended(&mut self, answer: Answer, now: Duration) {
        self.phase = match (answer, self.phase) {
            (Answer::Refused, _) => Phase::Refused(now),
            // Nothing ran: the wait for a renewal goes on.
            (_, Phase::Refused(at)) => Phase::Refused(at),
            (Answer::Unknown, Phase::Take(uuid)) => Phase::Take(uuid),
            (Answer::Unknown, _) => Phase::Settle,
            (Answer::Done, Phase::Take(_) | Phase::Settle) => Phase::Read,
            (Answer::Done, Phase::Read) => Phase::Unbook,
            (Answer::Done, Phase::Unbook | Phase::Serve) => Phase::Serve,
        };
        if self.phase == Phase::Serve {
            self.since = None;
        } else {
            self.since.get_or_insert(now);
        }
    }
}
