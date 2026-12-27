//! The planted breaks: each one breaks one rule, at the line between a
//! candidate and its journal and registers ([`crate::line`]) or in the program of a
//! candidate ([`crate::candidate`]). A judge must turn red on each one.

/// A planted break.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Break {
    /// Member 0 reads some commands as garbage, so its fold misses them. The
    /// judge `agreement` turns red.
    LostCommand,
    /// Every member reads some of the records that end a session as garbage.
    /// All agree on a leader that is gone: the judge `truth` turns red.
    BlindToEnds,
    /// Some reads of member 0 say that the journal ends where the read
    /// starts. The judge `terms` turns red.
    StaleRead,
    /// A candidate that asks who leads takes that term for its own. The
    /// judge `terms` turns red: a term has two holders.
    TakesAnyTerm,
    /// The lease of member 0 is much longer than the timeout of the others.
    /// The judges `learns` and `alone` turn red.
    LongLease,
    /// The times of member 0 are a quarter of those of the others. It ends
    /// sessions that are alive: the judge `patient` turns red.
    Hasty,
    /// The reads of a member that is blind say that the journal holds nothing
    /// new, so it goes on with its beats. The judge `reads` turns red.
    BlindAndSure,
    /// The last record of a checkpoint lands as garbage, so none is whole, and
    /// its write gets no answer: a member that got one would write the record
    /// again and again in one call. The judge `short` turns red.
    NoEnd,
    /// A truncate goes one record too far, into the checkpoint. The judge
    /// `contract` turns red: no new candidate can start.
    TruncateIntoRun,
    /// No beat reaches a register. The judge `stays` turns red: each session
    /// lapses.
    Mute,
    /// Member 0 knows one register, and takes it for a majority. It ends sessions
    /// that are alive: the judge `patient` turns red.
    OneRegister,
    /// No candidate ends the session of another one. The judge `stays` turns
    /// red: a dead leader keeps its turn.
    NoExpiry,
    /// No new set of registers reaches the journal, and the registers go for good
    /// all the same. The judge `stays` turns red: no majority is left.
    NoNewSet,
    /// No set of registers with one more reaches the journal. The judge `whole` turns
    /// red: a register that is back stays out of force.
    NoneComesBack,
    /// No truncate reaches the journal. The judges `short` and `work` turn red.
    NoTruncate,
}
