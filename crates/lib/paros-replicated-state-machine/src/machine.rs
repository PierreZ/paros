//! The state machine that a program gives: a pure function from the
//! records of a journal, in order, to a state.

use paros_consensus::journal::Seq;

/// A state machine that a [`crate::Member`] keeps on a journal.
///
/// Every member runs the same fold: from the same state, the same command
/// at the same position gives the same outcome and the same next state. So
/// [`StateMachine::apply`] reads no clock, draws no random value and does
/// no I/O. It judges each command at its position and applies it, or
/// refuses it as data in its outcome: a command is the input of any
/// writer, and a refusal is never a panic.
///
/// [`StateMachine::checkpoint`] is a pure function of the state, never of
/// the history that built it: a member that restores a checkpoint and a
/// member that folded the whole journal hold equal states at the same
/// position.
pub trait StateMachine: Sized {
    /// A command: what one record asks of the state.
    type Command;
    /// What applying one command did: the answer that its proposer learns.
    type Outcome;

    /// Whether the state counts only when it holds every record of its
    /// journal. The fold then stops at a record that it cannot read
    /// ([`FoldError::Unreadable`](crate::FoldError::Unreadable)): a newer
    /// program wrote it, and a member that passes over it holds another state
    /// than the others. Else such a record is void.
    const READS_ALL: bool = false;

    /// The bytes of `command` in a record.
    fn encode(command: &Self::Command) -> Vec<u8>;

    /// The command in `bytes`, or `None` when the bytes hold no command of
    /// this state machine ([`StateMachine::READS_ALL`]).
    fn decode(bytes: &[u8]) -> Option<Self::Command>;

    /// Applies `command`, which the journal holds at position `at`.
    fn apply(&mut self, at: Seq, command: Self::Command) -> Self::Outcome;

    /// The whole state, in bytes.
    fn checkpoint(&self) -> Vec<u8>;

    /// The state in `bytes`, written by [`StateMachine::checkpoint`], or
    /// `None` when the bytes hold no state. The fold then takes no
    /// checkpoint ([`StateMachine::READS_ALL`]).
    fn restore(bytes: &[u8]) -> Option<Self>;
}
