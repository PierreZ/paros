//! **paros-replicated-state-machine**: a state kept on a paros journal.
//!
//! The program gives a [`StateMachine`]: a pure function from the records
//! of a journal, in order, to a state. The library gives a [`Member`], one
//! copy of that state, which:
//!
//! - follows the journal with repeated reads ([`Member::sync`]), on the
//!   clock of the program: the journal has no call that waits;
//! - proposes a command by a write, and learns its outcome when its own
//!   fold reaches the record ([`Member::propose`]);
//! - writes a checkpoint run of the state ([`Member::checkpoint`]), and
//!   truncates the journal only below a run that its fold took
//!   ([`Member::truncate`]);
//! - starts, when it is new, from the floor of the journal: it restores the
//!   checkpoint run for the floor, and applies every command above the floor.
//!
//! The library reaches the journal only through the trait
//! [`paros_journal_port::Journal`] (re-exported as [`journal`]): the handle
//! of paros-journal implements it, and so does the journal in memory
//! [`journal::mem::MemJournal`] of the tests and the examples.
//!
//! - [`machine`]: the trait of the state machine.
//! - [`member`]: the member and its calls.
//! - [`fold`]: the fold of the records into the state, pure.
//! - [`pieces`]: the bytes of a checkpoint run that landed.
//! - [`record`]: the records of the journal (a command, a checkpoint run)
//!   and their bytes.
//!
//! The example `examples/kv.rs` keeps a small key-value state on a journal
//! in memory: two members, a writer that changes hands, a checkpoint, a
//! truncate, and a new member that starts from the checkpoint.
//!
//! The crate is pure: no runtime, no I/O, no clock and no random value.

pub mod fold;
pub mod machine;
pub mod member;
pub mod pieces;
pub mod record;

pub use paros_journal_port as journal;

pub use fold::{Fold, FoldError, Folded};
pub use machine::StateMachine;
pub use member::{Applied, Error, Member, Settled, Tunables, WriterMode};
