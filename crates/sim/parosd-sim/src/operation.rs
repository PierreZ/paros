//! The four calls of a journal and their answers, as a client sees them.
//!
//! These types are the simulation's own. They copy no type of
//! `paros-consensus`, so a judge cannot agree with a bug because it shares
//! the bug's code.
//!
//! A journal is a durable, ordered, fenced log. Each record has a position
//! ([`Seq`]). Positions are dense: the next accepted record takes
//! [`View::next_seq`]. One leader writes at a time, named by its
//! [`LeaderUuid`]; `SetLeader` moves it by a compare-and-set. `Truncate`
//! raises [`View::first_seq`], and the records below it may go.
//!
//! Gate 1 judges a single-writer journal only (decision 5 of `README.md`).

/// A position in the journal: the first record is at `Seq(0)`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Seq(pub u64);

/// The writer fence: the uuid of the leader that may write. A client draws a
/// fresh one before each `SetLeader`. `LeaderUuid(0)` is never drawn.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LeaderUuid(pub u128);

/// One record, as the workload writes it.
///
/// The workload gives every record a unique id and writes its 8 bytes, so a
/// judge knows which write a record that a read returns came from. A system
/// under test sees opaque bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Record(pub u64);

/// What a client learns of a journal with each answer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct View {
    /// The current leader, `None` while the journal never had one.
    pub leader: Option<LeaderUuid>,
    /// The position the next accepted record takes.
    pub next_seq: Seq,
    /// The first position a read may start at.
    pub first_seq: Seq,
}

/// A call that a client makes. Each one is sent with a call id
/// ([`crate::event::CallId`]), and the same call id on a second send is a
/// retry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Operation {
    /// Append `records` at `seq`, under `leader`. Accepted whole, or refused
    /// whole.
    Write {
        /// The leader the client writes under.
        leader: LeaderUuid,
        /// The position the first record asks for.
        seq: Seq,
        /// The records, in order. Never empty.
        records: Vec<Record>,
    },
    /// Read at most `max` records from position `from`.
    Read {
        /// The first position to read.
        from: Seq,
        /// The most records to return. At least one.
        max: u32,
    },
    /// Let every record below `up_to` go, under `leader`.
    Truncate {
        /// The leader the client truncates under.
        leader: LeaderUuid,
        /// The first position the client still needs.
        up_to: Seq,
    },
    /// Make `new` the leader, if `old` is the current one.
    SetLeader {
        /// The leader from the next term.
        new: LeaderUuid,
        /// The leader the client believes current, `None` for none.
        old: Option<LeaderUuid>,
    },
}

/// The answer to one call.
///
/// A refusal is a value and names the view it was judged against. A call
/// with no answer is [`Answer::Unknown`]: it may have been applied or not,
/// and the judges accept both.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Answer {
    /// The write was accepted: its records are at `[seq, seq + count)`.
    Written {
        /// The position of the first record.
        seq: Seq,
        /// How many records.
        count: u64,
    },
    /// The write is a retry of the one accepted at `seq`: nothing moved.
    Duplicate {
        /// The position the first send was accepted at.
        seq: Seq,
        /// How many records it holds.
        count: u64,
    },
    /// The write was refused: a stale leader, a position that is not the
    /// next one, or records that differ from the ones accepted there.
    Refused(View),
    /// The call names a position below `first_seq`: those records are gone.
    Truncated(View),
    /// The records from `from`, in order, and the view the read saw.
    Records {
        /// The position of the first record returned.
        from: Seq,
        /// The records. Empty when `from` is `next_seq`.
        records: Vec<Record>,
        /// The view the read was answered from.
        view: View,
    },
    /// The `SetLeader` won: the view after it.
    Leader(View),
    /// The `SetLeader` lost: `old` is not the current leader.
    LeaderRefused(View),
    /// The `Truncate` applied: the view after it.
    Trimmed(View),
    /// The `Truncate` was refused: its leader is not the current one.
    TruncateRefused(View),
    /// No answer came before the client gave up. The call may be applied
    /// later, or never.
    Unknown,
}
