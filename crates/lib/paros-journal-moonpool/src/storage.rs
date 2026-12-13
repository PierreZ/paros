//! The storage of paros-journal on moonpool-journal: one moonpool journal
//! (a bitcask store with CLSTORE recovery) for each durable store of a task.
//!
//! - [`NodeStore`]: the store of a node. A slot is a position, its ballot
//!   is the entry's id, its command is the payload. The scalars (the
//!   promise, the chosen index, the floor and the sealed state, the
//!   registration fence, the retire mark) and the identity mark are the
//!   metainfo, which moonpool keeps in two copies.
//! - [`MatchmakerStore`]: the store of a matchmaker. One registration is
//!   one position, its ballot is the id, and the scalars are one more entry
//!   at [`SCALARS`], written in the same batch as the registrations.
//! - [`RoundStore`]: the round of the handover's decree of a node, in the
//!   metainfo of a journal of its own.
//!
//! **What a batch keeps after a crash.** moonpool keeps the entries of a
//! batch whole or absent. It writes the metainfo after the entries, so a
//! crash can keep the entries of a batch and lose its metainfo. Nothing of
//! such a batch reached a peer (the task sends only after `persist`
//! returns), so the store needs one rule for the node, and none for the
//! matchmaker:
//!
//! - **A vote proves its promise.** At a boot, the promise of a node is the
//!   highest of the promise in the metainfo and the ballot of each record
//!   it holds, a damaged one included. The other scalars of a lost
//!   metainfo are the ones of the batch before, which a node may boot from:
//!   a lower chosen index, a lower floor with its sealed state (the records
//!   above it are still there), a lower registration fence and a retire
//!   mark not yet written each describe a node that did not take the step
//!   yet, and nothing of the step left.
//! - The scalars of a matchmaker are an entry, not the metainfo, so they
//!   stay whole with the registrations of their batch: an `InstallRegistry`
//!   replaces the records and the scalars at once, or not at all.
//!
//! **Formatting.** The program formats each store once, when it creates
//! the task ([`NodeStore::format`], [`MatchmakerStore::format`],
//! [`RoundStore::format`]). A format that a crash interrupted is done again
//! from the start: it deletes what the directory holds. A node store that
//! holds no journal afterwards (a wiped disk) loads as `None`, and the node
//! does not run.
//!
//! **Damage.** A record of a node whose bytes are damaged while its ballot
//! survived is a faulty entry of the core (CTRL): the node reports it in its
//! promises and repairs it from its peers. Every other damage loses the
//! state of the task: a damaged record of a matchmaker, and any evidence
//! that moonpool refuses to open on (both copies of a header or of the
//! metainfo, a lost batch, a hint and its entry both damaged). The store
//! then refuses with an error that [`is_damage`]: the task does not run
//! again under its id, as on a wiped disk. A node is replaced by a spare
//! (the journal controller), never repaired in place: its promises and
//! votes are gone, and no peer holds what it promised. What a program does
//! with a matchmaker whose store lost its state is not decided
//! (`docs/architecture/12-known-limits-v1.md`, L28).
//!
//! **Witness.** Every batch that writes also sets the metainfo (the node
//! scalars, the matchmaker mark), so the high-water mark of moonpool-journal
//! names it. moonpool-journal drops an unwitnessed last batch whose hints
//! are all damaged as a torn write; a witnessed one refuses as damage. So
//! no store loses a batch that `persist` returned for. The cost is the two
//! synced metainfo copies of each commit.
//!
//! **Shards.** After each open, a store publishes its layout as a whole
//! copy in the shard that it holds a copy of (`paros_journal::shard`): the
//! node store and the round store in the shard of the nodes, the matchmaker
//! store in the shard of the matchmakers. A simulation then places damage
//! only where the shard can lose that copy, so rot stays inside what the
//! journal survives. Every provider but a simulator ignores it.
//!
//! **Space.** A store calls [`Journal::merge`] after a commit once it holds
//! more than [`MERGE_ABOVE`] file pairs, so the dead entries of the oldest
//! pairs (overwritten slots, cleared registrations, older scalars) are
//! dropped.

mod files;
mod matchmaker;
mod node;
mod round;

pub use files::{StoreKind, is_damage, journal_id, refuses};
pub use matchmaker::{MatchmakerStore, SCALARS};
pub use node::{NodeImage, NodeStore};
pub use round::RoundStore;

/// The number of file pairs above which a store merges after a commit.
pub const MERGE_ABOVE: usize = 4;

/// The bytes that one merge call may copy.
pub const MERGE_BUDGET: u64 = 64 << 10;

pub use moonpool_journal::{Journal, JournalConfig};
