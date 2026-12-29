//! The storage of paros-journal on moonpool-journal: one moonpool journal
//! (a bitcask store with CLSTORE recovery) for each durable store of a task.
//!
//! - [`NodeStore`]: the store of a node. A slot is a position, its ballot
//!   is the entry's id, its command is the payload. The scalars (the
//!   promise, the chosen index, the floors, the registration fence, the
//!   retire mark) and the identity mark are the metainfo, which moonpool
//!   keeps in two copies. The sealed state (what the slots below the
//!   replica's floor folded to) is one more entry, beside the two floors:
//!   it holds the client table, which has no bound, and a metainfo holds
//!   4,004 bytes.
//! - [`MatchmakerStore`]: the store of a matchmaker. One registration is
//!   one position, its ballot is the id, and the scalars are one more entry
//!   at [`SCALARS`], written in the same batch as the registrations.
//! - [`EntryList`]: no store of a task, but a short list that a program
//!   keeps for itself, such as the manifest of a machine.
//!
//! **What a batch keeps after a crash.** moonpool keeps the entries of a
//! batch whole or absent. It writes the metainfo after the entries, so a
//! crash can keep the entries of a batch and lose its metainfo. Nothing of
//! such a batch reached a peer (the task sends only after `persist`
//! returns), so the store needs one rule for the node, and none for the
//! matchmaker:
//!
//! - **A vote proves its promise.** At a boot, the promise of a node is the
//!   highest of the promise in the metainfo, the ballot of each vote it
//!   reads and the promise in the id of the sealed state, a damaged one
//!   included. A node votes at a ballot of its own only after it won it, so
//!   with matchmakers its owner testimony is at or above each such vote:
//!   else a later leader would skip a configuration that holds a vote.
//!   The other scalars of a lost metainfo are the ones of the batch before, which a node may boot from:
//!   a lower chosen index, a lower acceptor's floor (the votes above it are
//!   still there), a lower registration fence and a retire mark not yet
//!   written each describe a node that did not take the step yet, and
//!   nothing of the step left.
//! - **A sealed state proves its floors.** Its entry survives a crash that
//!   loses the metainfo of its batch, so at a boot the replica's floor is
//!   the one in the entry, every slot below it is chosen, and the acceptor's
//!   floor is at least the one in the entry. Its id holds the promise of its
//!   batch, because the votes below its floor are no longer read.
//! - **A node restates its scalars.** When a load concludes other scalars
//!   than the metainfo holds, the next `persist` or scrub commits them
//!   alone, before its batch. So a crash never pairs a later entry with
//!   scalars that the node did not run on.
//! - The scalars of a matchmaker are an entry, not the metainfo, so they
//!   stay whole with the registrations of their batch: an `InstallRegistry`
//!   replaces the records and the scalars at once, or not at all.
//!
//! **Formatting.** The program formats each store once, when it creates
//! the task ([`NodeStore::format`], [`MatchmakerStore::format`]). A format that a crash interrupted is done again
//! from the start: it deletes what the directory holds. A node store that
//! holds no journal afterwards (a wiped disk) loads as `None`, and the node
//! does not run.
//!
//! **Damage.** A record of a node whose bytes are damaged while its ballot
//! survived is a faulty entry of the core (CTRL): the node reports it in its
//! promises and repairs it from its peers. A damaged sealed state is lost
//! too, and nothing of the acceptor with it: the node boots with no floor
//! and no chosen index, folds the learned records it still holds, and takes
//! the rest from the trim point of a peer. The damaged entry stays until
//! the node holds every slot below the floor of that entry again, in a state
//! or as learned records: a state below that floor is written at a second
//! key. Every other damage loses the
//! state of the task: a damaged record of a matchmaker, and any evidence
//! that moonpool refuses to open on (both copies of a header or of the
//! metainfo, a lost batch, a hint and its entry both damaged). Damage of a
//! hint and its entry also shows while the store runs, at the read, the commit
//! or the merge that needs that record. The store
//! then refuses with an error that [`is_damage`]: the task does not run
//! again under its id, as on a wiped disk. The store of a matchmaker with no
//! journal refuses with [`is_gone`], and is lost in the same way to a program
//! that formatted it. A node is replaced by a spare
//! (the journal controller), never repaired in place: its promises and
//! votes are gone, and no peer holds what it promised. What a program does
//! with a matchmaker whose store lost its state: it never serves under its
//! id again (its store holds no identity mark, so it takes no bootstrap),
//! and the owner of the set replaces it with a spare (#1766 (matchmaker
//! failure: one owner), rule 1).
//!
//! **Witness.** Every batch that writes also sets the metainfo (the node
//! scalars, the matchmaker mark), so the high-water mark of moonpool-journal
//! names it. moonpool-journal drops an unwitnessed last batch whose hints
//! are all damaged as a torn write; a witnessed one refuses as damage. So
//! no store loses a batch that `persist` returned for. The cost is the two
//! synced metainfo copies of each commit.
//!
//! **Records.** The node store names the shard of the nodes in its
//! `JournalConfig` (`paros_journal::shard`): moonpool-journal then declares
//! each put as one record of that shard, its slot the identifier
//! (`moonpool_buggify::record!`), so a simulation may damage one slot of one
//! node, and the same slot on no majority. The sealed state also stands for
//! each slot below its floor (`Batch::put_for`): damage there costs this
//! store all of them. The matchmaker store names no
//! shard: it is one whole copy of every shard of the matchmakers of
//! its journal (the set, the pool, the bookings of a handover:
//! `paros_journal::shard`), and claims its meta file for that family
//! (`JournalConfig::families`). moonpool-journal declares its records with
//! no shard: the entry of each put, and the two copies of the metainfo and
//! of each file header. A damaged entry, or damage on both copies of one of
//! these, costs every copy. Wrong bytes in a hint record alone, or in one
//! of two copies, cost nothing: the store reads around them. A hint sector
//! that does not read, or damage in both files of a pair, costs every copy.
//! A wiped matchmaker holds no copy until its store is created again, which
//! never happens under its id. The node store claims its meta file in the
//! same way for every shard of its journal's nodes that holds no record
//! (`paros_journal::shard::node_families`): the older prior configurations,
//! the registrations, the bookings and the node pool. Every provider but a
//! simulator ignores both.
//!
//! **Scrub.** At every [`SCRUB_EVERY`]th call of its node
//! (`paros_journal::ports::Storage::scrub`), the node store scrubs about
//! [`SCRUB_BUDGET`] bytes of its journal ([`Journal::scrub`]): moonpool
//! repairs a damaged metainfo copy, file header or hint record from its
//! twin, cuts the active files at their last batch when the zeros past it
//! are damaged, and reports a damaged entry. A damaged entry stops the task as a
//! failed disk call does; the load after the restart hands it to the core
//! as a faulty entry, and the node repairs it from its peers. The read of
//! the load marks the entry corrupt in the journal, so the scrub does not
//! report it again and the node stays up until the repair. So a running
//! node sees rot before a second fault makes its next open refuse. The
//! beats drive the scrub, not the commits: a quiet journal still repairs
//! its disk. The node calls at each beat, but not while it rests after a
//! scrub, so that a slow disk keeps time for the journal
//! (`paros_journal::config::Tunables::scrub_rest`), nor while it waits after
//! a whole pass that found no damage (`Tunables::scrub_pass_rest`), so that
//! an idle journal does not read its small store without end. The stores that
//! a program opens on one [`SharedDisk`] each rest from a scrub for all of
//! them, unless they know of damage. A damaged entry that no
//! key points at any more has no twin and nothing to fetch, but the open
//! still reads its batch: the store then merges until its file pair is gone
//! ([`Journal::holds_stale_damage`]).
//!
//! **Space.** A store calls [`Journal::merge`] once after a commit, and at
//! the end of a scrub, while [`Journal::needs_merge`]: 60 % of what its batches take on the disk is
//! dead (overwritten slots, cleared registrations, older scalars) or
//! padding. A batch of one small record is nearly all padding, because it
//! takes a block of 4 KiB in each file of the pair, and a merge packs many of
//! them into one batch. The merge copies at least the bytes of the commit
//! before it, so it reaches the end of the live entries before the commits
//! write as much again. A merge that finds the disk full frees nothing and
//! stops no task: the next batch that does not fit does.

pub mod bounded;
mod files;
mod list;
mod matchmaker;
mod node;
mod pieces;
mod shared_disk;

pub use files::{StoreKind, clear, is_damage, is_gone, journal_id, refuses};
pub use list::EntryList;
pub use matchmaker::{MatchmakerStore, SCALARS};
pub use node::{NodeImage, NodeRecord, NodeStore};
pub use shared_disk::SharedDisk;

/// The bytes that one merge call may copy, or the bytes of the commit before
/// it when they are more. The merge of a spare that owes a pass may copy more
/// ([`SCRUB_EVERY`]).
pub const MERGE_BUDGET: u64 = moonpool_journal::MERGE_BATCH;

/// A node store scrubs its journal once every this many calls of its node, one
/// at each beat at which the node does not rest from the scrub.
/// The store of a spare that still owes a pass scrubs at every beat, this
/// many times [`SCRUB_BUDGET`], and a merge that is due copies as many times
/// [`MERGE_BUDGET`]: it serves no traffic, and a move may name it
/// only once a pass read its whole store.
pub const SCRUB_EVERY: u64 = 8;

/// The bytes that one scrub call reads, about: each call checks at least
/// one batch, and the last call of a pass also reads, whatever is left of the
/// budget, the zeros that the active files grew past their last batch.
pub const SCRUB_BUDGET: u64 = 64 << 10;

pub use moonpool_journal::{Journal, JournalConfig};
