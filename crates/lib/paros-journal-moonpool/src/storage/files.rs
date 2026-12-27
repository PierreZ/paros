//! What the three stores share: the id of each moonpool journal, the
//! format of a directory, and the errors.

use std::collections::BTreeSet;
use std::fmt::Display;
use std::io;

use moonpool_core::LocalStorageProvider;
use moonpool_journal::{
    Batch, CommitError, Journal, JournalConfig, JournalId, OpenError, ReadError, Recovery, Scrub,
    ScrubError,
};
use paros_consensus::journal::JournalId as ParosJournal;

use super::MERGE_BUDGET;

/// The bytes on the disk that a load reads at once, one entry at least.
pub(super) const PART_BYTES: u64 = 1024 * 1024;

/// The kind of a store, a part of the id of its moonpool journal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum StoreKind {
    /// The store of a node.
    Node = 1,
    /// The store of a matchmaker. Value 2 named the store of the decree
    /// round of a node's handover, which no task keeps: a handover runs at
    /// the owner of the matchmaker set, with no disk (#1766 (matchmaker
    /// failure: one owner), rule 4).
    Matchmaker = 3,
    /// The store of a replica of the replica tier, by its index: a
    /// [`NodeStore`](super::node::NodeStore) that holds the learned log
    /// and no vote.
    Replica = 4,
}

/// The id of the moonpool journal of store `kind` of task `task` of
/// journal `journal`. moonpool seeds every checksum with it, so the bytes
/// of another store never read as valid in this one.
///
/// # Panics
///
/// `task` is not below 2^56: it would reach the bits of the kind.
#[must_use]
pub fn journal_id(journal: ParosJournal, kind: StoreKind, task: u64) -> JournalId {
    assert!(
        task < 1 << 56,
        "a task id leaves the bits of the kind alone"
    );
    JournalId(u128::from(journal.0) << 64 | u128::from(kind as u8) << 56 | u128::from(task))
}

/// An operating failure that says what failed: the device or the provider
/// did not do a call. Its kind is never [`io::ErrorKind::InvalidData`], so
/// [`refuses`] is false: what the disk holds is still true, and a load that
/// runs again (after the process restarts) reads it.
pub(super) fn failed(what: &str, error: impl Display) -> io::Error {
    io::Error::other(format!("{what}: {error}"))
}

/// An operating failure of the provider, which failed with `io`: as
/// [`failed`], but it keeps the kind of `io`, so that a caller still sees
/// an I/O past its time limit ([`io::ErrorKind::TimedOut`], from
/// [`Bounded`](super::bounded::Bounded)) as a hung device. A provider
/// error of kind [`io::ErrorKind::InvalidData`] becomes
/// [`io::ErrorKind::Other`]: only the store refuses ([`refuses`]).
pub(super) fn device_failed(what: &str, io: &io::Error, error: impl Display) -> io::Error {
    let kind = match io.kind() {
        io::ErrorKind::InvalidData => io::ErrorKind::Other,
        kind => kind,
    };
    io::Error::new(kind, format!("{what}: {error}"))
}

/// A refusal that says why: the store holds evidence of damage that it
/// does not guess about, or a caller broke a rule of the store. Its kind
/// is [`io::ErrorKind::InvalidData`] ([`refuses`]): on a device whose
/// damage stays, to load the same store again gives the same refusal.
pub(super) fn refused(what: &str, error: impl Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, format!("{what}: {error}"))
}

/// The payload of a refusal on evidence of damage ([`damaged`]): the bytes
/// of the store are not what it wrote, and nothing on this disk gives them
/// back.
#[derive(Debug)]
struct Damage(String);

impl Display for Damage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Damage {}

/// A refusal on evidence of damage: a header, the metainfo, a batch or a
/// record of the store is damaged (rot, a misdirected or phantom write, a
/// latent sector error), and the store does not guess what it held. It
/// [`refuses`], and it is [`is_damage`]: the state of the task is lost, as
/// on a wiped disk.
pub(super) fn damaged(what: &str, error: impl Display) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        Damage(format!("{what}: {error}")),
    )
}

/// The payload of a refusal of a store with no journal ([`gone`]).
#[derive(Debug)]
struct Gone(&'static str);

impl Display for Gone {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: it was never formatted", self.0)
    }
}

impl std::error::Error for Gone {}

/// A refusal of the store `what`, which holds no journal: nothing formatted
/// it, the disk was wiped, or a stop cut its [`clear`] after the metainfo and
/// the last file pair. It [`refuses`], and it [`is_gone`].
pub(super) fn gone(what: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, Gone(what))
}

/// The error of an open: a failure of the provider, a refusal on evidence
/// of damage ([`OpenError::is_evidence`]), or a refusal for every other
/// cause (another journal, another version, a bad configuration).
pub(super) fn open_failed(what: &str, error: OpenError) -> io::Error {
    match error {
        OpenError::Io(ref io) => device_failed(what, io, &error),
        _ if error.is_evidence() => damaged(what, error),
        _ => refused(what, error),
    }
}

/// The error of a commit: a failure when the provider failed (the journal
/// is poisoned, and the next load reads what the disk holds) or the disk is
/// full (the batch is absent: the task stops as on any failed write, and a
/// load after space is back goes on), a refusal on evidence of damage when a
/// live record that the batch needs is lost with its hint (the next open
/// refuses too), and a refusal when the store asked for a batch that moonpool
/// refuses.
pub(super) fn commit_failed(what: &str, error: CommitError) -> io::Error {
    match error {
        CommitError::Io { error: ref io, .. } | CommitError::NoSpace { error: ref io } => {
            device_failed(what, io, &error)
        }
        CommitError::Poisoned | CommitError::CopyChanged { .. } => failed(what, error),
        CommitError::DoubleFault { .. } => damaged(what, error),
        CommitError::BelowFloor { .. }
        | CommitError::KeyTooLarge { .. }
        | CommitError::MetaTooLarge { .. }
        | CommitError::BatchTooLarge => refused(what, error),
    }
}

/// The error of a read: a failure when the provider failed, a refusal on
/// evidence of damage when the record is damaged or gone (the keydir names
/// it, so the store wrote it).
pub(super) fn read_failed(what: &str, error: ReadError) -> io::Error {
    match error {
        ReadError::Io(ref io) => device_failed(what, io, &error),
        ReadError::Damaged { .. } | ReadError::DoubleFault { .. } | ReadError::Empty { .. } => {
            damaged(what, error)
        }
    }
}

/// Does `error` of a store of this crate refuse the store, so that, on a
/// device whose damage stays, a load that runs again gives the same
/// error? A store refuses on evidence of damage that it does not guess about
/// ([`is_damage`]), when the store of a matchmaker holds no journal
/// ([`is_gone`]), and on a broken rule of the store.
/// Any other error is an operating failure: the program stops the task (a
/// task never writes again after a failed write, fsyncgate) and loads the
/// store again, which reads only what the disk holds.
#[must_use]
pub fn refuses(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::InvalidData
}

/// Is `error` of a store of this crate a refusal on evidence of damage? The
/// store then lost what it held, as a wiped disk does: the task does not
/// run again under its id, and the journal heals onto a spare. A store that
/// [`is_gone`] is another refusal; every other one ([`refuses`]) is a broken
/// rule of the store: a bug.
#[must_use]
pub fn is_damage(error: &io::Error) -> bool {
    error
        .get_ref()
        .is_some_and(<dyn std::error::Error + Send + Sync>::is::<Damage>)
}

/// Is `error` the refusal of the store of a matchmaker that holds no journal?
/// To a program that formatted the store, it is lost as a damaged one is
/// ([`is_damage`]). The store of a node says it with an image that is `None`.
#[must_use]
pub fn is_gone(error: &io::Error) -> bool {
    error
        .get_ref()
        .is_some_and(<dyn std::error::Error + Send + Sync>::is::<Gone>)
}

/// The name of the shard of the simulation whose records the store of
/// `id` holds (`moonpool_buggify::shard`, `record!`): the store of a node
/// holds its node's copy of each slot of the shard of the nodes, a record
/// for each position, and the store of a replica its copy of each slot of
/// the shard of the replica tier. The store of a matchmaker names no shard:
/// its records count for every shard that it claims ([`families_of`]). The
/// id is the one [`journal_id`] gives. An id that names no node store and no
/// replica store names no shard.
pub(super) fn shard_of(id: JournalId) -> Option<String> {
    let journal = ParosJournal(u64::try_from(id.0 >> 64).ok()?);
    match u8::try_from((id.0 >> 56) & 0xff).ok()? {
        k if k == StoreKind::Node as u8 => Some(paros_journal::shard::nodes(journal)),
        k if k == StoreKind::Replica as u8 => Some(paros_journal::shard::replicas(journal)),
        _ => None,
    }
}

/// The families of shards of the simulation that the store of `id` is one
/// whole copy of, with no record of their own: the store of a matchmaker is a copy of
/// every shard of the matchmakers of its journal
/// ([`paros_journal::shard::matchmaker_family`]: its set, the pool, and the
/// booking of each caller and each owner of a handover), on the machines
/// that each one names. moonpool claims the meta file of the store for the
/// family (`moonpool_buggify::record::claim_family`), when the store is
/// created and each time it opens. So a wiped matchmaker holds no copy
/// until its store is created again, which never happens under its id
/// (#1766 (matchmaker failure: one owner), rule 1): a declaration that
/// names it again does not count it as a copy. Its machine can run a
/// matchmaker under a new id (#1869 (pool refills)), whose store moonpool
/// would count for a declaration that names the lost one: so a declaration
/// names no lost matchmaker (`paros_journal::shard::lose_matchmaker`). A
/// damage that the store cannot read around (an entry, or both copies of
/// the metainfo or of a file header) costs every copy. The store of a node is a copy of every shard
/// of the nodes of its journal that holds no record
/// ([`paros_journal::shard::node_families`]: the registrations, the
/// bookings and the node pool): a
/// damage of its
/// bytes that hold no record can make it refuse its whole disk, and then
/// it lost its copy of each of them too. An id that names no store claims
/// nothing.
pub(super) fn families_of(id: JournalId) -> Vec<String> {
    let Ok(journal) = u64::try_from(id.0 >> 64).map(ParosJournal) else {
        return Vec::new();
    };
    match u8::try_from((id.0 >> 56) & 0xff) {
        Ok(k) if k == StoreKind::Matchmaker as u8 => {
            vec![paros_journal::shard::matchmaker_family(journal)]
        }
        Ok(k) if k == StoreKind::Node as u8 => paros_journal::shard::node_families(journal),
        _ => Vec::new(),
    }
}

/// `config` with the shard of the store of `id` ([`shard_of`]) and its
/// families ([`families_of`]): moonpool declares each put of a node store as a
/// record of that shard, the position its identifier, so a simulation
/// damages one slot of one node, not the whole copy (damage in the sealed
/// state costs each slot that it holds). Every provider but a
/// simulator ignores both.
fn with_shard(id: JournalId, mut config: JournalConfig) -> JournalConfig {
    config.shard = shard_of(id);
    config.families = families_of(id);
    config
}

/// Opens the store of `id`, its puts declared in its shard
/// ([`with_shard`]).
pub(super) async fn open<P: LocalStorageProvider>(
    provider: P,
    dir: &str,
    id: JournalId,
    config: JournalConfig,
) -> Result<Option<(Journal<P>, Recovery)>, OpenError> {
    Journal::open(provider, dir, id, with_shard(id, config)).await
}

/// Creates the store of `id` with `meta`, its puts declared as [`open`]
/// does.
pub(super) async fn create<P: LocalStorageProvider>(
    provider: P,
    dir: &str,
    id: JournalId,
    config: JournalConfig,
    meta: &[u8],
) -> Result<Journal<P>, OpenError> {
    Journal::create(provider, dir, id, with_shard(id, config), meta).await
}

/// Deletes the store in `dir`, durably ([`moonpool_journal::destroy`]): a
/// crash that cuts the deletion leaves nothing that opens as a store. A
/// format calls it to start from nothing: a format that a crash interrupted
/// left a part of a journal there. A program calls it on a store that is
/// lost ([`is_damage`], [`is_gone`]), so that no later start reads what is
/// left of it.
///
/// # Errors
///
/// The provider failed.
pub async fn clear<P: LocalStorageProvider>(provider: &P, dir: &str) -> io::Result<()> {
    moonpool_journal::destroy(provider, dir)
        .await
        .map_err(|e| device_failed("a store is not deleted", &e, &e))
}

/// Commits `batch`, then merges when the journal needs it (see [`merge`]),
/// with at least the bytes that the batch took: with a smaller budget, large
/// commits write many times the live bytes before the merges have copied
/// those out of the old pairs.
///
/// # Errors
///
/// `what`, when the commit failed. Else the errors of [`merge`].
pub(super) async fn commit<P: LocalStorageProvider>(
    journal: &mut Journal<P>,
    batch: Batch,
    what: &'static str,
) -> io::Result<()> {
    let before = journal.written_bytes();
    let committed = journal.commit(batch).await;
    committed.map_err(|failed| commit_failed(what, failed))?;
    // A commit that lets old pairs go can leave fewer bytes than before.
    merge(journal, journal.written_bytes().saturating_sub(before)).await
}

/// Merges the oldest file pairs of `journal` when it needs it: most of its
/// bytes are dead or padding, or it holds damage that only a merge removes
/// (a damaged entry that no key points at any more,
/// [`Journal::needs_merge`]). It copies `least` bytes, or [`MERGE_BUDGET`]
/// when that is more. A copy that changed in memory and a full disk each
/// refuse the merge with nothing written, and the journal takes commits as
/// before: the next commit tries again, and reports the full disk itself when
/// its batch does not fit.
///
/// A merge reads every live entry that it copies, so it finds rot as a
/// scrub does, and it marks the entry corrupt: no later scrub reports it.
/// So it reports the damage here, as a scrub does (see [`scrub`]), also when
/// a copy that changed refuses the merge.
///
/// # Errors
///
/// - The merge found a damaged live entry that no load or scrub found
///   before: an operating failure ([`failed`]). The task stops and its
///   process restarts. The load of a node hands the entry to the core as a
///   faulty entry, which the node repairs from its peers; the load of a
///   matchmaker refuses, as one damaged entry loses its store. A merge
///   reports a known damaged entry at each call until the node writes it
///   again, and that is no news.
/// - A live entry and its hint record are both damaged: a refusal on evidence
///   of damage ([`damaged`]), as the next open would give.
/// - The merge failed after a write: the journal is poisoned.
pub(super) async fn merge<P: LocalStorageProvider>(
    journal: &mut Journal<P>,
    least: u64,
) -> io::Result<()> {
    if !journal.needs_merge() {
        return Ok(());
    }
    let known = damaged_keys(journal);
    match journal.merge(least.max(MERGE_BUDGET)).await {
        Ok(_) | Err(CommitError::CopyChanged { .. } | CommitError::NoSpace { .. }) => {}
        Err(failed) => return Err(commit_failed("a merge failed", failed)),
    }
    // A refused merge reports nothing, and it marked what it found.
    let found = damaged_keys(journal);
    let positions: Vec<&u64> = found.difference(&known).collect();
    if positions.is_empty() {
        Ok(())
    } else {
        Err(failed(
            "a merge found damaged records",
            format!("positions {positions:?}"),
        ))
    }
}

/// The keys of `journal` whose entry is known to be damaged: an open, a
/// scrub or a merge found it, and no batch wrote or dropped the key since.
pub(super) fn damaged_keys<P: LocalStorageProvider>(journal: &Journal<P>) -> BTreeSet<u64> {
    let damaged = journal.damaged();
    damaged.into_iter().map(|(key, _)| key).collect()
}

/// Checks about `budget` bytes of `journal` against the device,
/// and repairs what moonpool can repair alone: a metainfo copy, a file
/// header, a hint record from its entry. A running store so sees rot
/// before a second fault makes the next open refuse.
///
/// # Errors
///
/// - The scrub found a damaged entry: an operating failure ([`failed`]).
///   The task stops, its process restarts, and the load hands the entry
///   to the core as a faulty entry, which the node repairs from its peers.
///   The load's read marks the entry corrupt, so no later scrub or merge
///   reports it again before a write of the key ends the damage: a node
///   with known damage stays up and votes while its peers repair it.
/// - A hint record and its entry are both damaged: a refusal on evidence
///   of damage ([`damaged`]), as the next open would give.
/// - The provider failed, or an earlier failure poisoned the journal
///   ([`failed`]): the next load reads what the disk holds.
pub(super) async fn scrub<P: LocalStorageProvider>(
    journal: &mut Journal<P>,
    budget: u64,
) -> io::Result<Scrub> {
    match journal.scrub(budget).await {
        Ok(scrub) if scrub.damaged.is_empty() => Ok(scrub),
        Ok(scrub) => {
            let positions: Vec<u64> = scrub
                .damaged
                .iter()
                .map(|(position, _)| *position)
                .collect();
            Err(failed(
                "a scrub found damaged records",
                format!("positions {positions:?}"),
            ))
        }
        Err(error @ ScrubError::DoubleFault { .. }) => Err(damaged("a scrub", error)),
        Err(ScrubError::Io(ref io)) => Err(device_failed("a scrub failed", io, io)),
        Err(error) => Err(failed("a scrub failed", error)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use paros_consensus::{Ballot, NodeId};

    fn eio() -> io::Error {
        io::Error::from_raw_os_error(5)
    }

    #[test]
    fn a_device_call_past_its_limit_stays_timed_out() {
        let late = || io::Error::new(io::ErrorKind::TimedOut, "late");
        let errors = [
            open_failed("open", OpenError::Io(late())),
            commit_failed(
                "commit",
                CommitError::Io {
                    error: late(),
                    durable: moonpool_journal::Durable::Unknown,
                },
            ),
            read_failed("read", ReadError::Io(late())),
            device_failed("replay", &late(), "late"),
        ];
        for error in errors {
            assert_eq!(error.kind(), io::ErrorKind::TimedOut, "{error}");
            assert!(!refuses(&error), "{error}");
        }
    }

    /// A full disk is no broken rule of the store and no damage: the task
    /// stops, and a load after space is back goes on.
    #[test]
    fn a_full_disk_is_an_operating_failure() {
        let error = io::Error::new(io::ErrorKind::StorageFull, "full");
        let error = commit_failed("commit", CommitError::NoSpace { error });
        assert_eq!(error.kind(), io::ErrorKind::StorageFull);
        assert!(!refuses(&error));
        assert!(!is_damage(&error));
    }

    #[test]
    fn invalid_data_from_the_provider_does_not_refuse() {
        let invalid = io::Error::new(io::ErrorKind::InvalidData, "provider");
        let error = device_failed("replay", &invalid, "provider");
        assert_eq!(error.kind(), io::ErrorKind::Other);
        assert!(!refuses(&error));
    }

    #[test]
    fn a_failed_device_call_does_not_refuse() {
        assert!(!refuses(&open_failed("open", OpenError::Io(eio()))));
        assert!(!refuses(&commit_failed(
            "commit",
            CommitError::Io {
                error: eio(),
                durable: moonpool_journal::Durable::Unknown,
            }
        )));
        assert!(!refuses(&commit_failed("commit", CommitError::Poisoned)));
        assert!(!refuses(&read_failed("read", ReadError::Io(eio()))));
        assert!(!refuses(&failed("replay", eio())));
    }

    #[test]
    fn evidence_of_damage_refuses_as_damage() {
        for error in [
            open_failed("open", OpenError::MetaLost),
            open_failed("open", OpenError::LostBatch { batch: 3 }),
            open_failed("open", OpenError::DoubleFault { batch: 3, index: 0 }),
            read_failed("read", ReadError::Empty { key: 7 }),
            read_failed("read", ReadError::DoubleFault { key: 7 }),
            commit_failed("merge", CommitError::DoubleFault { key: 7 }),
        ] {
            assert!(is_damage(&error), "{error}");
        }
        assert!(!is_damage(&open_failed("open", OpenError::Io(eio()))));
        assert!(!is_damage(&read_failed("read", ReadError::Io(eio()))));
    }

    #[test]
    fn a_broken_rule_is_no_damage() {
        assert!(!is_damage(&commit_failed(
            "commit",
            CommitError::BatchTooLarge
        )));
        assert!(!is_damage(&refused("a store", "it persists before a load")));
        assert!(!is_damage(&failed("replay", eio())));
    }

    #[test]
    fn a_node_or_replica_store_names_its_shard() {
        let journal = ParosJournal(7);
        let nodes = paros_journal::shard::nodes(journal);
        assert_eq!(
            shard_of(journal_id(journal, StoreKind::Node, 3)),
            Some(nodes)
        );
        assert_eq!(
            shard_of(journal_id(journal, StoreKind::Replica, 1)),
            Some(paros_journal::shard::replicas(journal))
        );
        assert_eq!(
            shard_of(journal_id(journal, StoreKind::Matchmaker, 3)),
            None,
            "a matchmaker store names no shard"
        );
        assert_eq!(shard_of(JournalId(1)), None);
    }

    #[test]
    fn a_matchmaker_store_claims_every_shard_of_its_matchmakers() {
        let journal = ParosJournal(7);
        let families = families_of(journal_id(journal, StoreKind::Matchmaker, 3));
        assert_eq!(
            families,
            vec![paros_journal::shard::matchmaker_family(journal)]
        );
        let by = paros_journal::config::Address("c".to_owned());
        let generation = paros_consensus::membership::MatchmakerGeneration(2);
        for shard in [
            paros_journal::shard::matchmakers(journal, generation),
            paros_journal::shard::matchmaker_pool(journal),
            paros_journal::shard::matchmaker_booking(journal, &by, generation, &[]),
            paros_journal::shard::matchmaker_owner_booking(journal, &by, generation),
            paros_journal::shard::matchmaker_owner_holders(journal, &by, generation),
        ] {
            assert!(
                families
                    .iter()
                    .any(|family| shard.starts_with(family.as_str())),
                "{shard} is in the family"
            );
        }
        let other = ParosJournal(70);
        assert!(
            !paros_journal::shard::matchmakers(other, generation).starts_with(families[0].as_str()),
            "another journal is not"
        );
        assert!(
            !paros_journal::shard::nodes(journal).starts_with(families[0].as_str()),
            "the nodes are not"
        );
        assert_eq!(families_of(JournalId(1)), Vec::<String>::new());
    }

    #[test]
    fn a_node_store_claims_every_shard_of_its_nodes_with_no_record() {
        let journal = ParosJournal(7);
        let families = families_of(journal_id(journal, StoreKind::Node, 3));
        assert_eq!(families, paros_journal::shard::node_families(journal));
        let claimed = |shard: &str| {
            families
                .iter()
                .any(|family| shard.starts_with(family.as_str()))
        };
        let by = paros_journal::config::Address("c".to_owned());
        let members = [NodeId(1), NodeId(2), NodeId(3)];
        for shard in [
            paros_journal::shard::registration(journal, NodeId(2), &members),
            paros_journal::shard::booking(journal, &by, Ballot::default(), &members),
        ] {
            assert!(claimed(&shard), "{shard} is in a family");
        }
        assert!(
            !claimed(&paros_journal::shard::nodes(journal)),
            "the shard of the nodes holds records"
        );
        assert!(
            !claimed(&paros_journal::shard::matchmaker_pool(journal)),
            "the matchmakers are not"
        );
        let other = ParosJournal(70);
        assert!(
            !claimed(&paros_journal::shard::registration(
                other,
                NodeId(2),
                &members
            )),
            "another journal is not"
        );
    }

    #[test]
    fn evidence_of_damage_refuses() {
        assert!(refuses(&open_failed("open", OpenError::MetaLost)));
        assert!(refuses(&open_failed(
            "open",
            OpenError::LostBatch { batch: 3 }
        )));
        assert!(refuses(&open_failed(
            "open",
            OpenError::DoubleFault { batch: 3, index: 0 }
        )));
        assert!(refuses(&read_failed("read", ReadError::Empty { key: 7 })));
    }

    #[test]
    fn a_broken_rule_of_the_store_refuses() {
        assert!(refuses(&commit_failed(
            "commit",
            CommitError::BatchTooLarge
        )));
        assert!(refuses(&commit_failed(
            "commit",
            CommitError::BelowFloor { key: 1, floor: 2 }
        )));
        assert!(refuses(&refused("a store", "it persists before a load")));
    }
}
