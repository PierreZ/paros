//! The planted breaks of the stores: a store that loses one kind of write
//! in silence, and says that its batch is durable.
//!
//! A break is a thin wrapper between the recorder and the store
//! ([`Lossy`]): it takes the writes of its kind out of each batch, but not a
//! trim that repairs damage ([`Loss::Trimmed`]). The task
//! does not know it until it boots and reads less than it wrote. The judge
//! of the stores ([`crate::judge::stores`]) must turn red at that boot, also
//! when nothing that a client sees goes wrong.
//!
//! [`Loss::OldBytes`] loses no write either: it gives an old learned record
//! back with other bytes. The judge of the chain must turn red, because a
//! reader gets them. A learner can get them first, beside the right bytes of
//! the same slot: the core then stops it, and that is a catch too.
//!
//! [`Loss::OneByOne`] gives every record back whole, one disk call after the
//! other. On a hard disk a page of old records then takes longer than the call
//! timeout. That is the one break here that must stay green: the disk works, so
//! each reader waits for its page.
//!
//! Two more breaks lose no write: they change what the scrub of a node says. The
//! judge of the reports of a whole store ([`super::whole`]) must turn red,
//! by one rule for each break:
//!
//! - [`Loss::Scrub`] says that each scrub ended a pass and that the store
//!   holds no damage, also before the pass ends and also when the store knows
//!   of damaged records. It says the truth while the node lacks the base that
//!   damage took from it, which is the other break.
//! - [`Loss::LostFloor`] says the same only while the node lacks that base.
//!
//! Damage that the scrub itself finds still stops the task, as without the
//! break. The scrub still writes again what has a
//! twin in the store (the metainfo, the headers, the hints): a scrub that
//! does not do that breaks another rule, the one of moonpool's fault engine
//! for the copies of a shard after the faults stop.

use std::collections::BTreeSet;
use std::io;

use paros_consensus::contract::AcceptorWrite;
use paros_consensus::journal::{Command, Op};
use paros_consensus::matchmaker::{MatchmakerWriteOp, MemRegistry};
use paros_consensus::{Ballot, Slot, Storage as _, Value, WriteOp};
use paros_journal::ports::{DiskProgress, LearnedStorage, Records, Scrub, Storage};
use paros_journal_moonpool::storage::NodeImage;

use super::translate;

/// What a broken store loses.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Loss {
    /// The promise of a node.
    Promise,
    /// Each vote of a node.
    Votes,
    /// The floor of an acceptor.
    AcceptorFloor,
    /// No write and no byte, but the time of a recall: each old learned record
    /// is read with a disk call of its own.
    OneByOne,
    /// The trimmed state of a node, with the floor of its replica. The
    /// store keeps the write when it is the repair of damage that a boot
    /// read: the base of the node, or a learned record below the floor.
    /// Without that repair the store says for ever that it is not whole, so
    /// the loss shows before a boot.
    Trimmed,
    /// The registration fence of a node.
    Fence,
    /// The configuration that a node stores.
    Config,
    /// Each learned record of a node.
    Learned,
    /// No write, but the bytes of each old learned record that a running node or
    /// replica reads back.
    OldBytes,
    /// The chosen index of a node.
    ChosenIndex,
    /// The highest ballot that a node won.
    Won,
    /// Each registration of a matchmaker.
    Registrations,
    /// No write, but what a scrub of a node knows of its damaged records:
    /// each call that does not fail says that it ended a pass over the whole
    /// store and that the store holds no damage, unless the node lacks its
    /// lost base.
    Scrub,
    /// No write, but that a node lacks the base that damage took from it:
    /// each scrub says that it ended a pass and that the store holds no
    /// damage, while the node misses a slot below the floor that damage took.
    LostFloor,
    /// The scalars of a matchmaker: its phase, its successor and its decree.
    Scalars,
    /// The GC watermark of a matchmaker, when it is written alone.
    Watermark,
}

/// A write that a broken store may lose.
pub trait Losable: Clone {
    /// Is the write of the kind `loss`?
    fn is_of(&self, loss: Loss) -> bool;

    /// The floor of the sealed state that the write holds, if it holds one.
    fn sealed_floor(&self) -> Option<Slot> {
        None
    }

    /// The slot that the write learns, if it learns one, with its record.
    fn learned_record(&self) -> Option<(Slot, (Ballot, Command))> {
        None
    }

    /// The slot that the write learns, if it learns one.
    fn learned_slot(&self) -> Option<Slot> {
        self.learned_record().map(|(slot, _)| slot)
    }
}

/// `records` with another first byte in each write ([`Loss::OldBytes`]).
fn with_other_bytes(mut records: Records) -> Records {
    for (_, command) in records.values_mut() {
        let Command::Batch(requests) = command else {
            continue;
        };
        for request in requests {
            if let Op::Write(entry) = &mut request.op {
                for record in &mut entry.records {
                    let mut bytes = record.as_bytes().to_vec();
                    if let Some(first) = bytes.first_mut() {
                        *first ^= 0xff;
                    }
                    *record = Value::new(bytes);
                }
            }
        }
    }
    records
}

/// The slots that a node lost with its sealed state, until its disk holds
/// them again: below the floor of a newer state, or as learned records. An
/// older state, which a peer can give, does not end the loss alone (#2068).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LostBase {
    /// The floor of the lost state, while the loss stands.
    lost: Option<Slot>,
    /// The floor of the state that the node has now.
    floor: Slot,
    /// The slots from there up to the lost floor that the node learned.
    learned: BTreeSet<Slot>,
}

impl LostBase {
    /// The node wrote the batch `writes`. The store decides once for a
    /// batch, on its last floor. Returns whether the batch held a sealed
    /// state.
    pub fn wrote<W: Losable>(&mut self, writes: &[W]) -> bool {
        let floor = writes.iter().filter_map(Losable::sealed_floor).max();
        self.floor = floor.unwrap_or(self.floor);
        if self.lost.is_some() {
            let learned = writes.iter().filter_map(Losable::learned_slot);
            self.learned.extend(learned);
        }
        self.settle();
        floor.is_some()
    }

    /// Ends the loss when the node holds every slot again.
    fn settle(&mut self) {
        let holds = |lost: Slot| {
            let mut slots = (self.floor.0..lost.0).map(Slot);
            slots.all(|slot| self.learned.contains(&slot))
        };
        if self.lost.is_some_and(holds) {
            self.lost = None;
            self.learned.clear();
        }
    }

    /// Whether the node lacks its base.
    #[must_use]
    pub fn stands(&self) -> bool {
        self.lost.is_some()
    }

    /// The floor of the lost state, while the loss stands.
    #[must_use]
    pub fn lost(&self) -> Option<Slot> {
        self.lost
    }

    /// The floor of the state that the node has now.
    #[must_use]
    pub fn floor(&self) -> Slot {
        self.floor
    }
}

/// What a store read at a boot, for the breaks that need to know what damage
/// took.
pub trait Damaged {
    /// The base that damage took from the node.
    fn lost_base(&self) -> LostBase;

    /// The learned records that damage took from the node.
    fn lost_records(&self) -> BTreeSet<Slot>;
}

impl Damaged for Option<NodeImage> {
    fn lost_base(&self) -> LostBase {
        let Some((image, lost)) = self
            .as_ref()
            .and_then(|image| Some((image, image.lost_floor()?)))
        else {
            return LostBase::default();
        };
        let floor = image.learned_first();
        let slots = (floor.0..lost.0).map(Slot);
        let mut base = LostBase {
            lost: Some(lost),
            floor,
            learned: slots
                .filter(|slot| translate::holds(image, *slot))
                .collect(),
        };
        base.settle();
        base
    }

    fn lost_records(&self) -> BTreeSet<Slot> {
        let image = self.as_ref();
        image.map_or_else(BTreeSet::new, |image| {
            image.learned_faulty().into_iter().collect()
        })
    }
}

impl Damaged for MemRegistry {
    fn lost_base(&self) -> LostBase {
        LostBase::default()
    }

    fn lost_records(&self) -> BTreeSet<Slot> {
        BTreeSet::new()
    }
}

impl Losable for WriteOp {
    fn is_of(&self, loss: Loss) -> bool {
        match self {
            WriteOp::Acceptor(AcceptorWrite::AppendAccepted { .. }) => loss == Loss::Votes,
            WriteOp::Acceptor(AcceptorWrite::SetPromise(_)) => loss == Loss::Promise,
            WriteOp::AcceptorFloor(_) => loss == Loss::AcceptorFloor,
            WriteOp::Truncate { .. } | WriteOp::TrimmedTo { .. } => loss == Loss::Trimmed,
            WriteOp::RegistrationFence(_) => loss == Loss::Fence,
            WriteOp::StoredConfig(_) => loss == Loss::Config,
            WriteOp::Learned { .. } => loss == Loss::Learned,
            WriteOp::SetChosenIndex(_) => loss == Loss::ChosenIndex,
            WriteOp::Phase2Opened(_) => loss == Loss::Won,
            _ => false,
        }
    }

    fn learned_record(&self) -> Option<(Slot, (Ballot, Command))> {
        match self {
            WriteOp::Learned {
                slot,
                ballot,
                command,
            } => Some((*slot, (*ballot, command.clone()))),
            _ => None,
        }
    }

    fn sealed_floor(&self) -> Option<Slot> {
        match self {
            WriteOp::Truncate { first: floor, .. } | WriteOp::TrimmedTo { point: floor, .. } => {
                Some(*floor)
            }
            _ => None,
        }
    }
}

impl Losable for MatchmakerWriteOp {
    fn is_of(&self, loss: Loss) -> bool {
        match self {
            MatchmakerWriteOp::Register { .. } => loss == Loss::Registrations,
            MatchmakerWriteOp::SetScalars(_) => loss == Loss::Scalars,
            MatchmakerWriteOp::SetGcWatermark { .. } => loss == Loss::Watermark,
            MatchmakerWriteOp::InstallRegistry { .. } => false,
        }
    }
}

/// A store that loses each write of one kind, but not a repair
/// ([`Loss::Trimmed`]).
pub struct Lossy<S> {
    /// The store.
    pub inner: S,
    /// What it loses, `None` for the store as it is.
    pub loss: Option<Loss>,
    /// The base that damage took from the node.
    base: LostBase,
    /// The learned records that damage took from the node, until it learns
    /// them again or its floor passes them.
    records: BTreeSet<Slot>,
    /// The learned records that the store lost since the last load
    /// ([`Loss::Learned`]). The running task still reads them: it knows of the
    /// loss at its next boot.
    lost: Records,
}

impl<S> Lossy<S> {
    /// The store `inner`, which loses `loss`.
    pub fn new(inner: S, loss: Option<Loss>) -> Self {
        Self {
            inner,
            loss,
            base: LostBase::default(),
            records: BTreeSet::new(),
            lost: Records::new(),
        }
    }

    /// Whether the store loses `write` now.
    fn loses<W: Losable>(&self, write: &W) -> bool {
        let passes = |floor| self.records.range(..floor).next().is_some();
        let repairs = || self.base.stands() || write.sealed_floor().is_some_and(passes);
        self.loss.is_some_and(|loss| write.is_of(loss))
            && !(self.loss == Some(Loss::Trimmed) && repairs())
    }

    /// The store wrote the batch `kept`: what it repaired waits no more.
    fn wrote<W: Losable>(&mut self, kept: &[W]) {
        self.base.wrote(kept);
        for write in kept {
            if let Some(floor) = write.sealed_floor() {
                self.records = self.records.split_off(&floor);
            }
            if let Some(slot) = write.learned_slot() {
                self.records.remove(&slot);
            }
        }
    }

    /// Whether a scrub hides what it knows now.
    fn hides(&self) -> bool {
        match self.loss {
            Some(Loss::Scrub) => !self.base.stands(),
            Some(Loss::LostFloor) => self.base.stands(),
            _ => false,
        }
    }
}

impl<S: Storage<Image: Damaged, Write: Losable>> Storage for Lossy<S> {
    type Image = S::Image;
    type Write = S::Write;

    async fn load(&mut self) -> io::Result<S::Image> {
        let image = self.inner.load().await?;
        self.base = image.lost_base();
        self.records = image.lost_records();
        self.lost.clear();
        Ok(image)
    }

    async fn persist(&mut self, writes: &[S::Write]) -> io::Result<()> {
        if self.loss.is_none() {
            return self.inner.persist(writes).await;
        }
        let kept: Vec<S::Write> = writes
            .iter()
            .filter(|write| !self.loses(*write))
            .cloned()
            .collect();
        self.inner.persist(&kept).await?;
        if self.loss == Some(Loss::Learned) {
            let learned = writes.iter().filter_map(Losable::learned_record);
            self.lost.extend(learned);
        }
        self.wrote(&kept);
        Ok(())
    }

    async fn scrub(&mut self, soon: bool) -> io::Result<Scrub> {
        let scrubbed = self.inner.scrub(soon).await?;
        if self.hides() {
            return Ok(Scrub {
                read: scrubbed.read,
                stores: scrubbed.stores,
                ..Scrub::UNCHECKED
            });
        }
        Ok(scrubbed)
    }
}

impl<S: LearnedStorage<Image: Damaged>> LearnedStorage for Lossy<S> {
    fn progress(&self) -> DiskProgress {
        self.inner.progress()
    }

    fn keep_recent(&mut self, bytes: u64) {
        self.inner.keep_recent(bytes);
    }

    async fn recall(&mut self, slots: &[Slot], max_bytes: u64) -> io::Result<Records> {
        if self.loss == Some(Loss::OneByOne) {
            let mut records = Records::new();
            for slot in slots {
                records.extend(self.inner.recall(&[*slot], max_bytes).await?);
            }
            return Ok(records);
        }
        let lost = |slot: &Slot| Some((*slot, self.lost.get(slot)?.clone()));
        let lost: Records = slots.iter().map_while(lost).collect();
        if !lost.is_empty() {
            return Ok(lost);
        }
        let records = self.inner.recall(slots, max_bytes).await?;
        if self.loss == Some(Loss::OldBytes) {
            return Ok(with_other_bytes(records));
        }
        Ok(records)
    }
}

#[cfg(test)]
mod tests {
    use paros_consensus::journal::Command;
    use paros_consensus::journal::state::JournalState;
    use paros_consensus::{Ballot, Slot, WriteOp};

    use super::{Loss, Lossy, LostBase};

    fn trimmed_to(point: u64) -> WriteOp {
        WriteOp::TrimmedTo {
            point: Slot(point),
            state: JournalState::default(),
        }
    }

    fn learned(slot: u64) -> WriteOp {
        WriteOp::Learned {
            slot: Slot(slot),
            ballot: Ballot::zero(),
            command: Command::Noop,
        }
    }

    /// A node lost a sealed state with the floor 10. A state from a peer at
    /// 5 leaves it without its base, and one at 10 ends the loss. A batch
    /// with both counts as its last floor, and any other write as none.
    #[test]
    fn an_older_state_ends_no_loss() {
        let lost = LostBase {
            lost: Some(Slot(10)),
            ..LostBase::default()
        };
        let after = |writes: &[WriteOp]| {
            let mut base = lost.clone();
            let sealed = base.wrote(writes);
            (sealed, base.stands())
        };
        assert_eq!(after(&[trimmed_to(5)]), (true, true));
        assert_eq!(after(&[trimmed_to(10)]), (true, false));
        assert_eq!(after(&[trimmed_to(5), trimmed_to(12)]), (true, false));
        assert_eq!(after(&[WriteOp::AcceptorFloor(Slot(12))]), (false, true));
        let mut none = LostBase::default();
        assert!(none.wrote(&[trimmed_to(5)]));
        assert!(!none.stands());
    }

    /// A store that loses the trimmed state keeps only the write that is a
    /// repair: any state while the base is lost, and a floor above a lost
    /// record. A store with no damage loses each of them.
    #[test]
    fn a_trim_that_repairs_is_kept() {
        let mut store = Lossy::new((), Some(Loss::Trimmed));
        assert!(store.loses(&trimmed_to(5)));
        assert!(!store.loses(&learned(5)));
        store.records.insert(Slot(5));
        assert!(store.loses(&trimmed_to(5)), "slot 5 still waits");
        assert!(!store.loses(&trimmed_to(6)));
        store.records.clear();
        store.base.lost = Some(Slot(10));
        assert!(!store.loses(&trimmed_to(5)));
        store.loss = Some(Loss::Learned);
        assert!(store.loses(&learned(5)), "another loss has no repair");
    }

    /// A repair ends once: the trim after it is lost again.
    #[test]
    fn a_repair_ends_the_wait() {
        let mut store = Lossy::new((), Some(Loss::Trimmed));
        store.records.extend([Slot(5), Slot(6), Slot(8)]);
        store.wrote(&[trimmed_to(6)]);
        assert_eq!(store.records, [Slot(6), Slot(8)].into());
        store.wrote(&[learned(6)]);
        assert!(store.loses(&trimmed_to(8)), "slot 8 still waits");
        store.wrote(&[trimmed_to(9)]);
        assert!(store.loses(&trimmed_to(12)));
    }

    /// The older state at 5 and the records of the slots 5 to 9 end the
    /// loss together, in any order of the slots. One missing slot does not.
    #[test]
    fn an_older_state_and_the_slots_above_it_end_the_loss() {
        let mut base = LostBase {
            lost: Some(Slot(10)),
            ..LostBase::default()
        };
        base.wrote(&[trimmed_to(5), learned(9), learned(5), learned(6)]);
        assert!(base.stands());
        base.wrote(&[learned(8), learned(11)]);
        assert!(base.stands(), "slot 7 is missing");
        base.wrote(&[learned(7)]);
        assert!(!base.stands());
    }
}
