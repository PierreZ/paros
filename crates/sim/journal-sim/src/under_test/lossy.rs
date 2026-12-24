//! The planted breaks of the stores: a store that loses one kind of write
//! in silence, and says that its batch is durable.
//!
//! A break is a thin wrapper between the recorder and the store
//! ([`Lossy`]): it takes the writes of its kind out of each batch. The task
//! does not know it until it boots and reads less than it wrote. The judge
//! of the stores ([`crate::judge::stores`]) must turn red at that boot, also
//! when nothing that a client sees goes wrong.
//!
//! Two breaks lose no write: they change what the scrub of a node says. The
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
use paros_consensus::matchmaker::{MatchmakerWriteOp, MemRegistry};
use paros_consensus::{Slot, Storage as _, WriteOp};
use paros_journal::ports::{Scrub, Storage};
use paros_journal_moonpool::storage::NodeImage;

/// What a broken store loses.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Loss {
    /// The promise of a node.
    Promise,
    /// Each vote of a node.
    Votes,
    /// The floor of an acceptor.
    AcceptorFloor,
    /// The trimmed state of a node, with the floor of its replica.
    Trimmed,
    /// The registration fence of a node.
    Fence,
    /// The configuration that a node stores.
    Config,
    /// Each learned record of a node.
    Learned,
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

    /// The slot that the write learns, if it learns one.
    fn learned_slot(&self) -> Option<Slot> {
        None
    }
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
                .filter(|slot| image.learned(*slot).is_some())
                .collect(),
        };
        base.settle();
        base
    }
}

impl Damaged for MemRegistry {
    fn lost_base(&self) -> LostBase {
        LostBase::default()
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

    fn learned_slot(&self) -> Option<Slot> {
        match self {
            WriteOp::Learned { slot, .. } => Some(*slot),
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

/// A store that loses each write of one kind.
pub struct Lossy<S> {
    /// The store.
    pub inner: S,
    /// What it loses, `None` for the store as it is.
    pub loss: Option<Loss>,
    /// The base that damage took from the node.
    base: LostBase,
}

impl<S> Lossy<S> {
    /// The store `inner`, which loses `loss`.
    pub fn new(inner: S, loss: Option<Loss>) -> Self {
        Self {
            inner,
            loss,
            base: LostBase::default(),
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
        Ok(image)
    }

    async fn persist(&mut self, writes: &[S::Write]) -> io::Result<()> {
        let Some(loss) = self.loss else {
            return self.inner.persist(writes).await;
        };
        let kept: Vec<S::Write> = writes
            .iter()
            .filter(|write| !write.is_of(loss))
            .cloned()
            .collect();
        self.inner.persist(&kept).await?;
        self.base.wrote(&kept);
        Ok(())
    }

    async fn scrub(&mut self, soon: bool) -> io::Result<Scrub> {
        let scrubbed = self.inner.scrub(soon).await?;
        if self.hides() {
            return Ok(Scrub {
                read: scrubbed.read,
                ..Scrub::UNCHECKED
            });
        }
        Ok(scrubbed)
    }
}

#[cfg(test)]
mod tests {
    use paros_consensus::journal::Command;
    use paros_consensus::journal::state::JournalState;
    use paros_consensus::{Ballot, Slot, WriteOp};

    use super::LostBase;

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
