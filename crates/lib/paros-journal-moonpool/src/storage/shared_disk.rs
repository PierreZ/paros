//! The disk that the stores of a machine share. Each store rests from its scrub
//! for all of them, unless it knows of damage, so the
//! scrubs together take the same part of a slow disk whatever the number of the
//! stores
//! ([`Tunables::scrub_rest`](paros_journal::config::Tunables::scrub_rest)).

use std::sync::{Arc, Weak};

/// The disk of a machine. The program keeps one for each disk, and gives it to
/// each [`NodeStore`](super::NodeStore) that it opens there.
#[derive(Clone, Debug, Default)]
pub struct SharedDisk(Arc<()>);

/// The place of one store on a [`SharedDisk`], from when it is given out until
/// the store is dropped.
#[derive(Debug)]
pub(super) struct OnDisk(Weak<()>);

impl SharedDisk {
    /// The place of one more store.
    pub(super) fn place(&self) -> OnDisk {
        OnDisk(Arc::downgrade(&self.0))
    }
}

impl OnDisk {
    /// How many stores share the disk now, this one too.
    pub(super) fn stores(&self) -> u32 {
        // The places count nothing once the program dropped the disk.
        u32::try_from(self.0.weak_count())
            .unwrap_or(u32::MAX)
            .max(1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_store_counts_until_it_is_dropped() {
        let alone = SharedDisk::default().place();
        assert_eq!(alone.stores(), 1, "the program kept no disk");
        let disk = SharedDisk::default();
        let first = disk.place();
        assert_eq!(first.stores(), 1);
        let second = disk.place();
        assert_eq!((first.stores(), second.stores()), (2, 2));
        drop(second);
        assert_eq!(first.stores(), 1, "a task that ended scrubs no more");
    }
}
