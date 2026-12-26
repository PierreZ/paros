//! The image of a node store, with the counts of the journal: a format
//! marker records no count (#754 (counts off the format marker)), so the
//! node task and the replica task give the core the counts of proxy
//! leaders and replicas that the journal runs now, at each boot.

use paros_consensus::contract::{Config, HardState, RetireMark, StoredConfig};
use paros_consensus::journal::Command;
use paros_consensus::journal::JournalState;
use paros_consensus::{Ballot, Slot};

/// `image` as the core boots on it: its configuration names
/// `proxy_count` proxy leaders and `replica_count` replicas, and
/// everything else is the image's.
pub(crate) struct Counted<'a, I> {
    pub(crate) image: &'a I,
    pub(crate) proxy_count: usize,
    pub(crate) replica_count: usize,
}

impl<I: paros_consensus::Storage> paros_consensus::Storage for Counted<'_, I> {
    fn initial_state(&self) -> (HardState, Config) {
        let (hard, mut config) = self.image.initial_state();
        config.proxy_count = self.proxy_count;
        config.replica_count = self.replica_count;
        (hard, config)
    }

    fn accepted(&self, slot: Slot) -> Option<(Ballot, Command)> {
        self.image.accepted(slot)
    }

    fn first_slot(&self) -> Slot {
        self.image.first_slot()
    }

    fn last_slot(&self) -> Option<Slot> {
        self.image.last_slot()
    }

    fn learned(&self, slot: Slot) -> Option<(Ballot, Command)> {
        self.image.learned(slot)
    }

    fn learned_first(&self) -> Slot {
        self.image.learned_first()
    }

    fn learned_last(&self) -> Option<Slot> {
        self.image.learned_last()
    }

    fn learned_window(&self) -> Slot {
        self.image.learned_window()
    }

    fn learned_faulty(&self) -> Vec<Slot> {
        self.image.learned_faulty()
    }

    fn sealed_state(&self) -> JournalState {
        self.image.sealed_state()
    }

    fn faulty_entries(&self) -> Vec<(Slot, Ballot)> {
        self.image.faulty_entries()
    }

    fn registration_fence(&self) -> Ballot {
        self.image.registration_fence()
    }

    fn phase2_opened(&self) -> Ballot {
        self.image.phase2_opened()
    }

    fn retire_mark(&self) -> RetireMark {
        self.image.retire_mark()
    }

    fn stored_config(&self) -> Option<StoredConfig> {
        self.image.stored_config()
    }
}

#[cfg(test)]
mod tests {
    use paros_consensus::contract::MemStorage;
    use paros_consensus::journal::JournalId;
    use paros_consensus::{NodeId, Storage};

    use super::Counted;

    #[test]
    fn the_core_boots_with_the_count_of_the_journal_and_the_rest_of_the_image() {
        let mut config = paros_consensus::contract::Config::new(NodeId(1), JournalId(1))
            .with_peers([NodeId(1), NodeId(2), NodeId(3)]);
        config.proxy_count = 3;
        let image = MemStorage::new(config.recorded());
        let counted = Counted {
            image: &image,
            proxy_count: 2,
            replica_count: 0,
        };
        let (_, booted) = counted.initial_state();
        assert_eq!(booted.proxy_count, 2, "the count of the journal now");
        assert_eq!(booted.recorded(), config.recorded(), "the rest of the mark");
    }
}
