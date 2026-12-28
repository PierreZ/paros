//! Where the tasks with an index of each journal are now, for everything in the machine that
//! runs a part of a journal or calls one.
//!
//! A batcher, an unbatcher, a proxy leader and a replica move to another machine while
//! the journal runs. Every configuration that the machine makes of one journal shares
//! its places, so one call of [`Helpers::tell`] tells them all.

use std::collections::BTreeMap;
use std::sync::{Mutex, PoisonError};

use paros_consensus::journal::JournalId;
use paros_control::cell::{Description, MachineId, TenantId};
use paros_journal::config::{JournalConfig, Places, Role};

/// The places of each journal of a machine ([module docs](self)).
#[derive(Default)]
pub(crate) struct Helpers(Mutex<BTreeMap<(TenantId, JournalId), Places>>);

impl Helpers {
    /// `config`, one of `journal`, with the places that this machine knows.
    fn share(&self, journal: &Description, mut config: JournalConfig) -> JournalConfig {
        let booking = journal.booking();
        let mut all = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let places = all.entry((booking.tenant, booking.journal)).or_default();
        config.places = places.clone();
        journal.tell(&config);
        config
    }

    /// The configuration of `journal`.
    pub(crate) fn config(&self, journal: &Description) -> JournalConfig {
        self.share(journal, journal.config())
    }

    /// The configuration that the task `role` of `journal` runs with, or `None`
    /// when `journal` has no such task.
    pub(crate) fn config_of(&self, journal: &Description, role: Role) -> Option<JournalConfig> {
        Some(self.share(journal, journal.config_of(role)?))
    }

    /// The configuration that the replica `index` of `journal` runs with on `machine`,
    /// or `None` when that machine never had it.
    pub(crate) fn config_of_replica(
        &self,
        journal: &Description,
        index: usize,
        machine: MachineId,
    ) -> Option<JournalConfig> {
        Some(self.share(journal, journal.replica_config(index, machine)?))
    }

    /// Tells everything that runs of `journal`, a new description.
    pub(crate) fn tell(&self, journal: &Description) {
        let _ = self.config(journal);
    }
}
