//! How much of the log of its journal each replica of this machine durably holds. A
//! person sees it in `parosctl status journal`: a replica that took the place of a
//! lost one copies the log first.

use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard, PoisonError};

use paros_consensus::Slot;
use paros_control::cell::Task;

/// The first slot that each replica does not hold on its disk. One that did not
/// report since it started is not there.
#[derive(Default)]
pub(crate) struct Copied(Mutex<BTreeMap<Task, Slot>>);

impl Copied {
    fn lock(&self) -> MutexGuard<'_, BTreeMap<Task, Slot>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The replica `task` holds every slot below `slot`.
    pub(crate) fn take(&self, task: Task, slot: Slot) {
        self.lock().insert(task, slot);
    }

    /// The replica `task` starts, or never runs again here.
    pub(crate) fn forget(&self, task: Task) {
        self.lock().remove(&task);
    }

    /// What each replica holds now.
    pub(crate) fn now(&self) -> BTreeMap<Task, Slot> {
        self.lock().clone()
    }
}
