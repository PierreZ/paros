//! The end of the quiet tail of a run with one or several journals.

use std::collections::BTreeMap;

use moonpool_sim::StateHandle;

use crate::event::{JournalRef, Registry, Stamped};
use crate::judge::settle::Settle;

/// Is the journal of `registry` settled and steady now, as the judge of the
/// quiet tail reads its stream?
#[must_use]
pub fn stays_settled(registry: &Registry) -> bool {
    let judge = Settle::of(&registry.since(0));
    judge.unsettled().is_empty() && judge.steady()
}

/// The end of the quiet tail of a run: the instant at which every journal
/// ended its last reads and is settled and steady. The streams that the
/// judges read are all copied then. A journal that ended first still runs
/// while another one settles, so what it records meanwhile is judged too,
/// and it settles again when a report unsettles it.
pub struct Gate {
    inner: std::sync::Mutex<GateInner>,
}

struct GateInner {
    /// Each journal, and how far its tail is.
    journals: BTreeMap<JournalRef, (Registry, TailState)>,
    /// The stream of each journal at the end of the quiet tail.
    streams: Option<BTreeMap<JournalRef, Vec<Stamped>>>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TailState {
    /// It still settles or reads.
    Open,
    /// Its last reads ended with the journal settled and steady.
    Ready,
    /// It failed: nothing waits for it.
    Failed,
}

impl Gate {
    /// The gate of the quiet tail of `journals`, each one still open.
    #[must_use]
    pub fn new(state: &StateHandle, journals: impl Iterator<Item = JournalRef>) -> Self {
        let journals = journals
            .map(|journal| {
                let registry = Registry::of(state, journal);
                (journal, (registry, TailState::Open))
            })
            .collect();
        Self {
            inner: std::sync::Mutex::new(GateInner {
                journals,
                streams: None,
            }),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, GateInner> {
        self.inner
            .lock()
            .expect("the gate lock: a prior task panicked")
    }

    /// The tail of `journal` ended its last reads. Returns whether the quiet
    /// tail of the run is over: every other tail ended or failed, and each
    /// journal that did not fail is settled and steady now.
    #[must_use]
    pub fn ready(&self, journal: JournalRef) -> bool {
        let mut inner = self.lock();
        inner.set(journal, TailState::Ready);
        inner.close()
    }

    /// Is the quiet tail of the run over?
    #[must_use]
    pub fn closed(&self) -> bool {
        self.lock().streams.is_some()
    }

    /// `journal` is unsettled again: its tail settles and reads once more.
    pub fn reopened(&self, journal: JournalRef) {
        self.lock().set(journal, TailState::Open);
    }

    /// The tail of `journal` failed.
    pub fn failed(&self, journal: JournalRef) {
        let mut inner = self.lock();
        inner.set(journal, TailState::Failed);
        inner.close();
    }

    /// The stream of each journal at the end of the quiet tail.
    ///
    /// # Panics
    ///
    /// A tail neither ended nor failed yet.
    #[must_use]
    pub fn streams(&self) -> BTreeMap<JournalRef, Vec<Stamped>> {
        self.lock()
            .streams
            .clone()
            .expect("every tail ended or failed, so the last one closed the gate")
    }
}

impl GateInner {
    fn set(&mut self, journal: JournalRef, state: TailState) {
        if let Some((_, now)) = self.journals.get_mut(&journal) {
            *now = state;
        }
    }

    /// Copies the streams once, when nothing is open any more.
    fn close(&mut self) -> bool {
        if self.streams.is_none()
            && self.journals.values().all(|(registry, state)| match state {
                TailState::Open => false,
                TailState::Ready => stays_settled(registry),
                TailState::Failed => true,
            })
        {
            self.streams = Some(
                self.journals
                    .iter()
                    .map(|(journal, (registry, _))| (*journal, registry.since(0)))
                    .collect(),
            );
        }
        self.streams.is_some()
    }
}

#[cfg(test)]
mod tests {
    use moonpool_sim::StateHandle;

    use super::Gate;
    use crate::event::{Event, JournalRef, Registry};

    const ONE: JournalRef = JournalRef(1);
    const TWO: JournalRef = JournalRef(2);

    #[test]
    fn a_journal_that_ended_first_is_judged_until_the_last_one_ends() {
        let state = StateHandle::new();
        let gate = Gate::new(&state, [ONE, TWO].into_iter());
        gate.failed(ONE);
        assert!(!gate.closed(), "journal 2 did not end yet");
        Registry::of(&state, ONE).record(1, Event::Quiet);
        gate.failed(TWO);
        assert!(gate.closed());
        assert_eq!(
            gate.streams()[&ONE].len(),
            1,
            "an event of journal 1 while journal 2 ran on is judged"
        );
        Registry::of(&state, ONE).record(2, Event::Quiet);
        assert_eq!(gate.streams()[&ONE].len(), 1, "the streams are copied once");
    }

    #[test]
    fn an_unsettled_journal_keeps_the_gate_open() {
        let state = StateHandle::new();
        let gate = Gate::new(&state, [ONE, TWO].into_iter());
        gate.failed(TWO);
        // A stream with no report of a settled journal.
        Registry::of(&state, ONE).record(1, Event::Quiet);
        assert!(!gate.ready(ONE), "journal 1 is not settled");
        assert!(!gate.closed());
    }
}
