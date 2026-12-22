//! What somebody wrote to one journal, and the judge of what the program
//! reads.
//!
//! The judge holds a read to three rules:
//!
//! - a write that the journal acknowledged before the read is there, at the
//!   position that the answer named, unless it is below the floor of the
//!   journal;
//! - each record is one that somebody sent;
//! - no record is there more times than it was sent.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use paros_consensus::journal::LeaderUuid;

/// The writes to one journal.
#[derive(Clone, Default)]
pub struct Ledger {
    inner: Arc<Mutex<Inner>>,
}

#[derive(Default)]
struct Inner {
    /// How many times each record was sent.
    sent: BTreeMap<Vec<u8>, usize>,
    /// Each acknowledged record, by its position.
    acknowledged: BTreeMap<u64, Vec<u8>>,
    leader: Option<LeaderUuid>,
}

impl Ledger {
    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The writer of the journal: `draw` gives it at the first call.
    pub fn leader(&self, draw: impl FnOnce() -> LeaderUuid) -> LeaderUuid {
        *self.lock().leader.get_or_insert_with(draw)
    }

    /// A new record, which the program sends now.
    #[must_use]
    pub fn send(&self) -> Vec<u8> {
        let mut inner = self.lock();
        let record = format!("record {}", inner.sent.len()).into_bytes();
        inner.sent.insert(record.clone(), 1);
        record
    }

    /// Somebody sends `record` now.
    pub fn sends(&self, record: &[u8]) {
        *self.lock().sent.entry(record.to_vec()).or_default() += 1;
    }

    /// The journal took `record` at `at`.
    ///
    /// # Errors
    ///
    /// It took another record there before.
    pub fn acknowledge(&self, at: u64, record: &[u8]) -> Result<(), String> {
        let mut inner = self.lock();
        let first = inner
            .acknowledged
            .entry(at)
            .or_insert_with(|| record.to_vec());
        if first == record {
            return Ok(());
        }
        let first = String::from_utf8_lossy(first).into_owned();
        let record = String::from_utf8_lossy(record);
        Err(format!("position {at} holds {first:?} and {record:?}"))
    }

    /// Did the journal acknowledge a write?
    #[must_use]
    pub fn wrote(&self) -> bool {
        !self.lock().acknowledged.is_empty()
    }

    /// The writes that a read which starts now must see.
    #[must_use]
    pub fn acknowledged(&self) -> BTreeMap<u64, Vec<u8>> {
        self.lock().acknowledged.clone()
    }

    /// Judges the whole journal from its floor `first`, as a read gave it.
    /// `before` is [`Ledger::acknowledged`] at the start of that read.
    ///
    /// # Errors
    ///
    /// The rule that the read breaks.
    pub fn judge(
        &self,
        before: &BTreeMap<u64, Vec<u8>>,
        first: u64,
        read: &[Vec<u8>],
    ) -> Result<(), String> {
        for (at, record) in before.range(first..) {
            let found = usize::try_from(at - first).ok().and_then(|at| read.get(at));
            if found != Some(record) {
                let record = String::from_utf8_lossy(record);
                let found = found.map(|found| String::from_utf8_lossy(found));
                return Err(format!(
                    "the journal acknowledged {record:?} at {at}, and a read gives {found:?}"
                ));
            }
        }
        let inner = self.lock();
        let mut seen: BTreeMap<&[u8], usize> = BTreeMap::new();
        for record in read {
            let name = String::from_utf8_lossy(record);
            let sent = inner.sent.get(record).copied().unwrap_or(0);
            let count = seen.entry(record).or_default();
            *count += 1;
            if *count > sent {
                return Err(format!(
                    "{name:?} was sent {sent} times, and is there again"
                ));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_read_gives_each_acknowledged_write_once() {
        let ledger = Ledger::default();
        let (first, second) = (ledger.send(), ledger.send());
        ledger.acknowledge(1, &second).expect("a free position");
        let before = ledger.acknowledged();
        let read = [first.clone(), second.clone()];
        assert_eq!(ledger.judge(&before, 0, &read), Ok(()));
        assert_eq!(ledger.judge(&before, 1, &read[1..]), Ok(()));
        assert_eq!(ledger.judge(&before, 2, &[]), Ok(()));
        assert!(ledger.judge(&before, 1, &[]).is_err());

        for wrong in [
            vec![],
            vec![second.clone(), first.clone()],
            vec![first.clone(), second.clone(), first.clone()],
            vec![first.clone(), second.clone(), b"other".to_vec()],
        ] {
            assert!(ledger.judge(&before, 0, &wrong).is_err(), "{wrong:?}");
        }
        assert!(ledger.acknowledge(1, &first).is_err());

        // A record that was sent two times may be there two times.
        let twice = [first.clone(), second, first.clone()];
        ledger.sends(&first);
        assert_eq!(ledger.judge(&before, 0, &twice), Ok(()));
    }
}
