//! What somebody wrote to one journal, and the judge of what the program
//! reads.
//!
//! The judge holds a read to three rules:
//!
//! - a write that the journal acknowledged before the read is there, at the
//!   position that the answer named, unless a writer truncated it;
//! - each record is one that somebody sent;
//! - no record is there two times. Only the journal of the election can hold
//!   equal records of two writes: there, a record is not there more times
//!   than it was sent.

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
    /// How many times each record may be there.
    sent: BTreeMap<Vec<u8>, usize>,
    /// Each acknowledged record, by its position.
    acknowledged: BTreeMap<u64, Vec<u8>>,
    leader: Option<LeaderUuid>,
    /// The highest floor that a writer asked for.
    truncated: u64,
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

    /// Whether a writer sent `record`.
    #[must_use]
    pub fn sent(&self, record: &[u8]) -> bool {
        self.lock().sent.contains_key(record)
    }

    /// The one writer of the journal sends `record` now, which no other write
    /// holds. It can send the same write again.
    pub fn sends(&self, record: &[u8]) {
        self.lock().sent.insert(record.to_vec(), 1);
    }

    /// One of many writers sends `record` now. An equal record can be another
    /// write.
    pub fn sends_one_more(&self, record: &[u8]) {
        *self.lock().sent.entry(record.to_vec()).or_default() += 1;
    }

    /// A writer asks the journal to truncate below `up_to`.
    pub fn truncates(&self, up_to: u64) {
        let mut inner = self.lock();
        inner.truncated = inner.truncated.max(up_to);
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
        let inner = self.lock();
        if first > inner.truncated {
            return Err(format!(
                "the journal starts at {first}, and no writer truncated above {}",
                inner.truncated
            ));
        }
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
        let mut seen: BTreeMap<&[u8], usize> = BTreeMap::new();
        for record in read {
            let name = String::from_utf8_lossy(record);
            let sent = inner.sent.get(record).copied().unwrap_or(0);
            let count = seen.entry(record).or_default();
            *count += 1;
            if *count > sent {
                return Err(format!(
                    "{name:?} may be there {sent} times, and is there again"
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
        // Nobody truncated the journal.
        assert!(ledger.judge(&before, 1, &read[1..]).is_err());

        for wrong in [
            vec![],
            vec![second.clone(), first.clone()],
            vec![first.clone(), second.clone(), first.clone()],
            vec![first.clone(), second.clone(), b"other".to_vec()],
        ] {
            assert!(ledger.judge(&before, 0, &wrong).is_err(), "{wrong:?}");
        }
        assert!(ledger.acknowledge(1, &first).is_err());

        // The one writer sends its write again: it is still one write.
        let twice = [first.clone(), second, first.clone()];
        ledger.sends(&first);
        assert!(ledger.judge(&before, 0, &twice).is_err());
        ledger.sends_one_more(&first);
        assert_eq!(ledger.judge(&before, 0, &twice), Ok(()));
    }

    #[test]
    fn a_read_starts_where_a_writer_truncated() {
        let ledger = Ledger::default();
        let (first, second) = (ledger.send(), ledger.send());
        ledger.acknowledge(0, &first).expect("a free position");
        ledger.acknowledge(1, &second).expect("a free position");
        let before = ledger.acknowledged();
        ledger.truncates(1);
        let rest = [second];
        assert_eq!(ledger.judge(&before, 1, &rest), Ok(()));
        assert!(ledger.judge(&before, 1, &[]).is_err());
        assert!(ledger.judge(&before, 2, &[]).is_err());
    }
}
