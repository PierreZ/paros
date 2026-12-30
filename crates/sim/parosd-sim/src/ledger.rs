//! What somebody wrote to one journal, and the judge of what the program
//! reads.
//!
//! The judge holds a read to three rules:
//!
//! - a write that the journal acknowledged before the read is there, at the
//!   position that the answer named, unless a writer truncated it;
//! - each record is one that somebody sent, and not one of a write that ended
//!   outside the journal;
//! - no record is there two times. Only the journals of the cell can hold
//!   equal records of two writes: there, a record is not there more times
//!   than it was sent. The control journal counts one send for each
//!   position, so a write that its one writer sends again is still one write.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// The writes to one journal.
#[derive(Clone, Default)]
pub struct Ledger {
    inner: Arc<Mutex<Inner>>,
}

/// A write that is sent, and that nobody knows the end of.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Doubt {
    /// The position that it names.
    pub at: u64,
    /// Its records, which no other write holds.
    pub records: Vec<Vec<u8>>,
}

/// The place of the writer, as a client took it or tries to.
///
/// A client reads who has the place before it takes it. So one that ended
/// before this one began never takes the place from it, also when its call
/// comes late.
#[derive(Clone, Copy, Debug)]
pub struct Place {
    number: u64,
    /// Did another client try at the moment when this one began?
    contested: bool,
}

/// A client that takes the place of the writer, until it is dropped.
pub struct Taking {
    ledger: Ledger,
    place: Place,
}

impl Taking {
    /// The place that it takes.
    #[must_use]
    pub fn place(&self) -> Place {
        self.place
    }
}

impl Drop for Taking {
    fn drop(&mut self) {
        self.ledger.lock().taking.remove(&self.place.number);
    }
}

#[derive(Default)]
struct Inner {
    /// How many times each record may be there.
    sent: BTreeMap<Vec<u8>, usize>,
    /// The positions that a writer of the control journal sent each record to ([`Ledger::sends_to`]).
    sent_to: BTreeSet<(u64, Vec<u8>)>,
    /// Each acknowledged record, by its position.
    acknowledged: BTreeMap<u64, Vec<u8>>,
    /// The writes that nobody knows the end of.
    doubts: Vec<Doubt>,
    /// How many times a client began to take the place of the writer.
    takes: u64,
    /// The ones that did not end.
    taking: BTreeSet<u64>,
    /// The highest floor that a writer asked for.
    truncated: u64,
    /// Do its clients append beside each other? `None` before the first one came.
    is_open: Option<bool>,
}

impl Ledger {
    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Do the clients of the journal append beside each other, and claim it only at
    /// times? Else they write one hash chain. The first client calls `draw`.
    pub(crate) fn is_open_or(&self, draw: impl FnOnce() -> bool) -> bool {
        // `draw` makes no call of the ledger.
        *self.lock().is_open.get_or_insert_with(draw)
    }

    /// [`Ledger::is_open_or`]: `false` when no client came.
    pub(crate) fn is_open(&self) -> bool {
        self.lock().is_open.unwrap_or(false)
    }

    /// The journal took `records`, all of them, from the position `at` on.
    ///
    /// # Errors
    ///
    /// Another record is at one of these positions.
    pub(crate) fn appended(&self, at: u64, records: &[Vec<u8>]) -> Result<(), String> {
        let mut each = (at..).zip(records);
        each.try_for_each(|(at, record)| self.acknowledge(at, record))
    }

    /// The journal refused `records`: they are not in it, and never will be.
    ///
    /// # Errors
    ///
    /// It acknowledged one of them before.
    pub(crate) fn refused(&self, records: &[Vec<u8>]) -> Result<(), String> {
        let mut inner = self.lock();
        for record in records {
            let there = inner.acknowledged.iter().find(|(_, held)| *held == record);
            if let Some((at, _)) = there {
                let record = record.escape_ascii();
                return Err(format!(
                    "ledger: position {at} holds {record}, and its write was refused"
                ));
            }
            inner.sent.insert(record.clone(), 0);
        }
        Ok(())
    }

    /// A writer sends `record` now, which no other write
    /// holds. It can send the same write again.
    pub fn sends(&self, record: &[u8]) {
        self.lock().sent.insert(record.to_vec(), 1);
    }

    /// One of many writers sends `record` now. An equal record can be another
    /// write.
    pub fn sends_one_more(&self, record: &[u8]) {
        *self.lock().sent.entry(record.to_vec()).or_default() += 1;
    }

    /// A writer of the control journal sends `record` now, for the position `at`. Another write
    /// can hold an equal record at another position: the controller moves a
    /// task back to a machine with the bytes of an older move. A write that it
    /// sends again to the same position is still one write.
    pub fn sends_to(&self, at: u64, record: &[u8]) {
        let mut inner = self.lock();
        if inner.sent_to.insert((at, record.to_vec())) {
            *inner.sent.entry(record.to_vec()).or_default() += 1;
        }
    }

    /// A writer asks the journal to truncate below `up_to`.
    pub fn truncates(&self, up_to: u64) {
        let mut inner = self.lock();
        inner.truncated = inner.truncated.max(up_to);
    }

    /// A writer sends `records` now, for the position `at`. No other write
    /// holds one of them.
    #[must_use]
    pub fn sends_at(&self, at: u64, records: Vec<Vec<u8>>) -> Doubt {
        for record in &records {
            self.sends(record);
        }
        let doubt = Doubt { at, records };
        self.lock().doubts.push(doubt.clone());
        doubt
    }

    /// A client begins to take the place of the writer.
    #[must_use]
    pub fn takes(&self) -> Taking {
        let mut inner = self.lock();
        inner.takes += 1;
        let place = Place {
            number: inner.takes,
            contested: !inner.taking.is_empty(),
        };
        inner.taking.insert(place.number);
        Taking {
            ledger: self.clone(),
            place,
        }
    }

    /// Can another client have taken the place from the one of `place`?
    #[must_use]
    pub fn has_rival(&self, place: Place) -> bool {
        place.contested || self.lock().takes > place.number
    }

    /// Every write that nobody knows the end of.
    #[must_use]
    pub fn doubts(&self) -> Vec<Doubt> {
        self.lock().doubts.clone()
    }

    /// Nobody asks for the end of `doubt` any more.
    pub fn ends(&self, doubt: &Doubt) {
        self.lock().doubts.retain(|one| one != doubt);
    }

    /// The write of `doubt` is in the journal.
    ///
    /// # Errors
    ///
    /// Another record is at one of its positions, or the write ended outside
    /// the journal before.
    pub fn took(&self, doubt: &Doubt) -> Result<(), String> {
        self.ends(doubt);
        for (at, record) in (doubt.at..).zip(&doubt.records) {
            if self.lock().sent.get(record) == Some(&0) {
                let record = record.escape_ascii();
                return Err(format!(
                    "ledger: position {at} holds {record}, of a write that ended outside the journal"
                ));
            }
            self.acknowledge(at, record)?;
        }
        Ok(())
    }

    /// The write of `doubt` is not in the journal, and never will be.
    ///
    /// # Errors
    ///
    /// It was in the journal before.
    pub fn never(&self, doubt: &Doubt) -> Result<(), String> {
        self.ends(doubt);
        let mut inner = self.lock();
        for (at, record) in (doubt.at..).zip(&doubt.records) {
            if inner.acknowledged.get(&at) == Some(record) {
                let record = record.escape_ascii();
                return Err(format!(
                    "ledger: position {at} held {record}, and its write ends outside the journal"
                ));
            }
            inner.sent.insert(record.clone(), 0);
        }
        Ok(())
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
        let first = first.escape_ascii().to_string();
        let record = record.escape_ascii().to_string();
        Err(format!("ledger: position {at} holds {first} and {record}"))
    }

    /// The highest floor that a writer asked for.
    #[must_use]
    pub fn truncated(&self) -> u64 {
        self.lock().truncated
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
        let truncated = self.truncated();
        if first > truncated {
            return Err(format!(
                "the journal starts at {first}, and no writer truncated above {truncated}"
            ));
        }
        self.judge_range(before, first..u64::MAX, read)
    }

    /// Judges what a read gave for `range`: its records from the start, up to
    /// the end of the range or of the journal. `before` is
    /// [`Ledger::acknowledged`] at the start of that read.
    ///
    /// # Errors
    ///
    /// The rule that the read breaks.
    pub fn judge_range(
        &self,
        before: &BTreeMap<u64, Vec<u8>>,
        range: Range<u64>,
        read: &[Vec<u8>],
    ) -> Result<(), String> {
        let inner = self.lock();
        let first = range.start;
        for (at, record) in before.range(range) {
            let found = usize::try_from(at - first).ok().and_then(|at| read.get(at));
            if found != Some(record) {
                let record = record.escape_ascii().to_string();
                let found = found.map(|found| found.escape_ascii().to_string());
                return Err(format!(
                    "the journal acknowledged {record} at {at}, and a read gives {found:?}"
                ));
            }
        }
        let mut seen: BTreeMap<&[u8], usize> = BTreeMap::new();
        for record in read {
            let name = record.escape_ascii().to_string();
            let sent = inner.sent.get(record).copied().unwrap_or(0);
            let count = seen.entry(record).or_default();
            *count += 1;
            if *count > sent {
                return Err(format!(
                    "{name} may be there {sent} times, and is there again"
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
        let [first, second] = [b"first".to_vec(), b"second".to_vec()];
        for record in [&first, &second] {
            ledger.sends(record);
        }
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
    fn an_equal_record_at_another_position_is_another_write() {
        let ledger = Ledger::default();
        let [one, other] = [b"one".to_vec(), b"other".to_vec()];
        ledger.sends_to(0, &one);
        ledger.sends_to(1, &other);
        // The writer sends the write at 0 again: it is still one write.
        ledger.sends_to(0, &one);
        let twice = [one.clone(), other.clone(), one.clone()];
        assert!(ledger.judge(&BTreeMap::new(), 0, &twice).is_err());
        ledger.sends_to(2, &one);
        assert_eq!(ledger.judge(&BTreeMap::new(), 0, &twice), Ok(()));
    }

    #[test]
    fn a_read_starts_where_a_writer_truncated() {
        let ledger = Ledger::default();
        let [first, second] = [b"first".to_vec(), b"second".to_vec()];
        for record in [&first, &second] {
            ledger.sends(record);
        }
        ledger.acknowledge(0, &first).expect("a free position");
        ledger.acknowledge(1, &second).expect("a free position");
        let before = ledger.acknowledged();
        ledger.truncates(1);
        let rest = [second];
        assert_eq!(ledger.judge(&before, 1, &rest), Ok(()));
        assert!(ledger.judge(&before, 1, &[]).is_err());
        assert!(ledger.judge(&before, 2, &[]).is_err());
    }

    #[test]
    fn only_a_rival_takes_the_place() {
        let ledger = Ledger::default();
        let first = ledger.takes();
        let alone = first.place();
        assert!(!ledger.has_rival(alone));
        // The second one begins before the first one ends.
        let second = ledger.takes();
        assert!(ledger.has_rival(alone));
        drop(first);
        assert!(ledger.has_rival(second.place()));
        drop(second);
        let last = ledger.takes().place();
        assert!(!ledger.has_rival(last));
    }

    #[test]
    fn a_refused_append_is_never_there() {
        let ledger = Ledger::default();
        let (there, gone) = ([b"a".to_vec(), b"b".to_vec()], [b"c".to_vec()]);
        for record in there.iter().chain(&gone) {
            ledger.sends(record);
        }
        let all = [&there[..], &gone].concat();
        assert_eq!(ledger.appended(0, &there), Ok(()));
        let before = ledger.acknowledged();
        assert_eq!(ledger.judge_range(&before, 0..9, &all), Ok(()));
        assert_eq!(ledger.refused(&gone), Ok(()));
        assert!(ledger.judge_range(&before, 0..9, &all).is_err());
        assert!(ledger.refused(&there).is_err());
        assert!(ledger.appended(1, &there).is_err());
    }

    #[test]
    fn a_write_that_is_in_doubt_ends_one_time() {
        let ledger = Ledger::default();
        let there = ledger.sends_at(0, vec![b"a".to_vec(), b"b".to_vec()]);
        let gone = ledger.sends_at(2, vec![b"c".to_vec()]);
        let all = [&there.records[..], &gone.records].concat();
        // While it is in doubt, both ends are right.
        for read in [&all[..], &all[..2]] {
            assert_eq!(ledger.judge_range(&BTreeMap::new(), 0..3, read), Ok(()));
        }
        ledger.took(&there).expect("free positions");
        ledger.never(&gone).expect("it was never there");
        assert_eq!(ledger.doubts(), []);
        let before = ledger.acknowledged();
        assert_eq!(ledger.judge_range(&before, 1..3, &all[1..2]), Ok(()));
        assert_eq!(ledger.judge_range(&before, 0..1, &all[..1]), Ok(()));
        assert!(ledger.judge_range(&before, 0..3, &all[..1]).is_err());
        assert!(ledger.judge_range(&before, 0..3, &all).is_err());

        // Two clients can learn the same end, and never two ends.
        assert_eq!(ledger.took(&there), Ok(()));
        assert_eq!(ledger.never(&gone), Ok(()));
        assert!(ledger.never(&there).is_err());
        assert!(ledger.took(&gone).is_err());
    }
}
