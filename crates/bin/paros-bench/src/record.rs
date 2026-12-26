//! The records of a run, and the check of what a journal gives back.
//!
//! A record is a header (the run, the writer, the index of the record and its
//! planned time) and bytes that come from the seed, the writer and the index.
//! So a reader knows each byte before it reads it.

use std::fmt;
use std::time::Duration;

use paros_client::{Seq, Value};

/// The bytes of the header: the smallest record.
pub const HEADER: usize = 28;

/// What the records of one writer have in common.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stream {
    /// The run. No other run has it, also with the same seed.
    pub run: u64,
    /// The seed of the bytes.
    pub seed: u64,
    /// The writer, from 0.
    pub writer: u32,
    /// The size of a record, [`HEADER`] at least.
    pub bytes: usize,
}

/// What the header of a record says.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Header {
    /// The run.
    pub run: u64,
    /// The writer.
    pub writer: u32,
    /// The index of the record among the ones of its writer, from 0.
    pub index: u64,
    /// The planned time, from the start of the run.
    pub planned: Duration,
}

impl Header {
    /// Reads the header of `record`, or `None` when it is too short for one.
    #[must_use]
    pub fn of(record: &[u8]) -> Option<Self> {
        let (run, rest) = record.split_first_chunk()?;
        let (writer, rest) = rest.split_first_chunk()?;
        let (index, rest) = rest.split_first_chunk()?;
        let (planned, _) = rest.split_first_chunk()?;
        Some(Self {
            run: u64::from_le_bytes(*run),
            writer: u32::from_le_bytes(*writer),
            index: u64::from_le_bytes(*index),
            planned: Duration::from_nanos(u64::from_le_bytes(*planned)),
        })
    }
}

impl Stream {
    /// The record `index`, planned at `planned`.
    #[must_use]
    pub fn record(&self, index: u64, planned: Duration) -> Value {
        let mut record = Vec::with_capacity(self.bytes.max(HEADER) + 8);
        record.extend(self.run.to_le_bytes());
        record.extend(self.writer.to_le_bytes());
        record.extend(index.to_le_bytes());
        let planned = u64::try_from(planned.as_nanos()).unwrap_or(u64::MAX);
        record.extend(planned.to_le_bytes());
        let mut state = mix(share(self.seed, self.writer) ^ index);
        while record.len() < self.bytes {
            state = state.wrapping_add(STEP);
            record.extend(mix(state).to_le_bytes());
        }
        record.truncate(self.bytes.max(HEADER));
        Value::from(record)
    }
}

/// The step of `SplitMix64`.
const STEP: u64 = 0x9e37_79b9_7f4a_7c15;

/// The part of `writer` in the choices of `seed`.
pub(crate) fn share(seed: u64, writer: u32) -> u64 {
    mix(mix(seed.wrapping_add(STEP)) ^ u64::from(writer))
}

/// The mix of `SplitMix64`.
pub(crate) fn mix(mut z: u64) -> u64 {
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// What is wrong with a journal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// These are not the bytes that the writer wrote.
    Changed,
    /// The record is not there. With `Some`, a later record is in its place.
    Missing(Option<u64>),
    /// The record is there two times.
    Twice,
    /// No write sent the record.
    Unasked,
}

/// A record that a journal should not have given.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Wrong {
    /// The writer of the record.
    pub writer: u32,
    /// The index of the record.
    pub index: u64,
    /// The position where it shows.
    pub at: Seq,
    /// What is wrong.
    pub fault: Fault,
}

impl fmt::Display for Wrong {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self { writer, index, .. } = self;
        write!(f, "record {index} of writer {writer} ")?;
        match self.fault {
            Fault::Changed => f.write_str("has other bytes than the ones that were written"),
            Fault::Missing(None) => f.write_str("is missing: the journal ends before it"),
            Fault::Missing(Some(found)) => write!(f, "is missing: record {found} is in its place"),
            Fault::Twice => f.write_str("is there two times"),
            Fault::Unasked => f.write_str("is there, and nobody wrote it"),
        }?;
        write!(f, " (position {})", self.at.0)
    }
}

impl std::error::Error for Wrong {}

/// Follows the records of one writer in the order of the journal.
#[derive(Clone, Debug)]
pub struct Checker<'a> {
    stream: Stream,
    /// The planned time of each record that the writer sent.
    planned: &'a [Duration],
    /// How many of them are written for sure. The others can be there or not.
    known: u64,
    next: u64,
}

impl<'a> Checker<'a> {
    /// A check of the records of `stream` with the times `planned`. An answer said
    /// of the first `known` ones that they are written.
    #[must_use]
    pub fn new(stream: Stream, planned: &'a [Duration], known: usize) -> Self {
        Self {
            stream,
            planned,
            known: known as u64,
            next: 0,
        }
    }

    /// Whether `value` is the record `index`.
    fn is(&self, index: u64, value: &Value) -> bool {
        let planned = usize::try_from(index)
            .ok()
            .and_then(|i| self.planned.get(i));
        planned.is_some_and(|at| self.stream.record(index, *at) == *value)
    }

    /// Checks the next record of the journal, at the position `at`.
    ///
    /// # Errors
    ///
    /// The record that is [`Wrong`].
    pub fn check(&mut self, at: Seq, value: &Value) -> Result<(), Wrong> {
        if self.is(self.next, value) {
            self.next += 1;
            return Ok(());
        }
        let wrong = |index, fault| Wrong {
            writer: self.stream.writer,
            index,
            at,
            fault,
        };
        // A header can be wrong too, so it only says which record to compare.
        let found = Header::of(value.as_bytes()).map(|header| header.index);
        Err(match found.filter(|index| self.is(*index, value)) {
            Some(index) if index < self.next => wrong(index, Fault::Twice),
            Some(index) => wrong(self.next, Fault::Missing(Some(index))),
            None if self.next >= self.planned.len() as u64 => wrong(self.next, Fault::Unasked),
            None => wrong(self.next, Fault::Changed),
        })
    }

    /// The records that were right.
    #[must_use]
    pub fn right(&self) -> u64 {
        self.next
    }

    /// Checks the end of the journal, at the position `at`.
    ///
    /// # Errors
    ///
    /// The first record that is missing.
    pub fn end(&self, at: Seq) -> Result<(), Wrong> {
        if self.next >= self.known {
            return Ok(());
        }
        Err(Wrong {
            writer: self.stream.writer,
            index: self.next,
            at,
            fault: Fault::Missing(None),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const STREAM: Stream = Stream {
        run: 5,
        seed: 7,
        writer: 1,
        bytes: 45,
    };

    fn times() -> Vec<Duration> {
        (0..6).map(Duration::from_millis).collect()
    }

    fn records() -> Vec<Value> {
        let times = times();
        (0..)
            .zip(times)
            .map(|(i, at)| STREAM.record(i, at))
            .collect()
    }

    /// The check of `records`, of which the first `known` are written for sure.
    fn judge_known(records: &[Value], known: usize) -> Result<(), (u64, Fault)> {
        let times = times();
        let mut checker = Checker::new(STREAM, &times, known);
        let mut all = (0..).map(Seq).zip(records);
        let right = all.try_for_each(|(at, record)| checker.check(at, record));
        let right = right.and_then(|()| checker.end(Seq(records.len() as u64)));
        right.map_err(|wrong| (wrong.index, wrong.fault))
    }

    fn judge(records: &[Value]) -> Result<(), (u64, Fault)> {
        judge_known(records, 6)
    }

    #[test]
    fn a_whole_journal_is_right() {
        assert_eq!(judge(&records()), Ok(()));
        assert!(records().iter().all(|record| record.as_bytes().len() == 45));
    }

    #[test]
    fn each_byte_of_a_record_counts() {
        for byte in 0..45 {
            let mut changed = records();
            let mut bytes = changed[3].as_bytes().to_vec();
            bytes[byte] ^= 1;
            changed[3] = Value::from(bytes);
            assert_eq!(judge(&changed), Err((3, Fault::Changed)), "byte {byte}");
        }
        let mut short = records();
        short[3] = Value::from(vec![1, 2]);
        assert_eq!(judge(&short), Err((3, Fault::Changed)));
    }

    #[test]
    fn a_journal_that_is_not_the_one_written_names_the_record() {
        let mut dropped = records();
        dropped.remove(2);
        assert_eq!(judge(&dropped), Err((2, Fault::Missing(Some(3)))));

        let mut twice = records();
        twice.insert(3, twice[2].clone());
        assert_eq!(judge(&twice), Err((2, Fault::Twice)));

        let mut swapped = records();
        swapped.swap(2, 3);
        assert_eq!(judge(&swapped), Err((2, Fault::Missing(Some(3)))));

        assert_eq!(judge(&records()[..5]), Err((5, Fault::Missing(None))));

        let mut more = records();
        more.push(STREAM.record(6, Duration::ZERO));
        assert_eq!(judge(&more), Err((6, Fault::Unasked)));
    }

    #[test]
    fn a_write_with_no_answer_is_there_or_not() {
        for there in 4..=6 {
            assert_eq!(judge_known(&records()[..there], 4), Ok(()), "{there}");
        }
        let missing = judge_known(&records()[..3], 4);
        assert_eq!(missing, Err((3, Fault::Missing(None))));
    }

    #[test]
    fn a_record_of_another_run_is_wrong() {
        let mut other = records();
        other[0] = Stream { run: 6, ..STREAM }.record(0, Duration::ZERO);
        assert_eq!(judge(&other), Err((0, Fault::Changed)));
    }

    #[test]
    fn the_header_says_what_the_writer_put_there() {
        let at = Duration::from_micros(1500);
        let header = Header {
            run: 5,
            writer: 1,
            index: 9,
            planned: at,
        };
        assert_eq!(Header::of(STREAM.record(9, at).as_bytes()), Some(header));
        assert_eq!(Header::of(&[0; HEADER - 1]), None);
    }

    #[test]
    fn the_seed_and_the_writer_choose_the_bytes() {
        let body = |stream: Stream| stream.record(0, Duration::ZERO).as_bytes()[HEADER..].to_vec();
        let one = body(STREAM);
        assert_eq!(body(Stream { run: 6, ..STREAM }), one);
        assert_ne!(body(Stream { seed: 8, ..STREAM }), one);
        assert_ne!(
            body(Stream {
                writer: 2,
                ..STREAM
            }),
            one
        );
    }
}
