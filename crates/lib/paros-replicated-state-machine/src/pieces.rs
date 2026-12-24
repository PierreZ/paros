//! The bytes of a checkpoint run that landed, in any order. Pure.
//!
//! The writes of a run that go at once land in any order, and two members can
//! cut the same state into chunks of other sizes. So [`Pieces`] keeps each
//! byte at its place, and the first byte that lands at a place stays there:
//! every fold that sees the same records in the same order holds the same
//! bytes.

use std::collections::BTreeMap;
use std::ops::Range;

/// The bytes that landed, by the place where they stand.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Pieces {
    /// Each piece by the place of its first byte. No two pieces touch.
    pieces: BTreeMap<u64, Vec<u8>>,
}

impl Pieces {
    /// Keeps the bytes of `bytes`, which stand from `offset` on, whose places
    /// are free. Says whether there was one.
    pub fn insert(&mut self, offset: u64, bytes: &[u8]) -> bool {
        let Some(end) = offset.checked_add(bytes.len() as u64) else {
            return false;
        };
        let (mut at, mut rest, mut added) = (offset, bytes, false);
        while at < end {
            let held_to = self.end_of_piece_at(at);
            let (to, free) = if held_to > at {
                (held_to.min(end), false)
            } else {
                let next = self.pieces.range(at..).next();
                (next.map_or(end, |(start, _)| end.min(*start)), true)
            };
            let length = usize::try_from(to - at).unwrap_or(rest.len());
            let (here, after) = rest.split_at(length);
            if free {
                self.put(at, here);
                added = true;
            }
            (at, rest) = (to, after);
        }
        added
    }

    /// The end of the last piece that starts at `at` or before it, or 0.
    fn end_of_piece_at(&self, at: u64) -> u64 {
        let piece = self.pieces.range(..=at).next_back();
        piece.map_or(0, |(start, bytes)| start + bytes.len() as u64)
    }

    /// Puts `bytes` at `at`, where every place is free, and joins the pieces
    /// that touch them.
    fn put(&mut self, at: u64, bytes: &[u8]) {
        let end = at + bytes.len() as u64;
        let after = self.pieces.remove(&end).unwrap_or_default();
        let start = match self.pieces.range(..at).next_back() {
            Some((start, before)) if start + before.len() as u64 == at => *start,
            _ => at,
        };
        let piece = self.pieces.entry(start).or_default();
        piece.extend_from_slice(bytes);
        piece.extend_from_slice(&after);
    }

    /// The bytes from the first place on, up to the first gap.
    #[must_use]
    pub fn prefix(&self) -> &[u8] {
        self.pieces.get(&0).map_or(&[], Vec::as_slice)
    }

    /// The places below `length` that hold no byte, in order.
    #[must_use]
    pub fn gaps(&self, length: usize) -> Vec<Range<usize>> {
        let mut gaps = Vec::new();
        let mut at = 0;
        for (start, bytes) in &self.pieces {
            let start = usize::try_from(*start).unwrap_or(usize::MAX).min(length);
            if at < start {
                gaps.push(at..start);
            }
            at = start.saturating_add(bytes.len()).min(length);
        }
        if at < length {
            gaps.push(at..length);
        }
        gaps
    }

    /// Whether the pieces are the bytes from 0 to `length`, and no other.
    #[must_use]
    pub fn are_whole(&self, length: u64) -> bool {
        self.prefix().len() as u64 == length && self.pieces.keys().all(|start| *start == 0)
    }

    /// Whether every piece is a part of `state`, at its place.
    #[must_use]
    pub fn are_of(&self, state: &[u8]) -> bool {
        self.pieces.iter().all(|(start, bytes)| {
            usize::try_from(*start)
                .ok()
                .and_then(|start| state.get(start..))
                .is_some_and(|rest| rest.starts_with(bytes))
        })
    }
}

#[cfg(test)]
mod tests;
