//! The judge of the hash chain: one chain, with no hole, no swap and no
//! lost block.
//!
//! The writers of the workload write one hash chain ([`Block`]): each block
//! links to the digest `H` of the chain before it, and after each
//! acknowledged block the writer records [`Event::AppendBlock`] with `N`
//! and `H`. The judge folds every block that an answer names, at its
//! position, and turns red when:
//!
//! - two answers name two different blocks at one position (a truncate
//!   does not free a position: a block below `first_seq` is gone, and no
//!   other block ever takes its place);
//! - a block carries another `N` than its position plus one (a block
//!   written twice or moved);
//! - a block does not link to the block before it (a hole, a swap or a
//!   block of another chain), or the first block does not start from the
//!   empty chain;
//! - a block that a read returns has another digest than the
//!   [`Event::AppendBlock`] that its writer recorded at the same `N`, or two
//!   writers recorded two digests at one `N`;
//! - a read returns a block that no write of this journal sent: a block of
//!   another journal, which can fit the chain at the end of what the stream
//!   knows of it;
//! - an acknowledged block is lost: a read sent after
//!   [`Event::AppendBlock`] at `N` shows a journal that ends before `N`, or
//!   the last reads after [`Event::Quiet`] do not return every acknowledged
//!   block at or above the `first_seq` they saw (a run whose end stopped at a
//!   red judge, [`Event::Stopped`], made no last reads);
//! - a view shows a `first_seq` above what the truncates allow, so a
//!   block left by another way: a truncate not answered yet, a `Trimmed`
//!   one and an `Unknown` one allow `min(up_to, seen)` (the journal never
//!   trims past the end its caller saw, and a copy of the call can apply
//!   after the answer), and a refused one nothing (a refused truncate to
//!   `u64::MAX` must not turn this check off for the rest of the run);
//! - an answer does not have the shape of its call: a `Written` or
//!   `Duplicate` answer at another position or with another count than its
//!   write, or a read that does not return exactly `min(max, next_seq -
//!   from, page)` blocks from the position it asked for (`page` is the
//!   page of the write limits, [`WriteLimits::page`]), or a `Truncated`
//!   answer to a position at or above the `first_seq` it names;
//! - with many writers ([`Event::Writers`]), the blocks form no chain: a
//!   write under no leader takes the position that its answer names, and the
//!   links and the `N` of a block are not judged (the judge of the writers,
//!   [`crate::judge::writers`], judges where each write lands);
//! - a write above the write limits ([`Event::Limits`]) gets another answer
//!   than `TooLarge`, or a write inside them gets `TooLarge`.

use std::collections::{BTreeMap, BTreeSet};

use crate::event::{CallId, Event, Stamped};
use crate::judge::{Calls, Floor, Judge, Verdict, red};
use crate::operation::{Answer, Block, Digest, Operation, Seq, View, Writers};
use crate::writes::WriteLimits;

/// Turns red when the journal breaks the hash chain or loses a block.
#[derive(Debug, Default)]
pub struct Chain {
    calls: Calls,
    /// The first block that an answer named at each position, and the
    /// event that named it.
    blocks: BTreeMap<u64, (Block, u64)>,
    /// Every block that a write sent.
    sent: BTreeSet<Block>,
    /// The digest that a writer recorded after the block at each position,
    /// and the event that recorded it.
    acked: BTreeMap<u64, (Digest, u64)>,
    /// The `N` of each [`Event::AppendBlock`], as a running maximum.
    acked_end: Floor,
    /// The highest position that an answered truncate may have raised
    /// `first_seq` to: `min(up_to, seen)` of a `Trimmed` or an `Unknown`
    /// answer. A refused truncate allows nothing.
    truncated: u64,
    /// The `min(up_to, seen)` of each truncate sent and not answered yet,
    /// by call.
    open_truncates: BTreeMap<CallId, u64>,
    /// Did the run reach [`Event::Quiet`]?
    quiet: bool,
    /// Did the end of the run stop at a red judge ([`Event::Stopped`])?
    stopped: bool,
    /// The positions that the reads after [`Event::Quiet`] returned.
    read_after_quiet: BTreeSet<u64>,
    /// The highest `first_seq` that an answer after [`Event::Quiet`] named.
    first_after_quiet: u64,
    /// The write limits of the run ([`Event::Limits`]).
    limits: WriteLimits,
    /// The run has many writers ([`Event::Writers`]): the blocks form no
    /// chain, and a write takes the position that its answer names.
    many: bool,
    verdict: Option<Verdict>,
}

impl Chain {
    /// An answer at `at` names `block` at `position`.
    fn claim(&mut self, at: u64, position: u64, block: Block) -> Option<Verdict> {
        let (first, by) = *self.blocks.entry(position).or_insert((block, at));
        if first != block {
            return Some(red(
                at,
                format!(
                    "position {position} holds block {first:?} (event {by}) and block \
                     {block:?} (event {at})"
                ),
            ));
        }
        if by != at || self.many {
            // Judged when it was first named. The blocks of many writers
            // form no chain: the judge of the writers judges them.
            return if self.many {
                self.compare(at, position)
            } else {
                None
            };
        }
        // No block sits at `u64::MAX`: its N would pass the largest value.
        if position.checked_add(1) != Some(block.n) {
            return Some(red(
                at,
                format!(
                    "the block at {position} carries N = {}: a block written twice, or at \
                     another position",
                    block.n
                ),
            ));
        }
        let before = match position.checked_sub(1) {
            None => Some(Digest::EMPTY),
            Some(previous) => self.blocks.get(&previous).map(|(b, _)| b.digest()),
        };
        if let Some(digest) = before
            && block.prev != digest
        {
            return Some(red(
                at,
                format!(
                    "the block at {position} links to {:?}, and the chain before it ends at \
                     {digest:?}: a hole, a swap or a block of another chain",
                    block.prev
                ),
            ));
        }
        if let Some((next, _)) = position
            .checked_add(1)
            .and_then(|after| self.blocks.get(&after))
            && next.prev != block.digest()
        {
            return Some(red(
                at,
                format!(
                    "the block at {} links to {:?}, and the chain up to {position} ends at \
                     {:?}: a hole, a swap or a block of another chain",
                    position.saturating_add(1),
                    next.prev,
                    block.digest()
                ),
            ));
        }
        self.compare(at, position)
    }

    /// Compares the block at `position` with the digest that its writer
    /// recorded, when both are known.
    fn compare(&self, at: u64, position: u64) -> Option<Verdict> {
        let (block, _) = self.blocks.get(&position)?;
        let (digest, by) = self.acked.get(&position)?;
        (block.digest() != *digest).then(|| {
            red(
                at,
                format!(
                    "block {} was acknowledged with H = {digest:?} (event {by}), and the \
                     journal holds {block:?} there, with H = {:?}",
                    position.saturating_add(1),
                    block.digest()
                ),
            )
        })
    }

    /// A writer recorded `H` = `h` after block `n`.
    fn append(&mut self, at: u64, n: u64, h: Digest) -> Option<Verdict> {
        let Some(position) = n.checked_sub(1) else {
            return Some(red(at, "a writer recorded a chain of 0 blocks".into()));
        };
        let (first, by) = *self.acked.entry(position).or_insert((h, at));
        if first != h {
            return Some(red(
                at,
                format!(
                    "block {n} was acknowledged twice, with H = {first:?} (event {by}) and \
                     H = {h:?} (event {at})"
                ),
            ));
        }
        self.acked_end.raise(at, n);
        self.compare(at, position)
    }

    /// Checks the view of an answer to `op`, first sent at `sent`.
    ///
    /// Only the view of a read must show every block acknowledged before
    /// the read was sent: a read is linearizable. A refusal may name the
    /// view of a task that is behind, so its `next_seq` is not judged. No
    /// view, of any answer, may name a `first_seq` that no truncate asked.
    /// A write is refused as too large exactly when it passes the write
    /// limits of the run.
    fn too_large(&self, at: u64, call: CallId, op: &Operation, answer: &Answer) -> Option<Verdict> {
        let Operation::Write { blocks, .. } = op else {
            return None;
        };
        // The real sizes of the records, not the block size of the run.
        let bytes: u64 = blocks.iter().map(|block| block.record_len() as u64).sum();
        let fits = blocks.len() as u64 <= self.limits.records && bytes <= self.limits.bytes;
        (fits == (*answer == Answer::TooLarge)).then(|| {
            red(
                at,
                format!(
                    "call {} wrote {} blocks of {bytes} bytes in all under the limits \
                     {:?} and the answer is {}: a write is too large exactly when it \
                     passes the limits",
                    call.0,
                    blocks.len(),
                    self.limits,
                    answer.kind()
                ),
            )
        })
    }

    /// A read returns `min(max, next_seq - from, page)` blocks from `from`,
    /// and each block claims its position in the chain.
    fn records(
        &mut self,
        at: u64,
        call: CallId,
        (from, max): (Seq, u32),
        got: Seq,
        blocks: &[Block],
        view: &View,
    ) -> Option<Verdict> {
        let expected = view
            .next_seq
            .0
            .saturating_sub(from.0)
            .min(u64::from(max))
            .min(self.limits.page());
        if got != from || from < view.first_seq || blocks.len() as u64 != expected {
            return Some(red(
                at,
                format!(
                    "call {} read at most {max} from {} and got {} blocks from {} \
                     with the view {view:?} and a page of {}: a read returns \
                     min(max, next_seq - from, page)",
                    call.0,
                    from.0,
                    blocks.len(),
                    got.0,
                    self.limits.page()
                ),
            ));
        }
        if self.quiet {
            self.read_after_quiet
                .extend(from.0..from.0.saturating_add(blocks.len() as u64));
        }
        positions(from.0, blocks).find_map(|(position, block)| {
            self.claim(at, position, block).or_else(|| {
                (!self.sent.contains(&block)).then(|| {
                    red(
                        at,
                        format!(
                            "a read gives {block:?} at {position}, which no write of this \
                             journal sent"
                        ),
                    )
                })
            })
        })
    }

    fn view(&mut self, at: u64, op: &Operation, sent: u64, answer: &Answer) -> Option<Verdict> {
        let view = answer.view()?;
        if let Operation::Read { .. } = op
            && let Some((acked_at, end)) = self.acked_end.before(sent)
            && view.next_seq.0 < end
        {
            return Some(red(
                at,
                format!(
                    "a read was sent after block {end} was acknowledged (event {acked_at}), and \
                     its view {view:?} ends before it"
                ),
            ));
        }
        let allowed = self
            .open_truncates
            .values()
            .copied()
            .fold(self.truncated, u64::max);
        if view.first_seq.0 > allowed {
            return Some(red(
                at,
                format!(
                    "a view names first_seq {} and no truncate up to it was sent",
                    view.first_seq.0
                ),
            ));
        }
        if self.quiet {
            self.first_after_quiet = self.first_after_quiet.max(view.first_seq.0);
        }
        None
    }

    /// The run has `writers`.
    fn writers(&mut self, writers: Writers) -> Option<Verdict> {
        self.many = writers == Writers::Many;
        None
    }

    /// The end of a truncate that was open. The journal never trims past the
    /// end the caller saw, and a copy of the call (a resend of the handle)
    /// can apply after the answer, on a longer log: so an applied truncate
    /// permits `first_seq` up to `min(up_to, seen)`, never more.
    fn truncate_ended(&mut self, call: CallId, op: &Operation, answer: &Answer) {
        if let Operation::Truncate { up_to, seen, .. } = op
            && self.open_truncates.remove(&call).is_some()
            && matches!(answer, Answer::Trimmed(_) | Answer::Unknown)
        {
            self.truncated = self.truncated.max(up_to.0.min(seen.0));
        }
    }

    /// A client sends `op`.
    fn called(&mut self, call: CallId, op: &Operation) -> Option<Verdict> {
        match op {
            Operation::Truncate { up_to, seen, .. } => {
                self.open_truncates.insert(call, up_to.0.min(seen.0));
            }
            Operation::Write { blocks, .. } => self.sent.extend(blocks),
            Operation::Read { .. } | Operation::SetLeader { .. } => {}
        }
        None
    }

    fn judge(&mut self, event: &Stamped) -> Option<Verdict> {
        self.calls.observe(event);
        let at = event.seq;
        let (call, answer) = match &event.event {
            Event::Quiet => {
                self.quiet = true;
                return None;
            }
            Event::Stopped => {
                self.stopped = true;
                return None;
            }
            Event::Limits(limits) => {
                self.limits = *limits;
                return None;
            }
            Event::Writers(writers) => return self.writers(*writers),
            Event::Call { call, op, .. } => return self.called(*call, op),
            Event::AppendBlock { n, h, .. } => return self.append(at, *n, *h),
            Event::Answer { call, answer, .. } => (*call, answer),
            _ => return None,
        };
        let (op, sent) = self.calls.get(call)?;
        let op = op.clone();
        let verdict = self.view(at, &op, sent, answer);
        self.truncate_ended(call, &op, answer);
        if let Some(verdict) = verdict {
            return Some(verdict);
        }
        if let Some(verdict) = self.too_large(at, call, &op, answer) {
            return Some(verdict);
        }
        match (op, answer) {
            (Operation::Write { .. }, Answer::TooLarge) => None,
            (
                Operation::Write {
                    leader,
                    seq,
                    blocks,
                },
                Answer::Written { seq: got, count } | Answer::Duplicate { seq: got, count },
            ) => {
                // Many writers name no position while nobody leads: the
                // journal gives the write one, and the answer names it.
                let placed = self.many && leader.0 == 0;
                let seq = if placed { *got } else { seq };
                if *got != seq || *count != blocks.len() as u64 {
                    return Some(red(
                        at,
                        format!(
                            "call {} wrote {} blocks at {} and the answer says {count} at {}",
                            call.0,
                            blocks.len(),
                            seq.0,
                            got.0
                        ),
                    ));
                }
                positions(seq.0, &blocks)
                    .find_map(|(position, block)| self.claim(at, position, block))
            }
            (
                Operation::Read { from, max },
                Answer::Records {
                    from: got,
                    blocks,
                    view,
                },
            ) => self.records(at, call, (from, max), *got, blocks, view),
            // The judge of the inputs turns red on it: a write under no
            // leader names no position.
            (Operation::Write { leader, .. }, Answer::Truncated(_)) if leader.0 == 0 => None,
            (
                Operation::Read { from: position, .. } | Operation::Write { seq: position, .. },
                Answer::Truncated(view),
            ) => (position >= view.first_seq).then(|| {
                red(
                    at,
                    format!(
                        "call {} at {} was answered \"truncated\" with the view {view:?}: \
                         its position is not below first_seq",
                        call.0, position.0
                    ),
                )
            }),
            (op, answer) => (!fits(&op, answer)).then(|| {
                red(
                    at,
                    format!(
                        "call {} is a {} and its answer is {}",
                        call.0,
                        op.kind(),
                        answer.kind()
                    ),
                )
            }),
        }
    }
}

/// Each block of `blocks` with its position, from `start`. A position
/// past `u64::MAX` stays there: a journal that takes a write at the last
/// position breaks the chain at its second block, and the judge must say
/// so rather than overflow.
fn positions(start: u64, blocks: &[Block]) -> impl Iterator<Item = (u64, Block)> + '_ {
    (0u64..)
        .zip(blocks.iter().copied())
        .map(move |(offset, block)| (start.saturating_add(offset), block))
}

/// Can `answer` answer `op`? A system that answers a read with a write's
/// answer broke its own protocol.
fn fits(op: &Operation, answer: &Answer) -> bool {
    match op {
        Operation::Write { .. } => matches!(
            answer,
            Answer::Written { .. }
                | Answer::Duplicate { .. }
                | Answer::Refused(_)
                | Answer::Truncated(_)
                | Answer::Unknown
        ),
        Operation::Read { .. } => matches!(
            answer,
            Answer::Records { .. } | Answer::Truncated(_) | Answer::Unknown
        ),
        Operation::Truncate { .. } => matches!(
            answer,
            Answer::Trimmed(_) | Answer::TruncateRefused(_) | Answer::Unknown
        ),
        Operation::SetLeader { .. } => matches!(
            answer,
            Answer::Leader(_) | Answer::LeaderRefused(_) | Answer::Unknown
        ),
    }
}

impl Judge for Chain {
    fn name(&self) -> &'static str {
        "chain"
    }

    fn observe(&mut self, event: &Stamped) -> Verdict {
        if self.verdict.is_none() {
            self.verdict = self.judge(event);
        }
        self.verdict.clone().unwrap_or(Verdict::Green)
    }

    fn finish(&mut self) -> Verdict {
        // A run whose end stopped at a red judge made no last reads: that red is the
        // finding.
        if self.verdict.is_none() && !self.stopped {
            let missing = if self.quiet {
                self.acked
                    .range(self.first_after_quiet..)
                    .map(|(position, _)| *position)
                    .find(|position| !self.read_after_quiet.contains(position))
            } else {
                None
            };
            if let Some(position) = missing {
                self.verdict = Some(red(
                    u64::MAX,
                    format!(
                        "acknowledged block {} (first_seq {}) is missing from the last reads",
                        position.saturating_add(1),
                        self.first_after_quiet
                    ),
                ));
            } else if !self.quiet && !self.acked.is_empty() {
                self.verdict = Some(red(
                    u64::MAX,
                    "the run has acknowledged blocks and never reached the last reads".into(),
                ));
            }
        }
        self.verdict.clone().unwrap_or(Verdict::Green)
    }
}
