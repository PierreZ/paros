//! The judge of a journal with many writers ([`Writers::Many`]): each write lands
//! once, whole, at the position its answer names, and after every write
//! that was acknowledged before it was sent.
//!
//! While a journal has no leader, its log does not deduplicate: a write names
//! no position, and only the client table runs a request once
//! (`301b57d:specs/tla/many-writers/`, check `OnceInJournal`). Each block carries a
//! nonce that names its writer and its write, so the judge finds every
//! block of a write wherever the journal shows it: in the answer to the
//! write, and in every page that a read returns. It turns red when:
//!
//! - a block that the journal shows is not a block that some write of this
//!   journal sent (with the same bytes);
//! - the blocks of one write sit at two places: the write ran two times, or
//!   its blocks are not together and in order;
//! - the places of two writes overlap, or a read's view ends inside a
//!   write: a write lands whole, also one answered `Unknown`;
//! - two writes sent one nonce (a fault of the workload, which would make
//!   this judge blind);
//! - a write that the journal refused shows anywhere. A write under a leader
//!   may be sent again as a new request, so a refusal rules it out only when
//!   the write was sent once, or when the journal was past its position;
//! - a write lands below the end of a write that was acknowledged before it
//!   was sent: the real-time order of a linearizable journal;
//! - a write under no leader is answered `Duplicate` or `Truncated`: the
//!   journal judges no retry and no position there;
//! - a client of the client table sends a request while an earlier request
//!   of it waits for its reply ([`Event::Sent`]): one request in flight for
//!   each client. This rule holds with one writer too.
//!
//! A write answered `Unknown` may land once, or never. The judge reads
//! nothing but the requests in flight before [`Event::Writers`] names many
//! writers: the hash chain
//! ([`crate::judge::chain`]) judges a journal with one writer.

use std::collections::BTreeMap;

use crate::event::{CallId, Event, Stamped};
use crate::judge::{Calls, Judge, Verdict, red};
use crate::operation::{Answer, Block, Operation, Writers as Mode};

/// Turns red when a write of one of many writers lands twice, in pieces,
/// after a refusal, or before a write acknowledged ahead of it.
#[derive(Debug, Default)]
pub struct Writers {
    /// The run has many writers ([`Event::Writers`]).
    many: bool,
    calls: Calls,
    /// For each nonce that a write sent: the write, the index of the block
    /// in it, and the block.
    origin: BTreeMap<u64, (CallId, u64, Block)>,
    /// The position of the first block of each write that showed, and the
    /// event that showed it.
    landed: BTreeMap<CallId, (u64, u64)>,
    /// The number of blocks of each write that was sent.
    lens: BTreeMap<CallId, u64>,
    /// How many times each call was sent.
    sends: BTreeMap<CallId, u64>,
    /// The places of the writes that showed: each first position, with the
    /// write and its number of blocks. No two overlap.
    places: BTreeMap<u64, (CallId, u64)>,
    /// Each write that the journal refused, and the event of the refusal.
    refused: BTreeMap<CallId, u64>,
    /// The highest end of an acknowledged write so far, and its event.
    acked: Option<(u64, u64)>,
    /// For each write, the highest end of a write acknowledged before its
    /// first send, and the event of that answer.
    floor: BTreeMap<CallId, (u64, u64)>,
    /// The requests of the client table in flight ([`Flight`]).
    flight: Flight,
    verdict: Option<Verdict>,
}

impl Writers {
    fn judge(&mut self, event: &Stamped) -> Option<Verdict> {
        if let Some(verdict) = self.flight.judge(event) {
            return Some(verdict);
        }
        if let Event::Writers(mode) = &event.event {
            self.many = *mode == Mode::Many;
            return None;
        }
        if !self.many {
            return None;
        }
        let first =
            matches!(&event.event, Event::Call { call, .. } if self.calls.get(*call).is_none());
        self.calls.observe(event);
        let at = event.seq;
        if let Event::Call { call, .. } = &event.event {
            *self.sends.entry(*call).or_default() += 1;
        }
        match &event.event {
            Event::Call {
                call,
                op: Operation::Write { blocks, .. },
                ..
            } if first => {
                for (index, block) in (0u64..).zip(blocks) {
                    if let Some((other, _, _)) =
                        self.origin.insert(block.nonce, (*call, index, *block))
                    {
                        return Some(red(
                            at,
                            format!(
                                "write calls {} and {} sent the nonce {:#x}: the workload \
                                 draws a nonce once",
                                other.0, call.0, block.nonce
                            ),
                        ));
                    }
                }
                self.lens.insert(*call, blocks.len() as u64);
                if let Some(acked) = self.acked {
                    self.floor.insert(*call, acked);
                }
                None
            }
            Event::Answer { call, answer, .. } => self.answer(at, *call, answer),
            _ => None,
        }
    }

    fn answer(&mut self, at: u64, call: CallId, answer: &Answer) -> Option<Verdict> {
        let (op, _) = self.calls.get(call)?;
        match (op.clone(), answer) {
            (Operation::Write { leader, .. }, Answer::Duplicate { .. } | Answer::Truncated(_))
                if leader.0 == 0 =>
            {
                Some(red(
                    at,
                    format!(
                        "write call {} was answered {}: a write under no leader is judged for no \
                     retry and no position",
                        call.0,
                        answer.kind()
                    ),
                ))
            }
            (
                Operation::Write { blocks, .. },
                Answer::Written { seq, count } | Answer::Duplicate { seq, count },
            ) => {
                let verdict = shown(seq.0, &blocks).find_map(|(p, b)| self.land(at, p, b));
                let end = seq.0.saturating_add(*count);
                if self.acked.is_none_or(|(highest, _)| end > highest) {
                    self.acked = Some((end, at));
                }
                verdict
            }
            (
                Operation::Write { leader, seq, .. },
                Answer::Refused(_) | Answer::Truncated(_) | Answer::TooLarge,
            ) => {
                let once = leader.0 == 0 || self.sends.get(&call) == Some(&1);
                let never = match answer {
                    Answer::TooLarge => true,
                    Answer::Refused(view) => once || view.next_seq > seq,
                    _ => once,
                };
                if !never {
                    return None;
                }
                self.refused.entry(call).or_insert(at);
                self.landed.get(&call).map(|(position, by)| {
                    red(
                        at,
                        format!(
                            "write call {} was refused, and its blocks showed at {position} \
                             (event {by})",
                            call.0
                        ),
                    )
                })
            }
            (_, Answer::Records { from, blocks, view }) => shown(from.0, blocks)
                .find_map(|(p, b)| self.land(at, p, b))
                .or_else(|| self.cut(at, view.next_seq.0)),
            _ => None,
        }
    }

    /// The event at `at` shows `block` at `position`.
    fn land(&mut self, at: u64, position: u64, block: Block) -> Option<Verdict> {
        let Some(&(call, index, sent)) = self.origin.get(&block.nonce) else {
            return Some(red(
                at,
                format!("position {position} holds {block:?}, which no write of this journal sent"),
            ));
        };
        if sent != block {
            return Some(red(
                at,
                format!(
                    "position {position} holds {block:?}, and write call {} sent {sent:?} \
                     with that nonce",
                    call.0
                ),
            ));
        }
        let Some(start) = position.checked_sub(index) else {
            return Some(red(
                at,
                format!(
                    "block {index} of write call {} sits at position {position}",
                    call.0
                ),
            ));
        };
        if let Some(by) = self.refused.get(&call) {
            return Some(red(
                at,
                format!(
                    "write call {} was refused (event {by}), and its block shows at {position}",
                    call.0
                ),
            ));
        }
        let new = !self.landed.contains_key(&call);
        let (first, by) = *self.landed.entry(call).or_insert((start, at));
        if first != start {
            return Some(red(
                at,
                format!(
                    "write call {} starts at {first} (event {by}) and at {start} (event {at}): \
                     a write that lands twice, or in pieces",
                    call.0
                ),
            ));
        }
        if !new {
            // Judged when its first block showed.
            return None;
        }
        if let Some(&(floor, acked)) = self.floor.get(&call)
            && start < floor
        {
            return Some(red(
                at,
                format!(
                    "write call {} was sent after a write that ends at {floor} was \
                     acknowledged (event {acked}), and it starts at {start}",
                    call.0
                ),
            ));
        }
        self.place(at, call, start)
    }
}

impl Writers {
    /// Write `call` showed first at `at`, from `start`: its place must not
    /// overlap the place of another write.
    fn place(&mut self, at: u64, call: CallId, start: u64) -> Option<Verdict> {
        let len = self.lens.get(&call).copied().unwrap_or(1).max(1);
        let end = start.saturating_add(len);
        let overlap = self
            .places
            .range(..end)
            .next_back()
            .filter(|(first, (_, other_len))| first.saturating_add(*other_len) > start)
            .map(|(first, (other, _))| (*first, *other));
        self.places.insert(start, (call, len));
        overlap.map(|(first, other)| {
            red(
                at,
                format!(
                    "write call {} takes {start}..{end}, and write call {} starts at {first} \
                     inside it: a write lands whole",
                    call.0, other.0
                ),
            )
        })
    }

    /// A read at `at` saw a journal that ends at `next`: no write may end
    /// past it and start before it.
    fn cut(&self, at: u64, next: u64) -> Option<Verdict> {
        let (first, (call, len)) = self.places.range(..next).next_back()?;
        let end = first.saturating_add(*len);
        (end > next).then(|| {
            red(
                at,
                format!(
                    "a read saw the journal end at {next}, inside write call {} at \
                     {first}..{end}: a write lands whole",
                    call.0
                ),
            )
        })
    }
}

/// Each block of `blocks` with its position, from `start`.
fn shown(start: u64, blocks: &[Block]) -> impl Iterator<Item = (u64, Block)> + '_ {
    (0u64..)
        .zip(blocks.iter().copied())
        .map(move |(offset, block)| (start.saturating_add(offset), block))
}

/// A client and an id of the client table: of a handle, or on the wire.
type Key = (u64, u64);

/// The requests in flight for each client of the table, as the network of
/// the handle records them ([`Event::Sent`], [`Event::Replied`]). A request
/// of the handle is in flight from its first copy until a reply reaches
/// the handle, or until its pseudonym sends its next id: the caller gave
/// it up (it dropped the request, or its ticket), and a late copy may
/// still run (`Speaking` in `handle.rs` of paros-journal). The model
/// `301b57d:specs/tla/many-writers/` has no give-up: there a writer waits
/// for its answer, as a caller that waits on its ticket again does. Two
/// requests of one client of the table in flight at once break a writer
/// rule: when the later one runs first, the table
/// drops the earlier one as stale, and nobody answers it (control
/// `live_pipeline` of the model).
#[derive(Debug, Default)]
struct Flight {
    /// The request of the handle for each request on the wire.
    wired: BTreeMap<Key, Key>,
    /// Each request of the handle in flight, with its request on the wire
    /// and the event of its first copy.
    open: BTreeMap<Key, (Key, u64)>,
}

impl Flight {
    fn judge(&mut self, event: &Stamped) -> Option<Verdict> {
        match event.event {
            Event::Sent { handle, wire } => self.sent(event.seq, handle, wire),
            Event::Replied { wire } => {
                if let Some(handle) = self.wired.get(&wire) {
                    self.open.remove(handle);
                }
                None
            }
            _ => None,
        }
    }

    fn sent(&mut self, at: u64, handle: Key, wire: Key) -> Option<Verdict> {
        self.wired.insert(wire, handle);
        // The pseudonym speaks again: its earlier requests ended.
        let ended: Vec<Key> = self
            .open
            .range((handle.0, 0)..handle)
            .map(|(key, _)| *key)
            .collect();
        for key in ended {
            self.open.remove(&key);
        }
        let other = self
            .open
            .iter()
            .find(|(key, ((client, _), _))| **key != handle && *client == wire.0)
            .map(|(key, (on_wire, by))| (*key, *on_wire, *by));
        self.open.entry(handle).or_insert((wire, at)).0 = wire;
        other.map(|(key, on_wire, by)| {
            red(
                at,
                format!(
                    "client {:#x} of the table sends request {} while its request {} \
                     (event {by}, request {} of pseudonym {:#x}) waits for its reply: one \
                     request in flight for each client",
                    wire.0, wire.1, on_wire.1, key.1, key.0
                ),
            )
        })
    }
}

impl Judge for Writers {
    fn name(&self) -> &'static str {
        "writers"
    }

    fn observe(&mut self, event: &Stamped) -> Verdict {
        if self.verdict.is_none() {
            self.verdict = self.judge(event);
        }
        self.verdict.clone().unwrap_or(Verdict::Green)
    }

    fn finish(&mut self) -> Verdict {
        self.verdict.clone().unwrap_or(Verdict::Green)
    }
}
