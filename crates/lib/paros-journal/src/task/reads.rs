//! The reads that a learner holds for the readers of the handles: a node
//! (its colocated replica) or a replica of the tier. A `Read` names the
//! page that each of its reads asks for; the learner holds the page and the
//! address of the reader until the core serves the read, for one read
//! window at most, then answers with the page of its log.

use std::collections::BTreeMap;

use paros_consensus::Message;
use paros_consensus::contract::limits::READ_BATCH;
use paros_consensus::membership::ReaderId;
use paros_consensus::replica::LogRead;

use crate::config::{Address, Tunables};
use crate::wire::{ClientAnswer, PageAsk};

/// A read that the learner holds until its replica executed the read's
/// index, with the page it asks for.
struct Reading {
    /// Where the page goes: the handle.
    reply_to: Address,
    page: PageAsk,
    /// The tick of the learner when the `Read` came.
    since: u64,
}

/// The readers that a learner heard from, and the reads that it holds.
#[derive(Default)]
pub(crate) struct Reads {
    /// The address that each reader last sent from, and the tick of it.
    readers: BTreeMap<ReaderId, (Address, u64)>,
    /// Each read that the core holds, by reader and token.
    reading: BTreeMap<(ReaderId, u64), Reading>,
}

impl Reads {
    /// Takes the `PreRead` or `Read` `message` of the handle at `reply_to`
    /// at tick `now`, with the pages that its reads ask for. Returns the
    /// message for the core, or `None` when it is no read or asks for more
    /// pages than a batch of reads holds (a correct reader sends neither).
    pub(crate) fn take(
        &mut self,
        reply_to: Address,
        message: Message,
        pages: Vec<PageAsk>,
        now: u64,
    ) -> Option<Message> {
        let reader = match &message {
            Message::PreRead { reply_to, .. } | Message::Read { reply_to, .. } => *reply_to,
            _ => return None,
        };
        if pages.len() > READ_BATCH {
            return None;
        }
        if let Message::Read { ctxs, .. } = &message {
            for page in pages.into_iter().filter(|page| ctxs.contains(&page.ctx)) {
                let reading = Reading {
                    reply_to: reply_to.clone(),
                    page,
                    since: now,
                };
                self.reading.insert((reader, page.ctx), reading);
            }
        }
        self.readers.insert(reader, (reply_to, now));
        Some(message)
    }

    /// The address that `reader` last sent from.
    pub(crate) fn address(&self, reader: ReaderId) -> Option<&Address> {
        self.readers.get(&reader).map(|(address, _)| address)
    }

    /// The read `read` that the core served: where its page goes, and the
    /// page that it asks for.
    pub(crate) fn served(&mut self, read: (ReaderId, u64)) -> Option<(Address, PageAsk)> {
        self.reading
            .remove(&read)
            .map(|reading| (reading.reply_to, reading.page))
    }

    /// Forgets the reads and the readers older than `window` ticks at tick
    /// `now`: the core holds a read for one read window.
    pub(crate) fn expire(&mut self, now: u64, window: u64) {
        let held = |since: u64| now.saturating_sub(since) <= window;
        self.reading.retain(|_, reading| held(reading.since));
        self.readers.retain(|_, (_, since)| held(*since));
    }
}

/// The page of a read whose linearizable point the learner reached, from
/// `read`, its learned log from `ask.from` (`read_log` of the core). It
/// carries at most the write limits, so it fits the frame that a write
/// fits. A lone record above the byte limit cannot exist: every record came
/// in a write inside the limits.
pub(crate) fn page(
    tunables: &Tunables,
    ask: PageAsk,
    read: impl FnOnce(usize, usize) -> LogRead,
) -> ClientAnswer {
    let max = ask.max.min(tunables.write_records);
    match read(max, tunables.write_bytes) {
        LogRead::Page(page) => ClientAnswer::Records {
            from: ask.from,
            records: page.records,
            view: page.state,
        },
        LogRead::Truncated(view) => ClientAnswer::Truncated(view),
        LogRead::NotHeld => ClientAnswer::NotServed,
    }
}
