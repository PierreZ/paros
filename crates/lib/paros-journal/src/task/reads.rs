//! The reads that a learner holds for the readers of the handles: a node
//! (its colocated replica) or a replica of the tier. A `Read` names the
//! page that each of its reads asks for; the learner holds the page and the
//! address of the reader until the core serves the read, for one read
//! window at most, then answers with the page of its log.

use std::collections::BTreeMap;
use std::io;

use paros_consensus::Message;
use paros_consensus::contract::limits::READ_BATCH;
use paros_consensus::membership::ReaderId;
use paros_consensus::replica::LogRead;

use crate::config::{Address, Tunables};
use crate::ports::{LearnedStorage, Records};
use crate::task::underway::Wanted;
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

/// What a learner does with a read that it takes ([`Reads::take`]).
pub(crate) enum Taken {
    /// Steps the message into the core.
    Step(Message),
    /// Answers each of these pages [`ClientAnswer::Busy`] and does not step
    /// the core: the learner is at its read bound. A `PreRead` has no page
    /// to answer, so it goes as a lost packet does, and its reader reads
    /// again at the next learner.
    Busy(Vec<PageAsk>),
    /// Drops it: it is no read, or it asks for more pages than a `Read`
    /// holds. A correct reader sends neither.
    Drop,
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
    /// How many reads wait.
    pub(crate) fn held(&self) -> usize {
        self.reading.len()
    }

    /// Takes the `PreRead` or `Read` `message` of the handle at `reply_to`
    /// at tick `now`, with the pages that its reads ask for.
    ///
    /// A learner holds at most `held` reads and as many readers
    /// ([`Tunables::held_calls`]), but takes one `Read` whole when it holds
    /// no read (a `Read` has up to `READ_BATCH` pages, so a smaller bound
    /// refuses nothing else). Past either bound, the read is
    /// [`Taken::Busy`].
    pub(crate) fn take(
        &mut self,
        reply_to: Address,
        message: Message,
        pages: Vec<PageAsk>,
        now: u64,
        held: usize,
    ) -> Taken {
        let reader = match &message {
            Message::PreRead { reply_to, .. } | Message::Read { reply_to, .. } => *reply_to,
            _ => return Taken::Drop,
        };
        if pages.len() > READ_BATCH {
            return Taken::Drop;
        }
        let new_reader = !self.readers.contains_key(&reader);
        let full = !self.reading.is_empty() && self.reading.len() + pages.len() > held;
        if full || (new_reader && self.readers.len() >= held) {
            return Taken::Busy(pages);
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
        Taken::Step(message)
    }

    /// Each read that waits, with the handle that waits for it.
    pub(crate) fn waiting(&self) -> impl Iterator<Item = (Address, Wanted)> {
        let reading = self.reading.values();
        reading.map(|reading| (reading.reply_to.clone(), Wanted::Call(reading.page.ctx)))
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
/// `read`, its learned log from `ask.from` (`read_log_with` of the core). Old
/// records come from `storage`. The page
/// carries at most the write limits, so it fits the frame that a write
/// fits. A lone record above the byte limit cannot exist: every record came
/// in a write inside the limits.
///
/// # Errors
///
/// The storage did not read an old record.
pub(crate) async fn page(
    tunables: &Tunables,
    ask: PageAsk,
    storage: &mut impl LearnedStorage,
    read: impl Fn(&Records, usize, usize) -> LogRead,
) -> io::Result<ClientAnswer> {
    let max = ask.max.min(tunables.write_records);
    let bytes = tunables.write_bytes;
    let budget = u64::try_from(bytes).unwrap_or(u64::MAX);
    let mut recalled = Records::new();
    let found = loop {
        let found = read(&recalled, max, bytes);
        let LogRead::OnDisk(slots) = &found else {
            break found;
        };
        probe!(reachable, "paros-journal: a page needs records on disk");
        let old = storage.recall(slots, budget).await?;
        // An answer with no record would ask for the same slots for ever.
        if old.is_empty() {
            break found;
        }
        recalled.extend(old);
    };
    Ok(match found {
        LogRead::Page(page) => ClientAnswer::Records {
            from: ask.from,
            records: page.records,
            view: page.state,
        },
        LogRead::Truncated(view) => ClientAnswer::Truncated(view),
        LogRead::OnDisk(_) | LogRead::NotHeld => ClientAnswer::NotServed,
    })
}

#[cfg(test)]
mod tests {
    use paros_consensus::contract::message::ReadAt;
    use paros_consensus::journal::Seq;

    use super::*;

    fn read(reader: u64, ctxs: &[u64]) -> (Message, Vec<PageAsk>) {
        let message = Message::Read {
            reply_to: ReaderId(reader),
            ctxs: ctxs.to_vec(),
            at: ReadAt::AtLeast(None),
        };
        let pages = ctxs
            .iter()
            .map(|ctx| PageAsk {
                ctx: *ctx,
                from: Seq(0),
                max: 1,
            })
            .collect();
        (message, pages)
    }

    fn take(reads: &mut Reads, reader: u64, ctxs: &[u64], held: usize) -> Taken {
        let (message, pages) = read(reader, ctxs);
        reads.take(Address::from("handle"), message, pages, 0, held)
    }

    #[test]
    fn a_learner_past_its_read_bound_answers_busy() {
        let mut reads = Reads::default();
        // A learner that holds no read takes one `Read` whole, past the bound.
        assert!(matches!(take(&mut reads, 1, &[1, 2, 3], 2), Taken::Step(_)));
        // It holds three reads now: a fourth is past the bound of two.
        let Taken::Busy(pages) = take(&mut reads, 1, &[4], 2) else {
            panic!("a read past the bound is busy");
        };
        assert_eq!(pages.len(), 1);
        assert_eq!(pages[0].ctx, 4);
        // Once it served them, it takes a read again.
        for ctx in 1..=3 {
            assert!(reads.served((ReaderId(1), ctx)).is_some());
        }
        assert!(matches!(take(&mut reads, 1, &[5], 2), Taken::Step(_)));
    }

    #[test]
    fn a_learner_at_its_reader_bound_refuses_a_new_reader() {
        let mut reads = Reads::default();
        assert!(matches!(take(&mut reads, 1, &[1], 2), Taken::Step(_)));
        assert!(reads.served((ReaderId(1), 1)).is_some());
        assert!(matches!(take(&mut reads, 2, &[2], 2), Taken::Step(_)));
        assert!(reads.served((ReaderId(2), 2)).is_some());
        // Two readers known: a third one is busy, a known one is not.
        assert!(matches!(take(&mut reads, 3, &[3], 2), Taken::Busy(_)));
        assert!(matches!(take(&mut reads, 1, &[4], 2), Taken::Step(_)));
    }

    #[test]
    fn a_read_of_too_many_pages_is_dropped() {
        let mut reads = Reads::default();
        let ctxs: Vec<u64> = (0..=READ_BATCH as u64).collect();
        assert!(matches!(take(&mut reads, 1, &ctxs, 4096), Taken::Drop));
    }
}
