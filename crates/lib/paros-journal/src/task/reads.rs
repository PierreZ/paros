//! The reads that a learner holds for the readers of the handles: a node
//! (its colocated replica) or a replica of the tier. A `Read` names the
//! page that each of its reads asks for; the learner holds the page and the
//! address of the reader for one read window at most. Once the core serves the
//! read, the learner answers with the page of its log: at once when memory holds
//! the page, else when its turn to use the disk comes.

use std::collections::{BTreeMap, VecDeque};
use std::io;

use paros_consensus::Message;
use paros_consensus::contract::limits::READ_BATCH;
use paros_consensus::journal::Seq;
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

/// A page to read from the disk, and the reads that it answers. One page answers
/// them all: the learner reached the linearizable point of each one before it
/// reads the page.
pub(crate) struct Due {
    pub(crate) from: Seq,
    pub(crate) max: usize,
    /// The address and the token of each read.
    pub(crate) to: Vec<(Address, u64)>,
}

impl Due {
    /// What the handles of these reads wait for. The reads of a page wait in no
    /// [`Reads`] any more.
    pub(crate) fn wanted(&self) -> impl Iterator<Item = (Address, Wanted)> {
        let to = self.to.iter();
        to.map(|(reply_to, ctx)| (reply_to.clone(), Wanted::Call(*ctx)))
    }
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
    /// Each read that has no answer yet, by reader and token.
    reading: BTreeMap<(ReaderId, u64), Reading>,
    /// The reads that the core served and whose page needs the disk
    /// ([`Reads::next_page`]), oldest first. One that is not in `reading` waits no
    /// more.
    on_disk: VecDeque<(ReaderId, u64)>,
}

impl Reads {
    /// How many reads wait, for the core or for the disk.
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

    /// The core served `read`: where its answer goes, and the answer, when
    /// `in_memory` gives the page that starts at a record and has at most a number
    /// of them. A read whose page needs the disk waits for [`Self::next_page`].
    pub(crate) fn serve(
        &mut self,
        read: (ReaderId, u64),
        in_memory: impl FnOnce(Seq, usize) -> Option<ClientAnswer>,
    ) -> Option<(Address, ClientAnswer)> {
        let ask = self.reading.get(&read)?.page;
        let Some(answer) = in_memory(ask.from, ask.max) else {
            self.on_disk.push_back(read);
            return None;
        };
        let reading = self.reading.remove(&read)?;
        Some((reading.reply_to, answer))
    }

    /// The next page to read from the disk, for the read that waits longest and
    /// for each other one that waits for the same page. `None` when no read waits
    /// for the disk.
    pub(crate) fn next_page(&mut self) -> Option<Due> {
        let mut due: Option<Due> = None;
        self.on_disk.retain(|read| {
            let Some(reading) = self.reading.get(read) else {
                return false;
            };
            let ask = reading.page;
            let due = due.get_or_insert(Due {
                from: ask.from,
                max: ask.max,
                to: Vec::new(),
            });
            if (due.from, due.max) != (ask.from, ask.max) {
                return true;
            }
            due.to.push((reading.reply_to.clone(), ask.ctx));
            self.reading.remove(read);
            false
        });
        due
    }

    /// Whether a read may wait for the disk ([`Self::next_page`]).
    pub(crate) fn has_page(&self) -> bool {
        !self.on_disk.is_empty()
    }

    /// Forgets the reads, also those that wait for the disk, and the readers
    /// older than `window` ticks at tick `now`: the core holds a read for one
    /// read window.
    pub(crate) fn expire(&mut self, now: u64, window: u64) {
        let held = |since: u64| now.saturating_sub(since) <= window;
        self.reading.retain(|_, reading| held(reading.since));
        self.readers.retain(|_, (_, since)| held(*since));
    }
}

/// The page of at most `max` records from `from`, a read whose linearizable point
/// the learner reached, when memory holds it. `read` reads its learned log from
/// `from` (`read_log_with` of the core). The page carries at most the write
/// limits, so it fits the frame that a write fits. A lone record above the byte
/// limit cannot exist: every record came in a write inside the limits.
pub(crate) fn page_in_memory(
    tunables: &Tunables,
    (from, max): (Seq, usize),
    read: impl Fn(&Records, usize, usize) -> LogRead,
) -> Option<ClientAnswer> {
    let max = max.min(tunables.write_records);
    match read(&Records::new(), max, tunables.write_bytes) {
        LogRead::OnDisk(_) => None,
        found => Some(answer_of(from, found)),
    }
}

/// The page of `due` as [`page_in_memory`], with the old records that it needs
/// from `storage`.
///
/// # Errors
///
/// The storage did not read an old record.
pub(crate) async fn page(
    tunables: &Tunables,
    due: &Due,
    storage: &mut impl LearnedStorage,
    read: impl Fn(&Records, usize, usize) -> LogRead,
) -> io::Result<ClientAnswer> {
    let max = due.max.min(tunables.write_records);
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
    Ok(answer_of(due.from, found))
}

/// The answer to a read from `from` that found `found`.
fn answer_of(from: Seq, found: LogRead) -> ClientAnswer {
    match found {
        LogRead::Page(page) => ClientAnswer::Records {
            from,
            records: page.records,
            view: page.state,
        },
        LogRead::Truncated(view) => ClientAnswer::Truncated(view),
        LogRead::OnDisk(_) | LogRead::NotHeld => ClientAnswer::NotServed,
    }
}

#[cfg(test)]
mod tests {
    use std::future::ready;
    use std::pin::pin;
    use std::task::{Context, Poll, Waker};

    use paros_consensus::contract::message::ReadAt;
    use paros_consensus::journal::Command;
    use paros_consensus::{Ballot, Slot, WriteOp};

    use super::*;
    use crate::ports::{DiskProgress, Scrub, Storage};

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

    /// A store that notes the slots of each recall.
    struct Asked(Vec<Vec<Slot>>);

    impl Storage for Asked {
        type Image = ();
        type Write = WriteOp;

        fn load(&mut self) -> impl Future<Output = io::Result<()>> {
            ready(Ok(()))
        }

        fn persist(&mut self, _writes: &[WriteOp]) -> impl Future<Output = io::Result<()>> {
            ready(Ok(()))
        }

        fn scrub(&mut self, _soon: bool) -> impl Future<Output = io::Result<Scrub>> {
            ready(Ok(Scrub::UNCHECKED))
        }
    }

    impl LearnedStorage for Asked {
        fn progress(&self) -> DiskProgress {
            DiskProgress::default()
        }

        fn keep_recent(&mut self, _bytes: u64) {}

        fn recall(
            &mut self,
            slots: &[Slot],
            _max_bytes: u64,
        ) -> impl Future<Output = io::Result<Records>> {
            self.0.push(slots.to_vec());
            let noop = |slot: &Slot| (*slot, (Ballot::zero(), Command::Noop));
            ready(Ok(slots.iter().map(noop).collect()))
        }
    }

    /// A page asks for all its old records at once: on a disk that is slow on
    /// each call, one recall for each record takes seconds.
    #[test]
    fn a_page_asks_its_store_once() {
        let slots: Vec<Slot> = (0..100).map(Slot).collect();
        let mut store = Asked(Vec::new());
        let due = Due {
            from: Seq(0),
            max: 100,
            to: Vec::new(),
        };
        let read = |recalled: &Records, _: usize, _: usize| {
            let left: Vec<Slot> = slots
                .iter()
                .copied()
                .filter(|slot| !recalled.contains_key(slot))
                .collect();
            if left.is_empty() {
                LogRead::NotHeld
            } else {
                LogRead::OnDisk(left)
            }
        };
        {
            let page = pin!(page(&Tunables::DEFAULT, &due, &mut store, read));
            let mut context = Context::from_waker(Waker::noop());
            assert!(matches!(page.poll(&mut context), Poll::Ready(Ok(_))));
        }
        assert_eq!(store.0, [slots]);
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
            answer(&mut reads, 1, ctx);
        }
        assert!(matches!(take(&mut reads, 1, &[5], 2), Taken::Step(_)));
    }

    #[test]
    fn a_learner_at_its_reader_bound_refuses_a_new_reader() {
        let mut reads = Reads::default();
        assert!(matches!(take(&mut reads, 1, &[1], 2), Taken::Step(_)));
        answer(&mut reads, 1, 1);
        assert!(matches!(take(&mut reads, 2, &[2], 2), Taken::Step(_)));
        answer(&mut reads, 2, 2);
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

    /// Takes one read of `reader` for the page at `from`, at tick `now`.
    fn ask(reads: &mut Reads, reader: u64, from: u64, now: u64) {
        let (message, mut pages) = read(reader, &[reader]);
        pages[0].from = Seq(from);
        let address = Address::from(format!("handle-{reader}").as_str());
        let taken = reads.take(address, message, pages, now, 4096);
        assert!(matches!(taken, Taken::Step(_)));
    }

    /// The core serves the read `ctx` of `reader`, whose page memory holds.
    fn answer(reads: &mut Reads, reader: u64, ctx: u64) {
        let page = |_, _| Some(ClientAnswer::NotServed);
        assert!(reads.serve((ReaderId(reader), ctx), page).is_some());
    }

    /// The core serves the read of `reader`, whose page is on the disk.
    fn wait(reads: &mut Reads, reader: u64) {
        let answer = reads.serve((ReaderId(reader), reader), |_, _| None);
        assert!(answer.is_none());
    }

    /// The first record of the next page, and the tokens that it answers.
    fn next(reads: &mut Reads) -> Option<(u64, Vec<u64>)> {
        let due = reads.next_page()?;
        Some((due.from.0, due.to.iter().map(|(_, ctx)| *ctx).collect()))
    }

    #[test]
    fn served_reads_of_the_same_page_share_one_answer() {
        let mut reads = Reads::default();
        for (reader, from) in [(1, 7), (2, 9), (3, 7), (4, 7)] {
            ask(&mut reads, reader, from, 0);
        }
        // The core did not serve the read of reader 4 yet: its page waits.
        for reader in 1..=3 {
            wait(&mut reads, reader);
        }
        assert_eq!(next(&mut reads), Some((7, vec![1, 3])));
        assert!(reads.has_page());
        assert_eq!(next(&mut reads), Some((9, vec![2])));
        assert!(!reads.has_page());
        assert_eq!(next(&mut reads), None);
        assert_eq!(reads.held(), 1);
        wait(&mut reads, 4);
        assert_eq!(next(&mut reads), Some((7, vec![4])));
    }

    /// The learner tells the handle of each read that waits that the links still
    /// move, also when the read waits for the disk.
    #[test]
    fn a_read_that_waits_for_the_disk_still_waits() {
        let waiting = |reads: &Reads| -> Vec<u64> {
            let token = |(_, wanted)| match wanted {
                Wanted::Call(ctx) => ctx,
                Wanted::Request(..) | Wanted::Round(_) | Wanted::Basis => {
                    panic!("a read is a call")
                }
            };
            reads.waiting().map(token).collect()
        };
        let mut reads = Reads::default();
        for (reader, from) in [(1, 7), (2, 9), (3, 11)] {
            ask(&mut reads, reader, from, 0);
        }
        wait(&mut reads, 1);
        wait(&mut reads, 2);
        assert_eq!(waiting(&reads), [1, 2, 3]);
        assert_eq!(next(&mut reads), Some((7, vec![1])));
        assert_eq!(waiting(&reads), [2, 3]);
    }

    #[test]
    fn a_served_read_older_than_the_window_gets_no_page() {
        let mut reads = Reads::default();
        ask(&mut reads, 1, 7, 0);
        ask(&mut reads, 2, 9, 5);
        wait(&mut reads, 1);
        wait(&mut reads, 2);
        reads.expire(6, 5);
        assert_eq!(next(&mut reads), Some((9, vec![2])));
        assert_eq!(next(&mut reads), None);
    }
}
