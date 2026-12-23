//! The clients of a created journal. They write one hash chain, the workload
//! of journal-sim, through [`Journal`]: the client that a user of a cell has.
//!
//! One to three clients share each journal, so they take the place of the
//! writer from each other. A client makes random moves, and each seed turns
//! some of them on:
//!
//! - it takes the place, reads the last block, and writes the next blocks of
//!   the chain ([`Block`]), one to four at a time;
//! - it leaves in the middle of a write, as a program that dies, and a new one
//!   takes its place;
//! - it reads a random range;
//! - it truncates below the last block.
//!
//! The judge **chain** holds the journal and the client to these rules, beside
//! the ones of the [`Ledger`]:
//!
//! - each block of a read carries its position and links to the block before
//!   it, so a hole, a swap or a block of an old writer shows;
//! - a write that ended with [`JournalError::Deposed`] is not in the journal,
//!   and never will be;
//! - after a client took the place, a read tells for good whether a write from
//!   before it is there: all its blocks, or none and never.

use std::pin::pin;
use std::time::Duration;

use futures::future::{self, Either};
use journal_sim::operation::{Block, Digest};
use moonpool_sim::{
    RandomProvider, SimContext, SimProviders, SimulationResult, TimeProvider, in_chaos,
};
use paros_client::{Client, ClientError, Journal, JournalError, Patience, Seq, TenantName, Value};
use paros_journal::handle::CallError;

use crate::creator::journal_name;
use crate::failed;
use crate::ledger::{Doubt, Ledger};
use crate::planted::Break;
use crate::record::Record;

/// The most clients of one journal.
const CLIENTS: usize = 3;

/// The most blocks of one write.
const BLOCKS: u64 = 4;

/// The most records of one read of a range.
const RANGE: u64 = 16;

/// The end of the chain, where the next block goes.
#[derive(Clone, Copy, Debug)]
struct Tail {
    next: Seq,
    /// The digest of the chain up to there.
    digest: Digest,
}

/// The moves that a client makes beside its writes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Move {
    Write,
    /// A write that the client does not wait for: the program ends.
    Leave,
    Read,
    Truncate,
    TakeOver,
}

/// How a call of the client ended, when it did no harm.
type Ended<T> = SimulationResult<Option<T>>;

/// What the clients of one journal share.
#[derive(Clone)]
pub(crate) struct Chain {
    ctx: SimContext,
    record: Record,
    ledger: Ledger,
    tenant: TenantName,
    planted: Option<Break>,
}

/// One client, with the journal open.
pub(crate) struct Writer<'a> {
    chain: Chain,
    journal: Journal<'a, SimProviders>,
    /// Known while the client has the place, as far as it knows.
    tail: Option<Tail>,
    /// The digest after the last block that this client wrote, for a planted
    /// break.
    wrote: Option<Digest>,
}

impl Chain {
    pub(crate) fn new(
        ctx: &SimContext,
        ledger: Ledger,
        tenant: TenantName,
        planted: Option<Break>,
    ) -> Self {
        Self {
            ctx: ctx.clone(),
            record: Record::of(ctx),
            ledger,
            tenant,
            planted,
        }
    }

    /// Runs the clients of the journal until `end`.
    pub(crate) async fn work(
        &self,
        client: &Client<SimProviders>,
        end: Duration,
    ) -> SimulationResult<()> {
        let clients = self.ctx.random().random_range(1..CLIENTS + 1);
        let ways = [Move::Leave, Move::Read, Move::Truncate, Move::TakeOver];
        let on = ways.into_iter();
        let mut moves: Vec<Move> = on.filter(|_| self.ctx.random().random_bool(0.6)).collect();
        moves.extend([Move::Write; 4]);
        let moves = &moves;
        let machines = client.calls().machines();
        let runs = (0..clients).map(|_| async move {
            // Half of the clients make each call one time only, so more of
            // their writes end with no answer.
            let mut patience = Patience::DEFAULT;
            if self.ctx.random().random_bool(0.5) {
                patience.total = Duration::ZERO;
            }
            let client = &client.reaching(machines.to_vec(), patience);
            while self.ctx.time().now() < end {
                // A client that left comes back as a new one.
                let life =
                    self.on_journal(client, async |mut writer| writer.live(moves, clients).await);
                self.until(end, life).await?;
            }
            Ok(())
        });
        future::try_join_all(runs).await.map(|_| ())
    }

    /// Waits for `work`, until `end` at most: a program that is stopped in the
    /// middle of a call.
    async fn until<T>(
        &self,
        end: Duration,
        work: impl Future<Output = SimulationResult<T>>,
    ) -> Ended<T> {
        let left = end.saturating_sub(self.ctx.time().now());
        match future::select(pin!(work), pin!(self.ctx.time().sleep(left))).await {
            Either::Left((ended, _)) => ended.map(Some),
            Either::Right((slept, _)) => slept.map(|()| None).map_err(failed),
        }
    }

    /// Opens the journal by its name, and runs `work` on it. `None` when no
    /// machine opened it now.
    pub(crate) async fn on_journal<T>(
        &self,
        client: &Client<SimProviders>,
        work: impl AsyncFnOnce(Writer<'_>) -> SimulationResult<T>,
    ) -> Ended<T> {
        let of = client.tenant(self.tenant.clone());
        let (journal, receiving) = match of.journal(&journal_name()).await {
            Ok(opened) => opened,
            Err(ClientError::NoAnswer | ClientError::NotReady) => return Ok(None),
            Err(error) => return Err(failed(format!("chain: open: {error}"))),
        };
        let writer = Writer {
            chain: self.clone(),
            journal,
            tail: None,
            wrote: None,
        };
        match future::select(pin!(work(writer)), pin!(receiving.run())).await {
            Either::Left((ended, _)) => ended.map(Some),
            Either::Right((error, _)) => Err(failed(error)),
        }
    }

    /// The planted break: every write with no answer counts as written.
    fn trusts_silence(&self) -> SimulationResult<()> {
        if self.breaks(Break::ChainTrustsSilence) {
            for doubt in self.ledger.doubts() {
                self.ledger.took(&doubt).map_err(failed)?;
            }
        }
        Ok(())
    }

    fn breaks(&self, planted: Break) -> bool {
        self.planted == Some(planted)
    }
}

impl Writer<'_> {
    /// Makes random moves of `moves` until this client leaves.
    async fn live(&mut self, moves: &[Move], clients: usize) -> SimulationResult<()> {
        let random = self.chain.ctx.random().clone();
        loop {
            // The clients together write as often as one writer.
            let pause = self.chain.record.between_writes() * u32::try_from(clients).unwrap_or(1);
            let pause = pause.mul_f64(random.random_ratio());
            self.chain.ctx.time().sleep(pause).await.map_err(failed)?;
            match moves[random.random_range(0..moves.len())] {
                Move::Write => self.write().await?,
                Move::Leave => {
                    let soon = self.chain.ctx.time().now()
                        + Duration::from_millis(100).mul_f64(random.random_ratio());
                    let chain = self.chain.clone();
                    if chain.until(soon, self.write()).await?.is_none() {
                        chain.record.count("chain: a client left in a write");
                        chain.trusts_silence()?;
                        return Ok(());
                    }
                }
                Move::Read => self.read().await?,
                Move::Truncate => self.truncate().await?,
                Move::TakeOver => {
                    self.take_over().await?;
                }
            }
        }
    }

    /// Writes one block more, before `end`. `false` when it did not.
    pub(crate) async fn write_one(&mut self, end: Duration) -> SimulationResult<bool> {
        let chain = self.chain.clone();
        let one = async {
            loop {
                if let Some(tail) = self.lead().await?
                    && self.append(tail, 1).await?
                {
                    return Ok(());
                }
            }
        };
        Ok(chain.until(end, one).await?.is_some())
    }

    /// The end of the chain. The client takes the place if it does not have it.
    async fn lead(&mut self) -> Ended<Tail> {
        match self.tail {
            Some(tail) => Ok(Some(tail)),
            None => self.take_over().await,
        }
    }

    async fn write(&mut self) -> SimulationResult<()> {
        let count = self.chain.ctx.random().random_range(1..BLOCKS + 1);
        if let Some(tail) = self.lead().await? {
            self.append(tail, count).await?;
        }
        Ok(())
    }

    /// Takes the place of the writer, ends every doubt from before, and reads
    /// the end of the chain. `None` when the journal did not answer in time, or
    /// another client took the place since.
    async fn take_over(&mut self) -> Ended<Tail> {
        self.tail = None;
        // The writes that nobody knows the end of. None of them can land after
        // the next call returns.
        let doubts = self.chain.ledger.doubts();
        let view = match self.journal.take_over().await {
            Err(JournalError::Busy) => {
                self.chain.record.count("chain: the place was busy");
                return Ok(None);
            }
            ended => match known("take the place", ended)? {
                Some(view) => view,
                None => return Ok(None),
            },
        };
        self.chain.record.count("chain: a client took the place");
        for doubt in doubts {
            if !self.ends(&doubt).await? {
                return Ok(None);
            }
        }
        let next = view.next_seq;
        if let Some(digest) = self.wrote
            && self.chain.breaks(Break::ChainKeepsItsEnd)
        {
            // The planted break: it links to the last block that it wrote.
            self.tail = Some(Tail { next, digest });
            return Ok(self.tail);
        }
        let digest = if next == Seq(0) {
            Digest::EMPTY
        } else {
            let last = self.journal.read(Seq(next.0 - 1), next).await;
            let last = match last {
                // Another client took the place, wrote and truncated.
                Err(JournalError::Trimmed(first)) => {
                    self.trimmed(Seq(next.0 - 1), first)?;
                    return Ok(None);
                }
                last => match known("read the last block", last)? {
                    Some(last) => last,
                    None => return Ok(None),
                },
            };
            let last = last.first().map(Value::as_bytes);
            let last = last.and_then(Block::from_bytes);
            let last = last.ok_or_else(|| failed(format!("chain: no block before {next:?}")))?;
            last.digest()
        };
        self.tail = Some(Tail { next, digest });
        Ok(self.tail)
    }

    /// Reads whether the write of `doubt` is there, which is now true for ever.
    /// `false` when the journal did not answer in time.
    async fn ends(&mut self, doubt: &Doubt) -> SimulationResult<bool> {
        let Self { chain, journal, .. } = self;
        let to = Seq(doubt.at + doubt.records.len() as u64);
        let found = match journal.read(Seq(doubt.at), to).await {
            // Whether it was there is lost.
            Err(JournalError::Trimmed(first)) => {
                self.trimmed(Seq(doubt.at), first)?;
                self.chain.ledger.ends(doubt);
                return Ok(true);
            }
            found => match known("read a write in doubt", found)? {
                Some(found) => found,
                None => return Ok(false),
            },
        };
        let is_there =
            found.first().map(Value::as_bytes) == doubt.records.first().map(Vec::as_slice);
        if is_there {
            let found: Vec<&[u8]> = found.iter().map(Value::as_bytes).collect();
            if found != doubt.records {
                return Err(failed(format!("chain: a part of {doubt:?} is there")));
            }
            chain.ledger.took(doubt).map_err(failed)?;
            chain
                .record
                .count("chain: a write with no answer was there");
        } else {
            chain.ledger.never(doubt);
            chain
                .record
                .count("chain: a write with no answer was not there");
        }
        Ok(true)
    }

    /// Writes `count` blocks at `tail`. `false` when they are not there, or
    /// nobody knows.
    async fn append(&mut self, tail: Tail, count: u64) -> SimulationResult<bool> {
        let chain = &self.chain;
        let mut digest = tail.digest;
        let blocks = (1..=count).map(|n| {
            let block = Block {
                n: tail.next.0 + n,
                prev: digest,
                nonce: chain.ctx.random().random(),
                pad: 0,
            };
            digest = block.digest();
            block.to_bytes()
        });
        let records: Vec<Vec<u8>> = blocks.collect();
        let values = records.iter().cloned().map(Value::from).collect();
        // It is in doubt from here on: this future can be dropped.
        let doubt = chain.ledger.sends_at(tail.next.0, records);
        self.tail = None;
        match self.journal.write(values).await {
            Ok(at) if at == tail.next => {
                chain.ledger.took(&doubt).map_err(failed)?;
                chain.record.count(if in_chaos() {
                    "chain: write while the faults run"
                } else {
                    "chain: write with no fault"
                });
                self.wrote = Some(digest);
                self.tail = Some(Tail {
                    next: Seq(at.0 + count),
                    digest,
                });
                Ok(true)
            }
            Ok(at) => Err(failed(format!("chain: {doubt:?} landed at {at:?}"))),
            Err(JournalError::Deposed) => {
                chain.ledger.never(&doubt);
                chain.record.count("chain: a client lost its place");
                Ok(false)
            }
            Err(JournalError::Trimmed(first)) => {
                self.trimmed(tail.next, first)?;
                Ok(false)
            }
            ended => {
                known("write", ended)?;
                chain.record.count("chain: a write got no answer");
                chain.trusts_silence()?;
                Ok(false)
            }
        }
    }

    /// Reads a random range.
    async fn read(&mut self) -> SimulationResult<()> {
        let chain = self.chain.clone();
        let before = chain.ledger.acknowledged();
        let view = self.journal.view().await;
        let Some(view) = known("look", view)? else {
            return Ok(());
        };
        let random = chain.ctx.random();
        let from = Seq(random.random_range(view.first_seq.0..view.next_seq.0 + 1));
        let to = Seq(from.0 + random.random_range(1..RANGE + 1));
        let read = match self.journal.read(from, to).await {
            Err(JournalError::Trimmed(first)) => return self.trimmed(from, first),
            read => read,
        };
        let Some(read) = known("read a range", read)? else {
            return Ok(());
        };
        let read: Vec<Vec<u8>> = read.iter().map(|one| one.as_bytes().to_vec()).collect();
        let judged = chain.ledger.judge_range(&before, from.0..to.0, &read);
        judged.map_err(failed)?;
        judge(from.0, &read).map_err(failed)?;
        chain.record.count("chain: range read");
        Ok(())
    }

    /// Lets some blocks go, and never the last one: the next writer reads it.
    async fn truncate(&mut self) -> SimulationResult<()> {
        let Some(tail) = self.lead().await? else {
            return Ok(());
        };
        if tail.next < Seq(2) {
            return Ok(());
        }
        let chain = &self.chain;
        let up_to = Seq(chain.ctx.random().random_range(1..tail.next.0));
        let me = self.journal.writer().expect("a client with a tail writes");
        chain.ledger.truncates(up_to.0);
        let ended = self.journal.handle().truncate(me, up_to, tail.next).await;
        match ended {
            Ok(view) if view.first_seq >= up_to => chain.record.count("chain: truncate"),
            Err(CallError::TruncateRefused(view)) if view.leader != Some(me) => self.tail = None,
            Err(CallError::Unknown) => {}
            ended => return Err(failed(format!("chain: truncate to {up_to:?}: {ended:?}"))),
        }
        Ok(())
    }

    /// The journal says that it starts at `first`, above `from`.
    fn trimmed(&self, from: Seq, first: Seq) -> SimulationResult<()> {
        let most = self.chain.ledger.truncated();
        if first <= from || first.0 > most {
            let why = format!("chain: {from:?} is gone, below {first:?}, truncated to {most}");
            return Err(failed(why));
        }
        self.chain.record.count("chain: a range was gone");
        Ok(())
    }
}

/// The answer of a call, or `None` when nobody answered in time. Every other
/// end of `what` breaks the contract of [`Journal`].
fn known<T>(what: &str, ended: Result<T, JournalError>) -> Ended<T> {
    match ended {
        Ok(answer) => Ok(Some(answer)),
        Err(
            JournalError::NoAnswer
            | JournalError::Open(ClientError::NoAnswer | ClientError::NotReady),
        ) => Ok(None),
        Err(error) => Err(failed(format!("chain: {what}: {error}"))),
    }
}

/// Judges the records that a read gave from the position `first`: one chain.
///
/// # Errors
///
/// The block that breaks it.
pub(crate) fn judge(first: u64, read: &[Vec<u8>]) -> Result<(), String> {
    let mut before = (first == 0).then_some(Digest::EMPTY);
    for (at, record) in (first..).zip(read) {
        let block = Block::from_bytes(record).ok_or_else(|| format!("chain: no block at {at}"))?;
        if block.n != at + 1 {
            return Err(format!("chain: position {at} holds {block:?}"));
        }
        if before.is_some_and(|digest| digest != block.prev) {
            return Err(format!(
                "chain: the block at {at} does not link to the one before it"
            ));
        }
        before = Some(block.digest());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_hole_a_swap_and_another_chain_are_red() {
        let mut digest = Digest::EMPTY;
        let blocks = (1..=4).map(|n| {
            let block = Block {
                n,
                prev: digest,
                nonce: n * 7,
                pad: 0,
            };
            digest = block.digest();
            block
        });
        let blocks: Vec<Block> = blocks.collect();
        let bytes: Vec<Vec<u8>> = blocks.iter().map(|block| block.to_bytes()).collect();
        assert_eq!(judge(0, &bytes), Ok(()));
        assert_eq!(judge(2, &bytes[2..]), Ok(()));
        assert_eq!(judge(4, &[]), Ok(()));

        let hole = [bytes[0].clone(), bytes[2].clone()];
        let swap = [bytes[1].clone(), bytes[0].clone()];
        let fork = Block {
            nonce: 1,
            ..blocks[1]
        };
        let fork = [bytes[0].clone(), fork.to_bytes(), bytes[2].clone()];
        for wrong in [&hole[..], &swap, &fork, &[b"record".to_vec()]] {
            assert!(judge(0, wrong).is_err(), "{wrong:?}");
        }
    }
}
