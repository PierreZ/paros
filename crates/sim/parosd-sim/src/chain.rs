//! The clients of a created journal, through [`Journal`]: the client that a user of
//! a cell has. The seed draws one of two ways for each journal: they write one hash
//! chain, the workload of journal-sim, or they append beside each other (the module
//! `open`).
//!
//! One to three clients share the chain, so they take the place of the
//! writer from each other, until the last fault. A client makes random moves, and
//! each journal turns some of them on:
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
//! - a client loses its place only when another one tries to take it, at the same
//!   time or later ([`Place`]);
//! - after a client took the place, a read tells for good whether a write from
//!   before it is there: all its blocks, or none and never.

mod open;

use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::future::{self, Either};
use journal_sim::operation::{Block, Digest};
use moonpool_sim::{
    RandomProvider, SimContext, SimProviders, SimulationResult, TimeProvider, in_chaos,
};
use paros_client::{
    Client, ClientError, Journal, JournalError, LeaderUuid, NamespacePath, Patience, Seq, Value,
};
use paros_consensus::journal::JournalId;
use paros_journal::handle::CallError;

use crate::creator::journal_name;
use crate::failed;
use crate::ledger::{Doubt, Ledger, Place};
use crate::planted::Break;
use crate::program::seen;
use crate::record::Record;

/// The most clients of one journal.
const CLIENTS: usize = 3;

/// The most blocks of one write.
const BLOCKS: u64 = 4;

/// The most records of one read of a range.
const RANGE: u64 = 16;

/// The most time that a client which leaves waits for its write. A write with
/// no fault takes a few milliseconds, so many of these clients leave before the
/// answer.
const LEAVES_IN: Duration = Duration::from_millis(100);

/// The end of the chain, where the next block goes.
#[derive(Clone, Copy, Debug)]
struct Tail {
    next: Seq,
    /// The digest of the chain up to there.
    digest: Digest,
}

/// The moves that a client makes.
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
    journal: JournalId,
    ledger: Ledger,
    path: NamespacePath,
    planted: Option<Break>,
    /// What the clients of an open journal share.
    open: Arc<Mutex<open::Shared>>,
}

/// One client, with the journal open.
pub(crate) struct Writer<'a> {
    chain: Chain,
    /// The program that opened the journal.
    client: &'a Client<SimProviders>,
    journal: Journal<'a, SimProviders>,
    /// Known while the client has the place, as far as it knows.
    tail: Option<Tail>,
    /// The place of the writer that this client took last.
    place: Option<Place>,
    /// The last write that it sent, until it knows the end.
    sent: Option<Doubt>,
    /// The digest after the last block that this client wrote, for a planted
    /// break.
    wrote: Option<Digest>,
    /// The claim that this client made last, in a journal that everyone writes.
    claimed: Option<LeaderUuid>,
}

impl Chain {
    /// The one proxy leader of the journal that runs now, when the other ones do not.
    pub(crate) fn one_proxy_leader(&self) -> Option<usize> {
        let left = self
            .record
            .with_one_proxy_leader(&self.record.reigns().cell()?);
        let mut left = left
            .into_iter()
            .filter(|(journal, _)| *journal == self.journal);
        left.next().map(|(_, index)| index)
    }

    /// A write landed. When it was sent, `had_one` was [`Self::one_proxy_leader`].
    fn landed(&self, had_one: Option<usize>) {
        if had_one.is_some() && had_one == self.one_proxy_leader() {
            self.record.count("journal went on with one proxy leader");
        }
    }

    /// The journal says that it starts at `first`, above `from`.
    fn trimmed(&self, from: Seq, first: Seq) -> SimulationResult<()> {
        let most = self.ledger.truncated();
        if first <= from || first.0 > most {
            let why = format!("chain: {from:?} is gone, below {first:?}, truncated to {most}");
            return Err(failed(why));
        }
        self.record.count("chain: a range was gone");
        Ok(())
    }

    pub(crate) fn new(
        ctx: &SimContext,
        journal: JournalId,
        path: NamespacePath,
        planted: Option<Break>,
    ) -> Self {
        let record = Record::of(ctx);
        Self {
            ctx: ctx.clone(),
            ledger: record.ledger(journal),
            record,
            journal,
            path,
            planted,
            open: Arc::default(),
        }
    }

    /// Runs the clients of the journal until `end`. Until the last fault they take
    /// the place of the writer from each other. Rivals that never stop can keep a
    /// journal from every write, and [`Journal`] leaves it to the program to stop.
    /// So after the last fault one client goes on alone, with all of its moves.
    pub(crate) async fn work(
        &self,
        client: &Client<SimProviders>,
        end: Duration,
    ) -> SimulationResult<()> {
        let is_open = self.is_open();
        // One client alone appends beside nobody.
        let fewest = if is_open { 2 } else { 1 };
        let clients = self.ctx.random().random_range(fewest..CLIENTS + 1);
        let ways = [Move::Leave, Move::Read, Move::Truncate, Move::TakeOver];
        let on = ways.into_iter();
        let mut moves: Vec<Move> = on.filter(|_| self.ctx.random().random_bool(0.6)).collect();
        moves.extend([Move::Write; 4]);
        let moves = &moves;
        let open = &self.open_moves();
        let runs = (0..clients).map(|number| async move {
            let is_rival = number > 0;
            // About half of the clients have no patience, so more of their
            // writes end with no answer.
            let client = if self.ctx.random().random_bool(0.5) {
                &without_patience(client)
            } else {
                client
            };
            while self.ctx.time().now() < end && !(is_rival && self.record.is_over()) {
                // A client that left comes back as a new one.
                let life = self.on_journal(client, async |mut writer| {
                    if is_open {
                        Box::pin(writer.live_open(open, clients, is_rival)).await
                    } else {
                        writer.live(moves, clients, is_rival).await
                    }
                });
                Box::pin(self.until(end, life)).await?;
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
        let of = client.namespace(self.path.clone());
        let Some((journal, receiving)) = seen(of.journal(&journal_name()).await)? else {
            return Ok(None);
        };
        let writer = Writer {
            chain: self.clone(),
            client,
            journal,
            tail: None,
            place: None,
            sent: None,
            wrote: None,
            claimed: None,
        };
        match future::select(pin!(work(writer)), pin!(receiving.run())).await {
            Either::Left((ended, _)) => ended.map(Some),
            Either::Right((error, _)) => Err(failed(error)),
        }
    }

    fn breaks(&self, planted: Break) -> bool {
        self.planted == Some(planted)
    }
}

impl Writer<'_> {
    /// Makes random moves of `moves` until this client leaves. A rival leaves
    /// after the last fault.
    async fn live(
        &mut self,
        moves: &[Move],
        clients: usize,
        is_rival: bool,
    ) -> SimulationResult<()> {
        let random = self.chain.ctx.random().clone();
        loop {
            self.rests(clients).await?;
            if is_rival && self.chain.record.is_over() {
                return Ok(());
            }
            match moves[random.random_range(0..moves.len())] {
                Move::Write => self.write().await?,
                Move::Leave => {
                    let Some(tail) = self.lead().await? else {
                        continue;
                    };
                    let chain = self.chain.clone();
                    let leaves = LEAVES_IN.mul_f64(random.random_ratio());
                    let leaves = chain.ctx.time().now() + leaves;
                    if chain.until(leaves, self.append(tail, 1)).await?.is_none() {
                        chain.record.count("chain: a client left in a write");
                        return self.trusts_silence();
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

    /// The pause before a move. More clients do not make more moves.
    async fn rests(&self, clients: usize) -> SimulationResult<()> {
        let ctx = &self.chain.ctx;
        let pause = self.chain.record.between_writes() * u32::try_from(clients).unwrap_or(1);
        let pause = pause.mul_f64(ctx.random().random_ratio());
        ctx.time().sleep(pause).await.map_err(failed)
    }

    /// The planted break: the last write, which has no answer, counts as
    /// written.
    fn trusts_silence(&self) -> SimulationResult<()> {
        if let Some(sent) = &self.sent
            && self.chain.breaks(Break::ChainTrustsSilence)
        {
            self.chain.ledger.took(sent).map_err(failed)?;
        }
        Ok(())
    }

    /// Another client took the place of this one.
    fn is_deposed(&mut self) -> SimulationResult<()> {
        self.tail = None;
        let place = self.place.expect("only a client with the place loses it");
        if !self.chain.ledger.has_rival(place) {
            return Err(failed(
                "chain: a client lost its place, and no other took it",
            ));
        }
        self.chain.record.count(if self.chain.is_open() {
            "open: a claim ended by another client"
        } else {
            "chain: a client lost its place"
        });
        Ok(())
    }

    /// Writes one block more. `false` when it did not before `end`. It looks at
    /// the time only between two calls.
    pub(crate) async fn write_one(&mut self, end: Duration) -> SimulationResult<bool> {
        if self.chain.is_open() {
            return Box::pin(self.append_one(end)).await;
        }
        loop {
            if let Some(tail) = self.lead().await?
                && self.append(tail, 1).await?
            {
                return Ok(true);
            }
            if self.chain.ctx.time().now() >= end {
                return Ok(false);
            }
        }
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
        // It ends also when this future is dropped.
        let takes = self.chain.ledger.takes();
        let view = match self.journal.take_over().await {
            Err(JournalError::Busy) if self.chain.ledger.has_rival(takes.place()) => {
                self.chain.record.count("chain: the place was busy");
                return Ok(None);
            }
            ended => match known("take the place", ended)? {
                Some(view) => view,
                None => return Ok(None),
            },
        };
        self.chain.record.count("chain: a client took the place");
        self.place = Some(takes.place());
        drop(takes);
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
                    self.chain.trimmed(Seq(next.0 - 1), first)?;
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
        let mut from = Seq(doubt.at);
        let found = loop {
            match journal.read(from, to).await {
                Err(JournalError::Trimmed(first)) => {
                    chain.trimmed(from, first)?;
                    if first >= to {
                        // Whether it was there is lost.
                        chain.ledger.ends(doubt);
                        return Ok(true);
                    }
                    from = first;
                }
                found => match known("read a write in doubt", found)? {
                    Some(found) => break found,
                    None => return Ok(false),
                },
            }
        };
        let gone = usize::try_from(from.0 - doubt.at).expect("a write is short");
        let records = &doubt.records[gone..];
        let is_there = found.first().map(Value::as_bytes) == records.first().map(Vec::as_slice);
        if is_there {
            let found: Vec<&[u8]> = found.iter().map(Value::as_bytes).collect();
            if found != records {
                return Err(failed(format!("chain: a part of {doubt:?} is there")));
            }
            chain.ledger.took(doubt).map_err(failed)?;
            chain
                .record
                .count("chain: a write with no answer was there");
        } else {
            chain.ledger.never(doubt).map_err(failed)?;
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
        let had_controller = chain.record.reigns().serves();
        let had_one = chain.one_proxy_leader();
        self.tail = None;
        self.sent = Some(doubt.clone());
        match self.journal.write(values).await {
            Ok(at) if at == tail.next => {
                self.sent = None;
                chain.ledger.took(&doubt).map_err(failed)?;
                let has_faults = chain.record.has_faults();
                chain.record.count(match (has_faults, in_chaos()) {
                    (true, _) => "chain: write while the faults run",
                    (false, true) => "chain: write before the reboots",
                    (false, false) => "chain: write with no fault",
                });
                if has_faults && !had_controller && !chain.record.reigns().serves() {
                    chain.record.count("chain: write with no controller");
                }
                chain.landed(had_one);
                self.wrote = Some(digest);
                self.tail = Some(Tail {
                    next: Seq(at.0 + count),
                    digest,
                });
                Ok(true)
            }
            Ok(at) => Err(failed(format!("chain: {doubt:?} landed at {at:?}"))),
            Err(JournalError::Deposed) => {
                self.sent = None;
                chain.ledger.never(&doubt).map_err(failed)?;
                self.is_deposed()?;
                Ok(false)
            }
            Err(JournalError::Trimmed(first)) => {
                self.chain.trimmed(tail.next, first)?;
                Ok(false)
            }
            ended => {
                known("write", ended)?;
                chain.record.count("chain: a write got no answer");
                self.trusts_silence()?;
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
            Err(JournalError::Trimmed(first)) => return self.chain.trimmed(from, first),
            read => read,
        };
        let Some(read) = known("read a range", read)? else {
            return Ok(());
        };
        let read: Vec<Vec<u8>> = read.iter().map(|one| one.as_bytes().to_vec()).collect();
        let judged = chain.ledger.judge_range(&before, from.0..to.0, &read);
        judged.map_err(failed)?;
        if chain.is_open() {
            chain.record.count("open: range read");
        } else {
            judge(from.0, &read).map_err(failed)?;
            chain.record.count("chain: range read");
        }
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
        let ended = self
            .journal
            .handle()
            .map_err(failed)?
            .truncate(me, up_to, tail.next)
            .await;
        match ended {
            Ok(view) if view.first_seq >= up_to && view.leader == Some(me) => {
                chain.record.count("chain: truncate");
            }
            Err(CallError::TruncateRefused(view)) if view.leader != Some(me) => {
                self.is_deposed()?;
            }
            Err(CallError::Unknown) => {}
            ended => return Err(failed(format!("chain: truncate to {up_to:?}: {ended:?}"))),
        }
        Ok(())
    }
}

/// `client` with no patience: after one call with no answer it opens the
/// journal again and makes the call one time more.
pub(crate) fn without_patience(client: &Client<SimProviders>) -> Client<SimProviders> {
    let patience = Patience {
        total: Duration::ZERO,
        ..Patience::DEFAULT
    };
    client.reaching(client.calls().machines().to_vec(), patience)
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
