//! The clients of a journal that everyone writes. Two or three of them append
//! beside each other until the last fault, and then one goes on. In most of these
//! journals they also claim it at times:
//!
//! - a client appends one to four blocks. After no answer, or after it stopped to
//!   wait in the middle, it asks for the outcome again ([`Journal::settle`]). A few
//!   times with no answer end the client, and a new one takes its place;
//! - it claims the journal, writes alone, and then releases it, or it leaves and
//!   never does;
//! - it releases the journal that another client claimed;
//! - it reads a random range.
//!
//! These blocks are no chain: each one has its nonce. The [`Ledger`] holds the
//! client to its answers: an append that landed is there one time, at its
//! position, and a refused one never is. A client that claimed the journal loses it
//! only when another one released or took it. The judges of [`crate::calls`] read
//! the same calls on the side of the machines.

use std::collections::BTreeSet;
use std::sync::{MutexGuard, PoisonError};

use super::{
    BLOCKS, Block, Break, CallError, Chain, Digest, Duration, Journal, JournalError, LEAVES_IN,
    LeaderUuid, RandomProvider, Seq, SimProviders, SimulationResult, TimeProvider, Value, Writer,
    failed, known,
};

/// How many times a client asks for the outcome of one append.
const SETTLES: usize = 4;

/// The most writes of a client that claimed the journal.
const ALONE: u64 = 3;

/// The uuid of [`Break::ClaimsWithOneId`].
const ONE_ID: LeaderUuid = LeaderUuid(7);

/// The moves of a client.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Move {
    Append,
    /// An append that the client does not wait for. It settles it after that.
    Interrupted,
    Claim,
    /// Releases the journal, whoever claimed it.
    Release,
    Read,
}

/// How an append ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum End {
    Landed,
    /// One program claimed the journal.
    Refused,
    /// This client never learns it.
    Unknown,
}

/// What the clients of one journal share.
#[derive(Default)]
pub(super) struct Shared {
    /// The appends in flight.
    appends: usize,
    /// A client released the journal, and no append sent after that landed since.
    released: bool,
    /// Each claim whose client knows that it won.
    claims: BTreeSet<LeaderUuid>,
}

impl Shared {
    fn claimed_by(&mut self, writer: LeaderUuid) {
        self.claims.insert(writer);
        self.released = false;
    }
}

/// An append in flight, until it is dropped.
struct InFlight {
    chain: Chain,
    /// The journal was released before this append.
    after_release: bool,
}

impl Drop for InFlight {
    fn drop(&mut self) {
        self.chain.shared().appends -= 1;
    }
}

impl Chain {
    /// Do the clients append beside each other? The first call draws it.
    pub(super) fn is_open(&self) -> bool {
        self.ledger.is_open_or(|| match self.planted {
            Some(Break::ChainKeepsItsEnd | Break::ChainTrustsSilence) => false,
            Some(Break::AppendsAgain | Break::ClaimsWithOneId | Break::ForgetsTheClaim) => true,
            _ => self.ctx.random().random_bool(0.4),
        })
    }

    /// The moves of the clients of one journal.
    pub(super) fn open_moves(&self) -> Vec<Move> {
        let mut moves = vec![Move::Append; 4];
        moves.extend([Move::Interrupted, Move::Read]);
        let needs_claims = matches!(
            self.planted,
            Some(Break::ClaimsWithOneId | Break::ForgetsTheClaim)
        );
        if needs_claims || self.ctx.random().random_bool(0.75) {
            moves.extend([Move::Claim, Move::Release]);
        }
        moves
    }

    fn shared(&self) -> MutexGuard<'_, Shared> {
        self.open.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn begins_append(&self) -> InFlight {
        let mut shared = self.shared();
        shared.appends += 1;
        if shared.appends > 1 {
            self.record.count("open: two appends at one time");
        }
        InFlight {
            chain: self.clone(),
            after_release: shared.released,
        }
    }
}

impl Writer<'_> {
    /// Makes random moves of `moves` until this client leaves. A rival leaves
    /// after the last fault.
    pub(super) async fn live_open(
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
            let count = random.random_range(1..BLOCKS + 1);
            let made = moves[random.random_range(0..moves.len())];
            let stays = match made {
                Move::Append | Move::Interrupted => {
                    let leaves = (made == Move::Interrupted)
                        .then(|| LEAVES_IN.mul_f64(random.random_ratio()));
                    let end = self.append_all(count, leaves).await?;
                    if end == End::Refused && random.random_bool(0.2) {
                        // Else a claim whose client left stays for a long time.
                        self.release_any().await?;
                    }
                    end != End::Unknown
                }
                Move::Claim => self.claim(clients).await?,
                Move::Release => {
                    self.release_any().await?;
                    true
                }
                Move::Read => {
                    self.read().await?;
                    true
                }
            };
            if !stays {
                return Ok(());
            }
        }
    }

    /// Appends one block more. `false` when it did not before `end`. A program that
    /// cannot learn the outcome of an append opens the journal again, so each try
    /// has its own [`Journal`].
    pub(super) async fn append_one(&mut self, end: Duration) -> SimulationResult<bool> {
        let chain = self.chain.clone();
        loop {
            let tried = chain.on_journal(self.client, async |mut writer| {
                let end = writer.append_all(1, None).await?;
                if end == End::Refused {
                    writer.release_any().await?;
                }
                Ok(end)
            });
            if tried.await? == Some(End::Landed) {
                return Ok(true);
            }
            if chain.ctx.time().now() >= end {
                return Ok(false);
            }
        }
    }

    /// New blocks, which the ledger knows.
    fn new_blocks(&self, count: u64) -> Vec<Vec<u8>> {
        let blocks = (1..=count).map(|n| Block {
            n,
            prev: Digest::EMPTY,
            nonce: self.chain.ctx.random().random(),
            pad: 0,
        });
        let records: Vec<_> = blocks.map(Block::to_bytes).collect();
        for record in &records {
            self.chain.ledger.sends(record);
        }
        records
    }

    /// Appends `count` blocks. With `leaves`, the client stops to wait for the first
    /// answer after that time.
    async fn append_all(&mut self, count: u64, leaves: Option<Duration>) -> SimulationResult<End> {
        let chain = self.chain.clone();
        let records = self.new_blocks(count);
        let values: Vec<Value> = records.iter().cloned().map(Value::from).collect();
        let in_flight = chain.begins_append();
        let had_one = chain.one_proxy_leader();
        let journal = &mut self.journal;
        let first = async {
            // The planted break never uses the request of the append again.
            Ok(if chain.breaks(Break::AppendsAgain) {
                append_new(journal, &values).await
            } else {
                journal.append(values.clone()).await
            })
        };
        let mut answer = match leaves {
            None => first.await?,
            Some(leaves) => {
                let end = chain.ctx.time().now() + leaves;
                let answer = chain.until(end, first).await?;
                answer.unwrap_or(Err(JournalError::NoAnswer))
            }
        };
        let mut settles = 0;
        loop {
            match answer {
                Err(JournalError::Claimed) => {
                    chain.ledger.refused(&records).map_err(failed)?;
                    chain.record.count("open: an append refused by a claim");
                    return Ok(End::Refused);
                }
                ended => {
                    if let Some(at) = known("append", ended)? {
                        chain.ledger.appended(at.0, &records).map_err(failed)?;
                        self.counts_append(settles > 0, in_flight.after_release);
                        chain.landed(had_one);
                        return Ok(End::Landed);
                    }
                }
            }
            if settles == SETTLES {
                break;
            }
            settles += 1;
            answer = if chain.breaks(Break::AppendsAgain) {
                chain.record.count("planted break");
                append_new(&self.journal, &values).await
            } else {
                let settled = self.journal.settle().await;
                settled.map(|at| at.expect("the outcome was not known"))
            };
        }
        chain.record.count("open: an append never settled");
        Ok(End::Unknown)
    }

    /// An append landed, and its outcome came with a second question or not.
    fn counts_append(&self, was_settled: bool, after_release: bool) {
        let record = &self.chain.record;
        if was_settled {
            record.count("open: an append with no answer settled");
        }
        if record.has_faults() {
            record.count("open: append while the faults run");
        }
        if after_release && std::mem::take(&mut self.chain.shared().released) {
            record.count("open: an append after a release");
        }
    }

    /// Claims the journal and writes alone. `false` when this client leaves and does
    /// not release it.
    async fn claim(&mut self, clients: usize) -> SimulationResult<bool> {
        let chain = self.chain.clone();
        let takes = chain.ledger.takes();
        if chain.breaks(Break::ClaimsWithOneId) {
            return self.claims_with_one_id().await;
        }
        let view = match self.journal.take_over().await {
            Err(JournalError::Busy) if chain.ledger.has_rival(takes.place()) => return Ok(true),
            ended => match known("claim", ended)? {
                Some(view) => view,
                None => return Ok(true),
            },
        };
        self.place = Some(takes.place());
        drop(takes);
        chain.record.count("open: a client claimed the journal");
        let me = self.journal.writer().expect("it claimed the journal");
        self.claimed = Some(me);
        chain.shared().claimed_by(me);
        let mut next = view.next_seq;
        let random = chain.ctx.random();
        for _ in 0..random.random_range(0..ALONE + 1) {
            // So the others have the time to be refused, and to end this claim.
            self.rests(clients).await?;
            let count = random.random_range(1..BLOCKS + 1);
            let records = self.new_blocks(count);
            let values = records.iter().cloned().map(Value::from).collect();
            match self.journal.write(values).await {
                Ok(at) if at == next => {
                    chain.ledger.appended(at.0, &records).map_err(failed)?;
                    next = Seq(at.0 + count);
                }
                Ok(at) => return Err(failed(format!("open: a write at {next:?} is at {at:?}"))),
                Err(JournalError::Deposed) => {
                    chain.ledger.refused(&records).map_err(failed)?;
                    self.is_deposed()?;
                    return Ok(true);
                }
                ended => {
                    // The blocks can be there. This client is no writer any more.
                    known("write alone", ended)?;
                    return Ok(random.random_bool(0.5));
                }
            }
        }
        if random.random_bool(0.4) {
            chain
                .record
                .count("open: a client left and released nothing");
            return Ok(false);
        }
        self.release(me).await?;
        Ok(true)
    }

    /// The planted break: every claim has the same uuid.
    async fn claims_with_one_id(&mut self) -> SimulationResult<bool> {
        let Some(view) = known("look", self.journal.view().await)? else {
            return Ok(true);
        };
        let handle = self.journal.handle().map_err(failed)?;
        if handle.set_leader(Some(ONE_ID), view.leader).await.is_ok() {
            self.chain.record.count("planted break");
            self.release(ONE_ID).await?;
        }
        Ok(true)
    }

    /// Releases the journal, if one program claimed it.
    async fn release_any(&mut self) -> SimulationResult<()> {
        let Some(view) = known("look", self.journal.view().await)? else {
            return Ok(());
        };
        if let Some(writer) = view.leader
            && self.release(writer).await?
            && self.claimed != Some(writer)
            && self.chain.shared().claims.contains(&writer)
        {
            self.chain.record.count("open: released by another client");
        }
        Ok(())
    }

    /// Releases the journal that `writer` claimed. Answers whether everyone writes it
    /// now.
    async fn release(&mut self, writer: LeaderUuid) -> SimulationResult<bool> {
        let chain = self.chain.clone();
        // The writer loses its place to this call.
        let _takes = chain.ledger.takes();
        let Some(view) = known("release", self.journal.release(writer).await)? else {
            return Ok(false);
        };
        if view.leader == Some(writer) {
            return Err(failed(format!("open: {writer:?} leads after its release")));
        }
        let is_open = view.leader.is_none();
        if is_open {
            chain.shared().released = true;
        }
        Ok(is_open)
    }
}

/// The planted break: a new append of `records`, whatever became of the one before.
async fn append_new(
    journal: &Journal<'_, SimProviders>,
    records: &[Value],
) -> Result<Seq, JournalError> {
    match journal.handle()?.append(records.to_vec()).await {
        Ok(written) => Ok(written.seq),
        Err(CallError::Unknown) => Err(JournalError::NoAnswer),
        Err(CallError::Refused(_)) => Err(JournalError::Claimed),
        Err(error) => Err(JournalError::Unexpected(error)),
    }
}
