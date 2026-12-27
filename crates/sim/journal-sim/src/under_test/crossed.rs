//! The planted break of tenants' data that mixes: one record of another
//! journal of the run comes into this one.
//!
//! A journal belongs to one tenant, so no journal may ever show a record of
//! another one. The break is a wrapper around the network of the workload's
//! handle ([`Crossed`]), and one crossing is enough for it ([`Crossing`]). The
//! judges of the journal that got the record must turn red, and the ones of
//! the other journal stay green.
//!
//! The strike aims at the record that is the hardest to see: one that differs
//! from the record in its place only by the journal that its nonce names
//! ([`Block::differs_only_by_journal`]). The first blocks of two chains are
//! like that, and so are the blocks of many writers. If the clients wrote no
//! such pair before the faults stop, the strike takes another record of the
//! other journal, at the same place if there is one. A journal that sent no
//! write yet has no record to give: [`Event::Crossed`] counts the seeds where
//! a record crossed.

use std::collections::BTreeMap;
use std::io;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use moonpool_sim::{SimContext, SimTimeProvider, StateHandle, TimeProvider};
use paros_consensus::Value;
use paros_consensus::journal::{ClientId, Op, Request, RequestId};
use paros_journal::config::Address;
use paros_journal::ports::Network;
use paros_journal::wire::{ClientAnswer, Packet};

use crate::event::{Event, JournalRef, Registry, of_journal};
use crate::operation::{Answer, Block, Operation};

/// Where a record of another journal comes in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Crossing {
    /// In a write of the quiet tail: this journal stores the record in the
    /// place of one that its client sent, and the last reads show it.
    Write,
    /// In the page of a read: this journal stores its own record, and the
    /// reader gets the one of the other journal.
    Read,
}

/// The key of the [`Strike`] of a journal in the state of the iteration.
const STRIKE: &str = "journal-sim crossed record";

/// The strike of a run. All handles of the journal share it.
#[derive(Clone, Debug, Default)]
struct Strike(Arc<Mutex<Struck>>);

#[derive(Debug, Default)]
struct Struck {
    /// Each write that carries a record of the other journal: the place of the
    /// record in it, and the record. Every copy of a request carries the same.
    writes: BTreeMap<(ClientId, RequestId), (usize, Block)>,
    /// How many events the journal had at the first crossing.
    since: Option<usize>,
    /// The blocks that crossed.
    given: Vec<Block>,
}

/// The network of the workload's handle, with the planted break, if any.
pub struct Crossed<N> {
    inner: N,
    planted: Option<Crossing>,
    state: StateHandle,
    time: SimTimeProvider,
    registry: Registry,
    strike: Strike,
}

impl<N> Crossed<N> {
    /// The network `inner` of a handle of `journal`, with the break `planted`.
    pub fn new(inner: N, planted: Option<Crossing>, ctx: &SimContext, journal: JournalRef) -> Self {
        Self {
            inner,
            planted,
            state: ctx.state().clone(),
            time: ctx.time().clone(),
            registry: Registry::of(ctx.state(), journal),
            strike: of_journal(ctx.state(), STRIKE, journal),
        }
    }

    fn struck(&self) -> MutexGuard<'_, Struck> {
        self.strike.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The record of another journal that takes the place of one of `records`,
    /// and that place. `None` when the strike waits for a better pair, or the
    /// other journals have no block.
    fn foreign(&self, records: &[Value]) -> Option<(usize, Block)> {
        let mut others = Vec::new();
        for (journal, registry) in Registry::all(&self.state) {
            if journal == self.registry.journal() {
                continue;
            }
            registry.read(0, |events| {
                for stamped in events {
                    if let Event::Call {
                        op: Operation::Write { blocks, .. },
                        ..
                    } = &stamped.event
                    {
                        others.extend_from_slice(blocks);
                    }
                }
            });
        }
        let own: Vec<Block> = records
            .iter()
            .map(|record| Block::from_bytes(record).expect("a record of the workload"))
            .collect();
        // One size, so that the write limits still hold.
        others.retain(|other| other.pad == own.first().map_or(0, |block| block.pad));
        let pair = |fits: &dyn Fn(Block, Block) -> bool| {
            own.iter().enumerate().find_map(|(place, block)| {
                let other = others.iter().find(|other| fits(*block, **other))?;
                Some((place, *other))
            })
        };
        let alike = pair(&|own, other| own.differs_only_by_journal(other));
        if alike.is_some() || !self.registry.is_ending() {
            return alike;
        }
        pair(&|own, other| own.n == other.n).or_else(|| pair(&|_, _| true))
    }

    /// The place among `records` where a block of another journal goes, and
    /// that block, until a reader got one. A request can be lost, and the handle
    /// drops a page that comes after its read ended.
    fn strikes(&self, struck: &mut Struck, records: &[Value]) -> Option<(usize, Block)> {
        if self.reader_got(struck) {
            return None;
        }
        let (place, other) = self.foreign(records)?;
        if struck.since.is_none() {
            struck.since = Some(self.registry.len());
            let now = u64::try_from(self.time.now().as_millis()).unwrap_or(u64::MAX);
            self.registry.record(now, Event::Crossed);
        }
        struck.given.push(other);
        Some((place, other))
    }

    /// Puts a record of another journal in `request`, a write of the quiet
    /// tail: no truncate takes its record away before the last reads.
    fn cross_write(&self, request: &mut Request) {
        let key = (request.client, request.id);
        let Op::Write(entry) = &mut request.op else {
            return;
        };
        let mut struck = self.struck();
        if !struck.writes.contains_key(&key)
            && self.registry.is_ending()
            && let Some(crossing) = self.strikes(&mut struck, &entry.records)
        {
            struck.writes.insert(key, crossing);
        }
        if let Some((place, other)) = struck.writes.get(&key) {
            entry.records[*place] = Value::from(other.to_bytes());
        }
    }

    /// Puts a record of another journal in the page of a read.
    fn cross_read(&self, records: &mut [Value]) {
        if let Some((place, other)) = self.strikes(&mut self.struck(), records) {
            records[place] = Value::from(other.to_bytes());
        }
    }

    /// Did a read of this journal answer with a block that crossed?
    fn reader_got(&self, struck: &Struck) -> bool {
        let Some(since) = struck.since else {
            return false;
        };
        self.registry.read(since, |events| {
            events.iter().any(|stamped| match &stamped.event {
                Event::Answer {
                    answer: Answer::Records { blocks, .. },
                    ..
                } => blocks.iter().any(|block| struck.given.contains(block)),
                _ => false,
            })
        })
    }
}

impl<N: Network> Network for Crossed<N> {
    async fn send(&self, to: &Address, mut packet: Packet) -> io::Result<()> {
        if self.planted == Some(Crossing::Write) {
            match &mut packet {
                Packet::Submit { request, .. } => self.cross_write(request),
                Packet::Propose { requests, .. } => {
                    for request in requests {
                        self.cross_write(request);
                    }
                }
                _ => {}
            }
        }
        self.inner.send(to, packet).await
    }

    async fn receive(&self) -> io::Result<Packet> {
        let mut packet = self.inner.receive().await?;
        if self.planted == Some(Crossing::Read)
            && let Packet::Answer {
                answer: ClientAnswer::Records { records, .. },
                ..
            } = &mut packet
        {
            self.cross_read(records);
        }
        Ok(packet)
    }

    fn host(&self, address: &Address) -> String {
        self.inner.host(address)
    }
}
