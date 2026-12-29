//! The slow watermarks: each answer of an acceptor to a `PreRead` of the
//! workload reaches its handle late, after the read window, once the faults
//! stopped.
//!
//! An acceptor on a slow disk does that: it answers no message while it writes.
//! A read asks a node again and again until its call ends, and each question
//! goes to an acceptor that is as slow. So the handle takes a late answer for
//! as long as its call lasts, and the judge of prompt answers stays green
//! ([`crate::judge::answered`]). [`Watermarks::Forgotten`] is the planted break: the
//! network drops each late answer, as a handle does that forgets its question
//! after the read window. No read then gets a page, and the judge turns red.

use std::collections::VecDeque;
use std::io;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use moonpool_sim::{SimContext, SimTimeProvider, TimeProvider};
use paros_consensus::Message;
use paros_consensus::contract::limits::READ_TTL_TICKS;
use paros_journal::config::{Address, JournalConfig};
use paros_journal::ports::Network;
use paros_journal::wire::Packet;

use crate::event::{JournalRef, Registry};

/// How late a watermark is, in ticks: a quarter longer than the read window.
const LATE_TICKS: u32 = 25;

const _: () = assert!(LATE_TICKS as u64 > READ_TTL_TICKS);

/// What the handle does with a watermark that comes after the read window.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Watermarks {
    /// It takes the watermark, as the handle of paros-journal does.
    Slow,
    /// The planted break: the answer finds no question, so it is dropped.
    Forgotten,
}

/// The network of the workload's handle, with the slow watermarks, if they are
/// on.
pub struct SlowWatermarks<N> {
    inner: N,
    watermarks: Option<Watermarks>,
    /// How late a watermark is ([`LATE_TICKS`]).
    late: Duration,
    /// The watermarks on their way, each with the time when it arrives.
    line: Mutex<VecDeque<(Duration, Packet)>>,
    registry: Registry,
    time: SimTimeProvider,
}

impl<N> SlowWatermarks<N> {
    /// The network `inner` of a handle of `journal`.
    pub fn new(
        inner: N,
        watermarks: Option<Watermarks>,
        ctx: &SimContext,
        journal: JournalRef,
        config: &JournalConfig,
    ) -> Self {
        Self {
            inner,
            watermarks,
            late: config.tunables.tick * LATE_TICKS,
            line: Mutex::default(),
            registry: Registry::of(ctx.state(), journal),
            time: ctx.time().clone(),
        }
    }

    fn line(&self) -> MutexGuard<'_, VecDeque<(Duration, Packet)>> {
        self.line.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The packet, unless it is a watermark that comes later or never.
    fn arrives(&self, packet: Packet) -> Option<Packet> {
        let watermark = matches!(
            packet,
            Packet::Peer {
                message: Message::PreReadAck { .. },
                ..
            }
        );
        match self.watermarks {
            Some(watermarks) if watermark && self.registry.is_ending() => {
                if watermarks == Watermarks::Slow {
                    let at = self.time.now() + self.late;
                    self.line().push_back((at, packet));
                }
                None
            }
            _ => Some(packet),
        }
    }
}

impl<N: Network> Network for SlowWatermarks<N> {
    async fn send(&self, to: &Address, packet: Packet) -> io::Result<()> {
        self.inner.send(to, packet).await
    }

    async fn receive(&self) -> io::Result<Packet> {
        loop {
            let next = self.line().front().map(|(at, _)| *at);
            let packet = match next {
                None => self.inner.receive().await?,
                Some(at) => {
                    let left = at.saturating_sub(self.time.now());
                    moonpool_sim::select! {
                        packet = self.inner.receive() => packet?,
                        _ = self.time.sleep(left) => {
                            if let Some((_, packet)) = self.line().pop_front() {
                                return Ok(packet);
                            }
                            continue;
                        }
                    }
                }
            };
            if let Some(packet) = self.arrives(packet) {
                return Ok(packet);
            }
        }
    }

    fn host(&self, address: &Address) -> String {
        self.inner.host(address)
    }

    fn moving(&self, address: &Address) -> Option<paros_consensus::links::Moving> {
        self.inner.moving(address)
    }

    fn is_dead(&self, address: &Address) -> bool {
        self.inner.is_dead(address)
    }
}
