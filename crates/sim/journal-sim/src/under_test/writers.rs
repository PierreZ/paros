//! How the clients of a seed write, and the planted breaks of the two writer
//! rules of a journal with no leader (`301b57d:specs/tla/many-writers/`).
//!
//! A journal with no leader does not deduplicate in its log: only the client
//! table runs a request once. So its writers follow two rules, and the
//! handle of paros-journal keeps both: a re-send keeps the request id, and
//! each client of the client table has one request in flight. Each planted
//! break is a thin wrapper around the network of the workload's handle
//! ([`Writers`]) that breaks one rule, and a judge must turn red on it:
//!
//! - [`WriterBreak::ResendNewId`] sends each copy of a write or a truncate
//!   after the first under a new client of the table: the journal runs it
//!   again, and the judge of the writers sees one write at two places
//!   ([`crate::judge::writers`]).
//! - [`WriterBreak::ReclaimNewId`] does the same to a `SetLeader`: a late
//!   copy of a claim wins again after a release, and the judges of the
//!   leader see a leader that ended lead again ([`crate::judge::fence`],
//!   [`crate::judge::fresh_reads`]).
//! - [`WriterBreak::Pipeline`] speaks for every pseudonym of the handle as
//!   one client of the table, with ids in the order of their first copy: two
//!   requests at once are then two requests of one client in flight. When
//!   the later one runs first, the table drops the earlier one as stale
//!   and nobody answers it. The judge of the writers sees the two requests
//!   in flight on the wire.
//!
//! [`WriterBreak::WaitsForEver`] is a handle that counts no silence: the client
//! ends its calls ([`super::silence`]).
//!
//! A third break is about the batchers: [`WriterBreak::ForgetsSilence`] sends
//! each copy to the next batcher in turn, also to one that does not answer.
//! The judge of the silent batchers turns red
//! ([`crate::judge::silent_batchers`]).
//!
//! The wrapper maps the answers back to the request that the handle sent,
//! so the handle does not know. With a break or without, it records each
//! request on the wire, each copy to a batcher and each reply
//! ([`Event::Sent`], [`Event::Copy`], [`Event::Replied`]).

use std::collections::BTreeMap;
use std::io;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use moonpool_sim::{RandomProvider, SimContext, SimTimeProvider, TimeProvider, assert_sometimes};
use paros_consensus::journal::{ClientId, Control, Op, Outcome, Request, RequestId};
use paros_consensus::links::Moving;
use paros_journal::config::{Address, JournalConfig, Role};
use paros_journal::handle::SILENT_RESENDS;
use paros_journal::ports::Network;
use paros_journal::wire::Packet;

use crate::event::{Event, JournalRef, Registry, journal_key};
use crate::operation::Writers as Mode;

use super::helpers::Booked;
use super::silence::Progress;

/// The share of the seeds whose clients write as many writers.
const MANY_ODDS: f64 = 0.375;

/// The key of the mode of a seed in its state.
const WRITERS: &str = "journal-sim writers";

/// How the clients write `journal` in this seed: drawn once, from [`MANY_ODDS`], unless
/// `forced` names one.
#[must_use]
pub fn mode(ctx: &SimContext, journal: JournalRef, forced: Option<Mode>) -> Mode {
    if let Some(mode) = forced {
        return mode;
    }
    let key = journal_key(WRITERS, journal);
    if let Some(mode) = ctx.state().get::<Mode>(&key) {
        return mode;
    }
    let mode = if ctx.random().random_bool(MANY_ODDS) {
        Mode::Many
    } else {
        Mode::One
    };
    ctx.state().publish(&key, mode);
    mode
}

/// A planted break of a writer rule.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriterBreak {
    /// A copy of a write or a truncate goes under a new client of the table:
    /// the journal runs it as a new request.
    ResendNewId,
    /// The handle forgets which batchers are silent: each copy goes to the
    /// next batcher in turn, whether it answers or not.
    ForgetsSilence,
    /// A copy of a `SetLeader` goes under a new client of the table: the
    /// journal runs it as a new request.
    ReclaimNewId,
    /// Every request of the handle speaks as one client of the table: two
    /// requests at once are two requests of one client in flight.
    Pipeline,
    /// The handle believes that data moves for ever, and each reply to it is
    /// lost once the faults stopped: no clock of the handle ends a call.
    WaitsForEver,
}

impl WriterBreak {
    /// Does each copy of `op` after the first go under a new client?
    fn renames(self, op: &Op) -> bool {
        let sets_leader = matches!(op, Op::Control(Control::SetLeader { .. }));
        match self {
            Self::ResendNewId => !sets_leader,
            Self::ReclaimNewId => sets_leader,
            Self::ForgetsSilence | Self::Pipeline | Self::WaitsForEver => false,
        }
    }
}

/// The ids on the wire for the requests of one handle, and back.
#[derive(Debug, Default)]
struct Ids {
    /// The wire id of each request of the handle, by its first copy.
    wire: BTreeMap<(ClientId, RequestId), (ClientId, RequestId)>,
    /// The request of the handle for each wire id.
    back: BTreeMap<(ClientId, RequestId), (ClientId, RequestId)>,
    /// For each request on the wire, whether one proxy leader ran alone at its first
    /// copy ([`Booked::one_proxy_leader`]).
    alone: BTreeMap<(ClientId, RequestId), Option<u64>>,
    /// The next fresh number.
    next: u64,
}

/// The network of the workload's handle, with the planted break of a
/// writer rule, if any.
pub struct Writers<N> {
    /// The network of the handle.
    pub inner: N,
    /// The break, `None` for the handle as it is.
    pub planted: Option<WriterBreak>,
    /// The number of the connection: the clients that the break makes up
    /// are its own, so the handle of the quiet tail starts fresh.
    pub connection: u64,
    ids: Mutex<Ids>,
    /// Where the wrapper records each request on the wire, and each reply.
    registry: Registry,
    /// The places of the helpers of the journal.
    booked: Booked,
    time: SimTimeProvider,
    /// The configuration of the handle, with the place of each batcher that it
    /// knows.
    config: JournalConfig,
    /// The re-send period of the handle.
    resend: Duration,
    /// How many copies went to a batcher.
    copies: AtomicUsize,
    /// How many times the workload waited again on a ticket of the handle.
    pub waits: Arc<AtomicU64>,
    /// What the network says of the data that moves, for the client.
    pub progress: Progress,
}

/// The high bits of the clients that a break makes up: a handle draws its
/// pseudonyms at random, and never one of these in a run.
const MADE_UP: u64 = 0xb0ba << 48;

impl<N> Writers<N> {
    /// The network `inner` of a handle of `journal` on connection
    /// `connection`, with the break `planted`.
    pub fn new(
        inner: N,
        planted: Option<WriterBreak>,
        connection: u64,
        ctx: &SimContext,
        journal: JournalRef,
        config: &JournalConfig,
    ) -> Self {
        Self {
            inner,
            planted,
            connection,
            ids: Mutex::new(Ids::default()),
            registry: Registry::of(ctx.state(), journal),
            booked: Booked::of(ctx.state(), journal),
            time: ctx.time().clone(),
            config: config.clone(),
            resend: config.tunables.resend,
            copies: AtomicUsize::new(0),
            progress: Progress::new(ctx.time().clone(), config.tunables),
            waits: Arc::default(),
        }
    }

    /// The batcher that gets a copy that the handle sends to `to`, recorded
    /// ([`Event::Copy`]).
    fn batcher(&self, to: &Address, request: &Request) -> Address {
        let batchers = self.config.batchers.len();
        let place = |index| self.config.place(Role::Batcher(index));
        let turn = self.copies.fetch_add(1, Ordering::Relaxed);
        let index = match self.planted {
            Some(WriterBreak::ForgetsSilence) => Some(turn % batchers),
            _ => (0..batchers).find(|index| place(*index).is_some_and(|at| at.address == *to)),
        };
        let Some((batcher, at)) = index.and_then(|index| Some((index, place(index)?))) else {
            return to.clone();
        };
        self.record(Event::Copy {
            connection: self.connection,
            wire: (request.client.0, request.id.0),
            batcher,
            generation: at.generation,
            batchers,
            resend: self.resend,
            passes_over: SILENT_RESENDS,
            at: self.time.now(),
            quiet: self.progress.quiet(),
            waits: self.waits.load(Ordering::Relaxed),
        });
        at.address
    }

    fn record(&self, event: Event) {
        let now = u64::try_from(self.time.now().as_millis()).unwrap_or(u64::MAX);
        self.registry.record(now, event);
    }

    /// The request that goes on the wire for `request` of the handle. The
    /// first copy under each wire client and id is recorded
    /// ([`Event::Sent`]).
    fn out(&self, mut request: Request) -> Request {
        let mut ids = self.ids.lock().unwrap_or_else(PoisonError::into_inner);
        let key = (request.client, request.id);
        let made_up = |next: u64| ClientId(MADE_UP | (self.connection << 32) | next);
        let wire = match (self.planted, ids.wire.get(&key).copied()) {
            // A copy after the first: a new client of the table.
            (Some(planted), Some(_)) if planted.renames(&request.op) => {
                ids.next += 1;
                (made_up(ids.next), RequestId(0))
            }
            (Some(WriterBreak::Pipeline), Some(wire)) => wire,
            // One client for the whole handle, ids in the order of the
            // first copies.
            (Some(WriterBreak::Pipeline), None) => {
                ids.next += 1;
                (made_up(0), RequestId(ids.next))
            }
            _ => key,
        };
        ids.wire.entry(key).or_insert(wire);
        if ids.back.insert(wire, key).is_none() {
            ids.alone.insert(wire, self.booked.one_proxy_leader());
            self.record(Event::Sent {
                handle: (key.0.0, key.1.0),
                wire: (wire.0.0, wire.1.0),
            });
        }
        (request.client, request.id) = wire;
        request
    }

    /// Did one proxy leader of three run alone from the first copy of the request `wire`
    /// until now?
    fn had_one_proxy_leader(&self, wire: (ClientId, RequestId)) -> bool {
        let ids = self.ids.lock().unwrap_or_else(PoisonError::into_inner);
        let sent = ids.alone.get(&wire).copied().flatten();
        let three = self.config.proxy_leaders.len() == 3;
        three && sent.is_some() && sent == self.booked.one_proxy_leader()
    }

    /// The request of the handle for `client` and `id` on the wire.
    fn back(&self, client: &mut ClientId, id: &mut RequestId) {
        let ids = self.ids.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((handle_client, handle_id)) = ids.back.get(&(*client, *id)) {
            (*client, *id) = (*handle_client, *handle_id);
        }
    }
}

impl<N: Network> Network for Writers<N> {
    async fn send(&self, to: &Address, packet: Packet) -> io::Result<()> {
        let packet = match packet {
            Packet::Submit { request, copy } => {
                let request = self.out(request);
                let to = self.batcher(to, &request);
                let packet = Packet::Submit { request, copy };
                return self.inner.send(&to, packet).await;
            }
            Packet::Propose { reply_to, requests } => Packet::Propose {
                reply_to,
                requests: requests
                    .into_iter()
                    .map(|request| self.out(request))
                    .collect(),
            },
            packet => packet,
        };
        self.inner.send(to, packet).await
    }

    async fn receive(&self) -> io::Result<Packet> {
        let mut packet = loop {
            let packet = self.inner.receive().await?;
            let lost = self.planted == Some(WriterBreak::WaitsForEver) && self.registry.quiet();
            if !(lost && matches!(packet, Packet::Reply(_))) {
                break packet;
            }
        };
        match &mut packet {
            Packet::Reply(reply) => {
                let accepted = matches!(reply.outcome, Outcome::Accepted { .. });
                assert_sometimes!(
                    accepted && !self.registry.quiet() && self.booked.any(),
                    "journal-sim: a write lands under faults after a helper moved"
                );
                assert_sometimes!(
                    accepted && self.had_one_proxy_leader((reply.client, reply.id)),
                    "journal-sim: a write lands with one proxy leader of three"
                );
                self.record(Event::Replied {
                    wire: (reply.client.0, reply.id.0),
                });
                self.back(&mut reply.client, &mut reply.id);
            }
            Packet::NotLeader { requests, .. } => {
                for request in requests {
                    self.back(&mut request.client, &mut request.id);
                }
            }
            Packet::Underway { requests, .. } => {
                self.progress.is_underway();
                for (client, id) in requests {
                    self.back(client, id);
                }
            }
            _ => {}
        }
        Ok(packet)
    }

    fn host(&self, address: &Address) -> String {
        self.inner.host(address)
    }

    fn moving(&self, address: &Address) -> Option<Moving> {
        let moving = self.inner.moving(address);
        if moving.is_some() {
            self.progress.link_moves();
        }
        if self.planted == Some(WriterBreak::WaitsForEver) {
            return Some(Moving {
                carried: 0,
                most: u64::MAX,
            });
        }
        moving
    }

    fn is_dead(&self, address: &Address) -> bool {
        self.inner.is_dead(address)
    }
}
