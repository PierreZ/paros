//! The writer mode of a seed, and the planted breaks of the two writer
//! rules of a many-writer journal (`specs/tla/many-writers/`).
//!
//! A many-writer journal does not deduplicate in its log: only the client
//! table runs a request once. So its writers follow two rules, and the
//! handle of paros-journal keeps both: a re-send keeps the request id, and
//! each client of the client table has one request in flight. Each planted
//! break is a thin wrapper around the network of the workload's handle
//! ([`Writers`]) that breaks one rule, and a judge must turn red on it:
//!
//! - [`WriterBreak::ResendNewId`] sends each copy of a request after the
//!   first under a new client of the table: the journal runs it again, and
//!   the judge of the writers sees one write at two places
//!   ([`crate::judge::writers`]).
//! - [`WriterBreak::Pipeline`] speaks for every pseudonym of the handle as
//!   one client of the table, with ids in the order of their first copy: two
//!   requests at once are then two requests of one client in flight. When
//!   the later one runs first, the table drops the earlier one as stale
//!   and nobody answers it: a writer of the quiet tail gets no answer.
//!
//! The wrapper maps the answers back to the request that the handle sent,
//! so the handle does not know.

use std::collections::BTreeMap;
use std::io;
use std::sync::{Mutex, PoisonError};

use moonpool_sim::{RandomProvider, SimContext};
use paros_consensus::journal::{ClientId, Request, RequestId};
use paros_journal::config::Address;
use paros_journal::ports::Network;
use paros_journal::wire::Packet;

use crate::operation::Writers as Mode;

/// The share of the seeds that run a many-writer journal.
const MANY_ODDS: f64 = 0.375;

/// The key of the writer mode of a seed in its state.
const WRITERS: &str = "journal-sim writers";

/// The writer mode of the seed: drawn once, from [`MANY_ODDS`], unless
/// `forced` names one.
#[must_use]
pub fn mode(ctx: &SimContext, forced: Option<Mode>) -> Mode {
    if let Some(mode) = forced {
        return mode;
    }
    if let Some(mode) = ctx.state().get::<Mode>(WRITERS) {
        return mode;
    }
    let mode = if ctx.random().random_bool(MANY_ODDS) {
        Mode::Many
    } else {
        Mode::One
    };
    ctx.state().publish(WRITERS, mode);
    mode
}

/// A planted break of a writer rule.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriterBreak {
    /// A copy of a request goes under a new client of the table: the
    /// journal runs it as a new request.
    ResendNewId,
    /// Every request of the handle speaks as one client of the table: two
    /// requests at once are two requests of one client in flight.
    Pipeline,
}

/// The ids on the wire for the requests of one handle, and back.
#[derive(Debug, Default)]
struct Ids {
    /// The wire id of each request of the handle, by its first copy.
    wire: BTreeMap<(ClientId, RequestId), (ClientId, RequestId)>,
    /// The request of the handle for each wire id.
    back: BTreeMap<(ClientId, RequestId), (ClientId, RequestId)>,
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
}

/// The high bits of the clients that a break makes up: a handle draws its
/// pseudonyms at random, and never one of these in a run.
const MADE_UP: u64 = 0xb0ba << 48;

impl<N> Writers<N> {
    /// The network `inner` of a handle of connection `connection`, with the
    /// break `planted`.
    pub fn new(inner: N, planted: Option<WriterBreak>, connection: u64) -> Self {
        Self {
            inner,
            planted,
            connection,
            ids: Mutex::new(Ids::default()),
        }
    }

    /// The request that goes on the wire for `request` of the handle.
    fn out(&self, mut request: Request) -> Request {
        let Some(planted) = self.planted else {
            return request;
        };
        let mut ids = self.ids.lock().unwrap_or_else(PoisonError::into_inner);
        let key = (request.client, request.id);
        let made_up = |next: u64| ClientId(MADE_UP | (self.connection << 32) | next);
        let wire = match (planted, ids.wire.get(&key).copied()) {
            // A copy after the first: a new client of the table.
            (WriterBreak::ResendNewId, Some(_)) => {
                ids.next += 1;
                (made_up(ids.next), RequestId(0))
            }
            (WriterBreak::ResendNewId, None) => key,
            (WriterBreak::Pipeline, Some(wire)) => wire,
            // One client for the whole handle, ids in the order of the
            // first copies.
            (WriterBreak::Pipeline, None) => {
                ids.next += 1;
                (made_up(0), RequestId(ids.next))
            }
        };
        ids.wire.entry(key).or_insert(wire);
        ids.back.insert(wire, key);
        (request.client, request.id) = wire;
        request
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
            Packet::Submit(request) => Packet::Submit(self.out(request)),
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
        let mut packet = self.inner.receive().await?;
        match &mut packet {
            Packet::Reply(reply) => self.back(&mut reply.client, &mut reply.id),
            Packet::NotLeader { requests, .. } => {
                for request in requests {
                    self.back(&mut request.client, &mut request.id);
                }
            }
            _ => {}
        }
        Ok(packet)
    }

    fn host(&self, address: &Address) -> String {
        self.inner.host(address)
    }
}
