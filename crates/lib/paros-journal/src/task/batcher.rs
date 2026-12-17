//! The loop of a batcher (Compartmentalized Paxos §4.1): it puts the
//! requests of many handles into one slot. It keeps nothing on disk and
//! knows no slot: a restart loses only the requests it holds, and their
//! handles send them again.
//!
//! The batcher keeps one lane of [`paros_consensus::batcher::Batcher`] and
//! sends a lane to the node that it believes leads when the lane holds
//! [`Tunables::batch_requests`] requests, or at its next beat. A node that
//! does not lead gives the batch back ([`Packet::NotLeader`]): the batcher
//! holds it, moves to the node of the hint (or to the next node when the
//! hint names none), and sends it again at its next beat. A leader that
//! went silent sends nothing back: the handle sends its request again, and
//! a copy of a request that this batcher already sent moves it to the next
//! node.
//!
//! [`Tunables::batch_requests`]: crate::config::Tunables::batch_requests

use std::collections::BTreeMap;
use std::time::Duration;

use paros_consensus::NodeId;
use paros_consensus::batcher::{Batch, BatchLimits, Batcher};
use paros_consensus::journal::{ClientId, Request, RequestId};

use crate::config::{Address, JournalConfig, Role};
use crate::ports::{Clock, Network};
use crate::race::{First, first};
use crate::task::{TaskError, after, next_beat_after};
use crate::wire::Packet;

/// Runs batcher `index` of the journal ([`JournalConfig::batchers`]) until
/// its network fails.
///
/// # Errors
///
/// The network failed ([`TaskError::Network`]), or the journal has no
/// batcher `index`.
///
/// # Panics
///
/// When a tunable is below its floor
/// ([`Tunables::assert_valid`](crate::config::Tunables::assert_valid)): a
/// programmer error.
pub async fn run_batcher<N, C>(
    config: &JournalConfig,
    index: usize,
    network: N,
    clock: C,
) -> Result<(), TaskError>
where
    N: Network,
    C: Clock,
{
    let Some(me) = config.batchers.get(index).cloned() else {
        return Err(TaskError::NotInJournal(Role::Batcher(index)));
    };
    config.tunables.assert_valid();
    let tick = config.tunables.tick;
    let mut lane = Lane::new(config, me);
    let mut next_beat = clock.now() + tick;
    loop {
        let wait = next_beat.saturating_sub(clock.now());
        // A due beat goes first: `first` polls the network before the clock,
        // so steady traffic would otherwise starve the flush of the lanes.
        if wait.is_zero() {
            lane.beat(&network, clock.now()).await;
            next_beat = next_beat_after(next_beat, tick, clock.now());
            continue;
        }
        match first(network.receive(), clock.sleep(wait)).await {
            First::Left(packet) => {
                let packet = packet.map_err(TaskError::Network)?;
                lane.take(&network, packet, clock.now()).await;
            }
            First::Right(()) => {
                lane.beat(&network, clock.now()).await;
                next_beat = next_beat_after(next_beat, tick, clock.now());
            }
        }
    }
}

/// The state of a batcher: its lane, the node it believes leads, and the
/// requests it sent lately.
struct Lane<'a> {
    config: &'a JournalConfig,
    me: Address,
    batcher: Batcher,
    nodes: Vec<NodeId>,
    /// The node that the batcher believes leads.
    leader: NodeId,
    /// Each request that the batcher sent within the last call timeout:
    /// the node it went to, and when.
    sent: BTreeMap<(ClientId, RequestId), (NodeId, Duration)>,
}

impl<'a> Lane<'a> {
    fn new(config: &'a JournalConfig, me: Address) -> Self {
        let tunables = config.tunables;
        let batcher = Batcher::new(BatchLimits {
            max_records: tunables.write_records,
            max_bytes: tunables.write_bytes,
            flush_requests: tunables.batch_requests,
        });
        let nodes: Vec<NodeId> = config.nodes.keys().copied().collect();
        Self {
            config,
            me,
            batcher,
            leader: config.members[0],
            nodes,
            sent: BTreeMap::new(),
        }
    }

    async fn take<N: Network>(&mut self, network: &N, packet: Packet, now: Duration) {
        match packet {
            Packet::Submit(request) => {
                self.resent(&request);
                let batches = self.batcher.push(self.config.journal, request);
                self.send(network, batches, now).await;
            }
            Packet::NotLeader { hint, requests } => {
                if requests.is_empty() {
                    return;
                }
                self.batcher.not_leader(Batch {
                    journal: self.config.journal,
                    requests,
                });
                match hint {
                    Some(hint) if hint != self.leader && self.nodes.contains(&hint) => {
                        probe!(
                            reachable,
                            "paros-journal: a batcher moves to the hinted leader"
                        );
                        self.leader = hint;
                    }
                    _ => self.leader = after(&self.nodes, self.leader),
                }
            }
            // Only requests and refused batches come to a batcher; anything
            // else is not for it.
            _ => {}
        }
    }

    /// A copy of a request that this batcher sent to the node it still
    /// believes leads: the handle heard no reply, so that node may be
    /// down. The batcher moves to the next node.
    fn resent(&mut self, request: &Request) {
        if let Some((node, _)) = self.sent.get(&(request.client, request.id))
            && *node == self.leader
        {
            probe!(
                reachable,
                "paros-journal: a batcher moves on after a client re-sent"
            );
            self.leader = after(&self.nodes, self.leader);
        }
    }

    /// The beat: flush the lane, and send the held batches again to the
    /// node that the batcher now believes leads.
    async fn beat<N: Network>(&mut self, network: &N, now: Duration) {
        let keep = self.config.tunables.call_timeout;
        self.sent
            .retain(|_, (_, at)| now.saturating_sub(*at) <= keep);
        let mut batches = self.batcher.tick();
        batches.extend(self.batcher.leader_changed());
        self.send(network, batches, now).await;
    }

    async fn send<N: Network>(&mut self, network: &N, batches: Vec<Batch>, now: Duration) {
        let Some(address) = self.config.nodes.get(&self.leader) else {
            return;
        };
        for batch in batches {
            probe!(reachable, "paros-journal: a batcher sends a batch");
            for request in &batch.requests {
                self.sent
                    .insert((request.client, request.id), (self.leader, now));
            }
            let packet = Packet::Propose {
                reply_to: self.me.clone(),
                requests: batch.requests,
            };
            let _ = network.send(address, packet).await;
        }
    }
}
