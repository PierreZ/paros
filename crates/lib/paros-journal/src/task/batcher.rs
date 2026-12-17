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
//! The network may repeat a packet or bring it late, so the batcher keeps
//! where each request is. A copy of a request that it holds, or sent less
//! than one resend period ago, goes nothing further. A refusal counts only
//! for the requests that the batcher sent to the refusing node and still
//! waits for: without this rule, each repeated refusal would send its
//! batch one more time, and the copies would grow at each hop.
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

/// The state of a batcher: its lane, the node it believes leads, and where
/// each request it took lately is.
struct Lane<'a> {
    config: &'a JournalConfig,
    me: Address,
    batcher: Batcher,
    nodes: Vec<NodeId>,
    /// The node that the batcher believes leads.
    leader: NodeId,
    /// Each request that the batcher holds, or sent within the last call
    /// timeout.
    requests: BTreeMap<(ClientId, RequestId), Place>,
}

/// Where a request of a batcher is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Place {
    /// In the lane, or in a batch that a node gave back, since the batcher
    /// took the request or the refusal: it goes out at the next beat at the
    /// latest.
    Held { since: Duration },
    /// Sent to `node`. `at` is when the batcher took the request (or the
    /// refusal that sent it again), not when the lane went out: a handle
    /// counts its resend period from its own send, so the next copy of a
    /// handle that heard nothing is one resend period after `at`.
    Sent { node: NodeId, at: Duration },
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
            requests: BTreeMap::new(),
        }
    }

    async fn take<N: Network>(&mut self, network: &N, packet: Packet, now: Duration) {
        match packet {
            Packet::Submit(request) => {
                // A request that no node takes would sink the batch it
                // rides in: it goes no further, and its client hears
                // nothing. A handle never sends one.
                if !self
                    .config
                    .tunables
                    .fits_batch(std::slice::from_ref(&request))
                {
                    return;
                }
                if !self.copy_goes(&request, now) {
                    return;
                }
                self.requests
                    .insert((request.client, request.id), Place::Held { since: now });
                let batches = self.batcher.push(self.config.journal, request);
                self.send(network, batches, now).await;
            }
            Packet::NotLeader {
                from,
                hint,
                requests,
            } => self.given_back(from, hint, requests, now),
            // Only requests and refused batches come to a batcher; anything
            // else is not for it.
            _ => {}
        }
    }

    /// Whether a request that a handle submitted goes out. A copy of a
    /// request that the batcher holds, or sent less than one resend period
    /// ago, does not: the network repeated it, or brought it late. An older
    /// copy means that the handle heard no reply: when the batcher sent the
    /// request to the node it still believes leads, that node may be down,
    /// and the batcher moves to the next node.
    fn copy_goes(&mut self, request: &Request, now: Duration) -> bool {
        match self.requests.get(&(request.client, request.id)) {
            None => true,
            Some(Place::Held { .. }) => {
                probe!(reachable, "paros-journal: a batcher drops a repeated copy");
                false
            }
            Some(Place::Sent { at, .. })
                if now.saturating_sub(*at) < self.config.tunables.resend =>
            {
                probe!(reachable, "paros-journal: a batcher drops a repeated copy");
                false
            }
            Some(Place::Sent { node, .. }) => {
                if *node == self.leader {
                    probe!(
                        reachable,
                        "paros-journal: a batcher moves on after a client re-sent"
                    );
                    self.leader = after(&self.nodes, self.leader);
                }
                true
            }
        }
    }

    /// Node `from` gave a batch back. The batcher holds the requests that
    /// it sent to that node and still waits for: a refusal that the network
    /// repeated, or that answers a copy the batcher already sent elsewhere,
    /// holds nothing. When `from` is the node the batcher believes leads,
    /// it moves to the node of the hint, or to the next node.
    fn given_back(
        &mut self,
        from: NodeId,
        hint: Option<NodeId>,
        requests: Vec<Request>,
        now: Duration,
    ) {
        let requests: Vec<Request> = requests
            .into_iter()
            .filter(|request| {
                matches!(
                    self.requests.get(&(request.client, request.id)),
                    Some(Place::Sent { node, .. }) if *node == from
                )
            })
            .collect();
        if requests.is_empty() {
            probe!(
                reachable,
                "paros-journal: a batcher ignores a stale refusal"
            );
            return;
        }
        for request in &requests {
            self.requests
                .insert((request.client, request.id), Place::Held { since: now });
        }
        self.batcher.not_leader(Batch {
            journal: self.config.journal,
            requests,
        });
        if from != self.leader {
            return;
        }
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

    /// The beat: flush the lane, and send the held batches again to the
    /// node that the batcher now believes leads.
    async fn beat<N: Network>(&mut self, network: &N, now: Duration) {
        let keep = self.config.tunables.call_timeout;
        self.requests.retain(|_, place| match place {
            Place::Held { .. } => true,
            Place::Sent { at, .. } => now.saturating_sub(*at) <= keep,
        });
        let mut batches = self.batcher.tick();
        batches.extend(self.batcher.leader_changed());
        self.send(network, batches, now).await;
        assert!(
            self.requests
                .values()
                .all(|place| matches!(place, Place::Sent { .. })),
            "a beat sends every request that the batcher holds"
        );
    }

    async fn send<N: Network>(&mut self, network: &N, batches: Vec<Batch>, now: Duration) {
        let address = self
            .config
            .nodes
            .get(&self.leader)
            .expect("the batcher believes in a node of the journal");
        for batch in batches {
            probe!(reachable, "paros-journal: a batcher sends a batch");
            for request in &batch.requests {
                let key = (request.client, request.id);
                let at = match self.requests.get(&key) {
                    Some(Place::Held { since }) => *since,
                    _ => now,
                };
                self.requests.insert(
                    key,
                    Place::Sent {
                        node: self.leader,
                        at,
                    },
                );
            }
            let packet = Packet::Propose {
                reply_to: self.me.clone(),
                requests: batch.requests,
            };
            let _ = network.send(address, packet).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::io;
    use std::pin::pin;
    use std::sync::Mutex;
    use std::task::{Context, Poll, Waker};

    use paros_consensus::journal::{ClientAddress, Entry, JournalId, LeaderUuid, Op, Seq};
    use paros_consensus::membership::MatchmakerId;

    use super::*;

    /// A network that keeps what it sent and never receives.
    #[derive(Default)]
    struct Sent(Mutex<Vec<(Address, Packet)>>);

    impl Sent {
        /// The node of each batch sent since the last call, and the
        /// requests of the batch.
        fn take(&self) -> Vec<(String, usize)> {
            std::mem::take(&mut *self.0.lock().unwrap())
                .into_iter()
                .map(|(to, packet)| match packet {
                    Packet::Propose { requests, .. } => (to.0, requests.len()),
                    other => panic!("a batcher sends only batches: {other:?}"),
                })
                .collect()
        }
    }

    impl Network for Sent {
        fn send(&self, to: &Address, packet: Packet) -> impl Future<Output = io::Result<()>> {
            self.0.lock().unwrap().push((to.clone(), packet));
            std::future::ready(Ok(()))
        }
        fn receive(&self) -> impl Future<Output = io::Result<Packet>> {
            std::future::pending()
        }
        fn host(&self, address: &Address) -> String {
            address.0.clone()
        }
    }

    /// Runs `step` to its end: the steps of a lane never wait.
    fn now<F: Future<Output = ()>>(step: F) {
        let mut cx = Context::from_waker(Waker::noop());
        assert!(
            matches!(pin!(step).poll(&mut cx), Poll::Ready(())),
            "a lane step never waits"
        );
    }

    fn config() -> JournalConfig {
        let nodes = [1, 2, 3].map(|n| (NodeId(n), Address(format!("node-{n}"))));
        let matchmakers = [(MatchmakerId(0), Address::from("mm-0"))];
        JournalConfig::new(JournalId(7), nodes, matchmakers)
            .with_batchers([Address::from("batcher-0")], [])
    }

    fn request(client: u64) -> Request {
        Request {
            client: ClientId(client),
            id: RequestId(0),
            reply_to: ClientAddress(b"handle".to_vec()),
            op: Op::Write(Entry {
                leader: LeaderUuid(1),
                seq: Seq(0),
                records: Vec::new(),
            }),
        }
    }

    const BEAT: Duration = Duration::from_millis(50);

    #[test]
    fn a_repeated_refusal_sends_its_batch_once() {
        let config = config();
        let network = Sent::default();
        let mut lane = Lane::new(&config, Address::from("batcher-0"));
        now(lane.take(&network, Packet::Submit(request(1)), Duration::ZERO));
        now(lane.beat(&network, BEAT));
        assert_eq!(network.take(), [("node-1".to_owned(), 1)]);
        let refusal = Packet::NotLeader {
            from: NodeId(1),
            hint: Some(NodeId(2)),
            requests: vec![request(1)],
        };
        // The network brings the refusal two times.
        now(lane.take(&network, refusal.clone(), BEAT));
        now(lane.take(&network, refusal.clone(), BEAT));
        now(lane.beat(&network, BEAT * 2));
        assert_eq!(network.take(), [("node-2".to_owned(), 1)]);
        // And one time more, after the batch went to node 2.
        now(lane.take(&network, refusal, BEAT * 2));
        now(lane.beat(&network, BEAT * 3));
        assert_eq!(network.take(), []);
    }

    #[test]
    fn a_refusal_of_another_node_moves_no_belief() {
        let config = config();
        let network = Sent::default();
        let mut lane = Lane::new(&config, Address::from("batcher-0"));
        now(lane.take(&network, Packet::Submit(request(1)), Duration::ZERO));
        now(lane.beat(&network, BEAT));
        network.take();
        // Node 3 got no batch of this batcher: its refusal is late noise.
        let noise = Packet::NotLeader {
            from: NodeId(3),
            hint: Some(NodeId(2)),
            requests: vec![request(1)],
        };
        now(lane.take(&network, noise, BEAT));
        assert_eq!(lane.leader, NodeId(1));
        now(lane.beat(&network, BEAT * 2));
        assert_eq!(network.take(), []);
    }

    #[test]
    fn a_copy_goes_again_only_after_a_resend_period() {
        let config = config();
        let resend = config.tunables.resend;
        let network = Sent::default();
        let mut lane = Lane::new(&config, Address::from("batcher-0"));
        now(lane.take(&network, Packet::Submit(request(1)), Duration::ZERO));
        // A copy that the network repeated while the batcher holds it.
        now(lane.take(&network, Packet::Submit(request(1)), Duration::ZERO));
        now(lane.beat(&network, BEAT));
        assert_eq!(network.take(), [("node-1".to_owned(), 1)]);
        // A copy that comes soon after the send.
        now(lane.take(&network, Packet::Submit(request(1)), BEAT * 2));
        now(lane.beat(&network, BEAT * 2));
        assert_eq!(network.take(), []);
        assert_eq!(lane.leader, NodeId(1));
        // The handle heard nothing for a resend period after its own send:
        // node 1 may be down. The lane went out one beat after the
        // request came, and the copy still goes.
        now(lane.take(&network, Packet::Submit(request(1)), resend));
        now(lane.beat(&network, BEAT + resend));
        assert_eq!(network.take(), [("node-2".to_owned(), 1)]);
    }
}
