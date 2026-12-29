//! The loop of a batcher (Compartmentalized Paxos §4.1): it puts the
//! requests of many handles into one slot. It keeps nothing on disk and
//! knows no slot: a restart loses only the requests it holds, and their
//! handles send them again.
//!
//! The batcher keeps one lane of [`paros_consensus::batcher::Batcher`] and
//! sends a lane to the node that it believes leads when the lane holds
//! [`Tunables::batch_requests`] requests, or once its first request waited
//! [`Tunables::batch_delay`]. A node that
//! does not lead gives the batch back ([`Packet::NotLeader`]): the batcher
//! holds it, moves to the node of the hint (or to the next node when the
//! hint names none), and sends it again at its next beat. A leader that
//! went silent, or that answers late, sends nothing back: the handle sends
//! its request again. A copy of a request that this batcher already sent
//! goes to every node of the journal at once, and so does the first copy that this
//! batcher sees when its number is above 1 (its handle heard no reply to a copy that went to
//! another batcher, or to its request before this one), as frankenpaxos's batcher
//! asks every leader who leads: the node that leads takes it, and the
//! batcher follows the first hint that a refusal of that copy names. So the
//! copy reaches the leader in one round trip, whatever number of nodes are
//! down, the batcher learns the leader from the first live node that knows
//! it, and it never leaves a slow leader that every other node still names.
//! Every node that the batcher knows may be lost for good, so it asks the
//! matchmakers too where the members are, for the next copy.
//!
//! A handle sends a request again, and the network may bring a copy late,
//! so the batcher keeps where each request is, and the highest number of a copy of it that it
//! took (a handle numbers the copies of a request from 1). A copy of a
//! request that it holds goes nothing further, and so does a copy whose
//! number is not above the highest: an older copy that the network
//! brought late (an equal number does not come; the check is defence in
//! depth). A copy with a higher number is a copy that the handle sent again
//! because it heard no reply, however late the network brought the copy
//! before it. A refusal counts only
//! for the requests that the batcher sent to the refusing node and still
//! waits for: without this rule, each repeated refusal would send its
//! batch one more time, and the copies would grow at each hop.
//!
//! [`Tunables::batch_delay`]: crate::config::Tunables::batch_delay
//! [`Tunables::batch_requests`]: crate::config::Tunables::batch_requests

use std::collections::BTreeMap;
use std::time::Duration;

use paros_consensus::NodeId;
use paros_consensus::batcher::{Batch, BatchLimits, Batcher};
use paros_consensus::journal::{ClientId, Request, RequestId};

use crate::config::{Address, AddressBook, JournalConfig, Place as Home, Role};
use crate::ports::{Clock, Network};
use crate::race::{First, first};
use crate::silence::Silence;
use crate::task::underway::{self, Underway, Wanted};
use crate::task::{TaskError, after, ask_matchmakers, learn_members, next_beat_after, send_alive};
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
    let role = Role::Batcher(index);
    let Some(Home {
        generation,
        address: me,
    }) = config.place(role)
    else {
        return Err(TaskError::NotInJournal(role));
    };
    config.tunables.assert_valid();
    let tick = config.tunables.tick;
    let mut lane = Lane::new(config, me);
    let mut next_beat = clock.now() + tick;
    loop {
        // What is due goes first: `first` polls the network before the
        // clock, so steady traffic would otherwise starve the lane.
        let now = clock.now();
        if next_beat <= now {
            lane.beat(&network, now).await;
            next_beat = next_beat_after(next_beat, tick, clock.now());
            continue;
        }
        if lane.due.is_some_and(|due| due <= now) {
            lane.flush(&network, now).await;
            continue;
        }
        let wake = lane.due.map_or(next_beat, |due| due.min(next_beat));
        if let First::Left(packet) =
            first(network.receive(), clock.sleep(wake.saturating_sub(now))).await
        {
            match packet.map_err(TaskError::Network)? {
                Packet::AskFeedback { reply_to, ask } => {
                    send_alive(&network, &reply_to, ask, (role, generation)).await;
                }
                packet => lane.take(&network, packet, clock.now()).await,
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
    /// When the requests of the lane go out at the latest: the first one
    /// then waited [`Tunables::batch_delay`](crate::config::Tunables::batch_delay).
    /// `None` while the lane is empty. A batch that a node gave back waits
    /// for the beat, so two nodes that name each other never trade it in a
    /// tight loop.
    due: Option<Duration>,
    /// Where each node is: the nodes of `config`, each node that a hint
    /// named with its address (#1869 (pool refills)), and each member that
    /// a matchmaker named ([`learn_members`]).
    book: AddressBook,
    /// The node that the batcher believes leads.
    leader: NodeId,
    /// Each request that the batcher holds, or sent within the last call
    /// timeout.
    requests: BTreeMap<(ClientId, RequestId), Known>,
    /// The time of the batcher for the age of a request. It stands while a
    /// batch moves on a link to a node.
    silence: Silence,
    /// The word to the handles meanwhile.
    underway: Underway,
    /// Whether the batcher sent a copy to every node since its belief last
    /// moved: it follows the first hint of a refusal of such a copy.
    asking: bool,
}

/// A request that a batcher took lately.
struct Known {
    /// Where it is.
    place: Place,
    /// The highest number of a copy of it that the batcher took.
    copy: u32,
    /// The handle that waits for it, and its name there.
    asked: Option<(Address, Wanted)>,
}

/// Where a request of a batcher is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Place {
    /// In the lane, or in a batch that a node gave back, since the batcher
    /// took the request or the refusal: it goes out at the next beat at the
    /// latest, and a request of the lane once its delay ends.
    Held { since: Duration },
    /// Sent to `to`. `at` is when the batcher took the request (or the
    /// refusal that sent it again), not when the lane went out: the
    /// batcher forgets the request one call timeout after `at`.
    Sent { to: To, at: Duration },
}

/// Where a copy of a request that a handle submitted goes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Route {
    /// Into the lane: the batcher holds no copy of the request.
    Lane,
    /// Nowhere: an older copy that the network brought late.
    Drop,
    /// To every node: the handle heard no reply.
    Ask,
}

/// Where a batcher sent a request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum To {
    /// To the node that the batcher believed leads.
    Node(NodeId),
    /// To every node of the journal: a copy that a handle sent again.
    Every,
}

impl<'a> Lane<'a> {
    fn new(config: &'a JournalConfig, me: Address) -> Self {
        let tunables = config.tunables;
        let batcher = Batcher::new(BatchLimits {
            max_records: tunables.write_records,
            max_bytes: tunables.write_bytes,
            flush_requests: tunables.batch_requests,
        });
        Self {
            config,
            me,
            batcher,
            due: None,
            leader: config.members[0],
            book: AddressBook::new(config),
            requests: BTreeMap::new(),
            silence: Silence::new(Duration::ZERO),
            underway: Underway::default(),
            asking: false,
        }
    }

    async fn take<N: Network>(&mut self, network: &N, packet: Packet, now: Duration) {
        let age = self.age(network, now);
        match packet {
            Packet::Submit { request, copy } => {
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
                match self.copy_goes(&request, copy) {
                    Route::Drop => return,
                    Route::Ask => return self.ask_every_node(network, request, copy, age).await,
                    Route::Lane => {}
                }
                self.requests.insert(
                    (request.client, request.id),
                    Known {
                        place: Place::Held { since: age },
                        copy,
                        asked: underway::asked(&request),
                    },
                );
                let batches = self.batcher.push(self.config.journal, request);
                // A lane that went out leaves at most this request behind.
                let due = now + self.config.tunables.batch_delay;
                self.due = match self.due {
                    _ if self.batcher.pending() == 0 => None,
                    Some(first) if batches.is_empty() => Some(first),
                    _ => Some(due),
                };
                self.send(network, batches, age).await;
            }
            Packet::NotLeader {
                from,
                hint,
                at,
                requests,
            } => {
                if let (Some(hint), Some(at)) = (hint, at) {
                    self.book.admit(hint, at);
                }
                self.given_back(from, hint, requests, age);
            }
            Packet::Feedback { feedback, .. } => learn_members(&mut self.book, &feedback),
            // Only requests, refused batches and the feedback of the
            // matchmakers come to the lane; anything else is not for it.
            _ => {}
        }
    }

    /// The time at `now` for the age of a request ([`Lane::silence`]).
    fn age<N: Network>(&mut self, network: &N, now: Duration) -> Duration {
        let nodes = self.book.nodes().values();
        let moving = nodes.filter_map(|node| Some((node.clone(), network.moving(node)?)));
        let moving = moving.collect();
        let tunables = &self.config.tunables;
        self.silence.at(now, false, moving, tunables)
    }

    /// Where copy `copy` of a request that a handle submitted goes. A copy
    /// of a request that the batcher holds goes nowhere (the held one goes out
    /// soon), and so does a copy whose number is not above the highest
    /// that the batcher took: the network brought it late.
    /// A higher number means that the handle heard no reply: the node that
    /// the batcher believes leads may be down or slow, so the copy asks
    /// every node.
    fn copy_goes(&mut self, request: &Request, copy: u32) -> Route {
        match self.requests.get_mut(&(request.client, request.id)) {
            None if copy > 1 => Route::Ask,
            None => Route::Lane,
            Some(known) if matches!(known.place, Place::Sent { .. }) && copy > known.copy => {
                Route::Ask
            }
            Some(known) => {
                probe!(reachable, "paros-journal: a batcher drops a repeated copy");
                known.copy = known.copy.max(copy);
                Route::Drop
            }
        }
    }

    /// Sends a copy that a handle sent again to every node of the journal,
    /// alone in its batch: the node that leads takes it, and each other
    /// node gives it back with its hint. The matchmakers and the controllers
    /// name the members that the batcher does not know, for the next copy.
    async fn ask_every_node<N: Network>(
        &mut self,
        network: &N,
        request: Request,
        copy: u32,
        age: Duration,
    ) {
        probe!(
            reachable,
            "paros-journal: a batcher asks every node on a client resend"
        );
        self.requests.insert(
            (request.client, request.id),
            Known {
                place: Place::Sent {
                    to: To::Every,
                    at: age,
                },
                copy,
                asked: underway::asked(&request),
            },
        );
        self.asking = true;
        let packet = Packet::Propose {
            reply_to: self.me.clone(),
            requests: vec![request],
        };
        for address in self.book.nodes().values() {
            let _ = network.send(address, packet.clone()).await;
        }
        ask_matchmakers(network, self.book.guides(), &self.me).await;
    }

    /// Node `from` gave a batch back. The batcher holds the requests that
    /// it sent to that node alone and still waits for: a refusal that came
    /// late, or that answers a copy the batcher already sent
    /// elsewhere, holds nothing. When `from` is the node the batcher
    /// believes leads, it moves to the node of the hint, or to the next
    /// node. A refusal of a copy sent to every node holds nothing (the node
    /// that leads took that copy), and the batcher follows its hint when it
    /// is the first hint since it asked.
    fn given_back(
        &mut self,
        from: NodeId,
        hint: Option<NodeId>,
        requests: Vec<Request>,
        age: Duration,
    ) {
        let sent_to = |request: &Request| {
            let known = self.requests.get(&(request.client, request.id))?;
            match known.place {
                Place::Sent { to, .. } => Some(to),
                Place::Held { .. } => None,
            }
        };
        let asked = requests
            .iter()
            .any(|request| sent_to(request) == Some(To::Every));
        let requests: Vec<Request> = requests
            .into_iter()
            .filter(|request| sent_to(request) == Some(To::Node(from)))
            .collect();
        let valid = hint.filter(|hint| self.book.knows(*hint));
        if asked
            && self.asking
            && let Some(hint) = valid
        {
            probe!(
                reachable,
                "paros-journal: a batcher follows the first hint it asked for"
            );
            self.asking = false;
            self.leader = hint;
        }
        if requests.is_empty() {
            if !asked {
                probe!(
                    reachable,
                    "paros-journal: a batcher ignores a stale refusal"
                );
            }
            return;
        }
        for request in &requests {
            self.move_to((request.client, request.id), Place::Held { since: age });
        }
        self.batcher.not_leader(Batch {
            journal: self.config.journal,
            requests,
        });
        if from != self.leader {
            return;
        }
        match valid {
            Some(hint) if hint != self.leader => {
                probe!(
                    reachable,
                    "paros-journal: a batcher moves to the hinted leader"
                );
                self.leader = hint;
            }
            _ => {
                let nodes: Vec<NodeId> = self.book.nodes().keys().copied().collect();
                self.leader = after(&nodes, self.leader);
            }
        }
        self.asking = false;
    }

    /// Sends the requests of the lane, whose first one waited its delay.
    async fn flush<N: Network>(&mut self, network: &N, now: Duration) {
        self.due = None;
        let age = self.age(network, now);
        let batches = self.batcher.tick();
        self.send(network, batches, age).await;
    }

    /// The beat: flush the lane, and send the held batches again to the
    /// node that the batcher now believes leads. While a batch moves to a
    /// node, the handles hear that their requests are on their way.
    async fn beat<N: Network>(&mut self, network: &N, now: Duration) {
        let keep = self.config.tunables.call_timeout;
        let age = self.age(network, now);
        self.requests.retain(|_, known| match known.place {
            Place::Held { .. } => true,
            Place::Sent { at, .. } => age.saturating_sub(at) <= keep,
        });
        if self.silence.stands() && self.underway.is_due(now, &self.config.tunables) {
            let held = self.requests.values();
            underway::tell(network, held.filter_map(|known| known.asked.clone())).await;
        }
        self.due = None;
        let mut batches = self.batcher.tick();
        batches.extend(self.batcher.leader_changed());
        self.send(network, batches, age).await;
        assert!(
            self.requests
                .values()
                .all(|known| matches!(known.place, Place::Sent { .. })),
            "a beat sends every request that the batcher holds"
        );
    }

    /// Moves a request that the batcher took to `place`, and keeps the
    /// highest number of a copy of it.
    fn move_to(&mut self, key: (ClientId, RequestId), place: Place) {
        if let Some(known) = self.requests.get_mut(&key) {
            known.place = place;
        }
    }

    async fn send<N: Network>(&mut self, network: &N, batches: Vec<Batch>, age: Duration) {
        let address = self
            .book
            .get(self.leader)
            .expect("the batcher believes in a node it knows")
            .clone();
        for batch in batches {
            probe!(reachable, "paros-journal: a batcher sends a batch");
            for request in &batch.requests {
                let key = (request.client, request.id);
                let at = match self.requests.get(&key).map(|known| known.place) {
                    Some(Place::Held { since }) => since,
                    _ => age,
                };
                self.move_to(
                    key,
                    Place::Sent {
                        to: To::Node(self.leader),
                        at,
                    },
                );
            }
            let packet = Packet::Propose {
                reply_to: self.me.clone(),
                requests: batch.requests,
            };
            let _ = network.send(&address, packet).await;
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

    use paros_consensus::Value;
    use paros_consensus::journal::{ClientAddress, Entry, JournalId, LeaderUuid, Op, Seq};
    use paros_consensus::membership::MatchmakerId;

    use super::*;
    use crate::task::tests::feedback_naming_node_9;

    /// A network that keeps what it sent and never receives. Data moves on
    /// its links while its flag is set.
    #[derive(Default)]
    struct Sent(Mutex<Vec<(Address, Packet)>>, Mutex<bool>);

    impl Sent {
        /// The node of each batch sent since the last call, and the
        /// requests of the batch.
        fn take(&self) -> Vec<(String, usize)> {
            std::mem::take(&mut *self.0.lock().unwrap())
                .into_iter()
                .filter_map(|(to, packet)| match packet {
                    Packet::Propose { requests, .. } => Some((to.0, requests.len())),
                    Packet::AskFeedback { .. } if to.0.starts_with("mm-") => None,
                    other => panic!("a batcher sends only batches and asks: {other:?}"),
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

        fn moving(&self, _address: &Address) -> Option<paros_consensus::links::Moving> {
            let moving = self.1.lock().unwrap();
            moving.then_some(paros_consensus::links::Moving {
                carried: 1,
                most: 1 << 20,
            })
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

    /// Copy `copy` of the request of `client`.
    fn submit(client: u64, copy: u32) -> Packet {
        Packet::Submit {
            request: request(client),
            copy,
        }
    }

    const BEAT: Duration = Duration::from_millis(50);

    #[test]
    fn a_repeated_refusal_sends_its_batch_once() {
        let config = config();
        let network = Sent::default();
        let mut lane = Lane::new(&config, Address::from("batcher-0"));
        now(lane.take(&network, submit(1, 1), Duration::ZERO));
        now(lane.beat(&network, BEAT));
        assert_eq!(network.take(), [("node-1".to_owned(), 1)]);
        let refusal = Packet::NotLeader {
            from: NodeId(1),
            hint: Some(NodeId(2)),
            at: None,
            requests: vec![request(1)],
        };
        // The refusal comes two times.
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
    fn a_batcher_tells_the_handle_while_its_batch_moves() {
        let config = config();
        let network = Sent::default();
        let mut lane = Lane::new(&config, Address::from("batcher-0"));
        let handle = Address::from("handle");
        let mut one = request(1);
        one.reply_to = handle.to_client();
        let submit = Packet::Submit {
            request: one,
            copy: 1,
        };
        now(lane.take(&network, submit, Duration::ZERO));
        now(lane.beat(&network, BEAT));
        assert_eq!(network.take(), [("node-1".to_owned(), 1)]);
        *network.1.lock().unwrap() = true;
        for beat in 2..=11 {
            now(lane.beat(&network, BEAT * beat));
        }
        let word = Packet::Underway {
            requests: vec![(ClientId(1), RequestId(0))],
            calls: Vec::new(),
            rounds: Vec::new(),
            basis: false,
        };
        // Ten beats are one re-send period: two words.
        let sent = std::mem::take(&mut *network.0.lock().unwrap());
        assert_eq!(sent, vec![(handle, word); 2]);
        *network.1.lock().unwrap() = false;
        for beat in 12..=21 {
            now(lane.beat(&network, BEAT * beat));
        }
        assert_eq!(network.take(), [], "a silent link is no word");
    }

    #[test]
    fn a_request_waits_one_batch_delay_and_no_beat() {
        let config = config();
        let delay = config.tunables.batch_delay;
        let network = Sent::default();
        let mut lane = Lane::new(&config, Address::from("batcher-0"));
        assert_eq!(lane.due, None);
        now(lane.take(&network, submit(1, 1), delay));
        // A second request joins the batch and moves no deadline.
        now(lane.take(&network, submit(2, 1), delay * 3 / 2));
        assert_eq!(lane.due, Some(delay * 2));
        assert_eq!(network.take(), []);
        now(lane.flush(&network, delay * 2));
        assert_eq!(network.take(), [("node-1".to_owned(), 2)]);
        assert_eq!(lane.due, None);
        // A refused batch waits for the beat, not for the delay.
        let refusal = Packet::NotLeader {
            from: NodeId(1),
            hint: Some(NodeId(2)),
            at: None,
            requests: vec![request(1), request(2)],
        };
        now(lane.take(&network, refusal, delay * 3));
        assert_eq!(lane.due, None);
        now(lane.flush(&network, delay * 4));
        assert_eq!(network.take(), []);
        now(lane.beat(&network, BEAT));
        assert_eq!(network.take(), [("node-2".to_owned(), 2)]);
    }

    #[test]
    fn a_request_that_a_full_batch_leaves_waits_its_own_delay() {
        let mut config = config();
        config.tunables.write_records = 1;
        let delay = config.tunables.batch_delay;
        let one_record = |client| {
            let mut request = request(client);
            let Op::Write(entry) = &mut request.op else {
                unreachable!("the test request writes");
            };
            entry.records.push(Value::new(vec![1]));
            Packet::Submit { request, copy: 1 }
        };
        let network = Sent::default();
        let mut lane = Lane::new(&config, Address::from("batcher-0"));
        now(lane.take(&network, one_record(1), Duration::ZERO));
        // Two records pass the limit: the first request goes out.
        now(lane.take(&network, one_record(2), delay / 2));
        assert_eq!(network.take(), [("node-1".to_owned(), 1)]);
        assert_eq!(lane.due, Some(delay / 2 + delay));
    }

    /// A clock whose sleeps end at once and move it on, and a network that
    /// brings one request at 10 ms, notes when a batch goes out, and then
    /// fails.
    #[derive(Default)]
    struct OneRequest {
        now: Mutex<Duration>,
        came: Mutex<bool>,
        sent: Mutex<Option<Duration>>,
    }

    impl Clock for &OneRequest {
        fn now(&self) -> Duration {
            *self.now.lock().unwrap()
        }
        async fn sleep(&self, duration: Duration) {
            *self.now.lock().unwrap() += duration;
        }
    }

    impl Network for &OneRequest {
        fn send(&self, _: &Address, _: Packet) -> impl Future<Output = io::Result<()>> {
            *self.sent.lock().unwrap() = Some(Clock::now(self));
            std::future::ready(Ok(()))
        }
        async fn receive(&self) -> io::Result<Packet> {
            if self.sent.lock().unwrap().is_some() {
                return Err(io::Error::other("the test ends"));
            }
            if !std::mem::replace(&mut *self.came.lock().unwrap(), true) {
                *self.now.lock().unwrap() = Duration::from_millis(10);
                return Ok(submit(1, 1));
            }
            std::future::pending().await
        }
        fn host(&self, address: &Address) -> String {
            address.0.clone()
        }

        fn moving(&self, _address: &Address) -> Option<paros_consensus::links::Moving> {
            None
        }
    }

    #[test]
    fn the_loop_sends_a_lone_request_after_the_delay() {
        let config = config();
        let world = OneRequest::default();
        now(async {
            let end = run_batcher(&config, 0, &world, &world).await;
            assert!(matches!(end, Err(TaskError::Network(_))));
        });
        let sent = world.sent.lock().unwrap().expect("the request goes out");
        assert_eq!(
            sent,
            Duration::from_millis(10) + config.tunables.batch_delay
        );
        assert!(sent < config.tunables.tick);
    }

    #[test]
    fn a_full_lane_leaves_no_deadline() {
        let config = config();
        let full = config.tunables.batch_requests;
        let network = Sent::default();
        let mut lane = Lane::new(&config, Address::from("batcher-0"));
        for client in 1..=full as u64 {
            now(lane.take(&network, submit(client, 1), Duration::ZERO));
        }
        assert_eq!(network.take(), [("node-1".to_owned(), full)]);
        assert_eq!(lane.due, None);
    }

    #[test]
    fn a_refusal_of_another_node_moves_no_belief() {
        let config = config();
        let network = Sent::default();
        let mut lane = Lane::new(&config, Address::from("batcher-0"));
        now(lane.take(&network, submit(1, 1), Duration::ZERO));
        now(lane.beat(&network, BEAT));
        network.take();
        // Node 3 got no batch of this batcher: its refusal is late noise.
        let noise = Packet::NotLeader {
            from: NodeId(3),
            hint: Some(NodeId(2)),
            at: None,
            requests: vec![request(1)],
        };
        now(lane.take(&network, noise, BEAT));
        assert_eq!(lane.leader, NodeId(1));
        now(lane.beat(&network, BEAT * 2));
        assert_eq!(network.take(), []);
    }

    #[test]
    fn a_copy_goes_again_only_when_the_handle_sent_it_again() {
        let config = config();
        let resend = config.tunables.resend;
        let network = Sent::default();
        let mut lane = Lane::new(&config, Address::from("batcher-0"));
        now(lane.take(&network, submit(1, 1), Duration::ZERO));
        // A copy that comes twice while the batcher holds it.
        now(lane.take(&network, submit(1, 1), Duration::ZERO));
        now(lane.beat(&network, BEAT));
        assert_eq!(network.take(), [("node-1".to_owned(), 1)]);
        // The same copy, late: even after a resend period it goes
        // nowhere.
        now(lane.take(&network, submit(1, 1), resend * 2));
        now(lane.beat(&network, resend * 2));
        assert_eq!(network.take(), []);
        assert_eq!(lane.leader, NodeId(1));
        // The handle heard nothing and sent copy 2. The network brought
        // copy 1 late and copy 2 fast, so copy 2 comes soon after copy 1:
        // it still goes, to every node at once.
        now(lane.take(&network, submit(1, 2), resend * 2 + BEAT));
        assert_eq!(network.take(), every_node());
        // Copy 2 again, late: nothing.
        now(lane.take(&network, submit(1, 2), resend * 2 + BEAT));
        now(lane.beat(&network, resend * 3));
        assert_eq!(network.take(), []);
    }

    #[test]
    fn a_first_copy_after_silence_asks_every_node() {
        let config = config();
        let network = Sent::default();
        let mut lane = Lane::new(&config, Address::from("batcher-0"));
        // Node 1 is gone, and the caller of each request gives up before
        // its handle sends it again. The handle numbers the next one from 2.
        now(lane.take(&network, submit(1, 1), Duration::ZERO));
        now(lane.beat(&network, BEAT));
        assert_eq!(network.take(), [("node-1".to_owned(), 1)]);
        now(lane.take(&network, submit(2, 2), BEAT * 2));
        assert_eq!(network.take(), every_node());
    }

    /// One batch of one request to each node.
    fn every_node() -> Vec<(String, usize)> {
        (1..=3).map(|n| (format!("node-{n}"), 1)).collect()
    }

    #[test]
    fn a_copy_sent_again_finds_the_leader_in_one_round_trip() {
        let config = config();
        let resend = config.tunables.resend;
        let network = Sent::default();
        let mut lane = Lane::new(&config, Address::from("batcher-0"));
        now(lane.take(&network, submit(1, 1), Duration::ZERO));
        now(lane.beat(&network, BEAT));
        assert_eq!(network.take(), [("node-1".to_owned(), 1)]);
        // Node 1 is down. The handle sends again: the copy asks every node.
        now(lane.take(&network, submit(1, 2), resend));
        assert_eq!(network.take(), every_node());
        // Node 2 leads and takes the copy; node 3 gives it back and names
        // node 2. The refusal holds nothing: node 2 took the copy.
        let refusal = |from: u64, hint: u64| Packet::NotLeader {
            from: NodeId(from),
            hint: Some(NodeId(hint)),
            at: None,
            requests: vec![request(1)],
        };
        now(lane.take(&network, refusal(3, 2), resend + BEAT));
        assert_eq!(lane.leader, NodeId(2));
        now(lane.beat(&network, resend + BEAT * 2));
        assert_eq!(network.take(), []);
        // A later refusal of the same copy, with a stale hint, moves
        // nothing: the batcher follows the first hint it asked for.
        now(lane.take(&network, refusal(1, 3), resend + BEAT * 2));
        assert_eq!(lane.leader, NodeId(2));
        // The next request goes to node 2 alone.
        now(lane.take(&network, submit(2, 1), resend + BEAT * 3));
        now(lane.beat(&network, resend + BEAT * 4));
        assert_eq!(network.take(), [("node-2".to_owned(), 1)]);
    }

    /// Every node of the `JournalConfig` is lost, and the journal lives on
    /// node 9: only a matchmaker names it.
    #[test]
    fn a_copy_sent_again_reaches_a_member_that_a_matchmaker_named() {
        let config = config();
        let resend = config.tunables.resend;
        let network = Sent::default();
        let mut lane = Lane::new(&config, Address::from("batcher-0"));
        now(lane.take(&network, submit(1, 1), Duration::ZERO));
        now(lane.beat(&network, BEAT));
        now(lane.take(&network, submit(1, 2), resend));
        let asked = network.0.lock().unwrap().iter().any(|(to, packet)| {
            to.0 == "mm-0"
                && matches!(packet, Packet::AskFeedback { reply_to, .. } if *reply_to == lane.me)
        });
        assert!(
            asked,
            "the batcher asks the matchmaker where the members are"
        );
        network.take();
        now(lane.take(&network, feedback_naming_node_9(), resend + BEAT));
        now(lane.take(&network, submit(1, 3), resend * 2));
        let mut expected = every_node();
        expected.push(("node-9".to_owned(), 1));
        assert_eq!(network.take(), expected);
    }

    /// Each matchmaker that the batcher knows may be lost for good, as each
    /// node: it asks the controllers too.
    #[test]
    fn a_batcher_with_no_live_matchmaker_asks_the_controllers() {
        let config = config().with_controllers([(NodeId(100), Address::from("controller"))]);
        let resend = config.tunables.resend;
        let network = Sent::default();
        let mut lane = Lane::new(&config, Address::from("batcher-0"));
        now(lane.take(&network, submit(1, 1), Duration::ZERO));
        now(lane.beat(&network, BEAT));
        now(lane.take(&network, submit(1, 2), resend));
        let asked = network.0.lock().unwrap().iter().any(|(to, packet)| {
            to.0 == "controller"
                && matches!(packet, Packet::AskFeedback { reply_to, .. } if *reply_to == lane.me)
        });
        assert!(
            asked,
            "the batcher asks the controller where the members are"
        );
    }

    #[test]
    fn a_slow_leader_that_every_node_names_keeps_its_batcher() {
        let config = config();
        let resend = config.tunables.resend;
        let network = Sent::default();
        let mut lane = Lane::new(&config, Address::from("batcher-0"));
        now(lane.take(&network, submit(1, 1), Duration::ZERO));
        now(lane.beat(&network, BEAT));
        network.take();
        // Node 1 leads but answers late: the copy asks every node, and the
        // other nodes name node 1.
        now(lane.take(&network, submit(1, 2), resend));
        network.take();
        let refusal = Packet::NotLeader {
            from: NodeId(2),
            hint: Some(NodeId(1)),
            at: None,
            requests: vec![request(1)],
        };
        now(lane.take(&network, refusal, resend + BEAT));
        assert_eq!(lane.leader, NodeId(1));
    }
}
