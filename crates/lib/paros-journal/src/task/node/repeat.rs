//! The beat that a leader repeats while it waits for its disk, and the answer
//! to a beat that a follower repeats ([`crate::task::disk_wait`]).
//!
//! On a slow disk one call of the storage outlasts the election timeout of the
//! followers, and a leader that works would lose its journal at each of them. A
//! follower is silent in the same way: the leader misses its answers, and the
//! controller replaces a member that works (`Policy::silent_windows` of
//! `paros-controller`), again and again on slow disks (#2189 (a move takes 102 s)).
//! So the node sends its last beat, or its last answer, again, each time that a tick
//! went by since it left. The time runs from the packet and not from the call: many
//! short calls in a row keep a node as silent as a long one.
//!
//! A repeated beat promises nothing new: the node led at its ballot when it sent
//! it, and the log positions in it only grow, so it says what an
//! older beat that comes late says. The followers answer it as they
//! answer each beat, and the leader counts the answers once its disk answers.
//! A repeated answer is a copy that the network could make: its positions only
//! grow too, and it names the beat that it answered, so the leader still sees that
//! this member is late and sends its rounds to another column of a grid. It also
//! says what the disk of this member does ([`Message::HeartbeatAck`]), so the leader
//! does not take the vote that waits for that disk for a lost one, and does not send
//! the values again.
//!
//! A copy goes to where each receiver is now: a replica can move during a long
//! call, and its new place must hear the leader.
//!
//! A follower that hears no new beat goes silent: the copies of one answer count over
//! many calls, while its disk moves nothing.

use std::time::Duration;

use paros_consensus::links::Moving;
use paros_consensus::node::NodeRole;
use paros_consensus::{Ballot, ColocatedNode, Message, NodeId};

use crate::config::AddressBook;
use crate::ports::Network;
use crate::wire::Packet;

/// What the last packets of a node said.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Said {
    /// It leads: a beat to every learner.
    #[default]
    Beat,
    /// It follows: the answer to a beat, and how many copies of it left.
    Answer { copies: u64 },
}

/// The last beat that a node sent as a leader, or its last answer to one.
#[derive(Debug, Default)]
pub(crate) struct LastBeat {
    said: Said,
    ballot: Ballot,
    /// Who gets it.
    to: Vec<NodeId>,
    /// The packet, `None` before the first one.
    packet: Option<Packet>,
    /// When it left, the last time.
    at: Duration,
}

impl LastBeat {
    /// The beat of `ballot`, as the node sent it at `at`. A node can send the
    /// beat of a ballot that it left since: a campaign began in the same batch.
    pub(super) fn new(ballot: Ballot, (to, packet): (Vec<NodeId>, Packet), at: Duration) -> Self {
        Self {
            said: Said::Beat,
            ballot,
            to,
            packet: Some(packet),
            at,
        }
    }

    /// The answer to a beat of `ballot`, as the node sent it at `at`.
    pub(super) fn answer(
        ballot: Ballot,
        (to, packet): (Vec<NodeId>, Packet),
        at: Duration,
    ) -> Self {
        Self {
            said: Said::Answer { copies: 0 },
            ..Self::new(ballot, (to, packet), at)
        }
    }

    /// Whether `core` may repeat now what it said.
    ///
    /// A beat: one of its own, while it still leads or opens a new round itself. A
    /// leader can leave the ballot of its beat in the batch that it writes, for a
    /// new round or for the next step of a move. Until that batch is durable,
    /// the followers know nothing of the new ballot, and would campaign against
    /// it.
    ///
    /// An answer: while it follows that leader and promised no later ballot, as
    /// the answer said.
    fn holds(&self, core: &ColocatedNode) -> bool {
        if self.packet.is_none() {
            return false;
        }
        match self.said {
            Said::Beat => {
                core.role() != NodeRole::Follower && core.ballot().node == self.ballot.node
            }
            Said::Answer { .. } => {
                core.role() == NodeRole::Follower
                    && core.leader() == Some(self.ballot.node)
                    && core.hard_state().max_promised_ballot <= self.ballot
            }
        }
    }

    /// This packet, while `core` may repeat it.
    pub(super) fn held_by(&mut self, core: &ColocatedNode) -> Option<&mut Self> {
        self.holds(core).then_some(self)
    }

    /// Drops the beat at the first tick at which `core` does not lead: a later
    /// campaign has nothing to do with that leadership. It drops an answer at
    /// the first tick at which `core` may not repeat it.
    pub(super) fn age(&mut self, core: &ColocatedNode) {
        let stays = match self.said {
            Said::Beat => core.is_leader(),
            Said::Answer { .. } => self.holds(core),
        };
        if !stays {
            *self = Self::default();
        }
    }

    /// When it left, the last time.
    pub(crate) fn at(&self) -> Duration {
        self.at
    }

    /// The copies of this packet that left with no progress of the disk since, over
    /// all calls of the storage. A beat starts again at each call.
    pub(crate) fn copies(&self) -> u64 {
        match self.said {
            Said::Beat => 0,
            Said::Answer { copies } => copies,
        }
    }

    /// Notes the count of [`Self::copies`].
    pub(crate) fn copied(&mut self, still: u64) {
        if let Said::Answer { copies } = &mut self.said {
            *copies = still;
        }
    }

    /// Sends it again at `now`, to where each receiver is. An answer says what the
    /// disk of this node does.
    pub(crate) async fn again(
        &mut self,
        book: &AddressBook,
        network: &impl Network,
        now: Duration,
        moving: Moving,
    ) {
        self.at = now;
        let Some(mut packet) = self.packet.clone() else {
            return;
        };
        match self.said {
            Said::Beat => {
                probe!(
                    reachable,
                    "paros-journal: a leader repeats its beat during a disk wait"
                );
            }
            Said::Answer { .. } => {
                probe!(
                    reachable,
                    "paros-journal: a follower repeats its answer in a disk wait"
                );
                if let Packet::Peer {
                    message: Message::HeartbeatAck { disk, .. },
                    ..
                } = &mut packet
                {
                    *disk = Some(moving);
                }
            }
        }
        for to in self.to.iter().filter_map(|to| book.get(*to)) {
            // A packet that does not leave is lost, as any packet can be.
            let _ = network.send(&to, packet.clone()).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::{Cell, RefCell};
    use std::collections::BTreeSet;
    use std::future::{Future, poll_fn};
    use std::io;
    use std::pin::pin;
    use std::task::{Context, Poll, Waker};

    use paros_consensus::Slot;
    use paros_consensus::contract::MemStorage;
    use paros_consensus::journal::JournalId;
    use paros_consensus::membership::MatchmakerId;

    use super::*;
    use crate::config::{Address, JournalConfig, Place, Role, Tunables, replica_node_id};
    use crate::ports::{Clock, DiskProgress};
    use crate::task::disk_wait::{Around, DiskWait};

    const TICK: Duration = Duration::from_millis(50);

    /// The time, and when each packet left. A wait passes at once, unless a
    /// `work` ends before it.
    #[derive(Default)]
    struct World {
        now: Cell<Duration>,
        ends: Cell<Duration>,
        sent: RefCell<Vec<Duration>>,
        to: RefCell<Vec<Address>>,
    }

    impl Clock for &World {
        fn now(&self) -> Duration {
            self.now.get()
        }

        async fn sleep(&self, duration: Duration) {
            let until = self.now.get() + duration;
            self.now.set(until.min(self.ends.get()));
            if self.now.get() < until {
                std::future::pending::<()>().await;
            }
        }
    }

    impl Network for &World {
        fn send(&self, to: &Address, _packet: Packet) -> impl Future<Output = io::Result<()>> {
            self.sent.borrow_mut().push(self.now.get());
            self.to.borrow_mut().push(to.clone());
            std::future::ready(Ok(()))
        }

        fn receive(&self) -> impl Future<Output = io::Result<Packet>> {
            std::future::pending()
        }

        fn host(&self, address: &Address) -> String {
            address.0.clone()
        }

        fn moving(&self, _address: &Address) -> Option<paros_consensus::links::Moving> {
            None
        }

        fn is_dead(&self, _address: &Address) -> bool {
            false
        }
    }

    /// A journal of `nodes` nodes.
    fn journal(nodes: u64) -> JournalConfig {
        let nodes = (1..=nodes).map(|n| (NodeId(n), Address(format!("node-{n}"))));
        let matchmaker = (MatchmakerId(1), Address("mm-1".into()));
        JournalConfig::new(JournalId(1), nodes, [matchmaker])
    }

    /// Node 1 of a journal of `nodes` nodes, just after it campaigned.
    fn campaigned(nodes: u64) -> ColocatedNode {
        let config = journal(nodes);
        let mut node = config.node_config(NodeId(1));
        node.matchmakers.clear();
        let mut core = ColocatedNode::new(&MemStorage::new(node), config.core_limits());
        core.campaign();
        while !core.ready().is_empty() {
            core.ready().advance();
        }
        core
    }

    /// The one node of a journal: it leads as soon as it campaigned.
    fn leader() -> ColocatedNode {
        let core = campaigned(1);
        assert!(core.is_leader(), "the only node leads");
        core
    }

    /// Runs one call of a storage that takes `takes`, on a disk that moves nothing.
    fn call(world: &World, beat: &mut LastBeat, core: &ColocatedNode, takes: Duration, most: u64) {
        call_that_moves(world, beat, core, (takes, takes), most);
    }

    /// The tunables of a node that says no more after `most` ticks.
    fn tunables(most: u64) -> Tunables {
        Tunables {
            tick: TICK,
            repeated_beats: most,
            ..Tunables::DEFAULT
        }
    }

    /// The same, on a disk that ends a piece after each `piece`.
    fn call_that_moves(
        world: &World,
        beat: &mut LastBeat,
        core: &ColocatedNode,
        (takes, piece): (Duration, Duration),
        most: u64,
    ) {
        let start = world.now.get();
        world.ends.set(start + takes);
        let mut config = journal(3);
        config.tunables = tunables(most);
        let mut book = AddressBook::new(&config);
        let progress = DiskProgress::default();
        let mut wait = DiskWait::default();
        let work = poll_fn(|_| {
            let pieces = world.now.get().saturating_sub(start).as_nanos() / piece.as_nanos();
            let pieces = u64::try_from(pieces).expect("a short test");
            if pieces > progress.bytes() {
                progress.moved(pieces - progress.bytes());
            }
            if world.now.get() == world.ends.get() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        });
        {
            let around = Around {
                book: &mut book,
                network: &world,
                clock: &world,
                config: &config,
                progress: progress.clone(),
            };
            let mut run = pin!(wait.during(around, beat.held_by(core), BTreeSet::new(), work));
            let mut ended = false;
            for _ in 0..1000 {
                let mut cx = Context::from_waker(Waker::noop());
                if run.as_mut().poll(&mut cx).is_ready() {
                    ended = true;
                    break;
                }
                // The node says no more: the disk ends its next piece.
                let next = world.now.get() + piece;
                world.now.set(next.min(world.ends.get()));
            }
            assert!(ended, "the call never ended");
        }
    }

    fn beat(ballot: Ballot) -> LastBeat {
        let packet = Packet::AskFeedback {
            reply_to: Address("node-1".into()),
            ask: 1,
        };
        LastBeat::new(ballot, (vec![NodeId(2)], packet), Duration::ZERO)
    }

    /// The times, in ticks, at which the beat left again.
    fn ticks(world: &World) -> Vec<u32> {
        let sent = world.sent.borrow();
        let ticks = sent.iter().map(|at| at.as_millis() / TICK.as_millis());
        ticks.map(|tick| u32::try_from(tick).unwrap()).collect()
    }

    #[test]
    fn a_leader_repeats_its_beat_at_each_tick_of_a_long_call() {
        let (world, core) = (World::default(), leader());
        call(&world, &mut beat(core.ballot()), &core, TICK * 9 / 2, 60);
        assert_eq!(ticks(&world), [1, 2, 3, 4]);
    }

    /// A replica moves while the disk of the leader is slow: each copy after that
    /// goes to its new place.
    #[test]
    fn a_repeated_beat_follows_a_replica_that_moves() {
        let mut config = journal(3).with_replicas(["replica-0", "replica-1"].map(Address::from));
        config.tunables = tunables(3);
        let (world, core) = (&World::default(), leader());
        let mut book = AddressBook::new(&config);
        let mut beat = beat(core.ballot());
        beat.to = vec![replica_node_id(0)];
        let work = std::future::poll_fn(|_| {
            if world.now.get() == TICK {
                let place = Place {
                    generation: 2,
                    address: Address::from("new"),
                };
                let _news = config.move_task(Role::Replica(0), place);
            }
            Poll::<()>::Pending
        });
        world.ends.set(TICK * 3);
        let mut wait = DiskWait::default();
        let around = Around {
            book: &mut book,
            network: &world,
            clock: &world,
            config: &config,
            progress: DiskProgress::default(),
        };
        let mut run = pin!(wait.during(around, beat.held_by(&core), BTreeSet::new(), work));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(run.as_mut().poll(&mut cx).is_pending());
        let to = ["replica-0", "new", "new"].map(Address::from);
        assert_eq!(*world.to.borrow(), to);
    }

    #[test]
    fn many_short_calls_are_one_silence() {
        let (world, core) = (World::default(), leader());
        let mut beat = beat(core.ballot());
        for _ in 0..9 {
            call(&world, &mut beat, &core, TICK / 2 + TICK / 10, 60);
        }
        assert_eq!(ticks(&world), [1, 2, 3, 4, 5]);
    }

    #[test]
    fn a_leader_whose_disk_hangs_goes_silent() {
        let (world, core) = (World::default(), leader());
        call(&world, &mut beat(core.ballot()), &core, TICK * 100, 3);
        assert_eq!(ticks(&world), [1, 2, 3]);
    }

    /// A disk that ends a piece before the node has said its word `most` times
    /// works, whatever the length of the call.
    #[test]
    fn a_leader_whose_disk_moves_repeats_its_beat_for_the_whole_call() {
        let (world, core) = (World::default(), leader());
        let call = (TICK * 21 / 2, TICK * 5 / 2);
        call_that_moves(&world, &mut beat(core.ballot()), &core, call, 3);
        assert_eq!(ticks(&world), (1..=10).collect::<Vec<_>>());
    }

    /// Node 1 of a journal of three nodes, which heard a beat of node 2, and
    /// its answer to it, which left at zero.
    fn follower() -> (ColocatedNode, LastBeat) {
        let mut core = campaigned(3);
        let ballot = Ballot {
            round: core.ballot().round + 1,
            node: NodeId(2),
            ..Ballot::default()
        };
        core.step(Message::Heartbeat {
            from: NodeId(2),
            ballot,
            commit: None,
            config: None,
            fence: None,
            gc_floor: None,
            floor: Slot(0),
            beat: 1,
        });
        while !core.ready().is_empty() {
            core.ready().advance();
        }
        assert_eq!(core.leader(), Some(NodeId(2)), "it follows node 2");
        let answer = LastBeat {
            said: Said::Answer { copies: 0 },
            ..beat(ballot)
        };
        (core, answer)
    }

    #[test]
    fn a_follower_repeats_its_answer_at_each_tick_of_a_long_call() {
        let (world, (core, mut answer)) = (World::default(), follower());
        call(&world, &mut answer, &core, TICK * 9 / 2, 60);
        assert_eq!(ticks(&world), [1, 2, 3, 4]);
        answer.age(&core);
        assert!(answer.holds(&core), "it still follows");
    }

    /// The copies count over all the calls: a follower that hears no new beat
    /// goes silent, also when each of its calls is short.
    #[test]
    fn a_follower_repeats_one_answer_a_limited_number_of_times() {
        let (world, (core, mut answer)) = (World::default(), follower());
        for _ in 0..4 {
            call(&world, &mut answer, &core, TICK * 5 / 2, 5);
        }
        assert_eq!(ticks(&world), [1, 2, 3, 4, 5]);
    }

    #[test]
    fn a_node_repeats_no_answer_to_a_leader_that_it_left() {
        let (world, (mut core, mut answer)) = (World::default(), follower());
        core.campaign();
        call(&world, &mut answer, &core, TICK * 5, 60);
        assert_eq!(ticks(&world), [0; 0], "it campaigns");
        answer.age(&core);
        assert!(answer.packet.is_none(), "nothing is left to repeat");

        let (mut core, mut answer) = follower();
        let later = Ballot {
            round: core.hard_state().max_promised_ballot.round + 1,
            node: NodeId(3),
            ..Ballot::default()
        };
        core.step(Message::Prepare {
            reply_to: NodeId(3),
            ballot: later,
            from_slot: Slot(0),
            config: None,
        });
        call(&world, &mut answer, &core, TICK * 5, 60);
        assert_eq!(ticks(&world), [0; 0], "it promised a later ballot");
    }

    #[test]
    fn a_node_repeats_no_beat_once_it_follows() {
        let (world, mut core) = (World::default(), leader());
        let mut other = core.ballot();
        other.node = NodeId(2);
        call(&world, &mut beat(other), &core, TICK * 5, 60);
        let led = core.ballot();
        core.step_down();
        call(&world, &mut beat(led), &core, TICK * 5, 60);
        assert_eq!(ticks(&world), [0; 0]);
    }

    /// A move of a leader that bypasses Phase 1 takes the next step of its
    /// ballot, and its first batch there registers the move.
    #[test]
    fn a_leader_repeats_the_beat_of_the_step_before() {
        let (world, core) = (World::default(), leader());
        let mut before = core.ballot();
        before.round -= 1;
        call(&world, &mut beat(before), &core, TICK * 5 / 2, 60);
        assert_eq!(ticks(&world), [1, 2]);
    }

    #[test]
    fn a_leader_that_opens_a_new_round_repeats_its_beat_until_the_next_tick() {
        let (world, core) = (World::default(), campaigned(3));
        assert_eq!(core.role(), NodeRole::Candidate, "no other node promised");
        let mut left = core.ballot();
        left.round -= 1;
        let mut beat = beat(left);
        call(&world, &mut beat, &core, TICK * 5 / 2, 60);
        assert_eq!(ticks(&world), [1, 2]);
        beat.age(&core);
        call(&world, &mut beat, &core, TICK * 5, 60);
        assert_eq!(ticks(&world), [1, 2], "the beat is gone");
        assert!(!beat.holds(&core), "nothing is left to repeat");
    }
}
