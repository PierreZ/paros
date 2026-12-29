//! What a task does while it waits for its disk: it says that it works, and it keeps
//! the packets that come.
//!
//! A node or a replica is one task: while its storage writes a batch, reads old
//! records or scrubs, it steps no packet into its core and starts no beat. On a slow
//! disk one such call takes many seconds, and a silent task loses its place: the
//! followers elect another leader, the controller replaces the member or the replica
//! that works, and the clients give up. So the task goes on to speak:
//!
//! - A node repeats its last beat, or its last answer to one (`node::repeat`).
//! - A replica answers the controller that it runs. A controller that replaces it
//!   makes the next one start its copy of the log again, on the same slow disk.
//! - Both tell the clients that their calls are on their way
//!   ([`Packet::Underway`]).
//!
//! **A disk that works is not silent.** The storage counts what its disk moved
//! ([`LearnedStorage::progress`](crate::ports::LearnedStorage::progress)). A task
//! whose disk hangs must lose its place: after
//! [`Tunables::repeated_beats`] ticks with no progress of its disk, it says no
//! more, until its disk moves again. A disk that moves one piece in that time keeps
//! its task, whatever the length of the call (L38 of `docs/design/known-limits.md`).
//!
//! The packets that come during the wait are kept for the loop of the task, in their
//! order. The network would keep them as well, but then the clients that sent them
//! would hear nothing, and give up a call that is on its way.

use std::collections::{BTreeSet, VecDeque};
use std::future::{Future, pending, poll_fn};
use std::io;
use std::pin::pin;
use std::task::Poll;

use paros_consensus::Message;
use paros_consensus::links::Moving;

use crate::config::{Address, AddressBook, JournalConfig, Role, Tunables};
use crate::ports::{Clock, DiskProgress, Network};
use crate::race::{First, first};
use crate::task::node::repeat::LastBeat;
use crate::task::send_alive;
use crate::task::underway::{self, Underway, Wanted};
use crate::wire::{Feedback, Packet};

/// The parts of a task that its disk wait uses.
pub(crate) struct Around<'a, N, C, A> {
    /// The role and the generation that the task answers with when a controller asks
    /// if it runs, `None` for a task that answers more than that, or nothing.
    pub(super) alive: A,
    pub(super) book: &'a mut AddressBook,
    pub(super) network: &'a N,
    pub(super) clock: &'a C,
    pub(super) config: &'a JournalConfig,
    /// What the disk of the task moved.
    pub(super) progress: DiskProgress,
}

/// What a task keeps from one wait for its disk to the next.
#[derive(Debug, Default)]
pub(super) struct DiskWait {
    /// The word to the handles while the data that this task waits for moves.
    pub(super) underway: Underway,
    /// The packets that came during a wait, in their order ([`Self::keep`]), each with
    /// the bytes of its records.
    kept: VecDeque<(Packet, u64)>,
    /// The sum of those bytes.
    bytes: u64,
}

impl DiskWait {
    /// The next packet of the task: one that it kept, else one of `network`.
    pub(super) async fn receive(&mut self, network: &impl Network) -> io::Result<Packet> {
        match self.kept.pop_front() {
            Some((packet, bytes)) => {
                self.bytes -= bytes;
                Ok(packet)
            }
            None => network.receive().await,
        }
    }

    /// Keeps `packet` behind the others. It takes the place of an older one that it
    /// makes useless: the peers repeat what they say at each tick of a long wait, and
    /// the votes would wait behind thousands of copies.
    fn keep(&mut self, packet: Packet) {
        probe!(
            reachable,
            "paros-journal: a task keeps a packet that comes in a disk wait"
        );
        // Only a packet with no records is useless later.
        self.kept
            .retain(|(older, _)| !makes_useless(&packet, older));
        let bytes = packet.record_bytes();
        self.bytes += bytes;
        self.kept.push_back((packet, bytes));
    }

    /// Whether the task takes one more packet of the network, which has a bound of its
    /// own and loses what is above it.
    fn has_room(&self) -> bool {
        self.kept.len() < KEPT_PACKETS
    }

    /// Whether the task loses `packet`, as the network loses what is above its bound: a
    /// disk that is too slow for its clients costs large packets, never memory. The
    /// small ones, such as the votes and the answers of the peers, still come through.
    fn loses(&self, packet: &Packet, tunables: &Tunables) -> bool {
        self.bytes >= kept_bytes(tunables) && packet.record_bytes() > 0
    }

    /// Runs `work`, a call of the storage of the task `around`. Meanwhile, at each
    /// tick, the task repeats `last_beat`, and tells the handles of `held`, and
    /// the ones that send a packet now, that their calls are on their way. It says
    /// no more after [`Tunables::repeated_beats`] ticks with no progress of its disk,
    /// until the disk moves again.
    pub(super) async fn during<T>(
        &mut self,
        around: Around<'_, impl Network, impl Clock, impl Fn() -> Option<(Role, u64)>>,
        mut last_beat: Option<&mut LastBeat>,
        mut held: BTreeSet<(Address, Wanted)>,
        work: impl Future<Output = T>,
    ) -> T {
        let Around {
            alive,
            book,
            network,
            clock,
            config,
            progress,
        } = around;
        let tunables = &config.tunables;
        let (tick, most) = (tunables.tick, tunables.repeated_beats);
        let mut work = pin!(work);
        held.extend(
            self.kept
                .iter()
                .flat_map(|(kept, _)| underway::wanted(kept)),
        );
        // The last tick, and the ticks since the disk moved.
        let (mut last, mut still) = match &last_beat {
            Some(beat) => (beat.at(), beat.copies()),
            None => (clock.now(), 0),
        };
        let mut seen = progress.bytes();
        let mut hears = true;
        loop {
            let silent = still >= most;
            let listens = hears && self.has_room();
            // A silent task waits for no tick: the disk alone wakes it.
            let work = poll_fn(|cx| match work.as_mut().poll(cx) {
                Poll::Ready(done) => Poll::Ready(Some(done)),
                Poll::Pending if silent && progress.bytes() != seen => Poll::Ready(None),
                Poll::Pending => Poll::Pending,
            });
            let next_tick = async {
                if silent {
                    pending::<()>().await;
                }
                let due = last.saturating_add(tick);
                clock.sleep(due.saturating_sub(clock.now())).await;
            };
            let packet = async {
                if !listens {
                    pending::<()>().await;
                }
                network.receive().await
            };
            let ticked = match first(work, first(next_tick, packet)).await {
                First::Left(Some(done)) => return done,
                First::Left(None) => false,
                First::Right(First::Left(())) => true,
                First::Right(First::Right(Ok(packet))) => {
                    // What the task says next must go to the new place.
                    learn_places(config, book, &packet);
                    if let (false, Packet::AskFeedback { reply_to, ask }, Some(alive)) =
                        (silent, &packet, alive())
                    {
                        probe!(
                            reachable,
                            "paros-journal: a replica answers in a disk wait that it runs"
                        );
                        send_alive(network, reply_to, *ask, alive).await;
                        continue;
                    }
                    // The one who sent a lost packet must not hear that it is on its way.
                    if !self.loses(&packet, tunables) {
                        held.extend(underway::wanted(&packet));
                        self.keep(packet);
                    }
                    continue;
                }
                // The next receive of the loop meets the error again.
                First::Right(First::Right(Err(_))) => {
                    hears = false;
                    continue;
                }
            };
            let carried = progress.bytes();
            if carried != seen {
                (seen, still) = (carried, 0);
                if let Some(beat) = &mut last_beat {
                    beat.copied(still);
                }
            }
            if !ticked {
                continue;
            }
            last = clock.now();
            still += 1;
            if let Some(beat) = &mut last_beat {
                beat.copied(still);
                let most = disk_window(tunables);
                let moving = Moving { carried, most };
                beat.again(book, network, last, moving).await;
            }
            if !held.is_empty() && self.underway.is_due(last, tunables) {
                probe!(
                    reachable,
                    "paros-journal: a client hears in a disk wait that its call is on its way"
                );
                underway::tell(network, held.iter().cloned()).await;
            }
        }
    }
}

/// Whether `newer` says all that `older` said: a later beat of the same leader, a later
/// answer or report of the same peer, or the same question again.
fn makes_useless(newer: &Packet, older: &Packet) -> bool {
    let (
        Packet::Peer { from, message },
        Packet::Peer {
            from: of,
            message: said,
        },
    ) = (newer, older)
    else {
        return false;
    };
    from == of
        && match (message, said) {
            (Message::Heartbeat { .. }, Message::Heartbeat { .. })
            | (Message::HeartbeatAck { .. }, Message::HeartbeatAck { .. })
            | (Message::ChosenWatermark { .. }, Message::ChosenWatermark { .. }) => true,
            (Message::CatchUpRequest { .. }, Message::CatchUpRequest { .. }) => message == said,
            _ => false,
        }
}

/// What `packet` says of where a replica or a proxy leader runs: `book` and `config`
/// then know its place.
pub(super) fn learn_places(config: &JournalConfig, book: &mut AddressBook, packet: &Packet) {
    match packet {
        Packet::Feedback {
            feedback: Feedback::ReplicaAnnounce { index, place },
            ..
        } if book.move_replica(*index, place.clone()) => {
            probe!(
                reachable,
                "paros-journal: a node learns from a replica that it moved"
            );
        }
        Packet::FromProxy { from, at, .. } => {
            let index = usize::try_from(from.0).unwrap_or(usize::MAX);
            if config.move_task(Role::ProxyLeader(index), at.clone()) {
                probe!(
                    reachable,
                    "paros-journal: a proxy leader tells a node its new place"
                );
            }
        }
        _ => {}
    }
}

/// The bytes of one persist at most, about: [`is_full_batch`], the packet that woke the
/// task and the last one.
fn persist_bytes(tunables: &Tunables) -> u64 {
    let write = u64::try_from(tunables.write_bytes).unwrap_or(u64::MAX);
    write.saturating_mul(BATCH_WRITES + 2)
}

/// The bytes of the records that a task keeps in memory during a disk wait, about: one
/// more persist.
fn kept_bytes(tunables: &Tunables) -> u64 {
    persist_bytes(tunables)
}

/// The bytes that a disk moves while a vote waits for it, at most: the persist that runs,
/// the packets that the task kept before the vote, and the persist of the vote. A leader
/// ends a wait of its rounds once the disk of the member moved them.
fn disk_window(tunables: &Tunables) -> u64 {
    persist_bytes(tunables)
        .saturating_mul(2)
        .saturating_add(kept_bytes(tunables))
}

/// Whether a task that took packets with `bytes` of records persists them before it takes
/// more. The packet that woke it and the last one come on top, one write each: a batch
/// stays below [`persist_bytes`].
pub(super) fn is_full_batch(bytes: u64, tunables: &Tunables) -> bool {
    let write = u64::try_from(tunables.write_bytes).unwrap_or(u64::MAX);
    bytes >= write.saturating_mul(BATCH_WRITES)
}

/// The writes of the largest size that one persist holds, about.
const BATCH_WRITES: u64 = 2;

/// The most packets that a task keeps during a disk wait.
const KEPT_PACKETS: usize = 1024;

#[cfg(test)]
mod tests {
    use std::cell::{Cell, RefCell};
    use std::task::{Context, Waker};
    use std::time::Duration;

    use paros_consensus::contract::message::ReadAt;
    use paros_consensus::journal::{Entry, JournalId, LeaderUuid, Op, Request, Seq};
    use paros_consensus::membership::{MatchmakerId, ReaderId};
    use paros_consensus::{NodeId, Slot};

    use super::*;

    const TICK: Duration = Tunables::DEFAULT.tick;

    /// A replica, what comes to it, and what it sends. A wait of its clock passes at
    /// once, up to `ends` or to the next packet.
    #[derive(Default)]
    struct World {
        now: Cell<Duration>,
        ends: Duration,
        /// Each packet, and when it comes.
        comes: RefCell<VecDeque<(Duration, Packet)>>,
        sent: RefCell<Vec<(Duration, Address, Packet)>>,
    }

    impl Clock for &World {
        fn now(&self) -> Duration {
            self.now.get()
        }

        async fn sleep(&self, duration: Duration) {
            let until = self.now.get() + duration;
            let comes = self.comes.borrow().front().map_or(self.ends, |(at, _)| *at);
            self.now.set(until.min(self.ends).min(comes));
            if self.now.get() < until {
                pending::<()>().await;
            }
        }
    }

    impl Network for &World {
        fn send(&self, to: &Address, packet: Packet) -> impl Future<Output = io::Result<()>> {
            let sent = (self.now.get(), to.clone(), packet);
            self.sent.borrow_mut().push(sent);
            std::future::ready(Ok(()))
        }

        async fn receive(&self) -> io::Result<Packet> {
            let come = |(at, _): &mut (Duration, Packet)| *at <= self.now.get();
            let next = self.comes.borrow_mut().pop_front_if(come);
            if let Some((_, packet)) = next {
                return Ok(packet);
            }
            pending().await
        }

        fn host(&self, address: &Address) -> String {
            address.0.clone()
        }

        fn moving(&self, _address: &Address) -> Option<Moving> {
            None
        }
    }

    /// Runs one call of the disk of a replica, which ends at `World::ends`. The disk
    /// moves all the time, or it hangs.
    fn call(world: &World, wait: &mut DiskWait, moves: bool) {
        let nodes = [1, 2, 3].map(|n| (NodeId(n), Address(format!("node-{n}"))));
        let matchmaker = (MatchmakerId(1), Address::from("mm-1"));
        let config = JournalConfig::new(JournalId(1), nodes, [matchmaker]);
        let mut book = AddressBook::new(&config);
        let progress = DiskProgress::default();
        let work = poll_fn(|_| {
            if moves {
                progress.moved(1);
            }
            if world.now.get() == world.ends {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        });
        let around = Around {
            alive: || Some((Role::Replica(0), 7)),
            book: &mut book,
            network: &world,
            clock: &world,
            config: &config,
            progress: progress.clone(),
        };
        let mut run = pin!(wait.during(around, None, BTreeSet::new(), work));
        for _ in 0..10 {
            let mut cx = Context::from_waker(Waker::noop());
            if run.as_mut().poll(&mut cx).is_ready() {
                return;
            }
            // A task that says no more waits for no tick: the disk ends the call.
            world.now.set(world.ends);
        }
        panic!("the call never ended");
    }

    fn feedback_ask(ask: u64) -> Packet {
        Packet::AskFeedback {
            reply_to: Address::from("controller"),
            ask,
        }
    }

    /// The numbers of the asks that got an answer.
    fn answered(world: &World) -> Vec<u64> {
        let sent = world.sent.borrow();
        let answers = sent.iter().filter_map(|(_, to, packet)| match packet {
            Packet::Feedback {
                ask,
                feedback:
                    Feedback::Alive {
                        role: Role::Replica(0),
                        generation: 7,
                    },
            } if *to == Address::from("controller") => Some(*ask),
            _ => None,
        });
        answers.collect()
    }

    /// A replica says that it runs for as long as its disk moves, whatever the length
    /// of the call.
    #[test]
    fn a_replica_whose_disk_moves_answers_the_controller() {
        let world = World {
            ends: TICK * 200,
            comes: RefCell::new([(TICK, feedback_ask(1)), (TICK * 150, feedback_ask(2))].into()),
            ..World::default()
        };
        let mut wait = DiskWait::default();
        call(&world, &mut wait, true);
        assert_eq!(answered(&world), [1, 2]);
        assert!(wait.kept.is_empty(), "an answered ask is not kept");
    }

    /// The controller must replace a replica whose disk hangs: the replica keeps the
    /// ask, and answers it only after the call.
    #[test]
    fn a_replica_whose_disk_hangs_goes_silent() {
        let silent = u32::try_from(Tunables::DEFAULT.repeated_beats).expect("a small count");
        let late = TICK * (silent + 1);
        let world = World {
            ends: TICK * 200,
            comes: RefCell::new([(TICK, feedback_ask(1)), (late, feedback_ask(2))].into()),
            ..World::default()
        };
        let mut wait = DiskWait::default();
        call(&world, &mut wait, false);
        assert_eq!(answered(&world), [1]);
    }

    /// A read that comes during a call is kept for the loop, and its handle hears
    /// several times that it is on its way.
    #[test]
    fn a_handle_hears_in_a_disk_wait_that_its_read_is_on_its_way() {
        let handle = Address::from("handle");
        let read = Packet::Read {
            reply_to: handle.clone(),
            message: Message::Read {
                reply_to: ReaderId(1),
                ctxs: vec![42],
                at: ReadAt::Basis,
            },
            pages: Vec::new(),
        };
        let world = World {
            ends: TICK * 100,
            comes: RefCell::new([(TICK, read.clone())].into()),
            ..World::default()
        };
        let mut wait = DiskWait::default();
        call(&world, &mut wait, true);
        let sent = world.sent.borrow();
        assert!(sent.len() > 1, "{sent:?}");
        for (_, to, packet) in sent.iter() {
            assert_eq!(*to, handle);
            assert!(
                matches!(packet, Packet::Underway { calls, .. } if *calls == [42]),
                "{packet:?}"
            );
        }
        assert_eq!(wait.kept, [(read, 0)]);
    }

    fn peer(from: u64, message: Message) -> Packet {
        Packet::Peer {
            from: NodeId(from),
            message,
        }
    }

    fn asks(from: u64, slot: u64) -> Packet {
        let message = Message::CatchUpRequest {
            from: NodeId(from),
            from_slot: Slot(slot),
            table_from: None,
        };
        peer(from, message)
    }

    fn answers(from: u64, beat: u64) -> Packet {
        let message = Message::HeartbeatAck {
            from: NodeId(from),
            ballot: paros_consensus::Ballot::zero(),
            floor: None,
            watermark: None,
            chosen_watermark: Slot(0),
            disk: None,
            beat,
        };
        peer(from, message)
    }

    /// The members repeat their answers while the leader waits: the leader keeps the
    /// newest one of each, and every other packet, in their order.
    #[test]
    fn a_task_keeps_the_newest_answer_of_each_peer() {
        let mut wait = DiskWait::default();
        let last = [asks(1, 4), asks(1, 5), answers(3, 99), answers(2, 99)];
        let last = last.map(|packet| (packet, 0));
        wait.keep(asks(1, 4));
        wait.keep(asks(1, 5));
        for beat in 0..100 {
            wait.keep(answers(3, beat));
            wait.keep(answers(2, beat));
        }
        assert_eq!(wait.kept, last);
        wait.keep(asks(1, 4));
        assert_eq!(wait.kept.len(), last.len(), "the same question again");
    }

    /// A disk that is too slow for its clients costs packets, never memory: a task that
    /// is full takes no more from the network, which has its own bound.
    #[test]
    fn a_task_keeps_a_bounded_number_of_packets() {
        let some = KEPT_PACKETS as u64 + 500;
        let comes = (0..some).map(|slot| (TICK, asks(1, slot)));
        let world = World {
            ends: TICK * 200,
            comes: RefCell::new(comes.collect()),
            ..World::default()
        };
        let mut wait = DiskWait::default();
        call(&world, &mut wait, true);
        assert_eq!(wait.kept.len(), KEPT_PACKETS);
        assert_eq!(
            world.comes.borrow().len(),
            500,
            "the network keeps the rest"
        );
    }

    /// The bytes of the records count too, and a packet that the task takes out makes
    /// room.
    #[test]
    fn a_task_keeps_a_bounded_number_of_bytes() {
        let tunables = Tunables {
            write_bytes: 100,
            ..Tunables::DEFAULT
        };
        let large = || {
            let write = Entry {
                leader: LeaderUuid::UNSET,
                seq: Seq(0),
                records: vec![vec![7_u8; 100].into()],
            };
            let write = Op::Write(write);
            Packet::Propose {
                reply_to: Address::from("handle"),
                requests: vec![Request::anonymous(write)],
            }
        };
        let mut wait = DiskWait::default();
        while !wait.loses(&large(), &tunables) {
            wait.keep(large());
        }
        assert_eq!((wait.kept.len(), wait.bytes), (4, 400));
        assert!(
            wait.has_room() && !wait.loses(&asks(1, 1), &tunables),
            "a small packet still comes through"
        );
        let world = World::default();
        let mut cx = Context::from_waker(Waker::noop());
        let taken = pin!(wait.receive(&&world)).poll(&mut cx).is_ready();
        assert!(taken && !wait.loses(&large(), &tunables));
    }
}
