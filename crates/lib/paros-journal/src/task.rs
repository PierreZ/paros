//! The tasks of a journal: one plain loop for each kind of role.
//!
//! A program runs each task of [`JournalConfig::tasks`] once, with its own
//! storage and network, and runs it again from the same storage after a
//! restart. Each loop has the same shape:
//!
//! 1. take one input: a packet from the network, or a beat of the clock;
//! 2. step the role of paros-consensus with it;
//! 3. write the batch of the role to the storage, and wait until it is
//!    durable (a batch with only learned slots waits for the next one that
//!    needs a sync);
//! 4. then send the messages of the batch, and answer the calls that it
//!    decides.
//!
//! A journal controller ([`run_controller`]) is one more task that a
//! program may run: it asks each node and each matchmaker for its
//! feedback, and replaces a node that stays silent with a spare.
//!
//! The controller also runs the handover of the matchmaker set, toward its
//! own target; a node never does. The handover keeps nothing on disk: each
//! run draws a new run id, which its decree ballots carry, so a restart
//! never reuses a decree ballot
//! (`301b57d:specs/tla/decree-restart/`, `Bind = "run"`).
//!
//! A batcher ([`run_batcher`]) and an unbatcher ([`run_unbatcher`]) are
//! the stateless tasks of the request path of Compartmentalized Paxos
//! (§4.1, §4.2): they keep nothing on disk, and a journal may have none.
//! A proxy leader ([`run_proxy_leader`]) is the stateless task of Phase 2
//! (§3.1): the leader hands it a slot, and it runs the `Accept`s and the
//! `Commit`. A journal may have none: the leader then runs Phase 2 itself.
//!
//! A role holds its inputs while a batch is in flight: the loop takes the
//! next input only once the batch is durable and sent (the flight rule
//! of the journal plan). A batch with only learned slots is the exception: it
//! is sent and waits in memory, because the votes of a quorum hold its
//! values. So a promise or a vote never leaves before
//! the storage holds it, and the core never sees an input while a batch is
//! open.
//!
//! [`JournalConfig::tasks`]: crate::config::JournalConfig::tasks

mod batcher;
mod controller;
mod counted;
mod disk_wait;
mod matchmaker;
mod node;
mod pages;
mod proxy_leader;
mod reads;
mod relaxed;
mod replica;
mod rests;
mod unbatcher;
pub(crate) mod underway;

pub use batcher::run_batcher;
pub use controller::{Observer, Silent, run_controller};
pub use matchmaker::run_matchmaker;
pub use node::{run_lost_node, run_node};
pub use paros_controller::{Decision, HoldReason, Kind, Policy};
pub use proxy_leader::run_proxy_leader;
pub use replica::run_replica;
pub use unbatcher::run_unbatcher;

/// The most packets that a node or a replica takes between two persists:
/// the packet that wakes it, and the packets that already wait behind it.
pub(crate) const TAKE_AT_ONCE: usize = 64;

use std::collections::BTreeMap;
use std::io;
use std::time::Duration;

use paros_consensus::NodeId;
use paros_consensus::contract::feedback::MatchmakerFeedback;
use paros_consensus::contract::reply::{Reply, ResultBatch};
use paros_consensus::journal::JournalId;
use paros_consensus::membership::MatchmakerSet;

use crate::config::{Address, AddressBook, JournalConfig, Role};
use crate::ports::Network;
use crate::wire::{Feedback, Packet};

/// Why a task stopped.
#[derive(Debug)]
pub enum TaskError {
    /// The storage failed: the task does not know what it holds.
    Storage(io::Error),
    /// The network of the task stopped.
    Network(io::Error),
    /// The journal has no such task.
    NotInJournal(Role),
    /// The storage of the task holds no identity mark: it was wiped, or
    /// never formatted. A node does not run under this id again: it forgot
    /// what it promised and voted, and the program gives the machine a new
    /// id. A replica holds no promise and no vote: the program says that the
    /// store is lost ([`lose_replica`](crate::shard::lose_replica)), then
    /// formats it again under the same index
    /// ([`JournalConfig::replica_config`](crate::config::JournalConfig::replica_config)).
    Blank(NodeId),
    /// The storage of node `id` of journal `journal` holds the identity
    /// mark of node `holds` of journal `of`: the program gave a node the
    /// storage of another.
    NotItsStorage {
        /// The node that the program runs.
        id: NodeId,
        /// The journal of the node that the program runs.
        journal: JournalId,
        /// The node whose mark the storage holds.
        holds: NodeId,
        /// The journal of that mark.
        of: JournalId,
    },
}

impl std::fmt::Display for TaskError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TaskError::Storage(error) => write!(f, "the storage failed: {error}"),
            TaskError::Network(error) => write!(f, "the network stopped: {error}"),
            TaskError::NotInJournal(role) => write!(f, "{role:?} is not a task of the journal"),
            TaskError::Blank(id) => write!(
                f,
                "the storage of {} holds no identity mark: it was wiped or never formatted",
                task_name(*id)
            ),
            TaskError::NotItsStorage {
                id,
                journal,
                holds,
                of,
            } => write!(
                f,
                "{} of journal {journal:?} was given the storage of {} of journal {of:?}",
                task_name(*id),
                task_name(*holds)
            ),
        }
    }
}

/// The name of the task whose id in the messages of the core is `id`: a
/// node, or a replica by its index.
fn task_name(id: NodeId) -> String {
    match crate::config::replica_index(id) {
        Some(index) => format!("replica {index}"),
        None => format!("node {id}"),
    }
}

impl std::error::Error for TaskError {}

/// The results of one slot: to the unbatcher that the core named, or, with
/// no unbatcher, each to its client.
pub(crate) async fn send_results<N: Network>(
    network: &N,
    config: &JournalConfig,
    batch: ResultBatch,
) {
    match batch.unbatcher {
        Some(unbatcher) => {
            let index = usize::try_from(unbatcher.0).unwrap_or(usize::MAX);
            if let Some(place) = config.place(Role::Unbatcher(index)) {
                let _ = network.send(&place.address, Packet::Results(batch)).await;
            }
        }
        None => {
            for reply in batch.replies {
                send_reply(network, reply).await;
            }
        }
    }
}

/// Tells the controller at `reply_to`, in answer to its ask `ask`, that the
/// task of `role` runs at its place of `generation`.
pub(crate) async fn send_alive<N: Network>(
    network: &N,
    reply_to: &Address,
    ask: u64,
    (role, generation): (Role, u64),
) {
    let feedback = Feedback::Alive { role, generation };
    let _ = network
        .send(reply_to, Packet::Feedback { ask, feedback })
        .await;
}

/// Sends `reply` to the address that its request named. A request whose
/// address is no address of this network gets no reply: a correct client
/// never sends one.
pub(crate) async fn send_reply<N: Network>(network: &N, reply: Reply) {
    if let Some(address) = Address::from_client(&reply.reply_to) {
        let _ = network.send(&address, Packet::Reply(reply)).await;
    }
}

/// Asks each matchmaker and each controller at `guides`
/// ([`AddressBook::guides`]) for the feedback of the matchmakers, for the
/// task at `me` that got no answer in time: every node it knows may be lost
/// for good. The feedback names the newest
/// configurations that the matchmaker keeps, with the address of each
/// member, and the set that it serves, with the address of each matchmaker
/// ([`learn_members`]).
pub(crate) async fn ask_matchmakers<N: Network>(network: &N, guides: Vec<Address>, me: &Address) {
    probe!(
        reachable,
        "paros-journal: a task that hears no node asks the matchmakers"
    );
    ask_for_members(network, guides, me).await;
}

/// Asks each matchmaker and each controller at `guides` for the feedback of
/// the matchmakers, for the task at `me`.
pub(crate) async fn ask_for_members<N: Network>(network: &N, guides: Vec<Address>, me: &Address) {
    let ask = Packet::AskFeedback {
        reply_to: me.clone(),
        ask: 0,
    };
    for address in guides {
        let _ = network.send(&address, ask.clone()).await;
    }
}

/// The tasks, of `targets` (controllers or nodes), that a node or a
/// matchmaker announces itself to at tick `now`: each that did not ask it for feedback, and
/// that it did not announce itself to, for `every` ticks (`asked`).
pub(crate) fn announce_to<'a>(
    targets: impl IntoIterator<Item = &'a Address>,
    asked: &BTreeMap<Address, u64>,
    now: u64,
    every: u64,
) -> Vec<Address> {
    targets
        .into_iter()
        .filter(|address| {
            asked
                .get(*address)
                .is_none_or(|asked| now.saturating_sub(*asked) >= every)
        })
        .cloned()
        .collect()
}

/// Learns where the matchmakers of `set` and of its `successor` are, from
/// the feedback of a matchmaker: a matchmaker that joined under a new id is
/// in no `JournalConfig` (#1869 (pool refills)).
pub(crate) fn learn_matchmaker_sets(
    book: &mut AddressBook,
    set: &MatchmakerSet,
    successor: Option<&MatchmakerSet>,
) {
    for set in std::iter::once(set).chain(successor) {
        if !book.learn_matchmakers(set).is_empty() {
            probe!(
                reachable,
                "paros-journal: a matchmaker tells a task where a matchmaker is"
            );
        }
    }
}

/// Learns where the members of the configurations of `feedback` are, when it
/// is the feedback of a matchmaker ([`ask_matchmakers`]): of its newest
/// registration and of its newest reconfiguration. Neither is enough alone.
/// A campaign that a late node runs with an old configuration can be the
/// newest registration, above the reconfiguration that names the live
/// members, and a floor can drop every reconfiguration. An address of an old
/// member costs a message and decides nothing.
pub(crate) fn learn_members(book: &mut AddressBook, feedback: &Feedback) {
    let Feedback::Matchmaker(matchmaker) = feedback else {
        return;
    };
    let MatchmakerFeedback {
        registered,
        reconfigured,
        set,
        successor,
        ..
    } = &**matchmaker;
    learn_matchmaker_sets(book, set, successor.as_ref());
    for (_, config) in registered.iter().chain(reconfigured) {
        if !book.learn(config).is_empty() {
            probe!(
                reachable,
                "paros-journal: a matchmaker tells a task where a member is"
            );
        }
    }
}

/// The node after `node` in `nodes`, in a circle. A `node` that is not in
/// `nodes` gives the first node.
///
/// # Panics
///
/// When `nodes` is empty: a journal has a node.
pub(crate) fn after(nodes: &[NodeId], node: NodeId) -> NodeId {
    let next = nodes.iter().position(|id| *id == node).map_or(0, |i| i + 1);
    nodes[next % nodes.len()]
}

/// The time of the beat after the beat due at `due`, at `now`. A task that
/// stalled (a slow disk, a long drain) skips the beats it missed: run in a
/// row, they would tick the election timer of a node past its end before
/// the node reads the heartbeats that wait in its network, and a follower
/// of a healthy leader would campaign. A controller would age the feedback of
/// every task while the answers wait unread.
pub(crate) fn next_beat_after(due: Duration, tick: Duration, now: Duration) -> Duration {
    let next = due + tick;
    if next < now { now + tick } else { next }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::cell::RefCell;
    use std::collections::VecDeque;
    use std::future::Future;
    use std::io;
    use std::pin::pin;
    use std::task::{Context, Poll, Waker};
    use std::time::Duration;

    use paros_consensus::contract::{MemStorage, Message};
    use paros_consensus::membership::{
        AcceptorConfig, MatchmakerGeneration, MatchmakerId, MatchmakerSet, QuorumSystem,
    };
    use paros_consensus::types::Weigh as _;
    use paros_consensus::{Ballot, Slot, Storage as _};

    use super::*;
    use crate::config::{JournalConfig, Place, endpoint_of};
    use crate::ports::{Clock, Records};

    /// The feedback of matchmaker 0, whose newest registration is the
    /// configuration of node 9 alone, with its address.
    pub(crate) fn feedback_naming_node_9() -> Packet {
        let config = AcceptorConfig::new(vec![NodeId(9)], QuorumSystem::Majority)
            .with_endpoints([(NodeId(9), endpoint_of(&Address::from("node-9")))].into());
        Packet::Feedback {
            ask: 0,
            feedback: Feedback::Matchmaker(Box::new(MatchmakerFeedback {
                id: MatchmakerId(0),
                set: MatchmakerSet::new(MatchmakerGeneration(0), vec![MatchmakerId(0)]),
                active: true,
                stopped: false,
                successor: None,
                lost: false,
                reconfigured: None,
                registered: Some((Ballot::default(), config.clone())),
                unretired: Some((Ballot::default(), config)),
                retired: Vec::new(),
            })),
        }
    }

    /// What a storage that keeps `disk` answers to
    /// [`LearnedStorage::recall`](crate::ports::LearnedStorage::recall).
    pub(crate) fn recall_from(
        disk: &MemStorage,
        slots: &[Slot],
        max_bytes: u64,
    ) -> io::Result<Records> {
        let mut records = Records::new();
        let mut weight = 0;
        for slot in slots {
            let (ballot, command) = disk
                .learned(*slot)
                .ok_or_else(|| io::Error::other("a damaged record"))?;
            weight += command.weight();
            if weight > max_bytes && !records.is_empty() {
                break;
            }
            records.insert(*slot, (ballot, command));
        }
        Ok(records)
    }

    /// The slots of each catch-up page in `sent`, in order.
    pub(crate) fn catch_up_pages(sent: &[Packet]) -> Vec<Vec<Slot>> {
        let page = |packet: &Packet| match packet {
            Packet::Peer {
                message: Message::CatchUpResponse { entries, .. },
                ..
            } => Some(entries.keys().copied().collect()),
            _ => None,
        };
        sent.iter().filter_map(page).collect()
    }

    /// A network that brings each packet of its queue, then fails, and keeps what it sent.
    #[derive(Default)]
    struct Brings {
        inbox: RefCell<VecDeque<Packet>>,
        sent: RefCell<Vec<(Address, Packet)>>,
    }

    impl Network for &Brings {
        fn send(&self, to: &Address, packet: Packet) -> impl Future<Output = io::Result<()>> {
            self.sent.borrow_mut().push((to.clone(), packet));
            std::future::ready(Ok(()))
        }

        fn receive(&self) -> impl Future<Output = io::Result<Packet>> {
            let packet = self.inbox.borrow_mut().pop_front();
            std::future::ready(packet.ok_or_else(|| io::Error::other("the test ends")))
        }

        fn host(&self, address: &Address) -> String {
            address.0.clone()
        }

        fn moving(&self, _address: &Address) -> Option<paros_consensus::links::Moving> {
            None
        }
    }

    /// A clock that stands still.
    struct Still;

    impl Clock for Still {
        fn now(&self) -> Duration {
            Duration::ZERO
        }

        fn sleep(&self, _: Duration) -> impl Future<Output = ()> {
            std::future::pending()
        }
    }

    /// The controller tells a helper that moved from the one before it by the
    /// generation that it answers with.
    #[test]
    fn a_batcher_and_an_unbatcher_answer_a_controller_with_their_place() {
        let nodes = [(NodeId(1), Address::from("node-1"))];
        let matchmakers = [(MatchmakerId(0), Address::from("matchmaker-0"))];
        let config = JournalConfig::new(JournalId(7), nodes, matchmakers).with_batchers(
            ["batcher-0", "batcher-1"].map(Address::from),
            ["unbatcher-0", "unbatcher-1"].map(Address::from),
        );
        for role in [Role::Batcher(1), Role::Unbatcher(1)] {
            let place = Place {
                generation: 3,
                address: Address::from("another machine"),
            };
            assert!(config.move_task(role, place));
            let network = Brings::default();
            network.inbox.borrow_mut().push_back(Packet::AskFeedback {
                reply_to: Address::from("controller"),
                ask: 7,
            });
            let mut context = Context::from_waker(Waker::noop());
            let end = if matches!(role, Role::Batcher(_)) {
                pin!(run_batcher(&config, 1, &network, Still)).poll(&mut context)
            } else {
                pin!(run_unbatcher(&config, 1, &network)).poll(&mut context)
            };
            assert!(matches!(end, Poll::Ready(Err(TaskError::Network(_)))));
            let answer = Packet::Feedback {
                ask: 7,
                feedback: Feedback::Alive {
                    role,
                    generation: 3,
                },
            };
            assert_eq!(network.sent.take(), [(Address::from("controller"), answer)]);
        }
    }

    /// A late campaign registered the old configuration of node 1 above the
    /// reconfiguration to node 9: a task learns node 9 all the same.
    #[test]
    fn a_task_learns_the_members_below_a_late_registration() {
        let nodes = [(NodeId(1), Address::from("node-1"))];
        let matchmakers = [(MatchmakerId(0), Address::from("matchmaker-0"))];
        let journal = JournalConfig::new(JournalId(7), nodes, matchmakers);
        let mut book = AddressBook::new(&journal);
        let Packet::Feedback {
            feedback: Feedback::Matchmaker(mut feedback),
            ..
        } = feedback_naming_node_9()
        else {
            unreachable!("the feedback of a matchmaker");
        };
        let old = AcceptorConfig::new(vec![NodeId(1)], QuorumSystem::Majority)
            .with_endpoints([(NodeId(1), endpoint_of(&Address::from("node-1")))].into());
        feedback.reconfigured = feedback.registered.replace((Ballot::default(), old));
        learn_members(&mut book, &Feedback::Matchmaker(feedback));
        assert_eq!(book.get(NodeId(9)), Some(Address::from("node-9")));
    }

    /// A task that knows only lost matchmakers learns the set in force and
    /// its successor from the feedback of a matchmaker, with the address of
    /// each member (#1869 (pool refills)).
    #[test]
    fn a_task_learns_the_matchmakers_of_the_set_and_its_successor() {
        let nodes = [(NodeId(1), Address::from("node-1"))];
        let matchmakers = [(MatchmakerId(0), Address::from("mm-0"))];
        let journal = JournalConfig::new(JournalId(7), nodes, matchmakers);
        let mut book = AddressBook::new(&journal);
        let named = |generation: u64, ids: &[u64]| {
            let members: Vec<MatchmakerId> = ids.iter().copied().map(MatchmakerId).collect();
            let endpoints = members
                .iter()
                .map(|id| (*id, endpoint_of(&Address(format!("mm-{}", id.0)))))
                .collect();
            MatchmakerSet::new(MatchmakerGeneration(generation), members).with_endpoints(endpoints)
        };
        let Packet::Feedback {
            feedback: Feedback::Matchmaker(mut feedback),
            ..
        } = feedback_naming_node_9()
        else {
            unreachable!("the feedback of a matchmaker");
        };
        feedback.set = named(1, &[0, 5, 6]);
        feedback.successor = Some(named(2, &[5, 6, 7]));
        learn_members(&mut book, &Feedback::Matchmaker(feedback));
        for id in [5, 6, 7] {
            assert_eq!(
                book.matchmaker(MatchmakerId(id)),
                Some(&Address(format!("mm-{id}")))
            );
        }
    }
}
