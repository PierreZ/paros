//! The loop of a proxy leader (Compartmentalized Paxos §3.1): a
//! `ProxyLeader` of paros-consensus and its network. The leader hands it
//! the Phase 2 of a slot (a delegated `Accept`): it sends the `Accept` to
//! the acceptors of the round, folds their `Accepted`s, and tells every
//! node that the slot is chosen. It decides nothing and keeps nothing: one
//! that restarts starts empty, and a round that it loses is the leader's to
//! run again.

use paros_consensus::contract::Audience;
use paros_consensus::contract::feedback::ProxyFeedback;
use paros_consensus::contract::message::Message;
use paros_consensus::membership::ProxyId;
use paros_consensus::{NodeId, ProxyLeader};

use crate::config::{AddressBook, JournalConfig, Role};
use crate::ports::Network;
use crate::task::TaskError;
use crate::wire::{Feedback, Packet};

/// Runs proxy leader `index` of the journal
/// ([`JournalConfig::proxy_leaders`]) until its network fails.
///
/// A proxy leader learns where a node is from the configuration of each
/// delegated `Accept`, which carries the address of each member, as a node
/// does. Its `Commit`s go to every node that it knows. It answers each beat of
/// the leader, which skips a proxy leader that is behind. It answers a
/// controller's ask for feedback with the highest ballot that it heard. Each
/// message that it sends names its place, which it reads once, when it starts
/// ([`JournalConfig::place`]).
///
/// # Errors
///
/// The network failed ([`TaskError::Network`]), or the journal has no
/// proxy leader `index`.
pub async fn run_proxy_leader<N: Network>(
    config: &JournalConfig,
    index: usize,
    network: N,
) -> Result<(), TaskError> {
    let role = Role::ProxyLeader(index);
    let me = config.place(role);
    let id = u64::try_from(index).map(ProxyId);
    let (Some(me), Ok(id)) = (me, id) else {
        return Err(TaskError::NotInJournal(role));
    };
    let mut proxy = ProxyLeader::new(id, &config.proxy_config());
    let mut book = AddressBook::new(config);
    loop {
        let packet = network.receive().await.map_err(TaskError::Network)?;
        // A delegated `Accept` or an `Accepted` from a node, or a
        // controller that asks for the feedback, reaches a proxy leader.
        // Anything else is not for it: a correct peer does not send it here.
        let message = match packet {
            Packet::Peer { message, .. } => message,
            Packet::AskFeedback { reply_to, ask } => {
                let feedback = Feedback::Proxy {
                    proxy: ProxyFeedback {
                        id,
                        ballot: proxy.highest(),
                    },
                    generation: me.generation,
                };
                let _ = network
                    .send(&reply_to, Packet::Feedback { ask, feedback })
                    .await;
                continue;
            }
            _ => continue,
        };
        if let Some(config) = message.config() {
            book.learn(config);
        }
        if matches!(message, Message::Heartbeat { .. }) {
            proxy.hear_links(|node| network.moving(book.get(node)?));
        }
        proxy.step(message);
        let ready = proxy.ready();
        let messages = ready.messages().to_vec();
        ready.advance();
        let pool: Vec<_> = book.nodes().keys().copied().collect();
        for (audience, message) in messages {
            if matches!(message, Message::Accept { .. } | Message::Commit { .. }) {
                probe!(
                    reachable,
                    "paros-journal: a proxy leader runs the Phase 2 of a slot"
                );
            }
            // The learners are the nodes of the pool and the replicas of
            // the tier, which no pool names.
            let replicas: Vec<NodeId> = if audience == Audience::Learners {
                book.replicas().map(|(replica, _)| replica).collect()
            } else {
                Vec::new()
            };
            for to in audience
                .resolve_from_proxy(&pool)
                .into_iter()
                .chain(replicas)
            {
                if let Some(address) = book.get(to) {
                    let packet = Packet::FromProxy {
                        from: id,
                        at: me.clone(),
                        message: message.clone(),
                    };
                    let _ = network.send(address, packet).await;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::collections::VecDeque;
    use std::future::Future;
    use std::io;
    use std::pin::pin;
    use std::task::{Context, Poll, Waker};

    use paros_consensus::contract::message::{Message, Party};
    use paros_consensus::journal::{
        Command, Entry, JournalId, LeaderUuid, Op, Request, Seq, command_fingerprint,
    };
    use paros_consensus::membership::{AcceptorConfig, MatchmakerId, ProxyId, QuorumSystem};
    use paros_consensus::{Ballot, NodeId, Slot, Value};

    use super::run_proxy_leader;
    use crate::config::{Address, AddressBook, JournalConfig, Place, Role};
    use crate::ports::Network;
    use crate::task::TaskError;
    use crate::wire::{Feedback, Packet};

    /// A network whose packets wait in a queue, and which records what the
    /// task sends. It never fails; an empty queue never answers.
    #[derive(Default)]
    struct Queued {
        inbox: RefCell<VecDeque<Packet>>,
        sent: RefCell<Vec<(Address, Packet)>>,
    }

    impl Network for &Queued {
        fn send(&self, to: &Address, packet: Packet) -> impl Future<Output = io::Result<()>> {
            self.sent.borrow_mut().push((to.clone(), packet));
            std::future::ready(Ok(()))
        }

        async fn receive(&self) -> io::Result<Packet> {
            std::future::poll_fn(|_| match self.inbox.borrow_mut().pop_front() {
                Some(packet) => Poll::Ready(Ok(packet)),
                None => Poll::Pending,
            })
            .await
        }

        fn host(&self, address: &Address) -> String {
            address.0.clone()
        }

        fn moving(&self, _address: &Address) -> Option<paros_consensus::links::Moving> {
            None
        }
    }

    fn journal() -> JournalConfig {
        let nodes = [1, 2, 3].map(|n| (NodeId(n), Address(format!("node-{n}"))));
        let matchmakers = [0, 1, 2].map(|m| (MatchmakerId(m), Address(format!("mm-{m}"))));
        JournalConfig::new(JournalId(1), nodes, matchmakers)
            .with_controllers([(NodeId(100), Address::from("controller"))])
            .with_proxy_leaders([Address::from("proxy-0"), Address::from("proxy-1")])
    }

    fn ballot() -> Ballot {
        Ballot {
            round: 2,
            node: NodeId(1),
            step: 0,
        }
    }

    /// The configuration of the round, as a leader delegates it: the three
    /// nodes, with the two proxy leaders and the address of each member.
    fn round_config(config: &JournalConfig) -> AcceptorConfig {
        let members = AcceptorConfig::new(
            vec![NodeId(1), NodeId(2), NodeId(3)],
            QuorumSystem::Majority,
        )
        .with_counts(config.proxy_leaders.len(), 0);
        AddressBook::new(config)
            .endpoints_of(members)
            .expect("the book knows each node of the journal")
    }

    fn command() -> Command {
        Command::single(Request::anonymous(Op::Write(Entry {
            leader: LeaderUuid(1),
            seq: Seq(0),
            records: vec![Value::from(b"alpha".to_vec())],
        })))
    }

    /// Runs proxy leader `index` until the queue is empty, and gives what
    /// it sent.
    fn run(config: &JournalConfig, index: usize, inbox: Vec<Packet>) -> Vec<(Address, Packet)> {
        let network = Queued::default();
        network.inbox.borrow_mut().extend(inbox);
        let poll = pin!(run_proxy_leader(config, index, &network))
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()));
        assert!(
            poll.is_pending(),
            "a proxy leader runs until its network fails"
        );
        network.sent.take()
    }

    fn peer(from: u64, message: Message) -> Packet {
        Packet::Peer {
            from: NodeId(from),
            message,
        }
    }

    /// The whole Phase 2 of a slot through the task: the delegated
    /// `Accept` goes to each acceptor, two `Accepted`s make a quorum, and
    /// the `Commit` goes to every node. Each packet names the proxy.
    #[test]
    fn a_proxy_leader_runs_the_phase_2_of_a_slot_and_tells_every_node() {
        let config = journal();
        let accept = Message::Accept {
            reply_to: Party::Proxy(ProxyId(1)),
            leader: NodeId(1),
            ballot: ballot(),
            slot: Slot(0),
            command: command(),
            config: Some(round_config(&config)),
            chosen: Slot(0),
            column: None,
        };
        let accepted = |from| Message::Accepted {
            from: NodeId(from),
            ballot: ballot(),
            slot: Slot(0),
            vhash: command_fingerprint(&command()),
        };
        let sent = run(
            &config,
            1,
            vec![peer(1, accept), peer(1, accepted(1)), peer(2, accepted(2))],
        );
        let to = |kind: fn(&Message) -> bool| {
            let mut to: Vec<&str> = sent
                .iter()
                .filter_map(|(address, packet)| match packet {
                    Packet::FromProxy { from, message, .. } if kind(message) => {
                        assert_eq!(*from, ProxyId(1), "a packet names its proxy leader");
                        Some(address.0.as_str())
                    }
                    _ => None,
                })
                .collect();
            to.sort_unstable();
            to
        };
        assert_eq!(
            to(|m| matches!(m, Message::Accept { .. })),
            ["node-1", "node-2", "node-3"],
            "the `Accept` goes to each acceptor of the round"
        );
        assert_eq!(
            to(|m| matches!(m, Message::Commit { .. })),
            ["node-1", "node-2", "node-3"],
            "a quorum of votes chooses the slot, and every node learns it"
        );
        assert_eq!(sent.len(), 6, "nothing else leaves the proxy leader");
    }

    /// One `Accepted` is no quorum of three: the slot is not chosen, and
    /// the proxy leader says nothing more than the `Accept`s.
    #[test]
    fn one_vote_of_three_chooses_nothing() {
        let config = journal();
        let accept = Message::Accept {
            reply_to: Party::Proxy(ProxyId(0)),
            leader: NodeId(1),
            ballot: ballot(),
            slot: Slot(0),
            command: command(),
            config: Some(round_config(&config)),
            chosen: Slot(0),
            column: None,
        };
        let accepted = Message::Accepted {
            from: NodeId(2),
            ballot: ballot(),
            slot: Slot(0),
            vhash: command_fingerprint(&command()),
        };
        let sent = run(&config, 0, vec![peer(1, accept), peer(2, accepted)]);
        assert!(
            sent.iter().all(|(_, packet)| matches!(
                packet,
                Packet::FromProxy {
                    message: Message::Accept { .. },
                    ..
                }
            )),
            "no `Commit` before a quorum: {sent:?}"
        );
        assert_eq!(sent.len(), 3);
    }

    /// A controller that asks gets the highest ballot that the proxy
    /// leader heard, under the proxy's id.
    #[test]
    fn a_proxy_leader_answers_a_controller_with_its_highest_ballot() {
        let config = journal();
        let ask = Packet::AskFeedback {
            reply_to: Address::from("controller"),
            ask: 7,
        };
        let sent = run(&config, 1, vec![ask]);
        let [(to, Packet::Feedback { ask, feedback })] = sent.as_slice() else {
            panic!("one answer to one ask: {sent:?}");
        };
        assert_eq!((to.0.as_str(), *ask), ("controller", 7));
        let Feedback::Proxy {
            proxy: feedback,
            generation: 1,
        } = feedback
        else {
            panic!("a proxy leader answers with proxy feedback: {feedback:?}");
        };
        assert_eq!(feedback.id, ProxyId(1));
    }

    /// Each message names the place that the proxy leader started at, also
    /// after the program learned of a later one: the acceptors answer there.
    #[test]
    fn each_message_of_a_proxy_leader_names_its_place() {
        let config = journal();
        let place = Place {
            generation: 2,
            address: Address::from("proxy-new"),
        };
        assert!(config.move_helper(Role::ProxyLeader(1), place.clone()));
        let accept = Message::Accept {
            reply_to: Party::Proxy(ProxyId(1)),
            leader: NodeId(1),
            ballot: ballot(),
            slot: Slot(0),
            command: command(),
            config: Some(round_config(&config)),
            chosen: Slot(0),
            column: None,
        };
        let sent = run(&config, 1, vec![peer(1, accept)]);
        let places = sent.iter().map(|(_, packet)| match packet {
            Packet::FromProxy { at, .. } => at.clone(),
            other => panic!("a proxy leader sends as itself: {other:?}"),
        });
        assert_eq!(places.collect::<Vec<_>>(), vec![place; 3]);
    }

    #[test]
    fn a_proxy_leader_that_the_journal_does_not_book_stops() {
        let config = journal();
        let network = Queued::default();
        let poll = pin!(run_proxy_leader(&config, 2, &network))
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()));
        assert!(
            matches!(
                poll,
                Poll::Ready(Err(TaskError::NotInJournal(Role::ProxyLeader(2))))
            ),
            "the journal books proxy leaders 0 and 1 only"
        );
    }
}
