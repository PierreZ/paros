//! The protocol of the journal on moonpool-rpc: one protobuf envelope, and
//! one one-way method for each kind of packet.
//!
//! The packets of [`paros_journal::wire`] are sixteen methods: a message
//! between nodes (from a node or from a proxy leader), the three requests to a matchmaker (match, clean up,
//! reconfigure), the read of a handle, one for the calls of an operator
//! or a controller (read the members, reconfigure, retire, hand over the
//! matchmakers, step down, publish a matchmaker set), the
//! two kinds of answers (of a matchmaker, of a node to a handle), the two
//! packets between a task and a journal controller (the question and the
//! feedback), and the six packets of the request path (a request to a
//! batcher, a batch to the leader, a batch given back, the results of a
//! slot to an unbatcher, the reply to a client, the word that a call is on
//! its way). Each
//! method is one-way: the journal answers with a packet of its own, sent
//! when the batch that decides it is durable, never as the reply of the
//! RPC.
//!
//! Every method carries the same [`Envelope`]: the journal, the task that
//! the packet goes to, and the packet in the encoding of the core
//! (`postcard` over the `serde` derives of paros-consensus). A full
//! protobuf description of each field waits for the freeze of the formats,
//! when the journal leaves the simulation (plan of stage 1).

use moonpool_rpc::{MethodId, RpcMethod, SchemaVersion, WellKnownId};
use paros_consensus::matchmaker::{FromMatchmaker, ToMatchmaker};
use paros_journal::wire::{ClientCall, Packet};

/// The envelope of every packet.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Envelope {
    /// The id of the journal.
    #[prost(uint64, tag = "1")]
    pub journal: u64,
    /// The task that the packet goes to: the part of its address after the
    /// socket (`crate::address`).
    #[prost(string, tag = "2")]
    pub target: String,
    /// The packet, in the encoding of the core.
    #[prost(bytes = "vec", tag = "3")]
    pub body: Vec<u8>,
}

/// The kind of a packet: the method that carries it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u32)]
pub enum Kind {
    /// A message between nodes.
    Peer,
    /// A match request to a matchmaker.
    Match,
    /// A clean-up (garbage collection) request to a matchmaker.
    CleanUp,
    /// A reconfiguration request to a matchmaker.
    Reconfigure,
    /// A `PreRead` or a `Read` of the reader of a handle.
    Read,
    /// The answer of a matchmaker.
    MatchmakerAnswer,
    /// The answer of a node to a handle.
    CallAnswer,
    /// A call of an operator or a controller: read the members,
    /// reconfigure, retire, hand over the matchmakers, step down, publish a
    /// matchmaker set.
    Operate,
    /// A journal controller asks a task for its feedback.
    AskFeedback,
    /// The feedback of a task, to a journal controller.
    Feedback,
    /// A request of a handle, to a batcher.
    Submit,
    /// A batch of requests, to the node believed to lead.
    Propose,
    /// A batch that a node that does not lead gives back.
    NotLeader,
    /// The results of a slot, to an unbatcher.
    Results,
    /// The result of one request, to its client.
    Reply,
    /// The word to a handle that its calls are on their way.
    Underway,
}

impl Kind {
    /// Every kind, in the order of the method ids.
    pub const ALL: [Self; 16] = [
        Self::Peer,
        Self::Match,
        Self::CleanUp,
        Self::Reconfigure,
        Self::Read,
        Self::MatchmakerAnswer,
        Self::CallAnswer,
        Self::Operate,
        Self::AskFeedback,
        Self::Feedback,
        Self::Submit,
        Self::Propose,
        Self::NotLeader,
        Self::Results,
        Self::Reply,
        Self::Underway,
    ];

    /// The kind of `packet`.
    #[must_use]
    pub fn of(packet: &Packet) -> Self {
        match packet {
            Packet::Peer { .. }
            | Packet::FromProxy { .. }
            | Packet::FormerHolds { .. }
            | Packet::ReplicaHolds { .. } => Self::Peer,
            Packet::ToMatchmaker {
                request: ToMatchmaker::Match(_),
                ..
            } => Self::Match,
            Packet::ToMatchmaker {
                request: ToMatchmaker::Gc(_),
                ..
            } => Self::CleanUp,
            Packet::ToMatchmaker {
                request: ToMatchmaker::Reconfigure(_),
                ..
            } => Self::Reconfigure,
            Packet::FromMatchmaker(
                FromMatchmaker::Match(_) | FromMatchmaker::Gc(_) | FromMatchmaker::Reconfigure(_),
            ) => Self::MatchmakerAnswer,
            Packet::Read { .. } => Self::Read,
            Packet::Call { call, .. } => match call {
                ClientCall::Members
                | ClientCall::Reconfigure { .. }
                | ClientCall::Retire
                | ClientCall::HandOver { .. }
                | ClientCall::StepDown { .. }
                | ClientCall::Publish { .. }
                | ClientCall::Adopt { .. } => Self::Operate,
            },
            Packet::Answer { .. } => Self::CallAnswer,
            Packet::AskFeedback { .. } => Self::AskFeedback,
            Packet::Feedback { .. } => Self::Feedback,
            Packet::Submit { .. } => Self::Submit,
            Packet::Propose { .. } => Self::Propose,
            Packet::NotLeader { .. } => Self::NotLeader,
            Packet::Results(_) => Self::Results,
            Packet::Reply(_) => Self::Reply,
            Packet::Underway { .. } => Self::Underway,
        }
    }

    /// The position of the kind in [`Kind::ALL`]: its discriminant.
    const fn index(self) -> u32 {
        self as u32
    }

    /// The well-known id of the endpoint of this kind on every runtime of
    /// the journal. A restarted runtime registers the same id, so a sender
    /// keeps its references across the restart of a task.
    #[must_use]
    pub fn well_known(self) -> WellKnownId {
        WellKnownId::new(BASE + self.index())
    }
}

/// The first method id and well-known id of the journal: "pj" and a
/// counter.
const BASE: u32 = 0x706a_0000;

/// Declares the one-way method of one kind.
macro_rules! method {
    ($(#[$doc:meta])* $name:ident, $kind:expr, $label:literal) => {
        $(#[$doc])*
        pub struct $name;

        impl RpcMethod for $name {
            type Request = Envelope;
            type Reply = ();
            const METHOD: MethodId = MethodId::new(BASE + $kind.index());
            const SCHEMA: SchemaVersion = SchemaVersion::new(1);
            const NAME: &'static str = $label;
        }
    };
}

method!(
    /// A message between nodes.
    PeerMethod,
    Kind::Peer,
    "journal.peer"
);
method!(
    /// A match request to a matchmaker.
    MatchMethod,
    Kind::Match,
    "journal.match"
);
method!(
    /// A clean-up request to a matchmaker.
    CleanUpMethod,
    Kind::CleanUp,
    "journal.clean_up"
);
method!(
    /// A reconfiguration request to a matchmaker.
    ReconfigureMethod,
    Kind::Reconfigure,
    "journal.reconfigure"
);
method!(
    /// A read of a handle.
    ReadMethod,
    Kind::Read,
    "journal.read"
);
method!(
    /// The answer of a matchmaker to a node.
    MatchmakerAnswerMethod,
    Kind::MatchmakerAnswer,
    "journal.matchmaker_answer"
);
method!(
    /// The answer of a node to a handle.
    CallAnswerMethod,
    Kind::CallAnswer,
    "journal.call_answer"
);
method!(
    /// A call of an operator to a node.
    OperateMethod,
    Kind::Operate,
    "journal.operate"
);

method!(
    /// A journal controller asks a task for its feedback.
    AskFeedbackMethod,
    Kind::AskFeedback,
    "journal.ask_feedback"
);
method!(
    /// The feedback of a task, to a journal controller.
    FeedbackMethod,
    Kind::Feedback,
    "journal.feedback"
);
method!(
    /// A request of a handle, to a batcher.
    SubmitMethod,
    Kind::Submit,
    "journal.submit"
);
method!(
    /// A batch of requests, to the node believed to lead.
    ProposeMethod,
    Kind::Propose,
    "journal.propose"
);
method!(
    /// A batch that a node that does not lead gives back.
    NotLeaderMethod,
    Kind::NotLeader,
    "journal.not_leader"
);
method!(
    /// The results of a slot, to an unbatcher.
    ResultsMethod,
    Kind::Results,
    "journal.results"
);
method!(
    /// The result of one request, to its client.
    ReplyMethod,
    Kind::Reply,
    "journal.reply"
);
method!(
    /// The word to a handle that its calls are on their way.
    UnderwayMethod,
    Kind::Underway,
    "journal.underway"
);

/// The bytes of `packet` in the encoding of the core.
///
/// # Errors
///
/// The packet does not encode (a size beyond what postcard writes).
pub fn encode(packet: &Packet) -> Result<Vec<u8>, postcard::Error> {
    postcard::to_allocvec(packet)
}

/// The packet in `body`, if it is a packet of `kind`.
///
/// A body that does not decode, or that holds a packet of another kind, is
/// `None`: the sender is not a correct task of this protocol, and the
/// packet is dropped like a lost one.
#[must_use]
pub fn decode(kind: Kind, body: &[u8]) -> Option<Packet> {
    let packet: Packet = postcard::from_bytes(body).ok()?;
    (Kind::of(&packet) == kind).then_some(packet)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_index_of_each_kind_is_its_position() {
        for (position, kind) in Kind::ALL.iter().enumerate() {
            assert_eq!(kind.index() as usize, position);
        }
    }

    use paros_consensus::contract::reply::{Reply, ResultBatch};
    use paros_consensus::journal::{
        ClientId, Entry, JournalView, LeaderUuid, Op, Outcome, Request, RequestId, Seq,
    };
    use paros_consensus::membership::{
        MatchmakerGeneration, MatchmakerId, MatchmakerSet, ReaderId, UnbatcherId,
    };
    use paros_consensus::{Message, NodeId, Slot, Value};
    use paros_journal::config::Address;
    use paros_journal::wire::ClientAnswer;

    /// The packets of a reader: a `PreRead`, a `Read` with its page, and
    /// an answer of a node; and the `Commit` of a proxy leader to a node.
    fn reads() -> Vec<Packet> {
        vec![
            Packet::FromProxy {
                from: paros_consensus::membership::ProxyId(1),
                at: paros_journal::config::Place {
                    generation: 2,
                    address: Address::from("10.0.0.1:6000/proxy-1"),
                },
                message: Message::Commit {
                    from: paros_consensus::contract::Party::Proxy(
                        paros_consensus::membership::ProxyId(1),
                    ),
                    ballot: paros_consensus::Ballot::zero(),
                    slot: Slot(4),
                    command: paros_consensus::journal::Command::Noop,
                },
            },
            Packet::FormerHolds {
                reply_to: Address::from("10.0.0.1:6000/replica-1"),
                generation: 2,
                holds: Slot(9),
            },
            Packet::ReplicaHolds {
                generation: 2,
                holds: Slot(9),
            },
            Packet::Read {
                reply_to: Address::from("10.0.0.1:6000/client"),
                message: Message::PreRead {
                    reply_to: ReaderId(1),
                    ctx: 4,
                },
                pages: Vec::new(),
            },
            Packet::Read {
                reply_to: Address::from("10.0.0.1:6000/client"),
                message: Message::Read {
                    reply_to: ReaderId(1),
                    ctxs: vec![5],
                    at: paros_consensus::contract::message::ReadAt::Basis,
                },
                pages: vec![paros_journal::wire::PageAsk {
                    ctx: 5,
                    from: Seq(1),
                    max: 8,
                }],
            },
            Packet::Peer {
                from: NodeId(1),
                message: Message::PreReadAck {
                    from: NodeId(1),
                    ctx: 4,
                    watermark: Some(Slot(3)),
                    config_since: None,
                },
            },
        ]
    }

    fn packets() -> Vec<Packet> {
        let view = JournalView {
            leader: Some(LeaderUuid(7)),
            next_seq: Seq(3),
            first_seq: Seq(1),
        };
        vec![
            Packet::Submit {
                request: request(),
                copy: 1,
            },
            Packet::Propose {
                reply_to: Address::from("10.0.0.1:6000/batcher-0"),
                requests: vec![request(), request()],
            },
            Packet::NotLeader {
                from: NodeId(1),
                hint: Some(NodeId(2)),
                at: Some(Address::from("10.0.0.2:6000/node-2")),
                requests: vec![request()],
            },
            Packet::Results(ResultBatch {
                unbatcher: Some(UnbatcherId(1)),
                slot: Slot(4),
                replies: vec![reply(Outcome::Accepted {
                    seq: Seq(2),
                    count: 1,
                })],
            }),
            Packet::Reply(reply(Outcome::Refused(view))),
            Packet::Underway {
                requests: vec![(ClientId(3), RequestId(9))],
                calls: vec![12, 13],
                rounds: vec![4],
                basis: true,
            },
            Packet::Call {
                reply_to: Address::from("10.0.0.1:6000/operator"),
                id: 12,
                call: ClientCall::Reconfigure {
                    since: paros_consensus::Ballot::zero(),
                    members: vec![NodeId(1), NodeId(4), NodeId(5)],
                    addresses: [1, 4, 5]
                        .map(|n| (NodeId(n), Address(format!("10.0.0.{n}:6000/node-{n}"))))
                        .into(),
                },
            },
            Packet::Answer {
                id: 12,
                answer: ClientAnswer::RetireWaits(paros_journal::wire::RetireWait::Checking),
            },
            Packet::Call {
                reply_to: Address::from("10.0.0.1:6000/operator"),
                id: 13,
                call: ClientCall::HandOver {
                    generation: MatchmakerGeneration(0),
                    matchmakers: vec![MatchmakerId(1), MatchmakerId(2), MatchmakerId(3)],
                },
            },
            Packet::Answer {
                id: 13,
                answer: ClientAnswer::Members(Box::new(paros_journal::wire::Members {
                    since: paros_consensus::Ballot::zero(),
                    members: vec![NodeId(1), NodeId(2), NodeId(3)],
                    pool: vec![NodeId(1), NodeId(2), NodeId(3), NodeId(4)],
                    moving: false,
                    matchmakers: MatchmakerSet::new(
                        MatchmakerGeneration(1),
                        vec![MatchmakerId(1), MatchmakerId(2), MatchmakerId(3)],
                    ),
                    addresses: [(NodeId(4), Address("10.0.0.4:4500/node".into()))].into(),
                })),
            },
            Packet::Answer {
                id: 14,
                answer: ClientAnswer::HandingOver(MatchmakerGeneration(0)),
            },
            Packet::Answer {
                id: 15,
                answer: ClientAnswer::ChangeRefused(
                    paros_journal::wire::ChangeRefusal::HandingOver,
                ),
            },
            Packet::AskFeedback {
                reply_to: Address::from("10.0.0.1:6000/controller"),
                ask: 4,
            },
            Packet::Answer {
                id: 11,
                answer: ClientAnswer::Records {
                    from: Seq(1),
                    records: vec![Value::from(b"bravo".to_vec())],
                    view,
                },
            },
        ]
        .into_iter()
        .chain(feedbacks())
        .chain(reads())
        .collect()
    }

    /// A feedback of each kind of task.
    fn feedbacks() -> Vec<Packet> {
        use paros_journal::wire::Feedback;
        [
            Feedback::Node {
                node: Box::new(node_feedback()),
                whole: true,
            },
            Feedback::Matchmaker(Box::new(matchmaker_feedback())),
            Feedback::Lost(paros_consensus::NodeId(4)),
            Feedback::Proxy {
                proxy: paros_consensus::contract::ProxyFeedback {
                    id: paros_consensus::membership::ProxyId(1),
                    ballot: paros_consensus::Ballot {
                        round: 3,
                        node: paros_consensus::NodeId(2),
                        step: 0,
                    },
                },
                generation: 2,
            },
            Feedback::Alive {
                role: paros_journal::config::Role::Batcher(1),
                generation: 2,
            },
        ]
        .into_iter()
        .zip(4..)
        .map(|(feedback, ask)| Packet::Feedback { ask, feedback })
        .collect()
    }

    /// A write of a client.
    fn request() -> Request {
        Request {
            client: ClientId(3),
            id: RequestId(9),
            reply_to: Address::from("10.0.0.1:6000/program").to_client(),
            op: Op::Write(Entry {
                leader: LeaderUuid(7),
                seq: Seq(2),
                records: vec![Value::from(b"alpha".to_vec())],
            }),
        }
    }

    /// The reply to [`request`].
    fn reply(outcome: Outcome) -> Reply {
        let request = request();
        Reply {
            client: request.client,
            id: request.id,
            reply_to: request.reply_to,
            slot: Slot(4),
            outcome,
        }
    }

    /// The feedback of an active matchmaker.
    fn matchmaker_feedback() -> paros_consensus::contract::feedback::MatchmakerFeedback {
        use paros_consensus::membership::{AcceptorConfig, QuorumSystem};
        let registration = |round| {
            let ballot = paros_consensus::Ballot {
                round,
                node: NodeId(1),
                step: 0,
            };
            let members = vec![NodeId(1), NodeId(2), NodeId(round)];
            (ballot, AcceptorConfig::new(members, QuorumSystem::Majority))
        };
        paros_consensus::contract::feedback::MatchmakerFeedback {
            id: MatchmakerId(2),
            set: MatchmakerSet::new(
                MatchmakerGeneration(0),
                vec![MatchmakerId(1), MatchmakerId(2), MatchmakerId(3)],
            ),
            active: true,
            stopped: false,
            successor: None,
            lost: false,
            retired: Vec::new(),
            reconfigured: Some(registration(3)),
            registered: Some(registration(4)),
            unretired: Some(registration(2)),
        }
    }

    /// The feedback of a leader: every field of a node feedback set.
    fn node_feedback() -> paros_consensus::contract::feedback::NodeFeedback {
        use paros_consensus::contract::RetireMark;
        use paros_consensus::contract::feedback::{LeaderFeedback, NodeFeedback};
        use paros_consensus::membership::{AcceptorConfig, QuorumSystem};
        let ballot = paros_consensus::Ballot {
            round: 7,
            node: NodeId(1),
            step: 0,
        };
        let config = |members: [u64; 3]| {
            AcceptorConfig::new(members.map(NodeId).to_vec(), QuorumSystem::Majority)
        };
        NodeFeedback {
            id: NodeId(1),
            ballot,
            acceptors: config([1, 4, 5]),
            since: ballot,
            next_member: true,
            pool: [1, 2, 3, 4, 5].map(NodeId).to_vec(),
            campaign: config([1, 2, 5]),
            campaign_bound: paros_consensus::contract::Bound::Heard(ballot),
            retire_mark: RetireMark { checked: false },
            retirement_unchecked: Some(paros_consensus::Ballot::zero()),
            matchmakers: Some(paros_consensus::membership::MatchmakerGeneration(2)),
            leading: Some(LeaderFeedback {
                settled: true,
                prior: vec![
                    config([1, 2, 4]),
                    AcceptorConfig::new(
                        [1, 2, 3, 4].map(NodeId).to_vec(),
                        QuorumSystem::Grid { rows: 2, cols: 2 },
                    ),
                ],
                prior_cut: 0,
                gc_effective: Some(paros_consensus::Ballot::zero()),
                missed: vec![(NodeId(4), 3)],
            }),
        }
    }

    #[test]
    fn a_packet_decodes_back_as_its_own_kind() {
        for packet in packets() {
            let body = encode(&packet).expect("a packet encodes");
            assert_eq!(decode(Kind::of(&packet), &body), Some(packet));
        }
    }

    /// The place of a proxy leader is the last field of its message: a reader
    /// that knows only the sender and the message reads them right, and never
    /// takes the bytes of an address for a message.
    #[test]
    fn the_place_of_a_proxy_leader_comes_last() {
        let mut messages = 0;
        for packet in reads() {
            let Packet::FromProxy { from, message, .. } = &packet else {
                continue;
            };
            let bytes = encode(&packet).expect("it encodes");
            let known = postcard::to_allocvec(&(from, message)).expect("they encode");
            // The first byte names the kind of the packet.
            assert!(bytes[1..].starts_with(&known));
            messages += 1;
        }
        assert!(messages > 0);
    }

    #[test]
    fn a_packet_of_another_kind_or_bad_bytes_is_dropped() {
        for packet in packets() {
            let body = encode(&packet).expect("a packet encodes");
            for kind in Kind::ALL
                .into_iter()
                .filter(|kind| *kind != Kind::of(&packet))
            {
                assert_eq!(decode(kind, &body), None, "{packet:?} as {kind:?}");
            }
        }
        assert_eq!(decode(Kind::Peer, &[0xff, 0xff, 0xff]), None);
    }

    #[test]
    fn each_kind_has_its_own_well_known_id() {
        let ids: std::collections::BTreeSet<u32> = Kind::ALL
            .iter()
            .map(|kind| kind.well_known().get())
            .collect();
        assert_eq!(ids.len(), Kind::ALL.len());
    }
}
