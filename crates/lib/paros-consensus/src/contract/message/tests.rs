use super::{Audience, Party};
use crate::membership::{ProxyId, ReaderId};
use crate::types::NodeId;

/// A party writes its namespace before its number. A node and a proxy with
/// the same number do not look the same.
#[test]
fn a_party_writes_its_namespace() {
    assert_eq!(Party::Node(NodeId(3)).to_string(), "node:3");
    assert_eq!(Party::Proxy(ProxyId(3)).to_string(), "proxy:3");
}

/// Only a node party is a node. A proxy has no node id. A reply to a party
/// goes to that same party.
#[test]
fn only_a_node_party_is_a_node() {
    assert_eq!(Party::Node(NodeId(5)).node(), Some(NodeId(5)));
    assert_eq!(Party::Proxy(ProxyId(5)).node(), None);
    assert_eq!(Party::Node(NodeId(5)).audience(), Audience::Node(NodeId(5)));
    assert_eq!(
        Party::Proxy(ProxyId(5)).audience(),
        Audience::Proxy(ProxyId(5))
    );
}

/// `kind` is the name of the variant, whatever the fields hold.
#[test]
fn a_message_names_its_variant() {
    use super::Message;
    use crate::types::{Ballot, Slot};

    let beat_ack = |round| Message::HeartbeatAck {
        disk: None,
        from: NodeId(1),
        ballot: Ballot {
            round,
            node: NodeId(2),
            step: 0,
        },
        floor: None,
        watermark: None,
        chosen_watermark: Slot(0),
        beat: 0,
    };
    assert_eq!(beat_ack(1).kind(), "HeartbeatAck");
    assert_eq!(beat_ack(9).kind(), "HeartbeatAck");
    let pull = Message::CatchUpRequest {
        from: NodeId(1),
        from_slot: Slot(4),
        table_from: None,
    };
    assert_eq!(pull.kind(), "CatchUpRequest");
    let recover = Message::Recover {
        from: NodeId(1),
        ballot: Ballot {
            round: 3,
            node: NodeId(2),
            step: 0,
        },
        slot: Slot(4),
    };
    assert_eq!(recover.kind(), "Recover");
    assert_eq!(recover.sender(), crate::contract::Party::Node(NodeId(1)));
    let read = Message::PreRead {
        reply_to: ReaderId(1),
        ctx: 7,
    };
    assert_eq!(read.kind(), "PreRead");
    assert_eq!(read.sender(), crate::contract::Party::Reader(ReaderId(1)));
}

/// `config` gives the configuration that a message carries, with its
/// endpoints, and nothing for a message that carries none.
#[test]
fn a_message_gives_the_configuration_it_carries() {
    use super::Message;
    use crate::membership::{AcceptorConfig, Endpoint, QuorumSystem};
    use crate::types::{Ballot, Slot};

    let ballot = Ballot {
        round: 3,
        node: NodeId(1),
        step: 0,
    };
    let config = AcceptorConfig::new(
        vec![NodeId(1), NodeId(2), NodeId(3)],
        QuorumSystem::Majority,
    )
    .with_endpoints(
        (1..=3)
            .map(|n| (NodeId(n), Endpoint::from("host")))
            .collect(),
    );
    let prepare = |config| Message::Prepare {
        reply_to: NodeId(1),
        ballot,
        from_slot: Slot(0),
        config,
    };
    assert_eq!(prepare(Some(config.clone())).config(), Some(&config));
    assert_eq!(prepare(None).config(), None);
    let refused = Message::ReadRefused {
        from: NodeId(2),
        ctxs: Vec::new(),
        config: config.clone(),
        since: ballot,
        fence: None,
    };
    assert_eq!(refused.config(), Some(&config));
    let pull = Message::CatchUpRequest {
        from: NodeId(1),
        from_slot: Slot(4),
        table_from: None,
    };
    assert_eq!(pull.config(), None);
}
