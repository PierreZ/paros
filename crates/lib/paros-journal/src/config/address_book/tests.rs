use paros_consensus::NodeId;
use paros_consensus::journal::JournalId;
use paros_consensus::membership::{
    AcceptorConfig, Endpoint, MatchmakerGeneration, MatchmakerId, MatchmakerSet, QuorumSystem,
};

use super::{AddressBook, address_of, endpoint_of};
use crate::config::{Address, JournalConfig, Place, Role};

fn journal() -> JournalConfig {
    let nodes = [1, 2, 3].map(|n| (NodeId(n), Address(format!("node-{n}"))));
    let matchmakers = [0, 1, 2].map(|m| (MatchmakerId(m), Address(format!("mm-{m}"))));
    JournalConfig::new(JournalId(1), nodes, matchmakers)
}

fn config(members: &[u64]) -> AcceptorConfig {
    AcceptorConfig::new(
        members.iter().copied().map(NodeId).collect(),
        QuorumSystem::Majority,
    )
}

/// A book starts with the nodes of the journal, learns a new node from a
/// configuration that carries its endpoint, and keeps the first address
/// it knows of a node.
#[test]
fn a_book_learns_a_new_node_from_a_configuration() {
    let mut book = AddressBook::new(&journal());
    assert_eq!(book.get(NodeId(2)), Some(Address::from("node-2")));
    assert!(!book.knows(NodeId(7)));

    let named = config(&[1, 2, 7]).with_endpoints(
        [(1, "moved"), (2, "node-2"), (7, "node-7")]
            .map(|(n, a)| (NodeId(n), Endpoint::from(a)))
            .into(),
    );
    assert_eq!(book.learn(&named), vec![NodeId(7)]);
    assert_eq!(book.get(NodeId(7)), Some(Address::from("node-7")));
    assert_eq!(
        book.get(NodeId(1)),
        Some(Address::from("node-1")),
        "a known node keeps its address"
    );
    assert_eq!(
        book.learn(&named),
        Vec::<NodeId>::new(),
        "a second sight learns nothing"
    );
    assert_eq!(
        book.learn(&config(&[4, 5, 6])),
        Vec::<NodeId>::new(),
        "no endpoint, nothing to learn"
    );
}

/// The book names the endpoints of a configuration whose members it all
/// knows, and leaves a configuration with a stranger as it is.
#[test]
fn a_book_names_the_endpoints_of_a_configuration_it_knows() {
    let mut book = AddressBook::new(&journal());
    let named = book
        .endpoints_of(config(&[1, 2, 3]))
        .expect("the book knows each member");
    assert_eq!(
        named.endpoint(NodeId(3)),
        Some(&endpoint_of(&Address::from("node-3")))
    );
    assert_eq!(book.endpoints_of(config(&[1, 2, 9])), None, "a stranger");
    assert!(book.admit(NodeId(9), Address::from("node-9")));
    assert!(!book.admit(NodeId(9), Address::from("elsewhere")));
    assert_eq!(
        book.endpoints_of(config(&[1, 2, 9]))
            .and_then(|named| named.endpoint(NodeId(9)).cloned()),
        Some(Endpoint::from("node-9"))
    );
}

/// An endpoint that is not text names no address.
#[test]
fn an_endpoint_that_is_not_text_names_no_address() {
    assert_eq!(address_of(&Endpoint(vec![0xff, 0xfe])), None);
    assert_eq!(
        address_of(&Endpoint::from("a:1")),
        Some(Address::from("a:1"))
    );
}

/// A book starts with the matchmakers of the journal, learns a new
/// matchmaker from a set that carries its endpoint, and keeps the first
/// address it knows of a matchmaker.
#[test]
fn a_book_learns_a_new_matchmaker_from_a_set() {
    let mut book = AddressBook::new(&journal());
    assert_eq!(
        book.matchmaker(MatchmakerId(1)),
        Some(&Address::from("mm-1"))
    );
    assert_eq!(book.matchmaker(MatchmakerId(7)), None);

    let members = [1, 2, 7].map(MatchmakerId).to_vec();
    let named = MatchmakerSet::new(MatchmakerGeneration(1), members).with_endpoints(
        [(1, "elsewhere"), (2, "mm-2"), (7, "mm-7")]
            .map(|(m, a)| (MatchmakerId(m), Endpoint::from(a)))
            .into(),
    );
    assert_eq!(book.learn_matchmakers(&named), vec![MatchmakerId(7)]);
    assert_eq!(
        book.matchmaker(MatchmakerId(7)),
        Some(&Address::from("mm-7"))
    );
    assert_eq!(
        book.matchmaker(MatchmakerId(1)),
        Some(&Address::from("mm-1"))
    );
    // A set with no endpoints teaches nothing.
    let bare = MatchmakerSet::new(MatchmakerGeneration(2), vec![MatchmakerId(8)]);
    assert_eq!(book.learn_matchmakers(&bare), Vec::<MatchmakerId>::new());
}

/// A replica that moves is at its new address in each book that was made from
/// a clone of the configuration, also before the move.
#[test]
fn a_book_finds_a_replica_at_its_place_of_now() {
    let config = JournalConfig::new(
        JournalId(1),
        [1, 2, 3].map(|n| (NodeId(n), Address(format!("node-{n}")))),
        [(MatchmakerId(0), Address::from("mm-0"))],
    )
    .with_replicas(["replica-0", "replica-1"].map(Address::from));
    let book = AddressBook::new(&config.clone());
    let replica = crate::config::replica_node_id;
    assert_eq!(book.get(replica(1)), Some(Address::from("replica-1")));
    let place = Place {
        generation: 2,
        address: Address::from("new"),
    };
    assert!(config.move_task(Role::Replica(1), place));
    assert_eq!(book.get(replica(1)), Some(Address::from("new")));
    assert_eq!(book.get(replica(0)), Some(Address::from("replica-0")));
    assert_eq!(book.get(replica(2)), None);
    assert_eq!(book.replicas().count(), 2);
}

/// The place that a replica announces is news for this book alone, and the
/// highest generation wins.
#[test]
fn a_book_learns_a_place_that_the_replica_announces() {
    let config = JournalConfig::new(
        JournalId(1),
        [1, 2, 3].map(|n| (NodeId(n), Address(format!("node-{n}")))),
        [(MatchmakerId(0), Address::from("mm-0"))],
    )
    .with_replicas(["replica-0", "replica-1"].map(Address::from));
    let mut book = AddressBook::new(&config);
    let replica = crate::config::replica_node_id(0);
    let place = |generation, address| Place {
        generation,
        address: Address::from(address),
    };
    assert!(!book.move_replica(0, place(1, "elsewhere")));
    assert!(!book.move_replica(2, place(2, "no such replica")));
    assert!(book.move_replica(0, place(3, "third")));
    assert!(!book.move_replica(0, place(2, "second")));
    assert_eq!(book.get(replica), Some(Address::from("third")));
    assert_eq!(config.place(Role::Replica(0)), Some(place(1, "replica-0")));
    assert!(config.move_task(Role::Replica(0), place(4, "fourth")));
    assert_eq!(book.get(replica), Some(Address::from("fourth")));
}
