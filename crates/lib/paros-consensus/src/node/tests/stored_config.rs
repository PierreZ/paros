//! The stored configuration and the owner's order (#1777 (campaign with the
//! stored configuration)), pinned at the mechanism: a node keeps the last
//! configuration it received on disk, from an owner order or a belief it
//! heard, campaigns with it after a restart without a probe, and any node of
//! the pool campaigns with it, a member or not (MMP §4.2).

use super::reconfigure::deployed_cluster;
use super::*;
use crate::contract::write::{Bound, StoredConfig};
use crate::matchmaker::{MatchPurpose, RegistrationKind};
use crate::node::ReconfigureRefusal;
use crate::node::{AdoptResult, OrderResult};

/// The writes of one `Ready`, persisted into `storage`.
fn persist(n: &mut ColocatedNode, storage: &mut MemStorage) -> Vec<WriteOp> {
    let ready = n.ready();
    let writes = ready.writes().to_vec();
    storage.apply(&writes);
    ready.advance();
    writes
}

/// A beat teaches a follower a configuration: it stores it, durably, and a
/// restart boots on it as a heard belief, with no probe and no write. Its
/// next campaign registers it (the shape of #1795 (a restart registers the
/// bootstrap): a node that won `{3}` keeps `{3}`).
#[test]
fn a_heard_configuration_is_stored_and_survives_a_restart() {
    let mut storage = MemStorage::for_node(3, &[1, 2, 3]);
    storage.config.nodes = [1, 2, 3].map(NodeId).to_vec();
    storage.config.matchmakers = (0..3).map(MatchmakerId).collect();
    let mut n = ColocatedNode::new(&storage, Limits::DEFAULT);
    assert_eq!(n.stored_config(), None, "a fresh node stores nothing");
    let won = ballot(7, 1);
    n.step(beat(1, won).config(cfg(&[3])));
    let writes = persist(&mut n, &mut storage);
    let stored = StoredConfig {
        bound: Bound::Heard(won),
        config: cfg(&[3]),
    };
    assert!(
        writes.contains(&WriteOp::StoredConfig(stored.clone())),
        "the heard configuration is written: {writes:?}"
    );
    assert_eq!(n.stored_config(), Some(&stored));
    // A second beat of the same leadership writes nothing.
    n.step(beat(1, won).config(cfg(&[3])));
    let writes = persist(&mut n, &mut storage);
    assert!(
        !writes.iter().any(|w| matches!(w, WriteOp::StoredConfig(_))),
        "a repeat is no write"
    );
    // The restart.
    let mut r = ColocatedNode::new(&storage, Limits::DEFAULT);
    assert_eq!(r.belief_source(), BeliefSource::Heard);
    assert_eq!(*r.acceptors(), cfg(&[3]));
    assert_eq!(r.acceptors_since(), won);
    assert_eq!(r.stored_config(), Some(&stored));
    assert!(r.last_member_ballot() >= won, "the member's fence follows");
    let ready = r.ready();
    assert!(ready.writes().is_empty(), "a boot writes nothing");
    ready.advance();
    fire_election(&mut r);
    assert_eq!(r.role(), NodeRole::Candidate);
    let requests = drain_match_requests(&mut r);
    assert!(!requests.is_empty(), "the campaign asks the matchmakers");
    assert!(
        requests
            .iter()
            .all(|(_, q)| q.purpose.retire_watermark().is_none() && q.config == cfg(&[3])),
        "the campaign registers the stored configuration, never the bootstrap"
    );
}

/// A plain deployment stores nothing and refuses every order.
#[test]
fn a_plain_deployment_refuses_an_order() {
    let mut n = node(0, &[0, 1, 2]);
    assert_eq!(
        n.order_configuration(&cfg(&[0, 1])),
        OrderResult::Refused(ReconfigureRefusal::NoMatchmakers)
    );
    assert_eq!(n.stored_config(), None);
    let ready = n.ready();
    assert!(ready.writes().is_empty(), "nothing is written");
    ready.advance();
}

/// An order names only nodes of the pool.
#[test]
fn an_order_outside_the_pool_is_refused() {
    let mut n = deployed_node(1, &[0, 1, 2], &[0, 1, 2, 3], 3);
    assert_eq!(
        n.order_configuration(&cfg(&[0, 1, 7])),
        OrderResult::Refused(ReconfigureRefusal::UnknownMember)
    );
    assert_eq!(n.stored_config(), None, "a refusal stores nothing");
}

/// A follower stores the order, durably; its next campaign registers it,
/// and a member of nothing it orders campaigns all the same, after two
/// election timeouts.
#[test]
fn a_follower_stores_an_order_and_campaigns_with_it() {
    let mut storage = MemStorage::for_node(0, &[0, 1, 2]);
    storage.config.nodes = (0..6).map(NodeId).collect();
    storage.config.matchmakers = (0..3).map(MatchmakerId).collect();
    let mut n = ColocatedNode::new(&storage, Limits::DEFAULT);
    let ordered = cfg(&[3, 4, 5]);
    assert_eq!(n.order_configuration(&ordered), OrderResult::Stored);
    let writes = persist(&mut n, &mut storage);
    assert_eq!(
        writes,
        vec![WriteOp::StoredConfig(StoredConfig {
            bound: Bound::Order,
            config: ordered.clone(),
        })],
        "an order on a follower writes the stored configuration only"
    );
    assert_eq!(
        n.order_configuration(&ordered),
        OrderResult::Stored,
        "a repeated order is stored already"
    );
    assert!(
        persist(&mut n, &mut storage).is_empty(),
        "and writes nothing"
    );
    // The restart boots on the order.
    let mut r = ColocatedNode::new(&storage, Limits::DEFAULT);
    assert_eq!(*r.acceptors(), ordered);
    fire_election(&mut r);
    assert_eq!(
        r.role(),
        NodeRole::Follower,
        "an outsider waits a second timeout"
    );
    fire_election(&mut r);
    assert_eq!(r.role(), NodeRole::Candidate);
    let requests = drain_match_requests(&mut r);
    assert!(
        requests
            .iter()
            .all(|(_, q)| q.purpose.retire_watermark().is_none() && q.config == ordered),
        "the campaign registers the order"
    );
}

/// A leader that gets an order moves to it at once: a reconfiguration
/// (frankenpaxos's `ForceReconfiguration`). An order of the configuration in
/// force is only stored.
#[test]
fn a_leader_moves_to_an_order() {
    let (mut nodes, _) = deployed_cluster();
    assert!(nodes[0].is_leader());
    let current = nodes[0].acceptors().clone();
    assert_eq!(
        nodes[0].order_configuration(&current),
        OrderResult::Stored,
        "the configuration in force is only stored"
    );
    assert!(nodes[0].is_leader());
    let ordered = cfg(&[0, 1, 3]);
    let b = nodes[0].ballot();
    let result = nodes[0].order_configuration(&ordered);
    assert_eq!(result, OrderResult::Started(b.next_step()));
    // The leader moves at the next step of its ballot and keeps leading
    // meanwhile (MMP §4.4).
    assert_eq!(nodes[0].role(), NodeRole::Leader);
    assert_eq!(nodes[0].ballot(), b);
    assert_eq!(
        nodes[0].stored_config(),
        Some(&StoredConfig {
            bound: Bound::Heard(b.next_step()),
            config: ordered.clone(),
        }),
        "the order is bound to the move that registers it"
    );
    let requests = drain_match_requests(&mut nodes[0]);
    assert!(
        requests.iter().all(|(_, q)| q.config == ordered
            && q.purpose == MatchPurpose::Register(RegistrationKind::Reconfiguration)),
        "the order runs as a reconfiguration"
    );
}

/// A leader whose reconfiguration is refused stores nothing: the owner may
/// no longer want the configuration, so no later campaign registers it.
/// The owner orders again while it still wants it.
#[test]
fn a_leader_that_cannot_move_now_stores_nothing() {
    let (mut nodes, _mms) = deployed_cluster();
    assert!(matches!(
        nodes[0].reconfigure(&cfg(&[0, 1, 3])),
        ReconfigureResult::Started(_)
    ));
    // The move to {0, 1, 3} is open: its matchmaking has not answered.
    assert!(nodes[0].is_leader());
    let ordered = cfg(&[0, 1, 4]);
    assert_eq!(
        nodes[0].order_configuration(&ordered),
        OrderResult::Refused(ReconfigureRefusal::Moving)
    );
    assert!(nodes[0].is_leader(), "a refused move keeps the leadership");
    assert!(
        nodes[0]
            .stored_config()
            .is_none_or(|stored| stored.config != ordered),
        "a refused order is not stored"
    );
    assert!(
        !nodes[0]
            .pending_writes
            .iter()
            .any(|op| matches!(op, WriteOp::StoredConfig(stored) if stored.config == ordered)),
        "a refused order writes nothing"
    );
}

/// The order holds on a follower with no restart: its next campaign, two
/// election timeouts later, registers it.
#[test]
fn a_follower_campaigns_with_an_order_without_a_restart() {
    let (mut nodes, _) = deployed_cluster();
    let follower = &mut nodes[3];
    assert!(!follower.is_leader());
    let ordered = cfg(&[0, 1, 4]);
    assert_eq!(follower.order_configuration(&ordered), OrderResult::Stored);
    follower.ready().advance();
    fire_election(follower);
    assert_eq!(follower.role(), NodeRole::Follower, "an outsider waits");
    fire_election(follower);
    assert_eq!(follower.role(), NodeRole::Candidate);
    let requests = drain_match_requests(follower);
    assert!(
        !requests.is_empty()
            && requests
                .iter()
                .all(|(_, q)| q.purpose.retire_watermark().is_none() && q.config == ordered),
        "the campaign registers the order: {requests:?}"
    );
}

/// An order that the matchmakers refuse after it was stored (two of them
/// hold node 4 retired, so no quorum can take it) is no panic: the next
/// election timeout campaigns with it all the same, and the owner orders
/// another configuration (MMP §4.2: the configuration comes from outside).
#[test]
fn an_order_the_matchmakers_refuse_later_is_campaigned_with() {
    let (mut nodes, _) = deployed_cluster();
    assert_eq!(
        nodes[1].order_configuration(&cfg(&[0, 1, 4])),
        OrderResult::Stored
    );
    nodes[1].ready().advance();
    nodes[1].retired_heard.hear(MatchmakerId(0), NodeId(4));
    nodes[1].retired_heard.hear(MatchmakerId(1), NodeId(4));
    fire_election(&mut nodes[1]);
    assert_eq!(nodes[1].role(), NodeRole::Candidate);
    let requests = drain_match_requests(&mut nodes[1]);
    assert!(
        requests.iter().all(|(_, q)| q.config == cfg(&[0, 1, 4])),
        "the campaign registers the order"
    );
}

/// An outsider whose campaign waits on its matchmakers keeps one election
/// timeout, its retry cadence; with no campaign open it waits two.
#[test]
fn an_outsider_with_an_open_campaign_keeps_one_timeout() {
    let (mut nodes, _) = deployed_cluster();
    let follower = &mut nodes[3];
    assert_eq!(
        follower.order_configuration(&cfg(&[0, 1, 4])),
        OrderResult::Stored
    );
    follower.ready().advance();
    let timeout = follower.election_timeout;
    assert_eq!(follower.election_window(), 2 * timeout);
    follower.campaign();
    assert!(follower.matchmaking.is_some());
    assert_eq!(follower.election_window(), timeout);
}

/// An order that no matchmaker quorum can register (a majority holds node 4
/// retired) is refused and stores nothing: a campaign on it could never end
/// (#1692 (no leader after a check of a named node)).
#[test]
fn an_order_no_matchmaker_quorum_can_take_is_refused() {
    let (mut nodes, _) = deployed_cluster();
    let before = nodes[1].stored_config().cloned();
    for m in 0..2 {
        nodes[1].retired_heard.hear(MatchmakerId(m), NodeId(4));
    }
    assert_eq!(
        nodes[1].order_configuration(&cfg(&[0, 1, 4])),
        OrderResult::Refused(ReconfigureRefusal::Retired)
    );
    assert_eq!(nodes[1].stored_config().cloned(), before);
    assert!(
        nodes[1].ready().writes().is_empty(),
        "a refused order writes nothing"
    );
}

/// A node retired by every matchmaker opens nothing, even when an order
/// names it.
#[test]
fn a_retired_node_campaigns_on_no_order() {
    use crate::contract::write::RetireMark;
    let mut storage = MemStorage::for_node(1, &[0, 1, 2]);
    storage.config.nodes = (0..4).map(NodeId).collect();
    storage.config.matchmakers = (0..3).map(MatchmakerId).collect();
    storage.retire_mark = RetireMark { checked: true };
    let mut n = ColocatedNode::new(&storage, Limits::DEFAULT);
    assert_eq!(n.order_configuration(&cfg(&[1, 2, 3])), OrderResult::Stored);
    let _ = persist(&mut n, &mut storage);
    fire_election(&mut n);
    n.campaign();
    assert_eq!(n.role(), NodeRole::Follower);
    assert!(
        drain_match_requests(&mut n).is_empty(),
        "a retired node asks nothing"
    );
}

/// The driver's admission of a late node is not durable, so a boot admits
/// the members of its stored configuration to the pool again: the node can
/// still run the configuration it stored.
#[test]
fn a_stored_configuration_admits_its_late_members_at_boot() {
    let mut storage = MemStorage::for_node(1, &[0, 1, 2]);
    storage.config.matchmakers = (0..3).map(MatchmakerId).collect();
    storage.stored_config = Some(StoredConfig {
        bound: Bound::Heard(ballot(3, 0)),
        config: cfg(&[0, 1, 9]),
    });
    let node = ColocatedNode::new(&storage, Limits::DEFAULT);
    assert!(node.pool().contains(&NodeId(9)));
    assert_eq!(node.pool().len(), 4);
    assert_eq!(
        node.stored_config().map(|s| &s.config),
        Some(&cfg(&[0, 1, 9]))
    );
}

/// Write half of the pair: the core writes a stored configuration only when
/// it changes.
#[test]
#[should_panic(expected = "a stored configuration is written only when it changes")]
fn a_repeated_stored_configuration_write_is_refused() {
    let mut storage = MemStorage::for_node(1, &[0, 1, 2]);
    storage.config.matchmakers = (0..3).map(MatchmakerId).collect();
    let write = WriteOp::StoredConfig(StoredConfig {
        bound: Bound::Heard(ballot(3, 0)),
        config: cfg(&[0, 1, 2]),
    });
    storage.apply(std::slice::from_ref(&write));
    storage.apply(&[write]);
}

/// The stored configuration is fsync'd before the batch's messages leave.
#[test]
fn a_stored_configuration_needs_a_sync() {
    let write = WriteOp::StoredConfig(StoredConfig {
        bound: Bound::Order,
        config: cfg(&[0]),
    });
    assert!(write.needs_sync());
    assert_eq!(
        crate::contract::MustSync::for_batch(&[write]),
        crate::contract::MustSync::Sync
    );
}

/// An order of the configuration a node already stores keeps the ballot that
/// the stored copy is bound to: the order changes nothing.
#[test]
fn an_order_of_the_stored_configuration_keeps_its_binding() {
    let (mut nodes, _mms) = deployed_cluster();
    let leader = &mut nodes[0];
    assert!(leader.is_leader());
    let before = leader
        .stored_config()
        .cloned()
        .expect("a leader that won stores the configuration it won with");
    assert!(before.since() > Ballot::zero(), "a won election binds it");
    leader.pending_writes.clear();
    let in_force = before.config.clone();
    assert_eq!(leader.order_configuration(&in_force), OrderResult::Stored);
    assert_eq!(leader.stored_config(), Some(&before));
    assert!(
        !leader
            .pending_writes
            .iter()
            .any(|op| matches!(op, WriteOp::StoredConfig(_))),
        "an order of the stored configuration writes nothing"
    );
}

/// A member that stores no configuration campaigns with the bootstrap
/// configuration at its first election timeout: it asks the matchmakers
/// nothing first, and registers it (MMP §3.3: Phase 1 covers every
/// configuration of `H_b`, so any configuration is safe).
#[test]
fn a_member_with_no_stored_configuration_campaigns_with_the_bootstrap() {
    let mut n = deployed_node(0, &[0, 1, 2], &[0, 1, 2, 3], 3);
    fire_election(&mut n);
    assert_eq!(n.role(), NodeRole::Candidate);
    let requests = drain_match_requests(&mut n);
    assert_eq!(requests.len(), 3);
    assert!(requests.iter().all(|(_, r)| {
        r.config == cfg(&[0, 1, 2]) && r.purpose == MatchPurpose::Register(RegistrationKind::Belief)
    }));
}

/// A node outside the bootstrap configuration, with none stored, waits
/// two election timeouts, so a member campaigns first, and then
/// campaigns with the bootstrap configuration too.
#[test]
fn an_outsider_on_the_bootstrap_waits_two_timeouts() {
    let mut n = deployed_node(3, &[0, 1, 2], &[0, 1, 2, 3], 3);
    n.set_election_timeout(1);
    assert_eq!(n.election_window(), 2);
    n.tick();
    assert_eq!(n.role(), NodeRole::Follower, "one timeout is not enough");
    assert_eq!(drain_match_requests(&mut n), vec![]);
    n.tick();
    assert_eq!(n.role(), NodeRole::Candidate);
    let requests = drain_match_requests(&mut n);
    assert_ne!(requests, vec![]);
    assert!(requests.iter().all(|(_, r)| r.config == cfg(&[0, 1, 2])));
}

/// The nodes that run, their disks and the matchmakers of one deployment.
struct Deployment {
    nodes: Vec<Option<ColocatedNode>>,
    disks: Vec<MemStorage>,
    matchmakers: Vec<Matchmaker>,
}

impl Deployment {
    /// Nodes 0 to 5, three matchmakers, and the bootstrap {0, 1, 2}.
    fn new() -> Self {
        let disks: Vec<MemStorage> = (0..6)
            .map(|id| {
                let mut storage = MemStorage::for_node(id, &[0, 1, 2]);
                storage.config.nodes = (0..6).map(NodeId).collect();
                storage.config.matchmakers = (0..3).map(MatchmakerId).collect();
                storage
            })
            .collect();
        Self {
            nodes: disks
                .iter()
                .map(|disk| Some(ColocatedNode::new(disk, Limits::DEFAULT)))
                .collect(),
            disks,
            matchmakers: registries(3),
        }
    }

    fn node(&mut self, at: usize) -> &mut ColocatedNode {
        self.nodes[at].as_mut().expect("the node runs")
    }

    /// Delivers until no node sends anything.
    fn settle(&mut self) {
        loop {
            let mut wire = Vec::new();
            let mut answers = Vec::new();
            for (n, disk) in self.nodes.iter_mut().zip(&mut self.disks) {
                let Some(n) = n else { continue };
                disk.apply(n.ready().writes());
                let (messages, requests) = drain_with(n, |r| r.to_matchmakers().clone());
                wire.extend(messages);
                for (matchmaker, request) in requests {
                    let at = usize::try_from(matchmaker.0).expect("a small id");
                    let matchmaker = &mut self.matchmakers[at];
                    matchmaker.step(request);
                    let ready = matchmaker.ready();
                    answers.extend(ready.replies());
                    ready.advance();
                }
            }
            if wire.is_empty() && answers.is_empty() {
                return;
            }
            let at = |to: NodeId| usize::try_from(to.0).expect("a small id");
            for (to, answer) in answers {
                if let Some(n) = &mut self.nodes[at(to)] {
                    n.step_matchmaker(answer);
                }
            }
            for (to, message) in wire {
                if let Some(n) = &mut self.nodes[at(to)] {
                    n.step(message);
                }
            }
        }
    }

    /// The election clock of a node fires, and everything it sends arrives.
    fn elect(&mut self, at: usize) {
        fire_election(self.node(at));
        self.settle();
    }
}

/// A leader starts the move it was ordered and dies before a registration
/// leaves it. Another node leads, moves elsewhere, and its GC floor passes
/// the dead move, so the faults may take the spare that only the dead move
/// names. The old leader restarts and campaigns: the matchmakers refuse the
/// order as released, and the live majority of the configuration in force
/// elects a leader that commits.
#[test]
fn a_restart_after_a_started_move_registers_no_released_order() {
    let mut run = Deployment::new();
    run.elect(2);
    let OrderResult::Started(dead) = run.node(2).order_configuration(&cfg(&[1, 2, 3])) else {
        panic!("the move starts");
    };
    let writes = run.node(2).ready().writes().to_vec();
    run.disks[2].apply(&writes);
    run.nodes[2] = None;
    run.elect(1);
    let moved = run.node(1).order_configuration(&cfg(&[0, 1, 5]));
    assert!(matches!(moved, OrderResult::Started(_)));
    run.settle();
    for _ in 0..3 {
        run.node(1).set_election_timeout(NO_CHECK_QUORUM);
        run.node(1).tick();
        run.settle();
    }
    assert!(
        run.matchmakers.iter().all(|m| m.gc_watermark() > dead),
        "the floor passed the dead move"
    );
    // One member of {0, 1, 5} and the spare 3 are lost.
    run.nodes[1] = None;
    run.nodes[3] = None;
    run.nodes[2] = Some(ColocatedNode::new(&run.disks[2], Limits::DEFAULT));
    let stored = StoredConfig {
        bound: Bound::Heard(dead),
        config: cfg(&[1, 2, 3]),
    };
    assert_eq!(run.node(2).stored_config(), Some(&stored));
    run.elect(2);
    assert!(
        run.matchmakers
            .iter()
            .all(|m| m.registry().values().all(|r| r.config != stored.config)),
        "no matchmaker registers the released order"
    );
    for at in [0, 5, 2, 0, 5] {
        if !run.node(at).is_leader() {
            run.elect(at);
        }
        if run.node(at).is_leader() {
            let _ = run.node(at).propose_entry(entry(1, 1, 1));
            run.settle();
            if run.node(at).hard_state().chosen_index.is_some() {
                return;
            }
        }
    }
    panic!("no leader commits");
}

/// The ballot of a registration that an owner's adoption names.
const REGISTERED: Ballot = Ballot {
    round: 7,
    node: NodeId(3),
    step: 0,
};

/// The owner's adoption (rule 1b of `paros-controller`): a node with no
/// leader stores the registered configuration bound to the ballot of its
/// registration, durably, and its next campaign registers it above that
/// ballot, bound to it, so a matchmaker whose floor passed it judges it as
/// released.
#[test]
fn an_adoption_stores_the_registration_and_campaigns_above_it() {
    let mut storage = MemStorage::for_node(0, &[0, 1, 2]);
    storage.config.nodes = (0..6).map(NodeId).collect();
    storage.config.matchmakers = (0..3).map(MatchmakerId).collect();
    let mut n = ColocatedNode::new(&storage, Limits::DEFAULT);
    let adopted = cfg(&[0, 4, 5]);
    let seen = n.feedback().campaign_bound;
    assert_eq!(seen, Bound::Heard(Ballot::zero()));
    assert_eq!(
        n.adopt_registered(seen, REGISTERED, &adopted),
        AdoptResult::Stored
    );
    assert_eq!(
        persist(&mut n, &mut storage),
        vec![WriteOp::StoredConfig(StoredConfig {
            bound: Bound::Heard(REGISTERED),
            config: adopted.clone(),
        })],
        "an adoption writes the stored configuration, bound to its registration"
    );
    let feedback = n.feedback();
    assert_eq!(feedback.campaign, adopted);
    assert_eq!(feedback.campaign_bound, Bound::Heard(REGISTERED));
    fire_election(&mut n);
    assert_eq!(n.role(), NodeRole::Candidate);
    let requests = drain_match_requests(&mut n);
    assert!(!requests.is_empty(), "the campaign asks the matchmakers");
    assert!(
        requests.iter().all(|(_, q)| q.config == adopted
            && q.bound == Bound::Heard(REGISTERED)
            && q.ballot.round > REGISTERED.round),
        "the campaign registers the adoption above its registration, bound to it"
    );
}

/// An adoption from a view that the node left changes nothing: what binds
/// its next campaign moved, it leads, or its retirement was checked.
#[test]
fn a_stale_adoption_changes_nothing() {
    use crate::contract::write::RetireMark;
    let mut storage = MemStorage::for_node(0, &[0, 1, 2]);
    storage.config.nodes = (0..6).map(NodeId).collect();
    storage.config.matchmakers = (0..3).map(MatchmakerId).collect();
    let mut n = ColocatedNode::new(&storage, Limits::DEFAULT);
    assert_eq!(
        n.adopt_registered(Bound::Order, REGISTERED, &cfg(&[0, 4, 5])),
        AdoptResult::Stale,
        "the owner saw another binding"
    );
    assert_eq!(n.stored_config(), None);
    assert!(
        persist(&mut n, &mut storage).is_empty(),
        "nothing is written"
    );

    storage.retire_mark = RetireMark { checked: true };
    let mut retired = ColocatedNode::new(&storage, Limits::DEFAULT);
    let seen = retired.feedback().campaign_bound;
    assert_eq!(
        retired.adopt_registered(seen, REGISTERED, &cfg(&[0, 4, 5])),
        AdoptResult::Stale,
        "a node whose retirement was checked never campaigns again"
    );
    assert_eq!(retired.stored_config(), None);
    assert!(retired.ready().writes().is_empty(), "nothing is written");

    let (mut nodes, _) = deployed_cluster();
    let leader = nodes
        .iter()
        .position(|node| node.role() == NodeRole::Leader)
        .expect("the cluster has a leader");
    let seen = nodes[leader].feedback().campaign_bound;
    let before = nodes[leader].stored_config().cloned();
    assert_eq!(
        nodes[leader].adopt_registered(seen, REGISTERED, &cfg(&[0, 1, 3])),
        AdoptResult::Stale,
        "a leader replaces every campaign configuration with its beat"
    );
    assert_eq!(nodes[leader].stored_config().cloned(), before);
    assert!(
        nodes[leader].ready().writes().is_empty(),
        "nothing is written"
    );
}

/// An adoption is refused on a plain deployment, outside the pool, and when
/// the refusals the node heard leave the configuration no matchmaker quorum.
#[test]
fn an_adoption_the_node_cannot_run_is_refused() {
    let mut plain = node(0, &[0, 1, 2]);
    let seen = plain.feedback().campaign_bound;
    assert_eq!(
        plain.adopt_registered(seen, REGISTERED, &cfg(&[0, 1])),
        AdoptResult::Refused(ReconfigureRefusal::NoMatchmakers)
    );
    assert!(
        plain.ready().writes().is_empty(),
        "a refusal writes nothing"
    );
    let mut n = deployed_node(1, &[0, 1, 2], &[0, 1, 2, 3], 3);
    let seen = n.feedback().campaign_bound;
    let before = n.stored_config().cloned();
    assert_eq!(
        n.adopt_registered(seen, REGISTERED, &cfg(&[0, 1, 7])),
        AdoptResult::Refused(ReconfigureRefusal::UnknownMember)
    );
    assert_eq!(n.stored_config().cloned(), before);
    assert!(n.ready().writes().is_empty(), "a refusal writes nothing");
    let (mut nodes, _) = deployed_cluster();
    for m in 0..2 {
        nodes[1].retired_heard.hear(MatchmakerId(m), NodeId(4));
    }
    let seen = nodes[1].feedback().campaign_bound;
    let before = nodes[1].stored_config().cloned();
    assert_eq!(
        nodes[1].adopt_registered(seen, REGISTERED, &cfg(&[0, 1, 4])),
        AdoptResult::Refused(ReconfigureRefusal::Retired)
    );
    assert_eq!(nodes[1].stored_config().cloned(), before);
    assert!(
        nodes[1].ready().writes().is_empty(),
        "a refusal writes nothing"
    );
}

/// An adoption is no order: its campaign is bound to the ballot of the
/// registration (`Heard(at)`), so a matchmaker whose GC floor passed that
/// ballot, and which keeps no registration of the same configuration,
/// refuses it as released (M4), as it refuses any belief bound below its
/// floor (#1930 (a dead order came back after a restart)).
#[test]
fn the_campaign_of_an_adoption_below_a_floor_is_refused_as_released() {
    let mut mms = registries(3);
    // The floor sits above the registration and below the campaign, which
    // opens at round 8.
    let kept = ballot(7, 4);
    for mm in &mut mms {
        mm.step(MatchRequest::new(
            NodeId(1),
            REGISTERED,
            cfg(&[0, 4, 5]),
            MatchmakerGeneration(0),
        ));
        mm.ready().advance();
        mm.step(MatchRequest::new(
            NodeId(4),
            kept,
            cfg(&[0, 1, 2]),
            MatchmakerGeneration(0),
        ));
        mm.ready().advance();
        let _ = mm.advance_gc_watermark(MatchmakerGeneration(0), kept);
        mm.ready().advance();
    }
    let mut storage = MemStorage::for_node(0, &[0, 1, 2]);
    storage.config.nodes = (0..6).map(NodeId).collect();
    storage.config.matchmakers = (0..3).map(MatchmakerId).collect();
    let mut n = ColocatedNode::new(&storage, Limits::DEFAULT);
    let seen = n.feedback().campaign_bound;
    assert_eq!(
        n.adopt_registered(seen, REGISTERED, &cfg(&[0, 4, 5])),
        AdoptResult::Stored
    );
    let _ = persist(&mut n, &mut storage);
    fire_election(&mut n);
    let requests: Vec<_> = drain_match_requests(&mut n)
        .into_iter()
        .filter(|(_, r)| r.purpose.retire_watermark().is_none())
        .collect();
    assert_ne!(requests, Vec::new());
    let replies = matchmake(&mut mms, requests);
    assert!(
        replies.iter().all(|reply| matches!(
            reply.outcome,
            MatchOutcome::Refused(MatchRefusal::Released { .. })
        )),
        "every matchmaker refuses the adoption below its floor: {replies:?}"
    );
}
