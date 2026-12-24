//! Phase-2 delegation to a proxy leader (#142).
//!
//! The `proxy-leaders` walk of `consensus-sim` and the TLA+ model
//! `301b57d:specs/tla/proxy-leader/` own correctness; these tests pin the
//! *shape* of the wiring — what a delegation puts on the wire, what the
//! leader keeps, how a round comes back — so a regression names the rule
//! it broke.

use super::*;
use crate::contract::AcceptorWrite;
use crate::contract::message::Audience;
use crate::journal::command_fingerprint;
use crate::membership::ProxyId;
use crate::proxy_leader::ProxyLeader;

/// A three-node plain deployment with `proxies` proxy leaders.
fn proxied_node(id: u64, proxies: usize) -> ColocatedNode {
    let mut storage = MemStorage::for_node(id, &[0, 1, 2]);
    storage.config.proxy_count = proxies;
    ColocatedNode::new(&storage, Limits::DEFAULT)
}

fn proxied_cluster(proxies: usize) -> [ColocatedNode; 3] {
    let mut nodes = [
        proxied_node(0, proxies),
        proxied_node(1, proxies),
        proxied_node(2, proxies),
    ];
    make_leader(&mut nodes, 0);
    nodes
}

/// The messages a node queued this batch, audience and all.
fn raw(n: &mut ColocatedNode) -> Vec<(Audience, Message)> {
    let ready = n.ready();
    let out = ready.messages().to_vec();
    ready.advance();
    n.advance_recovery();
    out
}

/// A deployment without proxies delegates nothing, whatever the driver
/// asks: the plain path is the `None` arm, message for message.
#[test]
fn a_plain_deployment_never_delegates() {
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);
    assert!(matches!(
        nodes[0].propose_in(
            crate::test_support::one(entry(1, 1, 1)),
            None,
            Delegation::Auto
        ),
        ProposeResult::Accepted(Slot(0))
    ));
    assert!(
        nodes[0].delegated_rounds().is_empty(),
        "a node without proxies delegates no round"
    );
    let out = raw(&mut nodes[0]);
    assert!(out.iter().all(|(audience, m)| {
        !matches!(audience, Audience::Proxy(_))
            && !matches!(
                m,
                Message::Accept {
                    reply_to: Party::Proxy(_),
                    ..
                }
            )
    }));
    assert!(matches!(
        out.iter()
            .find(|(_, m)| matches!(m, Message::Accept { .. })),
        Some((
            Audience::AcceptorsOf { .. },
            Message::Accept {
                reply_to: Party::Node(NodeId(0)),
                leader: NodeId(0),
                config: None,
                ..
            }
        ))
    ));
}

/// A delegated round: one `Accept` to the proxy with the proxy as the reply
/// party and the leader as the hint, a record in the leader's own log, no
/// vote in its tally, and the round closed by the proxy's `Commit`.
#[test]
fn a_delegated_round_is_handed_to_the_proxy_and_closed_by_its_commit() {
    let mut nodes = proxied_cluster(2);
    let ballot = nodes[0].ballot();
    let p = nodes[0]
        .acceptors()
        .proxy_of(Slot(0), ballot.round)
        .expect("a proxy deployment");
    assert!(matches!(
        nodes[0].propose_entry(entry(1, 1, 1)),
        ProposeResult::Accepted(Slot(0))
    ));
    assert_eq!(nodes[0].delegated_rounds(), vec![(Slot(0), p)]);
    assert_eq!(
        nodes[0].acceptor().record(Slot(0)),
        Some(&(ballot, ucmd(1, 1, 1))),
        "the allocator is durable: the leader records the round it delegated"
    );
    let out = raw(&mut nodes[0]);
    assert_eq!(
        out,
        vec![(
            Audience::Proxy(p),
            Message::Accept {
                reply_to: Party::Proxy(p),
                leader: NodeId(0),
                ballot,
                slot: Slot(0),
                command: ucmd(1, 1, 1),
                config: None,
                chosen: Slot(0),
                column: None
            }
        )],
        "a delegation is the one Accept, to the proxy, and nothing else"
    );
    // A stray Accepted reaching the leader for its delegated round is not
    // counted: the votes are the proxy's.
    nodes[0].step(accepted(1, ballot, 0, command_fingerprint(&ucmd(1, 1, 1))));
    nodes[0].step(accepted(2, ballot, 0, command_fingerprint(&ucmd(1, 1, 1))));
    assert!(
        nodes[0].chosen_at(Slot(0)).is_none(),
        "a delegated round never decides at the leader"
    );
    // The proxy's Commit closes it.
    nodes[0].step(Message::Commit {
        from: Party::Proxy(p),
        ballot,
        slot: Slot(0),
        command: ucmd(1, 1, 1),
    });
    assert!(nodes[0].proposer().rounds().by_slot().is_empty());
    assert!(
        nodes[0].delegated_rounds().is_empty(),
        "a chosen slot leaves no delegated round"
    );
    assert_eq!(nodes[0].replica().chosen_index(), Some(Slot(0)));
}

/// The driver's overrides: a named proxy, or colocated on a proxied
/// deployment; a proxy the deployment does not have is a programmer error.
#[test]
fn the_driver_may_name_the_proxy_or_run_the_round_colocated() {
    let mut nodes = proxied_cluster(3);
    assert!(matches!(
        nodes[0].propose_in(
            crate::test_support::one(entry(1, 1, 1)),
            None,
            Delegation::To(ProxyId(2))
        ),
        ProposeResult::Accepted(Slot(0))
    ));
    assert_eq!(nodes[0].delegated_rounds(), vec![(Slot(0), ProxyId(2))]);
    assert!(matches!(
        nodes[0].propose_in(
            crate::test_support::one(entry(1, 2, 2)),
            None,
            Delegation::Colocated
        ),
        ProposeResult::Accepted(Slot(1))
    ));
    assert_eq!(nodes[0].delegated_rounds(), vec![(Slot(0), ProxyId(2))]);
    let out = raw(&mut nodes[0]);
    let accepts: Vec<&Audience> = out
        .iter()
        .filter(|(_, m)| matches!(m, Message::Accept { .. }))
        .map(|(a, _)| a)
        .collect();
    assert!(matches!(accepts[0], Audience::Proxy(ProxyId(2))));
    assert!(matches!(accepts[1], Audience::AcceptorsOf { .. }));
}

#[test]
#[should_panic(expected = "a delegated round names a proxy of the deployment")]
fn naming_a_proxy_the_deployment_lacks_is_a_programmer_error() {
    let mut nodes = proxied_cluster(2);
    let _ = nodes[0].propose_in(
        crate::test_support::one(entry(1, 1, 1)),
        None,
        Delegation::To(ProxyId(2)),
    );
}

/// An election's recovery runs ordinary Phase-2 rounds, each through the
/// proxy of the pair rule (Compartmentalized Paxos §3.1): the successor
/// holds the delegated round's record from the proxy's fan-out, its Phase 1
/// reports it, and the P2c re-proposal is delegated again at the new
/// ballot, with the leader's chosen watermark.
#[test]
fn a_fresh_leaderships_recovery_is_delegated() {
    let mut nodes = proxied_cluster(2);
    let ballot = nodes[0].ballot();
    let p = nodes[0]
        .acceptors()
        .proxy_of(Slot(0), ballot.round)
        .expect("a proxy deployment");
    let _ = nodes[0].propose_entry(entry(1, 1, 1));
    let delegation = raw(&mut nodes[0]);
    let mut proxy = ProxyLeader::new(p, nodes[0].config());
    for (_, m) in delegation {
        proxy.step(m);
    }
    // The fan-out reaches the acceptors; their `Accepted`s never reach the
    // proxy, so nothing is decided and no `Commit` leaves.
    let fanned: Vec<(NodeId, Message)> = proxy
        .ready()
        .messages()
        .iter()
        .flat_map(|(a, m)| {
            a.resolve_from_proxy(&[NodeId(0), NodeId(1), NodeId(2)])
                .into_iter()
                .map(move |to| (to, m.clone()))
        })
        .collect();
    for (to, m) in fanned {
        nodes[usize::try_from(to.0).expect("index")].step(m);
        let _ = raw(&mut nodes[usize::try_from(to.0).expect("index")]);
    }
    assert_eq!(
        nodes[1].acceptor().record(Slot(0)),
        Some(&(ballot, ucmd(1, 1, 1)))
    );
    nodes[0].step_down();
    let _ = raw(&mut nodes[0]);
    // Node 1 campaigns: its own record seeds the recovery.
    campaign(&mut nodes[1]);
    pump(&mut nodes, 1);
    assert!(nodes[1].is_leader());
    nodes[1].set_election_timeout(NO_CHECK_QUORUM);
    nodes[1].advance_recovery();
    let won = nodes[1].ballot();
    assert!(won > ballot, "a fresh ballot");
    let p2 = nodes[1]
        .acceptors()
        .proxy_of(Slot(0), won.round)
        .expect("a proxy deployment");
    assert_eq!(
        nodes[1].delegated_rounds(),
        vec![(Slot(0), p2)],
        "the P2c re-proposal of slot 0 runs through a proxy"
    );
    assert_eq!(
        nodes[1].proposer().rounds().by_slot()[&Slot(0)].command(),
        &ucmd(1, 1, 1),
        "the re-proposal carries the recovered command"
    );
}

/// An acceptor refuses a delegated round to the leader that the `Accept`
/// names, never to the proxy (frankenpaxos), and the leader steps down by
/// the ordinary rule.
#[test]
fn an_acceptors_nack_of_a_delegated_round_deposes_the_leader() {
    let mut nodes = proxied_cluster(2);
    let ballot = nodes[0].ballot();
    let _ = nodes[0].propose_entry(entry(1, 1, 1));
    let _ = raw(&mut nodes[0]);
    // Node 2 promised a higher ballot.
    nodes[2].step(prepare(
        1,
        Ballot {
            round: ballot.round + 1,
            node: NodeId(1),
            step: 0,
        },
    ));
    let _ = raw(&mut nodes[2]);
    nodes[2].step(Message::Accept {
        reply_to: Party::Proxy(ProxyId(0)),
        leader: NodeId(0),
        ballot,
        slot: Slot(0),
        command: ucmd(1, 1, 1),
        config: None,
        chosen: Slot(0),
        column: None,
    });
    let out = raw(&mut nodes[2]);
    let nacks: Vec<&(Audience, Message)> = out
        .iter()
        .filter(|(_, m)| matches!(m, Message::Nack { .. }))
        .collect();
    assert_eq!(nacks.len(), 1);
    assert_eq!(
        nacks[0].0,
        Audience::Node(NodeId(0)),
        "the refusal goes to the leader"
    );
    nodes[0].step(nacks[0].1.clone());
    assert_eq!(nodes[0].role(), NodeRole::Follower);
}

/// A leadership with an open repair probe delegates its new rounds as a
/// settled one does: every Phase 2 goes through a proxy.
#[test]
fn an_open_repair_probe_delegates_new_rounds() {
    let mut nodes = proxied_cluster(2);
    // Slot 0 reaches node 1 only, and is never decided.
    assert!(matches!(
        nodes[0].propose_in(
            crate::test_support::one(entry(1, 1, 1)),
            None,
            Delegation::Colocated
        ),
        ProposeResult::Accepted(Slot(0))
    ));
    let q = drain(&mut nodes[0]);
    deliver_filtered(&mut nodes, q, |to, m| match m {
        Message::Accept { .. } => to == NodeId(1),
        Message::Accepted { .. } | Message::Commit { .. } => false,
        _ => true,
    });
    // Node 0 reboots with its own copy of slot 0 rotted, and campaigns
    // without node 1: slot 0 is blocked, and the probe opens.
    let mut storage = MemStorage::from_node(&nodes[0]);
    storage.rot(Slot(0));
    nodes[0] = ColocatedNode::new(&storage, Limits::DEFAULT);
    campaign(&mut nodes[0]);
    let q = drain(&mut nodes[0]);
    deliver_filtered(&mut nodes, q, |to, _| to != NodeId(1));
    assert!(nodes[0].is_leader());
    assert_eq!(nodes[0].counters().blocked_repairs, 1);
    nodes[0].set_election_timeout(NO_CHECK_QUORUM);

    let ProposeResult::Accepted(slot) = nodes[0].propose_in(
        crate::test_support::one(entry(1, 2, 2)),
        None,
        Delegation::To(ProxyId(0)),
    ) else {
        panic!("the leader admits the proposal");
    };
    assert!(nodes[0].delegated_rounds().contains(&(slot, ProxyId(0))));
    let out = raw(&mut nodes[0]);
    assert!(
        out.iter().any(|(audience, m)| matches!(
            (audience, m),
            (Audience::Proxy(ProxyId(0)), Message::Accept { slot: s, .. }) if *s == slot
        )),
        "the round goes to the proxy"
    );
}

/// A slot learned chosen at a ballot below the leader's own ends the round
/// that the leader re-proposes there. The column of that round may hold an
/// acceptor that compacted the slot away and never answers its `Accept`, so
/// a round left open stays open for good, and the leadership never settles.
#[test]
fn a_commit_at_an_older_ballot_closes_the_round_that_proposes_the_slot_again() {
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);
    let old = nodes[0].ballot();
    assert!(matches!(
        nodes[0].propose_entry(entry(1, 1, 1)),
        ProposeResult::Accepted(Slot(0))
    ));
    // Nodes 0 and 1 choose slot 0 at the old ballot; every vote and every
    // `Commit` is lost.
    let q = drain(&mut nodes[0]);
    deliver_filtered(&mut nodes, q, |to, m| {
        matches!(m, Message::Accept { .. }) && to == NodeId(1)
    });
    // Node 1 wins with node 2, and proposes slot 0 again at its own ballot.
    // Its `Accept`s are lost.
    campaign(&mut nodes[1]);
    let q = drain(&mut nodes[1]);
    deliver_filtered(&mut nodes, q, |to, m| {
        to != NodeId(0) && !matches!(m, Message::Accept { .. } | Message::Accepted { .. })
    });
    assert!(nodes[1].is_leader(), "node 1 wins with node 2");
    assert!(nodes[1].ballot() > old, "node 1 leads above the old ballot");
    assert_eq!(
        nodes[1]
            .proposer()
            .rounds()
            .by_slot()
            .keys()
            .copied()
            .collect::<Vec<_>>(),
        vec![Slot(0)],
        "node 1 proposes slot 0 again"
    );
    // The old leader's `Commit` arrives late: slot 0 is chosen, and the round
    // that proposes it again has nothing left to decide.
    nodes[1].step(commit(0, old, 0, ucmd(1, 1, 1)));
    assert!(
        nodes[1].chosen_at(Slot(0)).is_some(),
        "the late Commit teaches slot 0"
    );
    assert!(
        nodes[1].proposer().rounds().by_slot().is_empty(),
        "a slot learned chosen keeps no round open"
    );
}

/// A leader's beat reaches each proxy of its configuration too, with its
/// ballot and its commit index: a proxy forgets the rounds of a deposed
/// leadership and the rounds below the watermark only on a beat.
#[test]
fn a_leaders_beat_reaches_each_proxy() {
    let mut nodes = proxied_cluster(3);
    let ballot = nodes[0].ballot();
    let _ = raw(&mut nodes[0]);
    nodes[0].tick();
    let beaten: Vec<ProxyId> = raw(&mut nodes[0])
        .into_iter()
        .filter_map(|(audience, m)| match (audience, m) {
            (Audience::Proxy(p), Message::Heartbeat { ballot: at, .. }) if at == ballot => Some(p),
            _ => None,
        })
        .collect();
    assert_eq!(beaten, vec![ProxyId(0), ProxyId(1), ProxyId(2)]);
}

/// A leader whose own copy of a chosen slot rotted repairs it by CTRL
/// Case 1, inside its own chosen prefix. On a proxy deployment that round
/// runs colocated: a delegation would carry a watermark above its slot, and
/// a proxy that holds that watermark ignores the round.
#[test]
fn a_round_inside_the_leaders_chosen_prefix_runs_colocated() {
    let mut nodes = proxied_cluster(2);
    for (seq, b) in [(1u64, 10u8), (2, 20), (3, 30)] {
        let _ = nodes[0].propose_in(
            crate::test_support::one(entry(1, seq, b)),
            None,
            Delegation::Colocated,
        );
        pump(&mut nodes, 0);
    }
    // Slot 3 is chosen by nodes 0 and 1 only: node 2 never sees it.
    let _ = nodes[0].propose_in(
        crate::test_support::one(entry(1, 4, 40)),
        None,
        Delegation::Colocated,
    );
    let q = drain(&mut nodes[0]);
    deliver_filtered(&mut nodes, q, |to, m| match m {
        Message::Accept { .. } => to != NodeId(2),
        Message::Commit { .. } => false,
        _ => true,
    });
    assert!(nodes[0].replica.is_chosen(Slot(3)));
    // Node 0 reboots with both of its copies of slot 3 rotted, its vote and
    // its learned record: the slot stays inside its chosen prefix, but its
    // value is lost.
    let mut storage = MemStorage::from_node(&nodes[0]);
    storage.rot(Slot(3));
    storage.rot_learned(Slot(3));
    nodes[0] = ColocatedNode::new(&storage, Limits::DEFAULT);
    assert_eq!(nodes[0].first_unchosen(), Slot(4));
    assert!(!nodes[0].replica.is_chosen(Slot(3)));
    // Node 1's promise is withheld: node 2 knows nothing of slot 3, so the
    // slot is blocked.
    campaign(&mut nodes[0]);
    let q = drain(&mut nodes[0]);
    deliver_filtered(&mut nodes, q, |to, _m| to != NodeId(1));
    assert!(nodes[0].is_leader());
    assert_eq!(nodes[0].counters().blocked_repairs, 1);
    // The repair probe asks node 1 again; its `have` resolves slot 3 by
    // Case 1.
    nodes[0].set_election_timeout(NO_CHECK_QUORUM);
    nodes[0].tick();
    let q = drain(&mut nodes[0]);
    let mut answers = Vec::new();
    for (to, m) in q {
        if to == NodeId(1) {
            let n = node_at(&mut nodes, to);
            n.step(m);
            answers.extend(drain(n));
        }
    }
    let mut out = Vec::new();
    for (to, m) in answers {
        if to == NodeId(0) {
            nodes[0].step(m);
            out.extend(raw(&mut nodes[0]));
        }
    }
    assert_eq!(nodes[0].counters().repair.case1, 1);
    assert!(out.iter().any(|(audience, m)| matches!(
        (audience, m),
        (
            Audience::AcceptorsOf { .. },
            Message::Accept {
                slot: Slot(3),
                reply_to: Party::Node(NodeId(0)),
                ..
            }
        )
    )));
    assert!(!out.iter().any(|(audience, m)| matches!(
        (audience, m),
        (Audience::Proxy(_), Message::Accept { slot: Slot(3), .. })
    )));
}

/// The leader records the round it delegates, and the proxy then sends the
/// same round to it as to each acceptor. The leader answers with its vote and
/// writes nothing: the record is durable since the batch of the delegation. A
/// write here is one fsync for nothing at each slot.
#[test]
fn a_leader_votes_in_its_delegated_round_with_no_second_write() {
    let mut nodes = proxied_cluster(2);
    let ballot = nodes[0].ballot();
    let command = ucmd(1, 1, 1);
    let proxy = nodes[0]
        .acceptors()
        .proxy_of(Slot(0), ballot.round)
        .expect("a proxy deployment");
    assert!(matches!(
        nodes[0].propose_entry(entry(1, 1, 1)),
        ProposeResult::Accepted(Slot(0))
    ));
    let ready = nodes[0].ready();
    assert!(
        writes_the_vote(ready.writes()),
        "the leader records its round before the delegation leaves"
    );
    ready.advance();

    let fan_out = Message::Accept {
        reply_to: Party::Proxy(proxy),
        leader: NodeId(0),
        ballot,
        slot: Slot(0),
        command: command.clone(),
        config: None,
        chosen: Slot(0),
        column: None,
    };
    // Its first write at an acceptor that does not hold the record.
    for (node, writes) in [(0, false), (1, true), (1, false)] {
        nodes[node].step(fan_out.clone());
        let ready = nodes[node].ready();
        assert_eq!(writes_the_vote(ready.writes()), writes, "node {node}");
        assert!(
            ready.messages().iter().any(|(audience, message)| {
                *audience == Audience::Proxy(proxy)
                    && matches!(message, Message::Accepted { vhash, .. }
                        if *vhash == command_fingerprint(&command))
            }),
            "node {node} answers the proxy with its vote"
        );
        ready.advance();
    }
}

/// The same command at a higher ballot is another vote: the acceptor writes
/// it before it answers.
#[test]
fn the_same_command_at_a_higher_ballot_is_written() {
    let mut node = proxied_node(1, 0);
    for (ballot, writes) in [
        (ballot(1, 0), true),
        (ballot(1, 0), false),
        (ballot(2, 0), true),
    ] {
        node.step(accept(0, ballot, 0, ucmd(1, 1, 1)));
        let ready = node.ready();
        assert_eq!(writes_the_vote(ready.writes()), writes, "at {ballot:?}");
        ready.advance();
        assert_eq!(
            node.acceptor().record(Slot(0)),
            Some(&(ballot, ucmd(1, 1, 1)))
        );
    }
}

fn writes_the_vote(writes: &[WriteOp]) -> bool {
    writes.iter().any(|write| {
        matches!(
            write,
            WriteOp::Acceptor(AcceptorWrite::AppendAccepted { .. })
        )
    })
}
