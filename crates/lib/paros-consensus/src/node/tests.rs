//! Unit tests for the Multi-Paxos state machine. Tests are a child module of
//! `node`, so they may read `ColocatedNode`'s private fields directly.

use std::collections::BTreeMap;

use super::{
    BeliefSource, ColocatedNode, Delegation, MatchStep, NodeRole, ProposeResult, ReadState,
    ReconfigureRefusal, ReconfigureResult,
};
use crate::contract::hard_state::HardState;
use crate::contract::limits::{Limits, PROMISE_BATCH, READ_TTL_TICKS, RECOVERY_BATCH};
use crate::contract::mem_storage::MemStorage;
use crate::contract::message::{Message, Party};
use crate::contract::write::WriteOp;
use crate::matchmaker::{
    MatchOutcome, MatchRefusal, MatchReply, MatchRequest, Matchmaker, MatchmakerConfig,
    Registration,
};
use crate::matchmaking::RetireCheck;
use crate::membership::{AcceptorConfig, MatchmakerGeneration, MatchmakerId};
use crate::node::ready::Ready;

use crate::journal::{Command, Control, Entry, LeaderUuid, Seq, command_fingerprint};
use crate::types::{Ballot, NodeId, Slot, Value};

mod messages;

use messages::*;

fn node(id: u64, members: &[u64]) -> ColocatedNode {
    limited_node(id, members, Limits::DEFAULT)
}

/// [`node`] under `limits`.
fn limited_node(id: u64, members: &[u64], limits: Limits) -> ColocatedNode {
    ColocatedNode::new(&MemStorage::for_node(id, members), limits)
}

/// A fresh `N`-node cluster `node(0..N)` over the membership `0..N`.
fn cluster<const N: usize>() -> [ColocatedNode; N] {
    let members: Vec<u64> = (0..N as u64).collect();
    std::array::from_fn(|i| node(i as u64, &members))
}

/// A six-node `2 × 3` grid over `0..6`: rows `{0, 1, 2}` and `{3, 4, 5}`,
/// columns `{0, 3}`, `{1, 4}` and `{2, 5}`.
fn grid_node(id: u64) -> ColocatedNode {
    let mut storage = MemStorage::for_node(id, &[0, 1, 2, 3, 4, 5]);
    storage.config.quorum_system = crate::membership::QuorumSystem::grid(2, 3);
    ColocatedNode::new(&storage, Limits::DEFAULT)
}

/// A node of a **matchmaker deployment**: bootstrap membership `members`,
/// addressable pool `pool` (a superset holding the spares), and `matchmakers`
/// matchmakers.
fn deployed_node(id: u64, members: &[u64], pool: &[u64], matchmakers: u64) -> ColocatedNode {
    let mut storage = MemStorage::for_node(id, members);
    storage.config.nodes = pool.iter().copied().map(NodeId).collect();
    storage.config.matchmakers = (0..matchmakers).map(MatchmakerId).collect();
    ColocatedNode::new(&storage, Limits::DEFAULT)
}

/// Fire the election clock on `n` once: a campaign opens with the
/// configuration the node stores, else its belief.
fn fire_election(n: &mut ColocatedNode) {
    n.set_election_timeout(1);
    n.tick();
}

/// Fire the election clock on `n` so a campaign opens.
fn campaign(n: &mut ColocatedNode) {
    fire_election(n);
}

/// The matchmakers' check a retirement needs (#1002 (retire fence gaps)):
/// `check_retirement(w)` opens a check, and every matchmaker of the set
/// answers it on `w` with `named` as the highest registration at or above
/// `w` naming the node. Returns the last step.
fn check_registrations(n: &mut ColocatedNode, w: Ballot, named: Option<Ballot>) -> MatchStep {
    assert!(n.check_retirement(w), "a retirement check opens");
    answer_check(n, &retire_answer(w, named))
}

/// The tag of the open retirement check of `n`.
fn check_tag(n: &ColocatedNode) -> Ballot {
    n.query
        .retire()
        .map(RetireCheck::tag)
        .expect("a check is open")
}

/// Every matchmaker of the believed set answers the open retirement check
/// of `n` with `outcome`. Returns the last step.
fn answer_check(n: &mut ColocatedNode, outcome: &MatchOutcome) -> MatchStep {
    let tag = check_tag(n);
    let set = n
        .matchmaker_set()
        .cloned()
        .expect("a check runs on a matchmaker deployment");
    let _ = drain_match_requests(n);
    let mut last = MatchStep::Ignored;
    for matchmaker in set.members() {
        last = n.on_match_reply(MatchReply {
            generation: set.generation,
            ..match_reply(matchmaker.0, n.config().id.0, tag, outcome.clone())
        });
    }
    last
}

/// Drain a node's pending matchmaking requests and clear the batch.
fn drain_match_requests(n: &mut ColocatedNode) -> Vec<(MatchmakerId, MatchRequest)> {
    drain_with(n, |ready| ready.match_requests().to_vec()).1
}

/// Answer `requests` from the given registries, returning every reply.
fn matchmake(
    matchmakers: &mut [Matchmaker],
    requests: Vec<(MatchmakerId, MatchRequest)>,
) -> Vec<MatchReply> {
    let mut replies = Vec::new();
    for (id, request) in requests {
        let mm = &mut matchmakers[usize::try_from(id.0).expect("matchmaker index")];
        mm.step(request);
        let ready = mm.ready();
        replies.extend(ready.match_replies().to_vec());
        ready.advance();
    }
    replies
}

/// Fresh in-memory registries, `MatchmakerId(0..n)`.
fn registries(n: u64) -> Vec<Matchmaker> {
    (0..n)
        .map(|i| {
            Matchmaker::new(
                &MatchmakerConfig {
                    id: MatchmakerId(i),
                    bootstrap: (0..n).map(MatchmakerId).collect(),
                },
                &crate::matchmaker::MemRegistry::formatted(),
                Limits::DEFAULT,
            )
        })
        .collect()
}

/// `AcceptorConfig` over `members` under the majority system.
fn cfg(members: &[u64]) -> AcceptorConfig {
    AcceptorConfig::new(
        members.iter().copied().map(NodeId).collect(),
        crate::membership::QuorumSystem::Majority,
    )
}

fn val(b: u8) -> Value {
    Value::from(vec![b])
}

/// A one-record `Write` by `client` at position `seq` under generation zero:
/// the per-slot value most consensus tests carry. Nobody owns a journal at
/// generation zero, so the journal state machine refuses it at apply — which
/// is all a test of the consensus layer needs.
fn entry(client: u64, seq: u64, b: u8) -> Entry {
    Entry {
        leader: LeaderUuid(u128::from(client)),
        seq: Seq(seq),
        records: vec![val(b)],
    }
}

/// A client [`Command`] wrapping [`entry`], the common per-slot value in tests.
fn ucmd(client: u64, seq: u64, b: u8) -> Command {
    crate::test_support::write_command(entry(client, seq, b))
}

fn ballot(round: u64, node: u64) -> Ballot {
    Ballot {
        round,
        node: NodeId(node),
        step: 0,
    }
}

/// Drain a node's pending messages and clear the batch, resolving each
/// audience against this node's own pool exactly as the driver does.
fn drain(n: &mut ColocatedNode) -> Vec<(NodeId, Message)> {
    drain_with(n, |_| ()).0
}

/// Drain a node's pending writes and clear the batch.
fn drain_writes(n: &mut ColocatedNode) -> Vec<WriteOp> {
    drain_with(n, |ready| ready.writes().to_vec()).1
}

/// [`drain`], also reading `extra` off the batch before it is cleared.
/// The batch answers no reader ([`drain_all`] reads those).
fn drain_with<'n, T>(
    n: &'n mut ColocatedNode,
    extra: impl FnOnce(&Ready<'n>) -> T,
) -> (Vec<(NodeId, Message)>, T) {
    let (msgs, answers, extra) = drain_all(n, extra);
    assert!(answers.is_empty(), "no reader is answered: {answers:?}");
    (msgs, extra)
}

/// One batch of `n`, after it is advanced: what goes to nodes, what goes
/// to readers, and `extra` read off the batch.
#[expect(clippy::type_complexity, reason = "a test helper's three outputs")]
fn drain_all<'n, T>(
    n: &'n mut ColocatedNode,
    extra: impl FnOnce(&Ready<'n>) -> T,
) -> (
    Vec<(NodeId, Message)>,
    Vec<(crate::membership::ReaderId, Message)>,
    T,
) {
    let pool: Vec<NodeId> = n.config().pool().to_vec();
    let me = n.config().id;
    let ready = n.ready();
    let mut msgs = Vec::new();
    let mut answers = Vec::new();
    for (audience, msg) in ready.messages() {
        if let Some(reader) = audience.reader() {
            answers.push((reader, msg.clone()));
            continue;
        }
        msgs.extend(
            audience
                .resolve(&pool, me)
                .into_iter()
                .map(|to| (to, msg.clone())),
        );
    }
    let extra = extra(&ready);
    ready.advance();
    (msgs, answers, extra)
}

/// The chosen client value at `slot` on this node, if any (a control command has
/// no client value and reads back as `None`).
fn chosen_at(n: &ColocatedNode, slot: u64) -> Option<Value> {
    n.chosen_at(Slot(slot))
        .and_then(crate::test_support::only_write)
        .map(|e| e.records[0].clone())
}

/// Deliver `queue` to addressed recipients, dropping any `(to, msg)` for which
/// `keep` is false, enqueueing each delivery's resulting messages. Runs to
/// quiescence (a reliable network with a caller-controlled partition).
fn deliver_filtered(
    nodes: &mut [ColocatedNode],
    mut queue: Vec<(NodeId, Message)>,
    keep: impl Fn(NodeId, &Message) -> bool,
) {
    while let Some((to, msg)) = queue.pop() {
        if !keep(to, &msg) {
            continue;
        }
        let n = node_at(nodes, to);
        n.step(msg);
        queue.extend(drain(n));
    }
}

fn deliver_all(nodes: &mut [ColocatedNode], queue: Vec<(NodeId, Message)>) {
    deliver_filtered(nodes, queue, |_, _| true);
}

/// Deliver what `nodes[idx]` sent, and all that follows, over a reliable
/// network.
fn pump(nodes: &mut [ColocatedNode], idx: usize) {
    let q = drain(&mut nodes[idx]);
    deliver_all(nodes, q);
}

/// A `CheckQuorum` window far past any unit test's tick horizon. Unit tests
/// step messages by hand rather than pumping ack traffic every tick, so a
/// realistic short timeout would demote their leaders mid-test; tests that
/// *target* `CheckQuorum` set a short window explicitly instead.
const NO_CHECK_QUORUM: u64 = 1_000_000;

/// Close one `CheckQuorum` window of the leader `nodes[idx]` with the acks
/// of every node: the proof that `ColocatedNode::reconfigure` asks of a
/// leadership whose election ran no Phase 1 (`ReconfigureRefusal::Unproven`).
/// Leaves the leader with [`NO_CHECK_QUORUM`].
fn close_window(nodes: &mut [ColocatedNode], idx: usize) {
    let held = nodes[idx].counters().quorum_windows_held;
    nodes[idx].set_election_timeout(NO_CHECK_QUORUM);
    nodes[idx].tick();
    pump(nodes, idx);
    nodes[idx].set_election_timeout(1);
    nodes[idx].tick();
    nodes[idx].set_election_timeout(NO_CHECK_QUORUM);
    pump(nodes, idx);
    assert!(nodes[idx].is_leader(), "a held window keeps the leadership");
    assert!(
        nodes[idx].counters().quorum_windows_held > held,
        "a window closed"
    );
}

/// [`close_window`] for a lone leader `n`, with the acks of `from` stepped
/// by hand at its ballot.
fn close_window_alone(n: &mut ColocatedNode, from: &[u64]) {
    let held = n.counters().quorum_windows_held;
    n.set_election_timeout(NO_CHECK_QUORUM);
    n.tick();
    drain(n);
    for &id in from {
        n.step(Message::HeartbeatAck {
            from: NodeId(id),
            ballot: n.ballot(),
            floor: None,
            watermark: None,
            chosen_watermark: Slot(0),
        });
        drain(n);
    }
    n.set_election_timeout(1);
    n.tick();
    n.set_election_timeout(NO_CHECK_QUORUM);
    drain(n);
    assert!(n.is_leader(), "a held window keeps the leadership");
    assert!(n.counters().quorum_windows_held > held, "a window closed");
}

/// Drive `nodes[idx]` to leadership in a healthy cluster, then beat once so the
/// followers learn who the leader is (a follower only adopts a leader on
/// `Accept`/`Heartbeat`, never on Phase 1). Leaves the leader with an
/// effectively infinite `CheckQuorum` window (see [`NO_CHECK_QUORUM`]).
fn make_leader(nodes: &mut [ColocatedNode], idx: usize) {
    campaign(&mut nodes[idx]); // election timeout -> Candidate, broadcasts Prepare
    pump(nodes, idx);
    assert!(
        nodes[idx].is_leader(),
        "node {idx} should have won the election"
    );
    nodes[idx].set_election_timeout(NO_CHECK_QUORUM);
    nodes[idx].tick(); // fires Heartbeat -> followers adopt the leader
    pump(nodes, idx);
}

/// Drive a fresh 3-node cluster with node 0 as leader and get slots 0..=2 chosen
/// everywhere, then return the cluster (`chosen_index` is `Some(Slot(2))`).
fn cluster_with_three_chosen() -> [ColocatedNode; 3] {
    let mut nodes = cluster::<3>();
    make_leader(&mut nodes, 0);
    for (seq, b) in [(1u64, 10u8), (2, 20), (3, 30)] {
        let _ = nodes[0].propose_entry(entry(1, seq, b));
        pump(&mut nodes, 0);
    }
    nodes
}

// ---- addressing one node of a cluster ---------------------------------------

/// The node of `nodes` whose id is `to`. Panics if `to` is not a cluster
/// member.
fn node_at(nodes: &mut [ColocatedNode], to: NodeId) -> &mut ColocatedNode {
    nodes
        .iter_mut()
        .find(|n| n.config().id == to)
        .expect("message addressed to a cluster member")
}

/// Step `msg` into whichever node it is addressed to, without draining it (so
/// its pending buckets stay observable), returning nothing. Panics if `to` is
/// not a cluster member.
fn step_at(nodes: &mut [ColocatedNode], to: NodeId, msg: Message) {
    node_at(nodes, to).step(msg);
}

mod acceptor;
mod bounds;
mod catch_up;
mod decide_apply;
mod election;
mod gc;
mod invariants;
mod matchmaking;
mod phase2;
mod pool;
mod quorum_reads;
mod reconfigure;
mod recovery;
mod replication;
mod retire_fence;
mod silent;
mod stored_config;
mod watermark;
mod wire_hygiene;
