//! Unit tests for [`ReplicaNode`]: three acceptors (real `ColocatedNode`s)
//! and two replicas over a hand-driven network, the leader's `Audience::Learners`
//! reaching the replicas as a deployment map would route it.

use super::{ReplicaNode, ReplicaReady};
use crate::contract::config::Config;
use crate::contract::limits::{Limits, READ_TTL_TICKS};
use crate::contract::mem_storage::MemStorage;
use crate::contract::message::{Audience, Message, Party, ReadAt};
use crate::contract::write::WriteOp;
use crate::journal::state::{JournalState, Outcome};
use std::collections::BTreeMap;

mod held_points;
mod window;

use crate::journal::{Command, Control, Entry, LeaderUuid, Seq};
use crate::membership::{AcceptorConfig, MatchmakerId, ProxyId, QuorumSystem, ReaderId};
use crate::node::ColocatedNode;
use crate::quorum_read::{ReadBasis, ReadState};
use crate::replica::LogRead;
use crate::types::{Ballot, NodeId, Slot, Value};

const ACCEPTORS: [u64; 3] = [0, 1, 2];
const REPLICAS: [u64; 2] = [10, 11];

fn config(id: u64) -> Config {
    Config {
        peers: ACCEPTORS.iter().copied().map(NodeId).collect(),
        replica_count: REPLICAS.len(),
        ..Config::new(NodeId(id), crate::journal::JournalId::UNSET)
    }
}

fn cmd(seq: u64) -> Command {
    crate::test_support::write_command(Entry {
        leader: LeaderUuid(1),
        seq: Seq(seq),
        records: vec![Value::from(vec![u8::try_from(seq).expect("small seq")])],
    })
}

/// Three acceptors, two replicas, the replicas' disks and what each replica
/// handed its application, in order.
struct Tier {
    nodes: Vec<ColocatedNode>,
    replicas: Vec<ReplicaNode>,
    disks: Vec<MemStorage>,
    applied: Vec<Vec<(Slot, Command)>>,
    /// The quorum reads each replica served, in order.
    served: Vec<Vec<crate::quorum_read::ReadState>>,
    /// The result batches each replica sent, in order.
    results: Vec<Vec<crate::contract::ResultBatch>>,
}

impl Tier {
    fn new() -> Self {
        let disks: Vec<MemStorage> = REPLICAS
            .iter()
            .map(|id| MemStorage::new(config(*id)))
            .collect();
        Self {
            nodes: ACCEPTORS
                .iter()
                .map(|id| ColocatedNode::new(&MemStorage::new(config(*id)), Limits::DEFAULT))
                .collect(),
            replicas: disks
                .iter()
                .enumerate()
                .map(|(i, disk)| {
                    ReplicaNode::new(
                        crate::membership::ReplicaId(i as u64),
                        disk,
                        Limits::DEFAULT,
                    )
                })
                .collect(),
            disks,
            applied: vec![Vec::new(); REPLICAS.len()],
            served: vec![Vec::new(); REPLICAS.len()],
            results: vec![Vec::new(); REPLICAS.len()],
        }
    }

    fn replica_index(to: NodeId) -> Option<usize> {
        REPLICAS.iter().position(|id| NodeId(*id) == to)
    }

    /// Drain acceptor `i`, routing `Learners` to the replicas too.
    fn drain_node(&mut self, i: usize) -> Vec<(NodeId, Message)> {
        let pool: Vec<NodeId> = self.nodes[i].config().pool().to_vec();
        let me = self.nodes[i].config().id;
        let ready = self.nodes[i].ready();
        let mut out = Vec::new();
        for (audience, msg) in ready.messages() {
            for to in audience.resolve(&pool, me) {
                out.push((to, msg.clone()));
            }
            if *audience == Audience::Learners {
                for id in REPLICAS {
                    out.push((NodeId(id), msg.clone()));
                }
            }
        }
        ready.advance();
        out
    }

    /// Drain replica `r`: persist, record the application's input, send.
    fn drain_replica(&mut self, r: usize) -> Vec<(NodeId, Message)> {
        let ready: ReplicaReady<'_> = self.replicas[r].ready();
        for op in ready.writes() {
            assert!(
                !matches!(op, WriteOp::Acceptor(_)),
                "a replica never writes a vote"
            );
            self.disks[r].apply(std::slice::from_ref(op));
        }
        self.applied[r].extend(
            ready
                .committed()
                .iter()
                .map(|c| (c.slot, c.command.clone())),
        );
        self.served[r].extend(ready.read_states().iter().copied());
        self.results[r].extend(ready.results().iter().cloned());
        let out = ready
            .messages()
            .iter()
            .map(|(audience, msg)| match audience {
                Audience::Node(to) => (*to, msg.clone()),
                other => panic!("a replica addresses one node at a time, not {other:?}"),
            })
            .collect();
        ready.advance();
        self.replicas[r].advance_recovery();
        out
    }

    /// Deliver to quiescence, dropping what `keep` refuses.
    fn deliver(
        &mut self,
        mut queue: Vec<(NodeId, Message)>,
        keep: impl Fn(NodeId, &Message) -> bool,
    ) {
        while let Some((to, msg)) = queue.pop() {
            if !keep(to, &msg) {
                continue;
            }
            if let Some(r) = Self::replica_index(to) {
                self.replicas[r].step(msg);
                queue.extend(self.drain_replica(r));
            } else {
                let i = usize::try_from(to.0).expect("acceptor index");
                self.nodes[i].step(msg);
                queue.extend(self.drain_node(i));
            }
        }
    }

    fn elect(&mut self) {
        self.nodes[0].set_election_timeout(1);
        self.nodes[0].tick();
        let q = self.drain_node(0);
        self.deliver(q, |_, _| true);
        assert!(self.nodes[0].is_leader());
        self.nodes[0].set_election_timeout(1_000_000);
    }

    fn beat(&mut self, keep: impl Fn(NodeId, &Message) -> bool) {
        self.nodes[0].tick();
        let q = self.drain_node(0);
        self.deliver(q, keep);
    }

    fn propose(&mut self, seq: u64, keep: impl Fn(NodeId, &Message) -> bool) {
        self.write(0, seq, keep);
    }

    /// A `Write` of one record at `seq` under leader uuid `leader` (`0`,
    /// the unset uuid, is refused at apply).
    fn write(&mut self, leader: u128, seq: u64, keep: impl Fn(NodeId, &Message) -> bool) {
        let _ = self.nodes[0].propose_entry(Entry {
            leader: LeaderUuid(leader),
            seq: Seq(seq),
            records: vec![Value::from(vec![u8::try_from(seq).expect("small seq")])],
        });
        let q = self.drain_node(0);
        self.deliver(q, keep);
    }

    /// Client 1 claims the journal (generation 1) at the next slot.
    fn claim(&mut self, keep: impl Fn(NodeId, &Message) -> bool) {
        let _ = self.nodes[0].propose_anonymous_control(Control::SetLeader {
            new: Some(LeaderUuid(1)),
            old: None,
        });
        let q = self.drain_node(0);
        self.deliver(q, keep);
    }

    fn applied_slots(&self, r: usize) -> Vec<u64> {
        self.applied[r].iter().map(|(s, _)| s.0).collect()
    }
}

fn commit_to(to: u64, slot: u64) -> impl Fn(NodeId, &Message) -> bool {
    move |dest, msg| {
        !(dest == NodeId(to) && matches!(msg, Message::Commit { slot: s, .. } if *s == Slot(slot)))
    }
}

#[test]
fn a_replica_never_votes() {
    let mut tier = Tier::new();
    let ballot = Ballot {
        round: 1,
        node: NodeId(0),
        step: 0,
    };
    tier.replicas[0].step(Message::Prepare {
        reply_to: NodeId(0),
        ballot,
        from_slot: Slot(0),
        config: None,
    });
    tier.replicas[0].step(Message::Accept {
        reply_to: crate::contract::message::Party::Node(NodeId(0)),
        leader: NodeId(0),
        ballot,
        slot: Slot(0),
        command: cmd(1),
        config: None,
        chosen: Slot(0),
        column: None,
    });
    let ready = tier.replicas[0].ready();
    assert!(ready.writes().is_empty(), "no promise, no accepted record");
    assert!(ready.messages().is_empty(), "no Promise, no Accepted");
    ready.advance();
    assert_eq!(tier.replicas[0].counters().ignored, 2);
    assert_eq!(tier.replicas[0].replica().chosen_index(), None);
}

#[test]
fn replicas_apply_in_order_and_heal_a_dropped_commit_through_catch_up() {
    let mut tier = Tier::new();
    tier.elect();
    for seq in 1..=3 {
        // Replica 10 never hears slot 1's `Commit`.
        tier.propose(seq, commit_to(10, 1));
    }
    assert_eq!(
        tier.applied_slots(1),
        vec![0, 1, 2],
        "replica 11 applied all"
    );
    assert_eq!(
        tier.applied_slots(0),
        vec![0],
        "replica 10 stops at the hole"
    );
    assert_eq!(
        tier.replicas[0].replica().chosen_gap(),
        Some((Slot(1), Slot(2))),
        "slot 2 is known chosen above the hole"
    );
    // The leader's next beat advertises its prefix; replica 10 pulls from it.
    tier.beat(|_, _| true);
    assert_eq!(tier.applied_slots(0), vec![0, 1, 2]);
    assert_eq!(tier.applied[0], tier.applied[1], "one order, every replica");
    // The healed replica reads the chosen log from its learned records: the
    // same slots and commands as the leader's.
    let replica_log: Vec<(Slot, Command)> = tier.replicas[0]
        .chosen_commands()
        .map(|(slot, command)| (slot, command.clone()))
        .collect();
    let leader_log: Vec<(Slot, Command)> = tier.nodes[0]
        .chosen_commands()
        .map(|(slot, command)| (slot, command.clone()))
        .collect();
    assert_eq!(
        replica_log
            .iter()
            .map(|(slot, _)| *slot)
            .collect::<Vec<_>>(),
        vec![Slot(0), Slot(1), Slot(2)],
        "the replica lists every chosen slot, in order"
    );
    assert_eq!(replica_log, leader_log, "one chosen log, every party");
    assert!(tier.replicas[0].counters().catch_up_requests >= 1);
    assert_eq!(tier.replicas[0].leader(), Some(NodeId(0)));
    // Every acceptor holds the chosen prefix: the replicas never voted, so the
    // decision is the acceptors' alone.
    for n in &tier.nodes {
        assert_eq!(n.replica().chosen_index(), Some(Slot(2)));
    }
}

/// §3.4 on a replica: a `Read<x, i>` waits until *this replica's* applied
/// prefix covers `i`, so a replica missing a chosen slot holds the read
/// until catch-up heals it; a held read that the prefix never reaches is
/// dropped by the TTL, silently.
#[test]
fn a_replica_serves_a_read_once_it_applied_the_index() {
    let mut tier = Tier::new();
    tier.elect();
    for seq in 1..=3 {
        // Replica 10 never hears slot 2's `Commit`.
        tier.propose(seq, commit_to(10, 2));
    }
    assert_eq!(tier.applied_slots(0), vec![0, 1]);
    tier.replicas[0].step(read(&[7], linearizable(Some(Slot(2)), 0)));
    assert!(
        tier.drain_replica(0).is_empty(),
        "a read on the replica's own basis is held, not refused"
    );
    assert!(
        tier.served[0].is_empty(),
        "replica 10 applied only up to slot 1"
    );
    tier.beat(|_, _| true);
    assert_eq!(tier.applied_slots(0), vec![0, 1, 2]);
    assert_eq!(
        tier.served[0],
        vec![ReadState {
            reader: READER,
            ctx: 7,
            index: Some(Slot(2))
        }]
    );
    assert_eq!(tier.replicas[0].counters().reads, 1);
    tier.replicas[1].step(read(&[8], ReadAt::AtLeast(Some(Slot(9)))));
    for _ in 0..=READ_TTL_TICKS {
        tier.replicas[1].tick();
        let _ = tier.drain_replica(1);
    }
    assert!(
        tier.replicas[1].held_reads().pending().is_empty(),
        "nothing is left"
    );
    tier.propose(4, |_, _| true);
    assert!(tier.served[1].is_empty(), "an expired read serves nothing");
}

#[test]
fn a_replica_reboots_from_its_learned_records() {
    let mut tier = Tier::new();
    tier.elect();
    tier.propose(1, |_, _| true);
    // Replica 10 learns slot 2 out of order: slot 1's `Commit` is lost.
    tier.propose(2, commit_to(10, 1));
    tier.propose(3, |_, _| true);
    assert_eq!(tier.applied_slots(0), vec![0]);
    let rebooted = ReplicaNode::new(
        crate::membership::ReplicaId(0),
        &tier.disks[0],
        Limits::DEFAULT,
    );
    assert_eq!(
        tier.replicas[0].retained_bytes(),
        2,
        "two one-byte records are held: slots 0 and 2"
    );
    assert_eq!(
        rebooted.retained_bytes(),
        tier.replicas[0].retained_bytes(),
        "a reboot reads the retained bytes back"
    );
    assert_eq!(rebooted.replica().chosen_index(), Some(Slot(0)));
    assert!(
        rebooted.replica().is_chosen(Slot(2)),
        "a record above the prefix is chosen: a replica writes nothing else"
    );
    assert_eq!(
        rebooted.replica().folded(),
        Slot(1),
        "the journal fold is rebuilt from the records"
    );
    // The rebooted replica heals exactly as the live one would.
    tier.replicas[0] = rebooted;
    tier.applied[0].clear();
    tier.beat(|_, _| true);
    assert_eq!(tier.applied_slots(0), vec![1, 2]);
}

#[test]
fn a_replica_executes_a_decided_truncate_and_seals_its_journal_state() {
    let mut tier = Tier::new();
    tier.elect();
    tier.claim(|_, _| true);
    // Slots 1..=3 hold positions 0..=2.
    for seq in 0..=2 {
        tier.write(1, seq, |_, _| true);
    }
    for replica in &tier.replicas {
        assert_eq!(
            replica.retained_bytes(),
            held_bytes(replica),
            "the retained bytes are the held records' bytes"
        );
    }
    let before = tier.replicas[0].retained_bytes();
    let _ = tier.nodes[0].propose_anonymous_control(Control::Truncate {
        leader: LeaderUuid(1),
        up_to: Seq(2),
        seen: Seq(u64::MAX),
    });
    let q = tier.drain_node(0);
    tier.deliver(q, |_, _| true);
    for r in 0..REPLICAS.len() {
        assert_eq!(tier.replicas[r].first_slot(), Slot(3));
        assert_eq!(tier.disks[r].learned_first, Slot(3));
        assert!(!tier.disks[r].learned.contains_key(&Slot(2)));
        assert_eq!(
            tier.disks[r].sealed.next_seq,
            Seq(2),
            "the dropped slots' journal state is sealed durably"
        );
        assert_eq!(tier.disks[r].sealed.leader, Some(LeaderUuid(1)));
        assert_eq!(tier.applied_slots(r), vec![0, 1, 2, 3, 4]);
        assert_eq!(
            tier.replicas[r].retained_bytes(),
            held_bytes(&tier.replicas[r]),
            "a truncation drops the bytes of the records below the floor"
        );
    }
    assert!(
        tier.replicas[0].retained_bytes() < before,
        "a truncation lowers the retained bytes"
    );
}

/// The bytes of the client records a replica holds, summed by hand over its
/// chosen log (the records it holds are exactly its chosen slots).
fn held_bytes(replica: &ReplicaNode) -> u64 {
    replica
        .chosen_commands()
        .filter_map(|(_, command)| crate::test_support::only_write(command))
        .flat_map(|entry| entry.records.iter())
        .map(|record| record.len() as u64)
        .sum()
}

#[test]
fn a_replica_below_the_floor_jumps_to_the_trim_point() {
    let mut tier = Tier::new();
    tier.elect();
    // Replica 10 is partitioned away while the acceptors choose and truncate.
    let away = |to: NodeId, _: &Message| to != NodeId(10);
    tier.claim(away);
    for seq in 0..=2 {
        tier.write(1, seq, away);
    }
    let _ = tier.nodes[0].propose_anonymous_control(Control::Truncate {
        leader: LeaderUuid(1),
        up_to: Seq(2),
        seen: Seq(u64::MAX),
    });
    let q = tier.drain_node(0);
    tier.deliver(q, away);
    assert_eq!(tier.nodes[0].learned().floor(), Slot(3));
    // Healed: its catch-up from slot 0 is below the leader's floor, so the
    // leader answers its trim point; the replica jumps there and catches up
    // the retained log from it.
    tier.beat(|_, _| true);
    tier.beat(|_, _| true);
    let replica = &tier.replicas[0];
    assert_eq!(replica.replica().chosen_index(), Some(Slot(4)));
    assert_eq!(replica.first_slot(), Slot(3));
    assert_eq!(replica.counters().trim_jumps, 1);
    assert_eq!(
        tier.applied_slots(0),
        vec![3, 4],
        "the walk resumes at the trim point: the slots below it are gone"
    );
    assert_eq!(
        replica.replica().journal(),
        tier.nodes[0].replica().journal(),
        "the serving peer's journal state came with the trim point"
    );
    // And it learns what is chosen past the point.
    tier.write(1, 3, |_, _| true);
    assert_eq!(tier.applied_slots(0), vec![3, 4, 5]);
    assert_eq!(tier.replicas[0].replica().journal().next_seq, Seq(4));
}

#[test]
#[should_panic(expected = "a replica is never in the node pool")]
fn a_replica_inside_the_pool_refuses_to_boot() {
    let _ = ReplicaNode::new(
        crate::membership::ReplicaId(0),
        &MemStorage::new(config(1)),
        Limits::DEFAULT,
    );
}

// ---- driver-facing helpers for a replica outside the `Tier` -----------------

/// What one batch of `replica` sends, by addressee, after it is advanced,
/// but its reports to the leader (`sent_all` keeps them).
fn sent(replica: &mut ReplicaNode) -> Vec<(NodeId, Message)> {
    sent_all(replica)
        .into_iter()
        .filter(|(_, m)| !matches!(m, Message::ChosenWatermark { .. }))
        .collect()
}

/// Everything one batch of `replica` sends to nodes, its reports included,
/// after it is advanced. The batch answers no reader ([`answers`] reads
/// those).
fn sent_all(replica: &mut ReplicaNode) -> Vec<(NodeId, Message)> {
    let (to_nodes, to_readers) = out(replica);
    assert!(
        to_readers.is_empty(),
        "no reader is answered: {to_readers:?}"
    );
    to_nodes
}

/// The answers one batch of `replica` sends to readers, after it is
/// advanced. The batch sends no node anything but its reports.
fn answers(replica: &mut ReplicaNode) -> Vec<(ReaderId, Message)> {
    let (to_nodes, to_readers) = out(replica);
    assert!(
        to_nodes
            .iter()
            .all(|(_, m)| matches!(m, Message::ChosenWatermark { .. })),
        "no node is sent anything but a report: {to_nodes:?}"
    );
    to_readers
}

/// One batch of `replica`, after it is advanced: what goes to nodes, and
/// what goes to readers.
#[expect(clippy::type_complexity, reason = "a test helper's two lists")]
fn out(replica: &mut ReplicaNode) -> (Vec<(NodeId, Message)>, Vec<(ReaderId, Message)>) {
    let ready = replica.ready();
    let mut to_nodes = Vec::new();
    let mut to_readers = Vec::new();
    for (audience, msg) in ready.messages() {
        match audience {
            Audience::Node(to) => to_nodes.push((*to, msg.clone())),
            Audience::Reader(to) => to_readers.push((*to, msg.clone())),
            other => panic!("a replica addresses one node or reader at a time, not {other:?}"),
        }
    }
    ready.advance();
    (to_nodes, to_readers)
}

/// The reads one batch of `replica` surfaces, after it is advanced.
fn reads(replica: &mut ReplicaNode) -> Vec<ReadState> {
    let ready = replica.ready();
    let out = ready.read_states().to_vec();
    ready.advance();
    out
}

/// The nodes a batch of messages goes to, sorted.
fn addressees(out: &[(NodeId, Message)]) -> Vec<u64> {
    let mut to: Vec<u64> = out.iter().map(|(to, _)| to.0).collect();
    to.sort_unstable();
    to
}

/// The reader the tests read as.
const READER: ReaderId = ReaderId(0);

/// A `Read` of the reader [`READER`].
fn read(ctxs: &[u64], at: ReadAt) -> Message {
    Message::Read {
        reply_to: READER,
        ctxs: ctxs.to_vec(),
        at,
    }
}

/// A linearizable read at `index` on the basis of the ballot `round`.
fn linearizable(index: Option<Slot>, round: u64) -> ReadAt {
    ReadAt::Linearizable {
        index,
        since: if round == 0 {
            Ballot::zero()
        } else {
            ballot(round)
        },
    }
}

fn ack(from: u64, ctx: u64) -> Message {
    Message::PreReadAck {
        from: NodeId(from),
        ctx,
        watermark: None,
        config_since: None,
    }
}

fn ballot(round: u64) -> Ballot {
    Ballot {
        round,
        node: NodeId(0),
        step: 0,
    }
}

fn heartbeat(
    from: u64,
    round: u64,
    commit: Option<Slot>,
    config: Option<AcceptorConfig>,
    fence: Option<Slot>,
) -> Message {
    Message::Heartbeat {
        from: NodeId(from),
        ballot: ballot(round),
        commit,
        config,
        fence,
        gc_floor: None,
        floor: Slot(0),
        beat: 1,
    }
}

fn majority(members: &[u64]) -> AcceptorConfig {
    AcceptorConfig::new(
        members.iter().copied().map(NodeId).collect(),
        QuorumSystem::Majority,
    )
}

/// Replica 10 on a matchmaker deployment: bootstrap acceptors 0, 1, 2, and
/// node 3 a spare of the pool.
fn matchmaker_replica() -> ReplicaNode {
    let config = Config {
        nodes: vec![NodeId(0), NodeId(1), NodeId(2), NodeId(3)],
        matchmakers: vec![MatchmakerId(0)],
        ..config(10)
    };
    ReplicaNode::new(
        crate::membership::ReplicaId(0),
        &MemStorage::new(config),
        Limits::DEFAULT,
    )
}

/// A plain replica 10 with no chosen slot, under `limits`.
fn plain_replica(limits: Limits) -> ReplicaNode {
    ReplicaNode::new(
        crate::membership::ReplicaId(0),
        &MemStorage::new(config(10)),
        limits,
    )
}

/// Hold the read `ctx` at index `None` behind a gap: the replica holds it
/// at slot 0, which it never learns. Let `ticks` ticks pass, then teach
/// slot 0. Returns the reads the replica then serves.
fn read_after_ticks(replica: &mut ReplicaNode, ctx: u64, ticks: u64) -> Vec<ReadState> {
    replica.step(read(&[ctx], ReadAt::AtLeast(Some(Slot(0)))));
    for _ in 0..ticks {
        replica.tick();
        let _ = sent(replica);
    }
    replica.step(Message::Commit {
        from: Party::Node(NodeId(0)),
        ballot: ballot(1),
        slot: Slot(0),
        command: Command::Noop,
    });
    reads(replica)
}

/// The accessors give the boot configuration and limits. Before a beat, the
/// acceptors in force are the bootstrap membership.
#[test]
fn a_fresh_replica_names_its_boot_config_and_the_bootstrap_acceptors() {
    let limits = Limits {
        recovery_page: 7,
        ..Limits::DEFAULT
    };
    assert_ne!(
        limits,
        Limits::default(),
        "the limits differ from the default"
    );
    let replica = plain_replica(limits);
    assert_eq!(replica.limits(), limits, "the limits are the boot limits");
    assert_eq!(replica.config(), &config(10));
    assert_eq!(replica.acceptors(), &majority(&ACCEPTORS).with_counts(0, 2));
    assert_eq!(replica.leader(), None);
}

/// An open read stays open for the read window, `READ_TTL_TICKS` ticks,
/// and not longer.
#[test]
fn a_replica_keeps_an_open_read_for_the_read_window() {
    let served = vec![ReadState {
        reader: READER,
        ctx: 1,
        index: Some(Slot(0)),
    }];
    assert_eq!(
        read_after_ticks(&mut plain_replica(Limits::DEFAULT), 1, READ_TTL_TICKS),
        served,
        "a read is served on the last tick of its window"
    );
    assert!(
        read_after_ticks(&mut plain_replica(Limits::DEFAULT), 1, READ_TTL_TICKS + 1).is_empty(),
        "a read is dropped one tick after its window"
    );
}

/// A tier where replica 10 has learned slots 0 to 2, then reboots with the
/// record of slot 1 unreadable.
fn tier_with_a_rotted_replica() -> Tier {
    let mut tier = Tier::new();
    tier.elect();
    for seq in 1..=3 {
        tier.propose(seq, |_, _| true);
    }
    assert_eq!(tier.applied_slots(0), vec![0, 1, 2]);
    tier.disks[0].rot_learned(Slot(1));
    tier.replicas[0] = ReplicaNode::new(
        crate::membership::ReplicaId(0),
        &tier.disks[0],
        Limits::DEFAULT,
    );
    tier.applied[0].clear();
    tier
}

/// A replica with an unreadable record and no known leader asks every
/// bootstrap acceptor on each tick. It asks from the first unreadable slot.
/// When a reply heals the record, the tick stops asking.
#[test]
fn a_replica_with_a_faulty_record_pulls_from_every_acceptor_until_healed() {
    let mut tier = tier_with_a_rotted_replica();
    let healed = tier.nodes[0].chosen_at(Slot(1)).cloned();
    assert_eq!(tier.replicas[0].leader(), None);
    tier.replicas[0].tick();
    let out = tier.drain_replica(0);
    assert_eq!(addressees(&out), vec![0, 1, 2]);
    assert!(out.iter().all(|(_, m)| matches!(
        m,
        Message::CatchUpRequest { from, from_slot, table_from: None } if *from == NodeId(10) && *from_slot == Slot(1)
    )));
    assert_eq!(tier.replicas[0].counters().catch_up_requests, 3);
    tier.deliver(out, |_, _| true);
    assert_eq!(
        tier.replicas[0].chosen_at(Slot(1)).cloned(),
        healed,
        "the reply heals the record"
    );
    assert_eq!(
        tier.disks[0].learned.get(&Slot(1)).map(|(_, c)| c.clone()),
        healed,
        "the healed record is durable"
    );
    tier.replicas[0].tick();
    assert!(
        tier.drain_replica(0).is_empty(),
        "a healed replica does not pull on the tick"
    );
}

/// A replica with an unreadable record that heard a leader asks only that
/// leader on the tick.
#[test]
fn a_replica_with_a_faulty_record_pulls_from_the_leader_it_heard() {
    let mut tier = tier_with_a_rotted_replica();
    tier.beat(|to, m| !(to == NodeId(0) && matches!(m, Message::CatchUpRequest { .. })));
    assert_eq!(tier.replicas[0].leader(), Some(NodeId(0)));
    tier.replicas[0].tick();
    let out = tier.drain_replica(0);
    assert_eq!(addressees(&out), vec![0]);
    assert!(matches!(
        out[0].1,
        Message::CatchUpRequest {
            from_slot: Slot(1),
            ..
        }
    ));
}

/// A replica ignores a beat from a node outside the pool. It follows no
/// leader and asks for nothing.
#[test]
fn a_replica_ignores_a_beat_from_outside_the_pool() {
    let mut replica = plain_replica(Limits::DEFAULT);
    replica.step(heartbeat(99, 1, Some(Slot(5)), None, None));
    assert!(sent(&mut replica).is_empty(), "no catch-up request");
    assert_eq!(replica.leader(), None);
    assert_eq!(replica.counters().ignored, 1);
    // The same beat from a pooled node draws a pull from slot 0.
    replica.step(heartbeat(1, 1, Some(Slot(5)), None, None));
    let out = sent(&mut replica);
    assert_eq!(addressees(&out), vec![1]);
    assert!(matches!(
        out[0].1,
        Message::CatchUpRequest {
            from_slot: Slot(0),
            ..
        }
    ));
    assert_eq!(replica.leader(), Some(NodeId(1)));
}

/// A node admitted to the pool is followed: its beat draws a pull, as a
/// bootstrap acceptor's does (a journal moved onto a machine admitted at
/// runtime is led from there). The admission is grow-only, leaves the
/// replica itself out, and is refused on a plain deployment.
#[test]
fn a_replica_follows_a_beat_from_a_node_admitted_to_its_pool() {
    let mut replica = matchmaker_replica();
    replica.step(heartbeat(7, 1, Some(Slot(5)), None, None));
    assert!(sent(&mut replica).is_empty(), "no catch-up request");
    assert_eq!(replica.counters().ignored, 1);
    assert!(
        replica.extend_pool(&[NodeId(7), NodeId(10)]),
        "the pool grew"
    );
    assert!(!replica.extend_pool(&[NodeId(7)]), "admitted once");
    assert_eq!(
        replica.config().pool(),
        &[NodeId(0), NodeId(1), NodeId(2), NodeId(3), NodeId(7)],
        "node 7 is admitted, the replica itself never"
    );
    replica.step(heartbeat(7, 1, Some(Slot(5)), None, None));
    let out = sent(&mut replica);
    assert_eq!(addressees(&out), vec![7]);
    assert!(matches!(
        out[0].1,
        Message::CatchUpRequest {
            from_slot: Slot(0),
            ..
        }
    ));
    assert_eq!(replica.leader(), Some(NodeId(7)));
    assert_eq!(replica.counters().ignored, 1, "the admitted beat counts");
    // A plain deployment admits nobody: its journal never moves.
    let mut plain = plain_replica(Limits::DEFAULT);
    assert!(!plain.extend_pool(&[NodeId(7)]));
    plain.step(heartbeat(7, 1, Some(Slot(5)), None, None));
    assert_eq!(plain.counters().ignored, 1);
}

/// A replica is no reader: a `PreReadAck` is ignored, and an oversized read
/// batch is dropped.
#[test]
fn a_replica_ignores_pre_read_acks_and_oversized_reads() {
    let mut replica = plain_replica(Limits::DEFAULT);
    replica.step(ack(0, 4));
    assert_eq!(replica.counters().ignored, 1);
    let many: Vec<u64> = (0..=crate::contract::limits::READ_BATCH as u64).collect();
    replica.step(read(&many, ReadAt::AtLeast(None)));
    assert_eq!(replica.counters().ignored, 2);
    assert!(reads(&mut replica).is_empty(), "nothing is left");
    let full = &many[..crate::contract::limits::READ_BATCH];
    replica.step(read(full, ReadAt::AtLeast(None)));
    assert_eq!(replica.counters().ignored, 2, "a full batch is taken");
    assert_eq!(reads(&mut replica).len(), full.len());
    replica.step(read(&[5], ReadAt::AtLeast(None)));
    assert_eq!(
        reads(&mut replica),
        vec![ReadState {
            reader: READER,
            ctx: 5,
            index: None
        }],
        "an eventual read is served at once"
    );
}

/// On plain Multi-Paxos, the read basis is the bootstrap membership with no
/// fence. A configuration in a beat does not change it.
#[test]
fn a_plain_replica_keeps_its_bootstrap_basis_under_any_beat() {
    let mut replica = plain_replica(Limits::DEFAULT);
    let bootstrap = ReadBasis::new(config(10).bootstrap(), Ballot::zero(), None);
    assert_eq!(replica.read_basis(), Some(bootstrap.clone()));
    replica.step(heartbeat(
        0,
        9,
        None,
        Some(majority(&[0, 1])),
        Some(Slot(3)),
    ));
    assert_eq!(replica.read_basis(), Some(bootstrap));
    assert_eq!(replica.acceptors(), &config(10).bootstrap());
    replica.step(read(&[1], linearizable(None, 0)));
    assert_eq!(reads(&mut replica).len(), 1);
    assert_eq!(
        replica.counters().refused_reads,
        0,
        "a plain replica never refuses"
    );
}

/// On a matchmaker deployment, a replica has no read basis before it hears
/// a beat: it answers a basis ask with nothing.
#[test]
fn a_matchmaker_replica_has_no_basis_before_a_beat() {
    let mut replica = matchmaker_replica();
    assert_eq!(replica.read_basis(), None);
    replica.step(read(&[], ReadAt::Basis));
    assert!(sent(&mut replica).is_empty(), "no basis to give");
    assert_eq!(replica.counters().reads_without_basis, 1);
}

/// On a matchmaker deployment, a beat with a configuration sets the read
/// basis and the acceptors in force. The replica hands that basis to a
/// basis ask, and refuses a read on an older basis with it.
#[test]
fn a_matchmaker_replica_gives_the_basis_a_beat_carries() {
    let mut replica = matchmaker_replica();
    let next = majority(&[1, 3]);
    replica.step(heartbeat(1, 2, None, Some(next.clone()), Some(Slot(5))));
    assert_eq!(
        replica.read_basis(),
        Some(ReadBasis::new(next.clone(), ballot(2), Some(Slot(5))))
    );
    assert_eq!(replica.acceptors(), &next);
    let refusal = |ctxs: Vec<u64>| Message::ReadRefused {
        from: NodeId(10),
        ctxs,
        config: next.clone(),
        since: ballot(2),
        fence: Some(Slot(5)),
    };
    replica.step(read(&[], ReadAt::Basis));
    assert_eq!(answers(&mut replica), vec![(READER, refusal(vec![]))]);
    replica.step(read(&[7, 8], linearizable(Some(Slot(5)), 1)));
    assert_eq!(answers(&mut replica), vec![(READER, refusal(vec![7, 8]))]);
    assert_eq!(replica.counters().refused_reads, 2);
    replica.step(read(&[9], linearizable(Some(Slot(5)), 2)));
    assert!(sent(&mut replica).is_empty(), "nothing is left");
    assert!(
        reads(&mut replica).is_empty(),
        "the index is slot 5, and this replica applied nothing"
    );
    assert_eq!(replica.held_reads().pending().len(), 1);
}

/// A beat with the same ballot can carry a newer fence. The read basis
/// takes that fence.
#[test]
fn a_matchmaker_replica_takes_a_new_fence_at_the_same_ballot() {
    let mut replica = matchmaker_replica();
    let next = majority(&[1, 3]);
    replica.step(heartbeat(1, 2, None, Some(next.clone()), None));
    replica.step(heartbeat(1, 2, None, Some(next), Some(Slot(4))));
    assert_eq!(replica.read_basis().map(|b| b.fence), Some(Some(Slot(4))));
}

/// A beat with an older ballot, or with a configuration from outside the
/// pool, does not move the read basis or the acceptors in force.
#[test]
fn a_matchmaker_replica_keeps_its_basis_against_an_older_or_foreign_beat() {
    let mut replica = matchmaker_replica();
    let current = majority(&[1, 3]);
    replica.step(heartbeat(1, 5, None, Some(current.clone()), None));
    let basis = replica.read_basis();
    assert_eq!(basis.as_ref().map(|b| b.since), Some(ballot(5)));
    replica.step(heartbeat(0, 4, None, Some(majority(&[0, 2])), None));
    assert_eq!(
        replica.read_basis(),
        basis,
        "an older ballot does not move it"
    );
    assert_eq!(replica.acceptors(), &current);
    replica.step(heartbeat(0, 6, None, Some(majority(&[1, 7])), None));
    assert_eq!(replica.read_basis(), basis, "node 7 is not in the pool");
    assert_eq!(replica.acceptors(), &current);
    replica.step(heartbeat(0, 7, None, None, None));
    assert_eq!(replica.read_basis(), basis, "a beat with no configuration");
    assert_eq!(replica.acceptors(), &current);
    assert_eq!(
        replica.leader(),
        Some(NodeId(0)),
        "the beats still name a leader"
    );
}

/// A read on a newer basis than the replica's is not refused: any won
/// basis is safe to read on, and the replica holds the read.
#[test]
fn a_matchmaker_replica_holds_a_read_on_a_newer_basis() {
    let mut replica = matchmaker_replica();
    replica.step(heartbeat(1, 2, None, Some(majority(&[1, 3])), None));
    replica.step(read(&[7], linearizable(None, 3)));
    assert_eq!(replica.counters().refused_reads, 0);
    assert_eq!(
        reads(&mut replica),
        vec![ReadState {
            reader: READER,
            ctx: 7,
            index: None
        }]
    );
}

/// A journal read on a replica gives the records from its own fold, in
/// order, up to the limit. After a truncation, a read below the first
/// position says it is truncated.
#[test]
fn a_replica_serves_journal_reads_from_its_fold() {
    let mut tier = Tier::new();
    tier.elect();
    tier.claim(|_, _| true);
    for seq in 0..=2 {
        tier.write(1, seq, |_, _| true);
    }
    let value = |seq: u8| Value::from(vec![seq]);
    let LogRead::Page(page) = tier.replicas[0].read_log(Seq(0), 10, usize::MAX) else {
        panic!("a read of a held position is a page");
    };
    assert_eq!(page.from, Seq(0));
    assert_eq!(page.records, vec![value(0), value(1), value(2)]);
    assert_eq!(page.state.next_seq, Seq(3));
    assert_eq!(page.state.leader, Some(LeaderUuid(1)));
    let LogRead::Page(page) = tier.replicas[0].read_log(Seq(1), 1, usize::MAX) else {
        panic!("a read of a held position is a page");
    };
    assert_eq!(page.records, vec![value(1)], "the limit cuts the page");
    assert_eq!(page.next(), Seq(2));
    let _ = tier.nodes[0].propose_anonymous_control(Control::Truncate {
        leader: LeaderUuid(1),
        up_to: Seq(2),
        seen: Seq(u64::MAX),
    });
    let q = tier.drain_node(0);
    tier.deliver(q, |_, _| true);
    let LogRead::Truncated(view) = tier.replicas[0].read_log(Seq(0), 10, usize::MAX) else {
        panic!("a read below the first position is truncated");
    };
    assert_eq!(view.first_seq, Seq(2));
    let LogRead::Page(page) = tier.replicas[0].read_log(Seq(2), 10, usize::MAX) else {
        panic!("a read of a retained position is a page");
    };
    assert_eq!(page.records, vec![value(2)]);
}

/// A replica that fills a hole late can walk past a truncation in the same
/// step. The truncation drops the slots below the new floor. A slot in the
/// same reply that is now below the floor gets no record.
#[test]
fn a_late_hole_fill_that_crosses_a_truncation_keeps_nothing_below_the_floor() {
    let mut tier = Tier::new();
    tier.elect();
    // Replica 10 misses slot 0 (the claim) and keeps the rest above it.
    tier.claim(commit_to(10, 0));
    for seq in 0..=2 {
        tier.write(1, seq, |_, _| true);
    }
    let entries: std::collections::BTreeMap<Slot, (Ballot, Command)> = [0, 1, 2]
        .into_iter()
        .map(|s| {
            let command = tier.nodes[0]
                .chosen_at(Slot(s))
                .expect("the leader holds the slot")
                .clone();
            let ballot = tier.nodes[0].acceptor().records()[&Slot(s)].0;
            (Slot(s), (ballot, command))
        })
        .collect();
    let _ = tier.nodes[0].propose_anonymous_control(Control::Truncate {
        leader: LeaderUuid(1),
        up_to: Seq(2),
        seen: Seq(u64::MAX),
    });
    let q = tier.drain_node(0);
    tier.deliver(q, |to, m| {
        to != NodeId(10) || matches!(m, Message::Commit { .. })
    });
    assert!(
        tier.applied_slots(0).is_empty(),
        "replica 10 waits at the hole"
    );
    let learned = tier.replicas[0].counters().learned;
    // The reply for the hole arrives late, with slots 1 and 2 in it.
    tier.deliver(
        vec![(
            NodeId(10),
            Message::CatchUpResponse {
                from: NodeId(0),
                entries,
                ends: Some(Slot(0)),
            },
        )],
        |_, _| true,
    );
    assert_eq!(tier.applied_slots(0), vec![0, 1, 2, 3, 4]);
    assert_eq!(tier.replicas[0].first_slot(), Slot(3));
    assert_eq!(tier.disks[0].learned_first, Slot(3));
    assert!(
        tier.disks[0].learned.keys().all(|s| *s >= Slot(3)),
        "no record below the floor"
    );
    assert_eq!(
        tier.replicas[0].counters().learned,
        learned + 1,
        "only slot 0 is learned; slots 1 and 2 are below the floor"
    );
    assert_eq!(
        tier.replicas[0].replica().journal(),
        tier.nodes[0].replica().journal()
    );
}

/// A trim point at or below the floor of the replica changes nothing.
#[test]
fn a_trim_point_at_or_below_the_floor_is_a_no_op() {
    let mut replica = plain_replica(Limits::DEFAULT);
    replica.step(Message::TrimmedTo {
        from: NodeId(0),
        point: Slot(0),
        state: JournalState::default(),
        start: None,
        next: None,
    });
    let ready = replica.ready();
    assert!(
        ready.writes().is_empty(),
        "a trim point at or below the floor writes nothing"
    );
    ready.advance();
    assert_eq!(replica.counters().trim_jumps, 0);
    assert_eq!(replica.first_slot(), Slot(0));
    assert_eq!(replica.replica().chosen_index(), None);
}

/// A truncation that ends inside the first retained write drops no slot.
/// The replica writes no truncation, but the journal still starts at the
/// new first position.
#[test]
fn a_truncation_inside_the_first_write_keeps_that_write() {
    let config = config(10);
    let mut replica = ReplicaNode::new(
        crate::membership::ReplicaId(0),
        &MemStorage::new(config),
        Limits::DEFAULT,
    );
    let commit = |slot: u64, command: Command| Message::Commit {
        from: Party::Node(NodeId(0)),
        ballot: ballot(1),
        slot: Slot(slot),
        command,
    };
    replica.step(commit(
        0,
        crate::test_support::write_command(Entry {
            leader: LeaderUuid(0),
            seq: Seq(0),
            records: vec![Value::from(vec![0]), Value::from(vec![1])],
        }),
    ));
    replica.step(commit(
        1,
        crate::test_support::control_command(Control::Truncate {
            leader: LeaderUuid(0),
            up_to: Seq(1),
            seen: Seq(u64::MAX),
        }),
    ));
    let ready = replica.ready();
    assert_eq!(ready.committed().len(), 2, "both slots are walked");
    assert!(
        !ready
            .writes()
            .iter()
            .any(|w| matches!(w, WriteOp::Truncate { .. })),
        "slot 0 still holds position 1: nothing is dropped"
    );
    ready.advance();
    assert_eq!(replica.first_slot(), Slot(0));
    assert!(matches!(
        replica.read_log(Seq(0), 10, usize::MAX),
        LogRead::Truncated(view) if view.first_seq == Seq(1)
    ));
    let LogRead::Page(page) = replica.read_log(Seq(1), 10, usize::MAX) else {
        panic!("a read of a retained position is a page");
    };
    assert_eq!(page.records, vec![Value::from(vec![1])]);
}

/// A replica batch is empty until a `Commit` queues a learned record, and
/// empty again after `advance`.
#[test]
fn a_replica_batch_is_empty_until_it_learns() {
    let mut tier = Tier::new();
    let ready = tier.replicas[0].ready();
    assert!(ready.is_empty(), "a fresh replica owes nothing");
    ready.advance();
    tier.replicas[0].step(Message::Commit {
        from: Party::Node(NodeId(0)),
        ballot: Ballot {
            round: 1,
            node: NodeId(0),
            step: 0,
        },
        slot: Slot(0),
        command: cmd(1),
    });
    let ready = tier.replicas[0].ready();
    assert!(!ready.is_empty(), "the learned record is queued");
    assert!(!ready.writes().is_empty(), "the record is to persist");
    ready.advance();
    let ready = tier.replicas[0].ready();
    assert!(ready.is_empty(), "an advanced batch is gone");
    ready.advance();
}

fn commit(slot: u64) -> Message {
    Message::Commit {
        from: Party::Node(NodeId(0)),
        ballot: Ballot {
            round: 1,
            node: NodeId(0),
            step: 0,
        },
        slot: Slot(slot),
        command: cmd(slot + 1),
    }
}

/// A batch that holds only a learned record above a hole (nothing to apply,
/// send or serve) is not empty.
#[test]
fn a_batch_of_writes_alone_is_not_empty() {
    let mut tier = Tier::new();
    tier.replicas[0].step(commit(1));
    let ready = tier.replicas[0].ready();
    assert_eq!(ready.writes().len(), 1);
    assert_eq!(ready.messages(), &[]);
    assert_eq!(ready.read_states(), &[]);
    assert!(ready.committed().is_empty(), "slot 0 is a hole");
    assert!(!ready.is_empty());
    ready.advance();
}

/// A replica with an apply page of one releases one slot per batch:
/// `advance_recovery` releases the next, and a relearned slot is counted.
#[test]
fn a_small_apply_page_defers_the_walk_to_advance_recovery() {
    let disk = MemStorage::new(config(10));
    let mut replica = ReplicaNode::new(
        crate::membership::ReplicaId(0),
        &disk,
        Limits {
            apply_page: 1,
            ..Limits::DEFAULT
        },
    );
    // The holes first: slot 0 then opens a walk over all three.
    for slot in [2, 1, 0] {
        replica.step(commit(slot));
    }
    let mut applied = Vec::new();
    for _ in 0..3 {
        let ready = replica.ready();
        let committed: Vec<Slot> = ready.committed().iter().map(|c| c.slot).collect();
        ready.advance();
        assert_eq!(committed.len(), 1, "one slot per page: {committed:?}");
        applied.extend(committed);
        replica.advance_recovery();
    }
    assert_eq!(applied, vec![Slot(0), Slot(1), Slot(2)]);
    replica.step(commit(1));
    assert_eq!(replica.counters().relearned, 1);
    assert_eq!(replica.counters().learned, 3);
}

/// The learner's marks catch a floor that moved back.
#[test]
#[should_panic(expected = "a replica's floor never decreases")]
fn a_floor_that_moves_back_fails_the_marks() {
    let mut tier = Tier::new();
    for slot in 0..3 {
        tier.replicas[0].step(commit(slot));
    }
    tier.replicas[0].log.set_floor(Slot(2));
    let marks = tier.replicas[0].marks();
    tier.replicas[0].log.set_floor(Slot(1));
    tier.replicas[0].assert_marks_monotone(marks);
}

/// A replica's invariants catch a floor above its chosen prefix.
#[test]
#[should_panic(expected = "floor")]
fn a_floor_above_the_prefix_fails_the_invariants() {
    let mut tier = Tier::new();
    tier.replicas[0].step(commit(0));
    tier.replicas[0].log.set_floor(Slot(9));
    tier.replicas[0].assert_invariants();
}

/// Wire hygiene on a replica, as on a node (#1100 (contract and
/// assertions)): a `Commit` from a stranger, history from a stranger, and a
/// catch-up page over the bound teach nothing; the same inputs from a
/// pooled node, or a `Commit` from a proxy of the deployment, do.
#[test]
fn a_replica_learns_only_from_the_pool_and_a_proxy() {
    use crate::contract::limits::CATCHUP_BATCH;
    let commit = |from: Party, slot: u64| Message::Commit {
        from,
        ballot: ballot(1),
        slot: Slot(slot),
        command: cmd(slot),
    };
    let mut replica = plain_replica(Limits::DEFAULT);
    replica.step(commit(Party::Node(NodeId(9)), 0));
    assert!(
        !replica.replica().is_chosen(Slot(0)),
        "a stranger teaches nothing"
    );
    replica.step(commit(Party::Node(NodeId(0)), 0));
    assert!(replica.replica().is_chosen(Slot(0)));
    replica.step(commit(Party::Proxy(ProxyId(0)), 1));
    assert!(
        replica.replica().is_chosen(Slot(1)),
        "a proxy teaches a decision"
    );
    let page = |len: u64| -> BTreeMap<Slot, (Ballot, Command)> {
        (2..2 + len)
            .map(|s| (Slot(s), (ballot(1), cmd(s))))
            .collect()
    };
    replica.step(Message::CatchUpResponse {
        from: NodeId(9),
        entries: page(1),
        ends: Some(Slot(0)),
    });
    assert!(
        !replica.replica().is_chosen(Slot(2)),
        "a stranger's history is ignored"
    );
    replica.step(Message::CatchUpResponse {
        from: NodeId(0),
        entries: page(CATCHUP_BATCH as u64 + 1),
        ends: Some(Slot(0)),
    });
    assert!(
        !replica.replica().is_chosen(Slot(2)),
        "an over-long page is ignored"
    );
    replica.step(Message::CatchUpResponse {
        from: NodeId(0),
        entries: page(1),
        ends: Some(Slot(0)),
    });
    assert!(replica.replica().is_chosen(Slot(2)));
    assert_eq!(replica.counters().ignored, 3);
}

/// A replica takes a trim point only as the answer to its own request
/// below the point; an unasked point from a pooled node makes it ask that
/// node, and a stranger's point is ignored even when asked.
#[test]
fn a_replica_takes_a_trim_point_only_as_an_answer() {
    let trimmed = |from: u64| Message::TrimmedTo {
        from: NodeId(from),
        point: Slot(4),
        state: JournalState::default(),
        start: None,
        next: None,
    };
    let mut replica = plain_replica(Limits::DEFAULT);
    replica.step(trimmed(0));
    assert_eq!(
        replica.first_slot(),
        Slot(0),
        "an unasked point is not taken"
    );
    let asked = sent(&mut replica);
    assert!(
        matches!(asked.as_slice(), [(to, Message::CatchUpRequest { from_slot, .. })]
            if *to == NodeId(0) && *from_slot == Slot(0)),
        "the replica asks the node that sent the point: {asked:?}"
    );
    replica.step(trimmed(9));
    assert_eq!(
        replica.first_slot(),
        Slot(0),
        "a stranger's point is ignored"
    );
    let ignored = replica.counters().ignored;
    replica.step(Message::TrimmedTo {
        from: NodeId(0),
        point: Slot(0),
        state: JournalState::default(),
        start: None,
        next: None,
    });
    assert_eq!(
        replica.counters().ignored,
        ignored + 1,
        "a point at the floor is counted as ignored"
    );
    assert!(ignored >= 1, "the stranger's point is counted as ignored");
    replica.step(trimmed(0));
    assert_eq!(replica.first_slot(), Slot(4), "the answer is taken");
    assert_eq!(replica.counters().trim_jumps, 1);
}

/// A replica's request is open only while it misses the slot it asked for:
/// once it learns that range by entries, a later trim point is unasked
/// again, and the replica asks from the first slot it now misses.
#[test]
fn a_replica_request_answered_by_entries_closes_the_trim_point_gate() {
    let mut replica = plain_replica(Limits::DEFAULT);
    replica.step(Message::TrimmedTo {
        from: NodeId(0),
        point: Slot(4),
        state: JournalState::default(),
        start: None,
        next: None,
    });
    let _ = sent(&mut replica);
    let entries: BTreeMap<Slot, (Ballot, Command)> =
        (0..3).map(|s| (Slot(s), (ballot(1), cmd(s)))).collect();
    replica.step(Message::CatchUpResponse {
        from: NodeId(0),
        entries,
        ends: Some(Slot(0)),
    });
    assert!(replica.replica().is_chosen(Slot(2)));
    let _ = sent(&mut replica);
    replica.step(Message::TrimmedTo {
        from: NodeId(0),
        point: Slot(8),
        state: JournalState::default(),
        start: None,
        next: None,
    });
    assert_eq!(
        replica.first_slot(),
        Slot(0),
        "an answered request does not open the gate"
    );
    let asked = sent(&mut replica);
    assert!(
        asked.iter().any(|(to, m)| *to == NodeId(0)
            && matches!(m, Message::CatchUpRequest { from_slot, .. } if *from_slot == Slot(3))),
        "the replica asks from the first slot it misses: {asked:?}"
    );
}

/// A replica answers a beat with its watermark, the report of
/// frankenpaxos's `ChosenWatermark`, and syncs its learned log first.
#[test]
fn a_replica_answers_a_beat_with_its_synced_watermark() {
    let mut replica = plain_replica(Limits::DEFAULT);
    for slot in 0..2 {
        replica.step(Message::Commit {
            from: Party::Node(NodeId(0)),
            ballot: ballot(1),
            slot: Slot(slot),
            command: cmd(slot + 1),
        });
    }
    let _ = sent_all(&mut replica);
    replica.step(heartbeat(1, 1, Some(Slot(1)), None, None));
    let ready = replica.ready();
    let writes = ready.writes().to_vec();
    ready.advance();
    assert!(writes.contains(&WriteOp::Report(Slot(2))), "{writes:?}");
    assert_eq!(
        crate::contract::write::MustSync::for_batch(&writes),
        crate::contract::write::MustSync::Sync
    );
    replica.step(heartbeat(1, 1, Some(Slot(1)), None, None));
    let out = sent_all(&mut replica);
    assert_eq!(
        out,
        vec![(
            NodeId(1),
            Message::ChosenWatermark {
                from: NodeId(10),
                replica: crate::membership::ReplicaId(0),
                ballot: ballot(1),
                beat: 1,
                watermark: Slot(2),
            }
        )],
        "the report goes to the beat's sender"
    );
}

/// A leader sends copies of one beat while it waits for its disk: a replica
/// behind it reports to each one, and asks for the page once.
#[test]
fn a_replica_asks_for_no_page_again_at_a_copy_of_a_beat() {
    let mut replica = matchmaker_replica();
    let mut asks = || {
        replica.step(heartbeat(1, 1, Some(Slot(1)), None, None));
        let sent = sent_all(&mut replica);
        let count = |f: fn(&Message) -> bool| sent.iter().filter(|(_, m)| f(m)).count();
        (
            count(|m| matches!(m, Message::ChosenWatermark { .. })),
            count(|m| matches!(m, Message::CatchUpRequest { .. })),
        )
    };
    assert_eq!(asks(), (1, 1), "the beat");
    assert_eq!(asks(), (1, 0), "its copy");
}

/// With a replica tier, the leader's floor point is the lowest watermark of
/// the `f + 1` replicas that reported highest, and the acceptors drop
/// their votes below it; the colocated replicas keep their learned logs.
#[test]
fn the_floor_point_of_a_tier_counts_its_replicas() {
    let mut tier = Tier::new();
    tier.elect();
    for seq in 1..=3 {
        tier.propose(seq, |_, _| true);
    }
    tier.beat(|_, _| true);
    tier.beat(|_, _| true);
    for node in &tier.nodes {
        assert_eq!(
            node.acceptor().first_slot(),
            Slot(3),
            "every acceptor took the point"
        );
        assert!(node.acceptor().record(Slot(0)).is_none());
        assert!(
            node.chosen_at(Slot(0)).is_some(),
            "the learned log keeps slot 0"
        );
    }
}

/// With a replica tier, the reports of the nodes move no floor point: one
/// replica that reported nothing holds it at zero (f = 1, two replicas).
#[test]
fn a_tier_floor_point_waits_for_f_plus_one_replicas() {
    let mut tier = Tier::new();
    tier.elect();
    for seq in 1..=3 {
        tier.propose(seq, |_, _| true);
    }
    let not_from_replica_11 = |_: NodeId, m: &Message| !matches!(m, Message::ChosenWatermark { from, .. } if *from == NodeId(11));
    tier.beat(not_from_replica_11);
    tier.beat(not_from_replica_11);
    for node in &tier.nodes {
        assert_eq!(node.acceptor().first_slot(), Slot(0));
    }
}

/// A replica serves a peer's pull from its learned log (Compartmentalized
/// Paxos §3.3: a replica heals from a peer replica).
#[test]
fn a_replica_serves_a_peer_a_page_of_its_learned_log() {
    let mut replica = plain_replica(Limits::DEFAULT);
    for slot in 0..2 {
        replica.step(Message::Commit {
            from: Party::Node(NodeId(0)),
            ballot: ballot(1),
            slot: Slot(slot),
            command: cmd(slot + 1),
        });
    }
    let _ = sent_all(&mut replica);
    replica.step(Message::CatchUpRequest {
        from: NodeId(11),
        from_slot: Slot(0),
        table_from: None,
    });
    let out = sent_all(&mut replica);
    let expected: BTreeMap<Slot, (Ballot, Command)> =
        (0..2).map(|s| (Slot(s), (ballot(1), cmd(s + 1)))).collect();
    assert_eq!(
        out,
        vec![(
            NodeId(11),
            Message::CatchUpResponse {
                from: NodeId(10),
                entries: expected,
                ends: Some(Slot(0))
            }
        )]
    );
    assert_eq!(replica.counters().served, 1);
    // Its own pull, echoed back, is not served: it counts as ignored.
    let ignored = replica.counters().ignored;
    replica.step(Message::CatchUpRequest {
        from: NodeId(10),
        from_slot: Slot(0),
        table_from: None,
    });
    assert_eq!(sent_all(&mut replica), Vec::new());
    assert_eq!(replica.counters().ignored, ignored + 1);
    assert_eq!(replica.counters().served, 1);
}

/// The request `client` sends as its first: a write of one record at `seq`.
fn first_request(client: u64, seq: u64) -> crate::journal::Request {
    crate::journal::Request {
        client: crate::journal::ClientId(client),
        id: crate::journal::RequestId(1),
        reply_to: crate::journal::ClientAddress::default(),
        op: crate::journal::Op::Write(Entry {
            leader: LeaderUuid(1),
            seq: Seq(seq),
            records: vec![Value::from(vec![u8::try_from(seq).expect("small seq")])],
        }),
    }
}

/// The clients that replica `r` answered in `slot`, in batch order.
fn clients_answered(t: &Tier, r: usize, slot: u64) -> Vec<u64> {
    t.results[r]
        .iter()
        .filter(|batch| batch.slot == Slot(slot))
        .flat_map(|batch| batch.replies.iter().map(|reply| reply.client.0))
        .collect()
}

/// Two replicas, and replica 0 is down for the whole run. The first run of
/// a request is answered by the replica `slot % 2` alone; a copy is answered
/// by every replica (frankenpaxos `Replica.executeCommand`), so one re-send
/// of each client gets its answer from the replica that runs.
#[test]
fn one_resend_is_answered_while_one_of_two_replicas_is_down() {
    let mut t = Tier::new();
    t.elect();
    let up = |to: NodeId, _: &Message| to != NodeId(REPLICAS[0]);
    t.claim(up);
    let send = |t: &mut Tier, k: u64| {
        let sent = t.nodes[0].propose(vec![first_request(100 + k, k - 1)]);
        assert!(
            matches!(sent, crate::node::ProposeResult::Accepted(_)),
            "{sent:?}"
        );
        let q = t.drain_node(0);
        t.deliver(q, up);
    };
    let unanswered = |t: &Tier| -> Vec<u64> {
        (1..=8)
            .filter(|k| {
                !t.results[1]
                    .iter()
                    .flat_map(|batch| &batch.replies)
                    .any(|reply| reply.client.0 == 100 + k)
            })
            .collect()
    };
    for k in 1..=8 {
        send(&mut t, k);
    }
    let first = unanswered(&t);
    assert_eq!(first, [2, 4, 6, 8], "the slots of the replica that is down");
    for k in first {
        send(&mut t, k);
    }
    assert_eq!(unanswered(&t), Vec::<u64>::new(), "one re-send is enough");
}

/// A slot that holds a first run and a copy: its replier answers both, and
/// the other replica answers the copy alone, with the outcome of the first
/// run. A copy in the same batch as its first run is a copy too.
#[test]
fn a_replica_answers_only_the_copies_in_a_slot_of_another_one() {
    let mut t = Tier::new();
    t.elect();
    t.claim(|_, _| true);
    let mut send = |requests: Vec<crate::journal::Request>| {
        let _ = t.nodes[0].propose(requests);
        let q = t.drain_node(0);
        t.deliver(q, |_, _| true);
    };
    send(vec![first_request(101, 0)]);
    send(vec![first_request(101, 0), first_request(102, 1)]);
    send(vec![first_request(103, 2), first_request(103, 2)]);
    // Slot 1 is a first run: replica 1 alone.
    assert_eq!(clients_answered(&t, 0, 1), Vec::<u64>::new());
    assert_eq!(clients_answered(&t, 1, 1), [101]);
    // Slot 2 is replica 0's, slot 3 is replica 1's.
    assert_eq!(clients_answered(&t, 0, 2), [101, 102]);
    assert_eq!(clients_answered(&t, 1, 2), [101]);
    assert_eq!(clients_answered(&t, 0, 3), [103]);
    assert_eq!(clients_answered(&t, 1, 3), [103, 103]);
    // The copy carries the outcome of the first run.
    let outcomes = |r: usize, slot: u64| -> Vec<_> {
        t.results[r]
            .iter()
            .filter(|batch| batch.slot == Slot(slot))
            .flat_map(|batch| batch.replies.iter().map(|reply| reply.outcome.clone()))
            .collect()
    };
    let ran = outcomes(1, 1);
    assert!(
        matches!(ran[..], [Outcome::Accepted { count: 1, .. }]),
        "{ran:?}"
    );
    assert_eq!(outcomes(1, 2), ran);
    assert_eq!(outcomes(0, 2)[..1], ran[..]);
}

/// Only a replica of the tier answers: one whose id is the replica count,
/// and one that believes in no tier, apply a slot with a copy and answer
/// nobody. The last replica of the tier answers.
#[test]
fn a_replica_outside_the_tier_answers_no_copy() {
    let batches = |id: u64, replica_count: usize| {
        let config = Config {
            replica_count,
            ..config(10)
        };
        let mut replica = ReplicaNode::new(
            crate::membership::ReplicaId(id),
            &MemStorage::new(config),
            Limits::DEFAULT,
        );
        // Slot 0 holds the first run, the slots 1 and 2 a copy each.
        for slot in 0..3 {
            replica.step(Message::Commit {
                from: Party::Node(NodeId(0)),
                ballot: Ballot {
                    round: 1,
                    node: NodeId(0),
                    step: 0,
                },
                slot: Slot(slot),
                command: Command::single(first_request(101, 0)),
            });
        }
        assert_eq!(replica.replica().chosen_index(), Some(Slot(2)));
        replica.ready().results().len()
    };
    assert_eq!(batches(1, 2), 2, "the last replica of the tier");
    assert_eq!(batches(2, 2), 0, "the id is the count");
    assert_eq!(batches(0, 0), 0, "no tier");
}

/// Replica 11 learns the slots 3 and 4 alone and reports them, then its
/// machine is lost and a new one takes its place, empty. Replica 10 learns
/// the two slots late. The leader heard the empty store, so it does not count
/// the report of the lost one: the acceptors keep their votes until the new
/// store holds the slots.
#[test]
fn a_replica_seated_again_empty_is_not_counted_at_the_report_of_its_lost_store() {
    let mut tier = Tier::new();
    tier.elect();
    for seq in 1..=3 {
        tier.propose(seq, |_, _| true);
    }
    let not_to_10 = |to: NodeId, _: &Message| to != NodeId(10);
    for seq in 4..=5 {
        tier.propose(seq, not_to_10);
    }
    tier.beat(not_to_10);
    assert_eq!(tier.replicas[1].replica().chosen_index(), Some(Slot(4)));
    tier.disks[1] = MemStorage::new(config(11));
    tier.replicas[1] = ReplicaNode::new(
        crate::membership::ReplicaId(1),
        &tier.disks[1],
        Limits::DEFAULT,
    );
    // The new store answers a beat, and its catch-up is lost.
    let no_history = |_: NodeId, m: &Message| {
        !matches!(
            m,
            Message::CatchUpResponse { .. } | Message::TrimmedTo { .. }
        )
    };
    tier.beat(no_history);
    // Replica 10 heals from the beat's catch-up, and reports the slots.
    let no_history_to_11 = |to: NodeId, m: &Message| to != NodeId(11) || no_history(to, m);
    for _ in 0..3 {
        tier.beat(no_history_to_11);
    }
    assert_eq!(tier.replicas[0].replica().chosen_index(), Some(Slot(4)));
    assert_eq!(tier.replicas[1].replica().chosen_index(), None);
    for node in &tier.nodes {
        assert_eq!(
            node.acceptor().first_slot(),
            Slot(0),
            "one replica holds the slots"
        );
    }
    // The new store heals, and the point moves again.
    for _ in 0..3 {
        tier.beat(|_, _| true);
    }
    for node in &tier.nodes {
        assert_eq!(node.acceptor().first_slot(), Slot(5));
    }
}

/// A replica gathers the pages of a trim point as a node does: after a full
/// page, which is a whole answer, it asks the same node for the next one, ignores a copy of a page it took, and
/// jumps only with the last one, holding the whole table.
#[test]
fn a_replica_gathers_every_page_of_a_trim_point() {
    use crate::contract::limits::TABLE_PAGE;
    use crate::journal::state::{Executed, Outcome};
    use crate::journal::{ClientId, RequestId};
    let full = TABLE_PAGE as u64;
    let page = |start: Option<u64>, last: u64, next: Option<u64>| {
        let mut state = JournalState::default();
        for client in start.unwrap_or(1)..=last {
            state.clients.insert(
                ClientId(client),
                Executed {
                    id: RequestId(client),
                    outcome: Outcome::Accepted {
                        seq: Seq(client),
                        count: 1,
                    },
                },
            );
        }
        Message::TrimmedTo {
            from: NodeId(0),
            point: Slot(4),
            state,
            start: start.map(ClientId),
            next: next.map(ClientId),
        }
    };
    let mut replica = plain_replica(Limits::DEFAULT);
    replica.step(page(None, full, Some(full + 1)));
    let _ = sent(&mut replica);
    replica.step(page(None, full, Some(full + 1)));
    assert_eq!(
        replica.first_slot(),
        Slot(0),
        "the first page does not jump"
    );
    let asked = sent(&mut replica);
    assert!(
        matches!(asked.as_slice(), [(to, Message::CatchUpRequest { table_from: Some(ClientId(from)), .. })]
            if *to == NodeId(0) && *from == full + 1),
        "the replica asks the same node for the next page: {asked:?}"
    );
    replica.step(page(None, full, Some(full + 1)));
    assert!(
        sent(&mut replica).is_empty(),
        "a copy of a taken page asks nothing"
    );
    replica.step(page(Some(full + 1), full + 1, None));
    assert_eq!(replica.first_slot(), Slot(4), "the last page jumps");
    assert_eq!(
        replica
            .replica()
            .journal()
            .clients
            .into_keys()
            .collect::<Vec<_>>(),
        (1..=full + 1).map(ClientId).collect::<Vec<_>>(),
        "the jump holds the whole table"
    );
}

/// A replica answers a request below its floor with the pages of its client
/// table from the cursor of the request.
#[test]
fn a_replica_serves_its_client_table_from_the_cursor_asked() {
    use crate::journal::state::Executed;
    use crate::journal::{ClientId, RequestId};
    let row = |client: u64| Executed {
        id: RequestId(client),
        outcome: Outcome::Accepted {
            seq: Seq(client),
            count: 1,
        },
    };
    let mut replica = plain_replica(Limits {
        table_page: 1,
        ..Limits::DEFAULT
    });
    let point = Message::TrimmedTo {
        from: NodeId(0),
        point: Slot(4),
        state: JournalState {
            clients: (1..=3).map(|c| (ClientId(c), row(c))).collect(),
            ..JournalState::default()
        },
        start: None,
        next: None,
    };
    // The first one is unasked: the replica asks, and takes the second.
    replica.step(point.clone());
    replica.step(point);
    assert_eq!(replica.first_slot(), Slot(4));
    let _ = sent(&mut replica);
    let mut starts = |table_from| {
        replica.step(Message::CatchUpRequest {
            from: NodeId(1),
            from_slot: Slot(0),
            table_from,
        });
        sent(&mut replica)
            .into_iter()
            .map(|(_, message)| match message {
                Message::TrimmedTo { start, .. } => start,
                other => panic!("trim points answer the request: {other:?}"),
            })
            .collect::<Vec<_>>()
    };
    let (second, third) = (Some(ClientId(2)), Some(ClientId(3)));
    assert_eq!(starts(None), [None, second, third]);
    assert_eq!(starts(second), [second, third]);
}

/// A replica that learns the slots below a trim point by other means, in the
/// middle of an answer, asks nothing for the rest of the answer.
#[test]
fn a_replica_past_a_trim_point_asks_nothing_for_its_pages() {
    use crate::journal::ClientId;
    let page = |client: u64| Message::TrimmedTo {
        from: NodeId(0),
        point: Slot(4),
        state: JournalState::default(),
        start: (client > 1).then_some(ClientId(client)),
        next: Some(ClientId(client + 1)),
    };
    // The learner needs the point itself, or the slot after it.
    for last in [3, 4] {
        let mut replica = plain_replica(Limits::DEFAULT);
        replica.step(page(1));
        assert_eq!(sent(&mut replica).len(), 1, "an unasked point: it asks");
        replica.step(page(1));
        replica.step(Message::CatchUpResponse {
            from: NodeId(1),
            entries: (0..=last)
                .map(|slot| (Slot(slot), (ballot(1), cmd(slot))))
                .collect(),
            ends: Some(Slot(0)),
        });
        assert_eq!(replica.replica().chosen_index(), Some(Slot(last)));
        let _ = sent(&mut replica);
        for client in 2..20 {
            replica.step(page(client));
        }
        let asked = sent(&mut replica);
        assert!(asked.is_empty(), "the pages teach nothing: {asked:?}");
        // The first page of the table asks for the slots that follow, once.
        replica.step(page(1));
        assert_eq!(sent(&mut replica).len(), 1);
    }
}

/// A replica ignores, and counts, a trim-point page longer than
/// `TABLE_PAGE` and a page that does not follow what it holds; it takes a
/// page of exactly `TABLE_PAGE` rows.
#[test]
fn a_replica_ignores_a_trim_point_page_it_cannot_take() {
    use crate::contract::limits::TABLE_PAGE;
    use crate::journal::state::{Executed, Outcome};
    use crate::journal::{ClientId, RequestId};
    let rows = |from: u64, to: u64| {
        let mut state = JournalState::default();
        for client in from..=to {
            state.clients.insert(
                ClientId(client),
                Executed {
                    id: RequestId(client),
                    outcome: Outcome::Accepted {
                        seq: Seq(client),
                        count: 1,
                    },
                },
            );
        }
        state
    };
    let trim = |state: JournalState, start: Option<u64>, next: Option<u64>| Message::TrimmedTo {
        from: NodeId(0),
        point: Slot(4),
        state,
        start: start.map(ClientId),
        next: next.map(ClientId),
    };
    let ceiling = TABLE_PAGE as u64;
    let mut replica = plain_replica(Limits::DEFAULT);
    replica.step(trim(rows(1, 1), None, Some(2)));
    let _ = sent(&mut replica);
    replica.step(trim(rows(1, 1), None, Some(2)));
    let _ = sent(&mut replica);
    let before = replica.counters().ignored;
    replica.step(trim(rows(5, 5), Some(5), None));
    assert_eq!(
        replica.counters().ignored,
        before + 1,
        "a page that does not follow"
    );
    replica.step(trim(rows(2, ceiling + 2), Some(2), None));
    assert_eq!(
        replica.counters().ignored,
        before + 2,
        "a page past the ceiling"
    );
    assert_eq!(replica.first_slot(), Slot(0), "no jump");
    replica.step(trim(rows(2, ceiling + 1), Some(2), None));
    assert_eq!(
        replica.first_slot(),
        Slot(4),
        "a page of exactly the ceiling jumps"
    );
}

/// A replica behind a beat's commit asks for the next page as soon as a page
/// moves its prefix, as a node does (#2178); a copy of the page asks
/// nothing, and neither does a page that reaches the beat's commit.
#[test]
fn a_replica_asks_for_the_next_page_at_once() {
    let mut replica = plain_replica(Limits::DEFAULT);
    let asked = |replica: &mut ReplicaNode| -> Vec<(NodeId, Slot)> {
        sent(replica)
            .into_iter()
            .filter_map(|(to, m)| match m {
                Message::CatchUpRequest { from_slot, .. } => Some((to, from_slot)),
                _ => None,
            })
            .collect()
    };
    replica.step(heartbeat(
        0,
        1,
        Some(Slot(5)),
        Some(majority(&[0, 1, 2])),
        None,
    ));
    assert_eq!(
        asked(&mut replica),
        vec![(NodeId(0), Slot(0))],
        "the beat pulls"
    );
    let page = |slots: std::ops::Range<u64>| -> BTreeMap<Slot, (Ballot, Command)> {
        slots.map(|s| (Slot(s), (ballot(1), cmd(s)))).collect()
    };
    let mut answer = |slots, ends: Option<u64>| {
        replica.step(Message::CatchUpResponse {
            from: NodeId(0),
            entries: page(slots),
            ends: ends.map(Slot),
        });
        asked(&mut replica)
    };
    assert!(answer(0..1, None).is_empty(), "more pages follow");
    assert!(answer(1..2, None).is_empty(), "more pages follow");
    assert_eq!(
        answer(2..3, Some(0)),
        vec![(NodeId(0), Slot(3))],
        "the end of the answer asks for the next one"
    );
    assert!(answer(2..3, Some(0)).is_empty(), "a copy asks nothing");
    assert!(
        answer(3..4, Some(1)).is_empty(),
        "the end of an older answer asks nothing"
    );
    assert!(
        answer(3..6, Some(3)).is_empty(),
        "the beat's commit is reached"
    );
}

/// A replica pulls nothing on a beat while an answer comes, as a node does
/// (#2189): the first beat after a page that another one follows asks for
/// nothing, and the second one is the retry.
#[test]
fn a_replica_waits_one_beat_for_the_rest_of_an_answer() {
    let mut replica = plain_replica(Limits::DEFAULT);
    let pulled = |replica: &mut ReplicaNode, number: u64| -> Vec<Slot> {
        let mut message = heartbeat(0, 1, Some(Slot(5)), Some(majority(&[0, 1, 2])), None);
        if let Message::Heartbeat { beat, .. } = &mut message {
            *beat = number;
        }
        replica.step(message);
        sent(replica)
            .into_iter()
            .filter_map(|(_, m)| match m {
                Message::CatchUpRequest { from_slot, .. } => Some(from_slot),
                _ => None,
            })
            .collect()
    };
    assert_eq!(pulled(&mut replica, 1), vec![Slot(0)], "the beat pulls");
    replica.step(Message::CatchUpResponse {
        from: NodeId(0),
        entries: BTreeMap::from([(Slot(0), (ballot(1), cmd(0)))]),
        ends: None,
    });
    assert!(pulled(&mut replica, 2).is_empty(), "more is on its way");
    assert_eq!(pulled(&mut replica, 3), vec![Slot(1)], "the retry");
}

/// A replica pulls at most once in one batch. The beats that queued while
/// its disk was slow come in one batch, and each one is behind: only the
/// first pulls, as a copy of the same page would come back for each. The
/// first beat of the next batch is the retry.
#[test]
fn a_replica_pulls_once_for_the_beats_of_one_batch() {
    let mut replica = plain_replica(Limits::DEFAULT);
    let beat = |number: u64| {
        let mut message = heartbeat(0, 1, Some(Slot(5)), Some(majority(&[0, 1, 2])), None);
        if let Message::Heartbeat { beat, .. } = &mut message {
            *beat = number;
        }
        message
    };
    let pulls = |out: Vec<(NodeId, Message)>| {
        out.iter()
            .filter(|(_, m)| matches!(m, Message::CatchUpRequest { .. }))
            .count()
    };
    for number in 1..=4 {
        replica.step(beat(number));
    }
    assert_eq!(pulls(sent(&mut replica)), 1, "one pull for the batch");
    replica.step(beat(5));
    assert_eq!(pulls(sent(&mut replica)), 1, "the next batch retries");
}
