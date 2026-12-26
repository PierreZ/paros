//! **Grow one journal from three nodes to the whole deployment.**
//!
//! Run it: `cargo run -p paros-consensus --example grow`
//!
//! This is the one tour of the deployments of `paros-consensus`. It starts
//! with three nodes and plain majorities, and it grows the same running
//! journal, one reconfiguration at a time, until it has five acceptors, then
//! a grid of six, proxy leaders and replicas. On the way it hands over the
//! matchmaker set, and survives two leader crashes. Each stage writes a record, and each node
//! serves the same journal at the end of each stage. Every claim of the trace
//! is an assertion.
//!
//! The example `single_decree` shows single-decree Paxos, which has no
//! deployment. Read it first if Paxos is new to you.
//!
//! # The core computes; the driver does the I/O
//!
//! [`ColocatedNode`] has no socket, no disk and no clock. The driver gives
//! it a peer message (`step`), one unit of logical time (`tick`) or a client
//! call (`propose`, `reconfigure`). Then it drains
//! `ready()`, in this order:
//!
//! 1. persist `ready.writes()`, and fsync them;
//! 2. only then send `ready.messages()`, and the requests to the matchmakers
//!    (`ready.to_matchmakers()`);
//! 3. learn `ready.committed()`, the slots that are now chosen;
//! 4. call `ready.advance()`.
//!
//! Step 1 before step 2 is the rule that makes Paxos safe: a vote that leaves
//! before its write is durable is a vote that a crash takes back. The loop is
//! `Cluster::pump` in `examples/common/cluster.rs`. The network of this
//! example is a queue of messages, each disk is a [`MemStorage`], and the
//! wire can lose or hold a message.
//!
//! # A configuration belongs to a ballot
//!
//! The set of acceptors, their quorum system and the counts of proxy leaders
//! and replicas are one [`AcceptorConfig`]. It is never edited in place. A
//! reconfiguration is a new ballot: the leader registers the new
//! configuration at a majority of the matchmakers, runs Phase 1 over each
//! configuration that the matchmakers report, and then runs Phase 2 under
//! the new one only. A deployment with no matchmakers is plain Multi-Paxos:
//! it refuses `reconfigure`.
//!
//! # The stages
//!
//! 1. Three nodes elect a leader: the election timeout of node 1 runs out,
//!    and it campaigns. A client becomes the writer and appends.
//! 2. The leader crashes with a slot open. The new leader recovers the log:
//!    P2c for a reported value, a `Noop` for a slot nobody reported.
//! 3. The journal grows to five acceptors, and node 3 leaves: Phase 1 runs
//!    over the old configuration and the new one.
//! 4. The journal grows to a grid of six: one column decides a slot, and a
//!    row serves a read with no leader.
//! 5. Two proxy leaders run Phase 2 for the leader, and two replicas learn
//!    the log and serve reads.
//! 6. The matchmaker set hands over to a new set.
//! 7. The leader crashes in the full deployment. A new leader takes over,
//!    and the matchmakers forget the configurations that no leader needs.
//! 8. Each deployment reports its feedback as plain data. The leader sees
//!    a crashed member miss its quorum windows.
//! 9. A node restarts with no memory for old records. Its driver reads them
//!    from its disk when the writer sends an old write again.
//!
//! Further reading: Lamport, *Paxos Made Simple* (2001); Whittaker et al.,
//! *Matchmaker Paxos* (2020) and *Scaling Replicated State Machines with
//! Compartmentalization* (2021); and `301b57d:specs/tla/` for the model of each
//! flavor.

mod common;

use paros_consensus::contract::{MemStorage, Party};
use paros_consensus::journal::{
    Command, Control, JournalId, LeaderUuid, Op, Outcome, Request, Seq,
};
use paros_consensus::matchmaker::{MatchmakerPhase, ReconfigurerStep};
use paros_consensus::membership::{
    AcceptorConfig, MatchmakerId, MatchmakerSet, ProxyId, QuorumSystem, ReaderId,
};
use paros_consensus::node::{ProposeResult, ReconfigureRefusal, ReconfigureResult};
use paros_consensus::quorum_read::{ReadOpen, ReadState};
use paros_consensus::{
    Ballot, ColocatedNode, Config, Limits, MatchmakerReconfigurer, Message, NodeId, Slot, Storage,
    Value,
};

use common::cluster::{Cluster, Delivered};

const N1: NodeId = NodeId(1);
const N2: NodeId = NodeId(2);
const N3: NodeId = NodeId(3);
const N4: NodeId = NodeId(4);
const N5: NodeId = NodeId(5);
const N6: NodeId = NodeId(6);
/// Every node that can ever be an acceptor: the pool.
const NODES: [NodeId; 6] = [N1, N2, N3, N4, N5, N6];

/// The two replicas. A replica is a process outside the pool: it learns and
/// never votes.
const R10: NodeId = NodeId(10);
const R11: NodeId = NodeId(11);

const M0: MatchmakerId = MatchmakerId(0);
const M1: MatchmakerId = MatchmakerId(1);
const M2: MatchmakerId = MatchmakerId(2);
const M3: MatchmakerId = MatchmakerId(3);

/// The election timeout of node 1 in stage 1, in ticks.
const ELECTION_TIMEOUT: u64 = 3;

/// The client that writes the journal. A real client draws a random uuid.
const WRITER: LeaderUuid = LeaderUuid(0xA11CE);

/// Two rows of three: rows `{1, 2, 3}` and `{4, 5, 6}`, columns `{1, 4}`,
/// `{2, 5}` and `{3, 6}`.
const GRID: QuorumSystem = QuorumSystem::grid(2, 3);

/// The configuration of node `id` at the bootstrap. `peers` is the first
/// configuration, `nodes` the pool that later ones draw from. The
/// matchmakers turn the deployment into Matchmaker Paxos; `m3` is a spare.
fn config(id: NodeId) -> Config {
    let mut config = Config::new(id, JournalId::UNSET).with_peers([N1, N2, N3]);
    config.nodes = NODES.to_vec();
    config.matchmakers = vec![M0, M1, M2];
    config.matchmaker_pool = vec![M0, M1, M2, M3];
    config
}

/// The records that the journal holds after each stage.
const RECORDS: [&str; 8] = [
    "alpha", "bravo", "charlie", "delta", "echo", "foxtrot", "golf", "hotel",
];

fn main() {
    let mut cluster = Cluster::new(NODES.map(config));

    start_small(&mut cluster);
    let leader = survive_a_crash(&mut cluster);
    grow_to_five(&mut cluster, leader);
    grow_to_a_grid(&mut cluster, leader);
    add_proxies_and_replicas(&mut cluster, leader);
    hand_over_the_matchmakers(&mut cluster, leader);
    crash_in_the_full_deployment(&mut cluster, leader);
    read_the_feedback(&mut cluster);
    run_with_little_memory(&mut cluster);

    println!("\neach node and each replica serves the eight records");
}

// ---- 1. three nodes ---------------------------------------------------------

/// Stage 1: an election is Phase 1, one time for the whole log. The journal
/// judges each command when its slot is applied.
/// Node 1 leads with no configuration reported below its ballot.
fn led_with_no_prior(cluster: &mut Cluster) {
    let feedback = cluster.node(N1).feedback();
    let leading = feedback.leading.expect("node 1 leads");
    assert_eq!(
        leading.prior,
        [],
        "no configuration but its own is in force"
    );
    println!(
        "   the matchmakers reported no earlier configuration, so node 1 led before the promises arrived"
    );
}

fn start_small(cluster: &mut Cluster) {
    println!("== 1. three nodes, a majority, three matchmakers");
    // No node campaigns before its driver gives it an election timeout. A
    // real driver draws a random one for each node, each time
    // `needs_election_timeout()` is true, so that two nodes seldom campaign
    // together. This example gives a timeout to node 1 only, so that the
    // trace is the same on every run. The later stages call `campaign`.
    assert!(cluster.node(N1).needs_election_timeout());
    cluster.node(N1).set_election_timeout(ELECTION_TIMEOUT);
    println!(
        "   the pool has six nodes; {{1, 2, 3}} are the acceptors. A line is a message that arrives"
    );
    let mut ticks = 0;
    while !cluster.node(N1).is_leader() {
        ticks += 1;
        println!("   tick {ticks}");
        cluster.tick();
        assert!(ticks <= 2 * ELECTION_TIMEOUT, "node 1 wins in a few ticks");
    }
    cluster.trace = false;
    assert_eq!(
        ticks, ELECTION_TIMEOUT,
        "the campaign opens when the timeout runs out"
    );
    println!("   node 1 heard no leader for {ticks} ticks, and campaigned");
    // The matchmakers reported no configuration below the ballot of node 1:
    // it is the first ballot of the journal. Phase 1 asks a quorum of each
    // configuration that they report, so here it asks nobody, and node 1
    // leads when the matchmakers answer. No value can be chosen below its
    // ballot. The `Prepare`s still go to the acceptors of its own
    // configuration, and their promises fence each lower ballot.
    led_with_no_prior(cluster);
    assert_eq!(cluster.node(N1).acceptors(), &majority(&[N1, N2, N3]));
    println!(
        "   node 1 registered its ballot at the matchmakers, then leads at {}",
        cluster.node(N1).ballot()
    );
    // The promise was on each disk before the `Promise` left the node.
    for id in [N1, N2, N3] {
        assert_eq!(
            cluster.disk(id).hard_state().max_promised_ballot,
            cluster.node(N1).ballot()
        );
    }
    cluster.tick();
    assert_eq!(cluster.node(N2).leader(), Some(N1));

    // A write before the journal has a writer is chosen, then refused.
    let slot = cluster.write(N1, WRITER, 0, "too early");
    assert!(matches!(
        cluster.outcome(N1, slot),
        Some(Outcome::Refused(view)) if view.leader.is_none()
    ));
    assert_eq!(
        cluster.answered(slot),
        [N1],
        "with no replica tier, the leader answers"
    );
    println!("   slot {slot}: Write \"too early\" -> refused, the journal has no writer");

    // `SetLeader` is a compare-and-set on the writer of the journal. The
    // writer is a client; the Paxos leader is a node.
    let slot = cluster.control(
        N1,
        Control::SetLeader {
            new: Some(WRITER),
            old: None,
        },
    );
    assert!(matches!(
        cluster.outcome(N1, slot),
        Some(Outcome::Leader(view)) if view.leader == Some(WRITER)
    ));
    println!("   slot {slot}: SetLeader -> the client is the writer");

    write(cluster, N1, 0);
    write(cluster, N1, 1);

    // A retry of an accepted write is acked and moves nothing. A write must
    // ask for the next position. Another uuid is fenced.
    let slot = cluster.write(N1, WRITER, 1, RECORDS[1]);
    assert_eq!(
        cluster.outcome(N1, slot),
        Some(&Outcome::Duplicate {
            seq: Seq(1),
            count: 1
        })
    );
    println!("   slot {slot}: the same write again -> duplicate, nothing moved");
    let slot = cluster.write(N1, WRITER, 5, "too far");
    assert!(matches!(
        cluster.outcome(N1, slot),
        Some(Outcome::Refused(view)) if view.next_seq == Seq(2)
    ));
    println!("   slot {slot}: a write at position 5 -> refused, the next position is 2");
    let slot = cluster.write(N1, LeaderUuid(0xB0B), 2, "intruder");
    assert!(matches!(
        cluster.outcome(N1, slot),
        Some(Outcome::Refused(_))
    ));
    println!("   slot {slot}: a write by another uuid -> refused");

    // Only the leader admits a proposal.
    let entry = paros_consensus::journal::Entry {
        leader: WRITER,
        seq: Seq(2),
        records: vec![Value::from(b"charlie".to_vec())],
    };
    assert_eq!(
        cluster
            .node(N2)
            .propose(vec![Request::anonymous(Op::Write(entry))]),
        ProposeResult::NotLeader(Some(N1))
    );
    println!("   node 2 refuses a proposal: NotLeader, try node 1");
    check(cluster, 2);
}

// ---- 2. a crash on three nodes ----------------------------------------------

/// Stage 2: the leader crashes with a slot open. The new leader proposes
/// again each value that a promise reported (P2c), and fills each slot that
/// nobody reported with a `Noop`.
fn survive_a_crash(cluster: &mut Cluster) -> NodeId {
    println!("\n== 2. node 1 crashes with a slot open; node 2 recovers the log");
    // The client sends "charlie", hears nothing, and sends it again. The
    // first `Accept` is lost. The second one reaches node 2 only.
    let lost = cluster.propose(N1, WRITER, 2, RECORDS[2]);
    let retry = cluster.propose(N1, WRITER, 2, RECORDS[2]);
    cluster.settle_where(|to, message| match message {
        Message::Accept { slot, .. } => *slot == retry && to == Party::Node(N2),
        Message::Commit { .. } => false,
        _ => true,
    });
    assert!(cluster.node(N2).acceptor().record(retry).is_some());
    assert!(cluster.node(N2).acceptor().record(lost).is_none());
    assert!(cluster.node(N3).acceptor().record(lost).is_none());
    let first = cluster.node(N1).ballot();
    cluster.crash(N1);
    println!(
        "   slot {lost}: on node 1 only. slot {retry}: on nodes 1 and 2; only node 1 knows it is chosen, and its Commit is lost"
    );

    cluster.elect(N2);
    let second = cluster.node(N2).ballot();
    assert!(second > first, "a new leadership is a higher ballot");
    for id in [N2, N3] {
        assert_eq!(cluster.node(id).chosen_at(lost), Some(&Command::Noop));
        assert_eq!(
            cluster.outcome(id, retry),
            Some(&Outcome::Accepted {
                seq: Seq(2),
                count: 1
            })
        );
    }
    println!("   node 2 leads at {second}");
    println!("   slot {lost}: nobody reported a value -> a Noop");
    println!(
        "   slot {retry}: node 2 reported \"charlie\" -> proposed again, accepted at position 2"
    );

    // Node 1 boots as a follower: leadership is never durable. Its disk
    // still holds the vote "charlie" at the slot of the `Noop`. The catch-up
    // teaches it the `Noop`, and the floor point of the leader's beat (two
    // learners hold the slot on disk) drops the old vote: an acceptor keeps
    // no vote below it.
    cluster.restart(N1);
    assert!(!cluster.node(N1).is_leader());
    cluster.tick();
    let (_, command) = cluster.disk(N1).learned(lost).expect("a learned record");
    assert_eq!(command, Command::Noop);
    assert!(cluster.node(N1).acceptor().first_slot() > lost);
    assert!(
        cluster.disk(N1).accepted(lost).is_none(),
        "the old vote is gone"
    );
    println!(
        "   node 1 restarts as a follower; it learns the Noop at slot {lost}, and the floor point drops its old vote"
    );
    check(cluster, 3);
    N2
}

// ---- 3 and 4. more acceptors, then a grid ------------------------------------

/// Stage 3: a reconfiguration is a change of round.
fn grow_to_five(cluster: &mut Cluster, leader: NodeId) {
    println!("\n== 3. the journal grows to five acceptors, and node 3 leaves");
    // A plain deployment refuses: it has no matchmakers to register at.
    let plain = Config::new(N1, JournalId::UNSET).with_peers([N1]);
    let mut alone = ColocatedNode::new(&MemStorage::new(plain), Limits::DEFAULT);
    // Only a leader reconfigures; a node alone is its own majority.
    alone.campaign();
    assert_eq!(
        alone.reconfigure(&majority(&[N1, N2])),
        ReconfigureResult::Refused(ReconfigureRefusal::NoMatchmakers)
    );
    println!("   plain Multi-Paxos: reconfigure -> refused, no matchmakers");

    // Node 3 leaves, and nodes 4, 5 and 6 join.
    let five = majority(&[N1, N2, N4, N5, N6]);
    let old = cluster.node(leader).acceptors().clone();
    let before = NODES.map(|id| cluster.received(id, "Prepare"));
    let ballot = reconfigure(cluster, leader, &five);
    // No Phase 1 on the new configuration: no ballot lies between the
    // leader's ballot and its next step, so the leader already knows every
    // value. The fence `Prepare` goes to the old configuration only, so a
    // read on it sees the move. Node 3 is only in the old one, and it gets
    // the fence too. The leader votes in its own process: it sends itself
    // nothing.
    for (id, before) in NODES.into_iter().zip(before) {
        if id == leader {
            continue;
        }
        assert_eq!(
            cluster.received(id, "Prepare") > before,
            old.contains(id),
            "node {id}: a fence Prepare exactly for an old acceptor"
        );
    }
    println!(
        "   leads at {ballot} under {{1, 2, 4, 5, 6}} with no Phase 1; the fence reached the old acceptors, node 3 too"
    );
    write(cluster, leader, 3);
    check(cluster, 4);
}

/// Stage 4: a grid. A full column decides a slot, a full row elects, and a
/// full row reads.
fn grow_to_a_grid(cluster: &mut Cluster, leader: NodeId) {
    println!("\n== 4. the journal grows to a grid of six");
    let grid = AcceptorConfig::new(NODES.to_vec(), GRID);
    let ballot = reconfigure(cluster, leader, &grid);
    println!("   leads at {ballot} under the grid {{1, 2, 3}} / {{4, 5, 6}}");

    cluster.take_delivered();
    let slot = write(cluster, leader, 4);
    let delivered = cluster.take_delivered();
    // The slot and the ballot pick the column that votes on it. The
    // `Accept` goes to the two acceptors of that column only, never to the
    // six.
    let column = grid.column_of(slot, ballot.round).expect("a grid");
    let voters = grid.phase2_addressees(Some(column));
    assert_eq!(voters.len(), 2, "a column of a 2x3 grid");
    assert_eq!(
        recipients(&delivered, Party::Node(leader), "Accept"),
        others(&voters, leader),
        "only the column of the slot gets the Accept"
    );
    println!(
        "   slot {slot}: only the column {} voted, not the six acceptors",
        set(&voters)
    );

    // A leaderless read: a client's reader asks a row for its vote
    // watermarks, and node 3 serves the read once it executed the maximum.
    // A row meets every column, so it sees each chosen slot.
    cluster.tick();
    assert_eq!(cluster.read(N3, 1, Some(0)), ReadOpen::Opened);
    cluster.settle();
    let reads = cluster.take_reads(N3);
    assert_eq!(
        reads,
        [ReadState {
            reader: ReaderId(N3.0),
            ctx: 1,
            index: Some(slot)
        }]
    );
    println!(
        "   a client beside node 3 reads through row {{1, 2, 3}}: the log is chosen up to slot {slot}"
    );
    check(cluster, 5);
}

// ---- 5. proxy leaders and replicas -------------------------------------------

/// Stage 5: the counts of proxy leaders and replicas are part of the
/// configuration, so adding them is a reconfiguration too.
fn add_proxies_and_replicas(cluster: &mut Cluster, leader: NodeId) {
    println!("\n== 5. two proxy leaders and two replicas join");
    // The driver starts the processes first. A proxy leader has no disk; a
    // replica starts with an empty one.
    cluster.restart_proxy(ProxyId(0));
    cluster.restart_proxy(ProxyId(1));
    cluster.add_replicas([R10, R11]);
    let counted = AcceptorConfig::new(NODES.to_vec(), GRID).with_counts(2, 2);
    let ballot = reconfigure(cluster, leader, &counted);
    println!("   leads at {ballot}, with 2 proxy leaders and 2 replicas");

    // The counts are part of the configuration bound to the ballot. The
    // driver started the processes; every replica learns the chosen log,
    // executes it and serves reads, and the replica `slot % 2` answers the
    // client of a slot (the leader answers no more).
    assert_eq!(counted.replica_count(), 2);

    // The leader gives the slot to a proxy leader, and the proxy leader
    // sends the `Accept`s, counts the votes and sends the `Commit`.
    let proxies = [ProxyId(0), ProxyId(1)];
    let decided = proxies.map(|id| cluster.proxy(id).counters().decided);
    cluster.take_delivered();
    let slot = write(cluster, leader, 5);
    let delivered = cluster.take_delivered();
    // The slot picks the proxy leader, and that one alone decided a slot.
    let proxy_id = counted.proxy_of(slot, ballot.round).expect("two proxies");
    for (id, before) in proxies.into_iter().zip(decided) {
        let more = usize::from(id == proxy_id);
        assert_eq!(
            cluster.proxy(id).counters().decided,
            before + more as u64,
            "proxy leader {} decided {more} slot",
            id.0
        );
    }
    assert_eq!(
        recipients(&delivered, Party::Node(leader), "Accept"),
        [Party::Proxy(proxy_id)],
        "the leader sends one Accept, to the proxy leader, and none to an acceptor"
    );
    let round = cluster.node(leader).ballot().round;
    let voters = counted.phase2_addressees(counted.column_of(slot, round));
    assert_eq!(
        recipients(&delivered, Party::Proxy(proxy_id), "Accept"),
        parties(&voters),
        "the proxy leader sends the Accept to the column of the slot"
    );
    assert_eq!(
        cluster.node(leader).delegated_rounds(),
        [],
        "the round came back"
    );
    println!(
        "   slot {slot}: the leader sent one Accept, to proxy leader {}, which ran Phase 2 on {}",
        proxy_id.0,
        set(&voters)
    );
    let replier = [R10, R11][usize::try_from(slot.0 % 2).expect("a small slot")];
    assert_eq!(
        cluster.answered(slot),
        [replier],
        "the replica slot % 2 answers the client, and no one else"
    );
    println!("   slot {slot}: replica {replier} answers the client (slot % 2)");
    for id in [R10, R11] {
        assert_eq!(cluster.replica_journal(id), RECORDS[..6]);
    }
    println!("   replicas 10 and 11 serve the journal");
    check(cluster, 6);
}

// ---- 6. the matchmakers ------------------------------------------------------

/// Stage 6: the matchmaker set is a generation. The next one is chosen by
/// single-decree Paxos among the current members: stop, bootstrap, decide,
/// publish.
fn hand_over_the_matchmakers(cluster: &mut Cluster, leader: NodeId) {
    println!("\n== 6. the matchmakers {{m0, m1, m2}} hand over to {{m1, m2, m3}}");
    let current = cluster
        .node(leader)
        .matchmaker_set()
        .expect("a set")
        .clone();
    // One owner runs the handover; here the leader's machine hosts it.
    // `7` is the id of this run: its decree ballots carry it, so the
    // reconfigurer keeps nothing on disk. A real owner draws it at random.
    let mut reconfigurer = MatchmakerReconfigurer::new(leader, 7);
    reconfigurer
        .start(&current, vec![M1, M2, M3])
        .expect("no handover runs");
    let mut successor: Option<MatchmakerSet> = None;
    while reconfigurer.is_busy() {
        let ready = reconfigurer.ready();
        let requests = ready.requests().to_vec();
        ready.advance();
        for (to, request) in requests {
            for reply in cluster.matchmaker_reconfigure(to, request) {
                if let ReconfigurerStep::Done { successor: chosen } = reconfigurer.on_reply(reply) {
                    successor = Some(chosen);
                }
            }
        }
    }
    let successor = successor.expect("the handover is done");
    assert_eq!(successor.members(), [M1, M2, M3]);
    for id in [M1, M2, M3] {
        assert_eq!(cluster.matchmaker(id).phase(), MatchmakerPhase::Active);
    }
    assert_eq!(cluster.matchmaker(M0).phase(), MatchmakerPhase::Stopped);
    assert_eq!(cluster.matchmaker(M0).successor(), Some(&successor));
    println!("   m1, m2 and m3 serve the new generation; m0 stopped and names its successor");

    // The driver of the handover tells the leader. A node that still
    // believes the old set learns the new one from the refusal of m0.
    assert!(cluster.node(leader).learn_matchmakers(&successor));
    write(cluster, leader, 6);
    check(cluster, 7);
}

// ---- 7. a crash in the full deployment ----------------------------------------

/// Stage 7: the leader crashes. A new leader is elected through the grid,
/// and garbage collection lets the matchmakers forget the configurations
/// that no future leader needs.
fn crash_in_the_full_deployment(cluster: &mut Cluster, leader: NodeId) {
    println!("\n== 7. node {leader} crashes; node 1 takes over");
    let old = cluster.node(leader).ballot();
    cluster.crash(leader);
    // Node 1 still believes the old matchmaker set. Its first campaign
    // meets the refusal of m0, which names the successor: node 1 learns the
    // new set and abandons that campaign. Its next campaign wins.
    cluster.node(N1).campaign();
    cluster.settle();
    assert!(!cluster.node(N1).is_leader());
    assert_eq!(
        cluster.node(N1).matchmaker_set().expect("a set").members(),
        [M1, M2, M3]
    );
    println!("   node 1 learns the new matchmaker set from the refusal of m0");
    cluster.elect(N1);
    let new = cluster.node(N1).ballot();
    assert!(new > old);
    println!("   node 1 leads at {new}");

    // The beats bring back the chosen index of each acceptor. When a
    // Phase-2 quorum of the configuration in force holds the chosen prefix,
    // the leader raises the watermark at the matchmakers.
    cluster.tick();
    let (floor, _) = cluster
        .node(N1)
        .gc_effective()
        .expect("an effective watermark");
    assert_eq!(floor, new);
    for id in [M1, M2, M3] {
        let registry = cluster.matchmaker(id).registry();
        assert!(registry.keys().all(|ballot: &Ballot| *ballot >= floor));
    }
    println!("   the matchmakers forget every configuration below {floor}");

    cluster.restart(leader);
    cluster.tick();
    let last = write_and_check(cluster, N1);
    println!("   node {leader} restarts as a follower; slot {last}: the last record");
}

// ---- 8. feedback --------------------------------------------------------------

/// Stage 8: each deployment reports its feedback as plain data, beside its
/// counters (`feedback`). It is not part of a `Ready`, so a driver reads it
/// at its own pace. A journal controller decides from it.
fn read_the_feedback(cluster: &mut Cluster) {
    println!("\n== 8. each deployment reports its feedback");
    // `CheckQuorum` is on: each window of two ticks needs a Phase-2 quorum.
    cluster.node(N1).set_election_timeout(2);
    cluster.crash(N5);
    for _ in 0..6 {
        cluster.tick();
    }
    let feedback = cluster.node(N1).feedback();
    let leading = feedback.leading.as_ref().expect("node 1 leads");
    assert!(leading.settled);
    let floor = leading.gc_effective.expect("an effective floor");
    let windows = leading
        .missed
        .iter()
        .find(|(id, _)| *id == N5)
        .map(|(_, windows)| *windows)
        .expect("the leader counts the windows node 5 missed");
    assert!(windows >= 2);
    println!("   node 1 leads, floor {floor}; node 5 missed {windows} windows in a row");

    // The matchmakers report the newest reconfiguration they keep. The
    // leader's GC floor rose above the reconfiguration of section 5, so the
    // matchmaker keeps none: the configuration in force is the leader's.
    let reported = cluster.matchmaker(M1).feedback();
    assert!(reported.active);
    assert_eq!(reported.reconfigured, None);
    // A proxy leader reports the last leadership it worked for: never one
    // above the leader's (it learns a ballot from the leader's `Accept`).
    let proxy = cluster.proxy(ProxyId(0)).feedback();
    assert_eq!(proxy.id, ProxyId(0));
    assert!(proxy.ballot <= feedback.ballot);
    println!(
        "   matchmaker 1 keeps no reconfiguration below the floor; proxy 0 last worked for ballot {}",
        proxy.ballot
    );

    // Node 5 is back: its next ack forgets the count.
    cluster.restart(N5);
    for _ in 0..4 {
        cluster.tick();
    }
    let missed = cluster
        .node(N1)
        .feedback()
        .leading
        .expect("node 1 leads")
        .missed;
    assert!(missed.iter().all(|(id, _)| *id != N5), "{missed:?}");
    println!("   node 5 restarts and acks: the leader forgets its count");
}

// ---- 9. little memory ---------------------------------------------------------

/// Stage 9: a limit on the memory of a node. The records past it are only on
/// disk, and the node names the ones that it needs.
fn run_with_little_memory(cluster: &mut Cluster) {
    println!("== 9. a node keeps no old record in memory");
    let limits = Limits {
        window_bytes: 0,
        ..Limits::DEFAULT
    };
    cluster.crash(N5);
    cluster.restart_with(N5, limits);
    for _ in 0..3 {
        cluster.tick();
    }
    let window = cluster.node(N5).replica().window();
    assert!(window > Slot(0), "the old records left the memory");
    println!("   the records below slot {window} of node 5 are only on its disk");

    // The journal compares a write that comes again with the first one.
    let before = cluster.recalled;
    let slot = cluster.write(N1, WRITER, 0, RECORDS[0]);
    cluster.tick();
    let verdict = cluster.outcome(N1, slot).expect("node 1 applied the slot");
    assert!(matches!(verdict, Outcome::Duplicate { .. }), "{verdict:?}");
    assert_eq!(cluster.outcome(N5, slot), Some(verdict));
    let read = cluster.recalled - before;
    assert_eq!(read, 1, "node 5 needs one old record");
    println!(
        "   slot {slot}: Write {:?} again; node 5 reads {read} record from its disk, and says duplicate too",
        RECORDS[0]
    );
    assert_eq!(cluster.journal(N5), RECORDS);
}

/// The processes that `from` sent a message of `kind` to, in order.
fn recipients(delivered: &Delivered, from: Party, kind: &str) -> Vec<Party> {
    delivered
        .keys()
        .filter(|(sender, _, k)| *sender == from && *k == kind)
        .map(|(_, to, _)| *to)
        .collect()
}

/// `ids` as the trace prints a set: `{2, 5}`.
fn set(ids: &[NodeId]) -> String {
    let ids: Vec<String> = ids.iter().map(ToString::to_string).collect();
    format!("{{{}}}", ids.join(", "))
}

/// The nodes of `voters`, as parties.
fn parties(voters: &[NodeId]) -> Vec<Party> {
    voters.iter().map(|id| Party::Node(*id)).collect()
}

/// The nodes of `voters` other than `me`, as parties.
fn others(voters: &[NodeId], me: NodeId) -> Vec<Party> {
    voters
        .iter()
        .filter(|id| **id != me)
        .map(|id| Party::Node(*id))
        .collect()
}

/// A majority configuration of `members`.
fn majority(members: &[NodeId]) -> AcceptorConfig {
    AcceptorConfig::new(members.to_vec(), QuorumSystem::Majority)
}

/// Move the journal to `config`: the next step of the leader's ballot,
/// registered at the matchmakers, with no Phase 1 on `config` and a fence
/// Phase 1 on the configurations it leaves (MMP §4.4). Returns the ballot.
fn reconfigure(cluster: &mut Cluster, leader: NodeId, config: &AcceptorConfig) -> Ballot {
    let old = cluster.node(leader).ballot();
    let ReconfigureResult::Started(ballot) = cluster.node(leader).reconfigure(config) else {
        panic!("a settled leader with matchmakers starts a reconfiguration");
    };
    assert_eq!(ballot, old.next_step(), "a move takes the next step");
    // The leader keeps leading at its ballot while the matchmakers register
    // the move.
    assert!(cluster.node(leader).is_leader());
    assert_eq!(cluster.node(leader).ballot(), old);
    cluster.settle();
    assert!(cluster.node(leader).is_leader());
    assert_eq!(cluster.node(leader).ballot(), ballot);
    assert_eq!(cluster.node(leader).acceptors(), config);
    cluster.tick();
    ballot
}

/// Append `RECORDS[seq]` at position `seq` through `leader`, and check that
/// the journal took it.
fn write(cluster: &mut Cluster, leader: NodeId, seq: usize) -> Slot {
    let position = u64::try_from(seq).expect("a small position");
    let slot = cluster.write(leader, WRITER, position, RECORDS[seq]);
    assert_eq!(
        cluster.outcome(leader, slot),
        Some(&Outcome::Accepted {
            seq: Seq(position),
            count: 1
        })
    );
    println!(
        "   slot {slot}: Write {:?} -> accepted at position {seq}",
        RECORDS[seq]
    );
    slot
}

/// The last write, then the check of every node and every replica.
fn write_and_check(cluster: &mut Cluster, leader: NodeId) -> Slot {
    let slot = write(cluster, leader, RECORDS.len() - 1);
    cluster.tick();
    check(cluster, RECORDS.len());
    for id in [R10, R11] {
        assert_eq!(cluster.replica_journal(id), RECORDS);
    }
    slot
}

/// Each node serves the first `count` records.
fn check(cluster: &mut Cluster, count: usize) {
    cluster.tick();
    for id in NODES {
        assert_eq!(cluster.journal(id), RECORDS[..count], "node {id}");
    }
}
