//! One journal in one process: three nodes, two spare nodes, three
//! matchmakers, a spare matchmaker, a journal controller, a batcher, an
//! unbatcher and a handle.
//!
//! A program that is not paros uses the journal like this. It implements
//! the four traits of `paros_journal::ports`, runs each task of the
//! journal, and makes the four calls through a handle. Then an operator
//! moves the journal onto a spare node, and asks the journal controller to
//! hand the matchmakers over to a set with the spare matchmaker; the node
//! that left retires. Last, a node
//! loses its disk: it never runs again under its id, its machine comes back
//! as the second spare, and the journal controller moves the journal onto
//! it with nobody watching.
//!
//! This file is the story. The module `common` holds what a real program
//! puts in place of it: disks and a network in memory, a clock that the
//! program moves, a small random source, and a small executor (the library
//! starts no runtime). Nothing is random but fixed seeds, so each run
//! prints the same trace.
//!
//! Run it with `cargo run -p paros-journal --example journal`.

mod common;

use std::time::Duration;

use paros_consensus::journal::{JournalId, LeaderUuid, Seq};
use paros_consensus::membership::{MatchmakerGeneration, MatchmakerId};
use paros_consensus::{NodeId, Value};
use paros_journal::config::{Address, JournalConfig, Replication};
use paros_journal::handle::{CallError, Handle};
use paros_journal::measured::{CALLS, NETWORK_PACKETS, STORE_WRITES};
use paros_journal::numbers::{HOLDING, LEADS, RECORDS, WRITES_WAITING};
use paros_journal::ports::Clock;
use paros_journal::task::{Policy, TaskError};
use paros_journal::wire::{ChangeRefusal, RetireWait};

use common::clock::VirtualClock;
use common::executor::Executor;
use common::machines::{Machines, ids};
use common::wire::Wire;

fn main() {
    // Five nodes in the pool: nodes 1, 2 and 3 are the first
    // configuration, and nodes 4 and 5 are spares. Node 5 is the new id of
    // a machine that comes back with an empty disk: it runs only then.
    // Four matchmakers: 0, 1 and 2 are the first set, and matchmaker 3 is
    // a spare. One journal controller, with an id that is not a node id: it
    // owns the matchmaker set. One batcher puts the requests of the handle
    // into slots, and one unbatcher sends the result of each request back
    // to the handle (Compartmentalized Paxos §4.1, §4.2).
    let nodes = [1, 2, 3, 4, 5].map(|n| (NodeId(n), Address(format!("node-{n}"))));
    let matchmakers = [0, 1, 2, 3].map(|m| (MatchmakerId(m), Address(format!("matchmaker-{m}"))));
    let config = JournalConfig::new(JournalId(7), nodes, matchmakers)
        .with_members([NodeId(1), NodeId(2), NodeId(3)])
        .with_matchmaker_members([MatchmakerId(0), MatchmakerId(1), MatchmakerId(2)])
        .with_controllers([(NodeId(100), Address::from("controller"))])
        .with_batchers([Address::from("batcher-0")], [Address::from("unbatcher-0")]);
    assert_eq!(config.spares(), [NodeId(4), NodeId(5)]);
    assert_eq!(config.spare_matchmakers(), [MatchmakerId(3)]);
    // A first configuration of three nodes: the journal is replicated, and
    // it never moves to fewer than three nodes.
    assert_eq!(config.replication(), Replication::Replicated);

    // 1. Run each task of the journal, with its own disk and its address,
    //    and a journal controller. The controller starts only after the
    //    change of members: it runs the handover of the matchmakers that
    //    the operator asks for.
    println!("== the tasks of the journal");
    let machines = Machines::new(config);
    let mut executor = Executor::default();
    let policy = Policy {
        max_age: 4,
        silent_windows: 2,
        install_ticks: 16,
    };
    machines.spawn(&mut executor, &[NodeId(5)], policy);

    // 2. Open a handle at its own address.
    let handle = machines.handle(&mut executor, "client");

    // 3. The four calls, then a change of members, a handover of the
    //    matchmakers and a retirement that the new matchmakers check. Then
    //    a disk is lost, and the controller heals the journal.
    executor.run(&machines.clock, async {
        four_calls(&handle).await;
        change_members(&handle, &machines).await;
        hand_over_matchmakers(&handle, &machines).await;
        retire(&handle, &machines).await;
        heal(&handle, &machines).await;
        // One node leads, and nothing waits.
        assert_eq!(levels(&machines), [1, 0, 0]);
    });
    println!(
        "== done at {} ms of the program's clock, {} packets sent",
        machines.clock.now().as_millis(),
        machines.sent()
    );
    numbers(&machines);
}

/// How many nodes lead, how many batches a leader waits for, and how many
/// controllers wait, now.
fn levels(machines: &Machines) -> [i128; 3] {
    let levels = [
        LEADS.definition(),
        WRITES_WAITING.definition(),
        HOLDING.definition(),
    ];
    levels.map(|level| machines.metrics.total(level))
}

/// What the tasks counted. A real program gives the same numbers to an output
/// that an operator reads, for example `paros-metrics-prometheus`.
fn numbers(machines: &Machines) {
    println!("== the numbers of the tasks");
    let writes = |role, outcome| {
        let value = machines
            .metrics
            .value(STORE_WRITES.definition(), &[role, outcome]);
        value.expect("a task of this role ran")
    };
    for role in ["node", "matchmaker"] {
        let durable = writes(role, "ok");
        println!("   writes of a {role}: {durable} durable");
        assert!(durable > 0, "a {role} wrote to its disk");
        assert_eq!(writes(role, "failed"), 0, "no disk of a {role} failed");
    }
    let packets = |role, way| {
        let value = machines
            .metrics
            .value(NETWORK_PACKETS.definition(), &[role, way, "ok"]);
        value.expect("a task of this role ran")
    };
    let mut sent = 0;
    for role in ["node", "matchmaker", "controller", "batcher", "unbatcher"] {
        let (out, back) = (packets(role, "sent"), packets(role, "received"));
        println!("   packets of a {role}: {out} sent, {back} received");
        assert!(out > 0 && back > 0, "a {role} speaks with the others");
        sent += out;
    }
    let records = machines.metrics.total(RECORDS.definition());
    println!("   {records} records in the batches that the leaders saw chosen");
    // Four that the journal took, a copy of one, and one of a writer that lost
    // its place: the journal refuses it after the leader saw it chosen.
    assert_eq!(records, 6);
    // The clients saw two refusals: the read below the first position, and the
    // write of the old writer.
    let refused = machines.metrics.value(CALLS.definition(), &["refused"]);
    assert_eq!(refused, Some(2));
    // The tasks ended with the program, and gave back what they held.
    assert_eq!(levels(machines), [0, 0, 0]);
    // The wire of a machine that stopped takes a packet and drops it.
    println!("   {sent} packets in all, some to a machine that stopped");
}

/// The four calls of the handle, each with what it shows.
async fn four_calls(handle: &Handle<Wire, VirtualClock>) {
    let writer = LeaderUuid(41);
    println!("== set leader: the client becomes the writer");
    // The handle asks the nodes in turn until one leads. Node 5 does not
    // run yet, so a call that reaches it gets no answer: the handle answers
    // `Unknown` and never sends it again. The program sends it again: a set
    // leader that was applied is refused with this writer as the leader.
    let view = loop {
        match handle.set_leader(Some(writer), None).await {
            Ok(view) => break view,
            Err(CallError::LeaderRefused(view)) if view.leader == Some(writer) => break view,
            Err(CallError::Unknown) => println!("   no answer: ask again"),
            Err(error) => panic!("the first writer takes the journal: {error:?}"),
        }
    };
    assert_eq!(view.leader, Some(writer));
    println!(
        "   the writer is {}, the next position is {}",
        writer.0, view.next_seq.0
    );

    println!("== write: three records, one call each");
    for (n, text) in ["alpha", "bravo", "charlie"].into_iter().enumerate() {
        let at = Seq(n as u64);
        let written = handle
            .write(writer, at, vec![Value::from(text.as_bytes().to_vec())])
            .await
            .expect("the writer appends at the next position");
        assert_eq!(
            (written.seq, written.count, written.duplicate),
            (at, 1, false)
        );
        println!("   {text:?} at position {}", written.seq.0);
    }
    // The same write again, at the same position: the journal answers
    // that it holds it already, and nothing moves.
    let again = handle
        .write(writer, Seq(2), vec![Value::from(b"charlie".to_vec())])
        .await
        .expect("a retry is answered");
    assert!(again.duplicate, "a retry of a write is a duplicate");
    println!("   \"charlie\" again at position 2: a duplicate, nothing moved");

    println!("== read: from the first position");
    let page = handle.read(Seq(0), 10).await.expect("a read is served");
    let texts: Vec<String> = page
        .records
        .iter()
        .map(|record| String::from_utf8_lossy(record).into_owned())
        .collect();
    assert_eq!(texts, ["alpha", "bravo", "charlie"]);
    assert_eq!(page.view.next_seq, Seq(3));
    println!("   {texts:?}, the journal ends at {}", page.view.next_seq.0);

    // The truncate names the end the writer saw (the view of the read): a
    // copy of the call that the network delivers later trims no record
    // written after that read.
    println!("== truncate: below position 2");
    let view = handle
        .truncate(writer, Seq(2), page.view.next_seq)
        .await
        .expect("the writer truncates");
    assert_eq!(view.first_seq, Seq(2));
    let gone = handle.read(Seq(0), 10).await;
    assert!(matches!(gone, Err(CallError::Truncated(view)) if view.first_seq == Seq(2)));
    println!("   a read from 0 is refused: the journal starts at 2");

    println!("== a new writer fences the old one");
    let next = LeaderUuid(42);
    handle
        .set_leader(Some(next), Some(writer))
        .await
        .expect("the new writer names the current one");
    let stale = handle
        .write(writer, Seq(3), vec![Value::from(b"delta".to_vec())])
        .await;
    assert!(matches!(stale, Err(CallError::Refused(view)) if view.leader == Some(next)));
    println!("   a write of the old writer is refused");
}

/// The operator moves the journal from nodes 1, 2 and 3 onto nodes 1, 2
/// and 4. The writer of the journal does not change.
async fn change_members(handle: &Handle<Wire, VirtualClock>, machines: &Machines) {
    let clock = &machines.clock;
    println!("== members: the leader reports the configuration in force");
    let before = handle.members().await.expect("a leader answers");
    assert_eq!(before.members, [NodeId(1), NodeId(2), NodeId(3)]);
    assert_eq!(
        before.pool,
        [NodeId(1), NodeId(2), NodeId(3), NodeId(4), NodeId(5)]
    );
    assert!(!before.moving);
    println!(
        "   nodes {:?}, bound to ballot {}",
        ids(&before.members),
        before.since
    );

    println!("== reconfigure: a replicated journal never moves below three nodes");
    // The journal is replicated: a set of one or two nodes survives no
    // failure.
    for small in [vec![NodeId(1)], vec![NodeId(1), NodeId(2)]] {
        let refused = handle.reconfigure(before.since, small.clone()).await;
        assert!(matches!(
            refused,
            Err(CallError::ChangeRefused(ChangeRefusal::Replication))
        ));
        println!("   refused: nodes {:?}", ids(&small));
    }

    println!("== reconfigure: move the journal onto nodes 1, 2 and 4");
    let new = vec![NodeId(1), NodeId(2), NodeId(4)];
    let ballot = handle
        .reconfigure(before.since, new.clone())
        .await
        .expect("the leader starts the move");
    println!("   the move runs at ballot {ballot}: Phase 1 over the old and the new nodes");
    // The same call again names a configuration that is not in force any
    // more: a compare-and-set, so nothing moves twice.
    let again = handle.reconfigure(before.since, new.clone()).await;
    assert!(matches!(again, Err(CallError::ChangeRefused(_))));
    let start = clock.now();
    let after = loop {
        clock.sleep(Duration::from_millis(50)).await;
        machines.give_up_after(start, "the move of the journal");
        // Node 3 led and left: once the move ran, it resigned, and a node
        // of the new configuration leads at a higher ballot.
        if let Ok(members) = handle.members().await
            && members.since >= ballot
            && members.members == new
            && !members.moving
        {
            break members;
        }
    };
    assert_eq!(after.members, new);
    println!(
        "   done: nodes {:?}, and the leader forgot the old configuration",
        ids(&after.members)
    );
}

/// The operator hands the matchmakers over from {0, 1, 2} to {1, 2, 3}:
/// the spare matchmaker 3 joins and matchmaker 0 leaves. The journal keeps
/// its leader and its records.
async fn hand_over_matchmakers(handle: &Handle<Wire, VirtualClock>, machines: &Machines) {
    let clock = &machines.clock;
    println!("== the controller starts, and the operator asks it for a handover");
    println!("== hand over: matchmakers 0, 1 and 2 hand over to 1, 2 and 3");
    machines.start_controller().await;
    let before = handle.members().await.expect("a leader answers");
    assert_eq!(before.matchmakers.generation, MatchmakerGeneration(0));
    let target = vec![MatchmakerId(1), MatchmakerId(2), MatchmakerId(3)];
    let refused = |result: Result<MatchmakerGeneration, CallError>| match result {
        Err(CallError::ChangeRefused(refusal)) => refusal,
        other => panic!("the controller refuses the handover: {other:?}"),
    };
    // Matchmaker 9 is not in the pool.
    let outside = vec![MatchmakerId(1), MatchmakerId(2), MatchmakerId(9)];
    let generation_0 = before.matchmakers.generation;
    assert_eq!(
        refused(handle.hand_over_matchmakers(generation_0, outside).await),
        ChangeRefusal::UnknownMember
    );
    // The controller that just started has no feedback yet: it does not
    // know which set is in force, and asks for a beat.
    let start = clock.now();
    let generation = loop {
        machines.give_up_after(start, "the start of the handover");
        match handle
            .hand_over_matchmakers(generation_0, target.clone())
            .await
        {
            Ok(generation) => break generation,
            Err(CallError::ChangeRefused(ChangeRefusal::Unproven)) => {}
            other => panic!("the controller starts the handover: {other:?}"),
        }
        clock.sleep(Duration::from_millis(50)).await;
    };
    println!(
        "   the controller stops generation {}, bootstraps the new set, and decides it",
        generation.0
    );
    // The same call again is refused: one handover at a time.
    assert_eq!(
        refused(
            handle
                .hand_over_matchmakers(generation_0, target.clone())
                .await
        ),
        ChangeRefusal::HandingOver
    );
    let start = clock.now();
    let after = loop {
        clock.sleep(Duration::from_millis(50)).await;
        machines.give_up_after(start, "the handover of the matchmakers");
        if let Ok(members) = handle.members().await
            && members.matchmakers.generation > generation
        {
            break members;
        }
    };
    assert_eq!(after.matchmakers.members(), target);
    assert_eq!(after.matchmakers.generation, MatchmakerGeneration(1));
    // Once it is done, generation 0 is not in force any more.
    assert_eq!(
        refused(
            handle
                .hand_over_matchmakers(generation_0, target.clone())
                .await
        ),
        ChangeRefusal::Stale
    );
    println!(
        "   done: generation {} is matchmakers {:?}",
        after.matchmakers.generation.0,
        after
            .matchmakers
            .members()
            .iter()
            .map(|id| id.0)
            .collect::<Vec<_>>()
    );
    let written = handle
        .write(LeaderUuid(42), Seq(3), vec![Value::from(b"delta".to_vec())])
        .await
        .expect("the journal serves writes after the handover");
    assert_eq!(written.seq, Seq(3));
    println!("   the writer appends \"delta\" at position 3");
}

/// Node 3 left the configuration, and it retires: the journal controller
/// orders it (rule 6 of `paros_controller`), or the operator asks first.
/// Every matchmaker of the set in force agrees first: the new set, since
/// the handover ran while node 3 knew only the old one. The records stay.
async fn retire(handle: &Handle<Wire, VirtualClock>, machines: &Machines) {
    let clock = &machines.clock;
    println!("== retire: node 3 left; it stops once the matchmakers agree");
    let start = clock.now();
    loop {
        machines.give_up_after(start, "the retirement of node 3");
        if machines.retired(NodeId(3)) {
            println!("   the controller retired node 3 before the operator asked");
            break;
        }
        match handle.retire(NodeId(3)).await {
            Ok(()) => {
                println!("   node 3 retired on the operator's call");
                break;
            }
            Err(CallError::RetireWaits(wait)) => {
                println!("   node 3 waits: {wait:?}");
                assert_ne!(wait, RetireWait::Member, "node 3 is not a member any more");
            }
            // A node that the controller retired meanwhile stopped and does
            // not answer; the next turn sees it retired.
            Err(CallError::Unknown) => {}
            Err(error) => panic!("a retirement fails: {error:?}"),
        }
        clock.sleep(Duration::from_millis(50)).await;
    }

    println!("== the records stay");
    let page = handle.read(Seq(2), 10).await.expect("a read is served");
    assert_eq!(
        page.records,
        [
            Value::from(b"charlie".to_vec()),
            Value::from(b"delta".to_vec())
        ]
    );
    println!("   the journal still holds \"charlie\" and \"delta\" at positions 2 and 3");
}

/// Node 2 loses its disk. It never runs again under its id; its machine
/// comes back as node 5, a spare. The journal controller sees node 2 silent
/// and moves the journal onto node 5. Nobody calls the journal meanwhile.
async fn heal(handle: &Handle<Wire, VirtualClock>, machines: &Machines) {
    println!("== a disk is lost: node 2 stops, and its disk is wiped");
    let before = handle.members().await.expect("a leader answers");
    assert_eq!(before.members, [NodeId(1), NodeId(2), NodeId(4)]);
    machines.lose_disk(NodeId(2));

    println!("== node 2 does not run again under its id");
    // Node 2 forgot what it promised and voted: the empty disk has no
    // identity mark, and the node refuses to run on it.
    let again = machines.run_again(NodeId(2)).await;
    assert!(matches!(again, Err(TaskError::Blank(NodeId(2)))));
    println!(
        "   the empty disk holds no identity mark: {}",
        again.unwrap_err()
    );

    println!("== the machine comes back as node 5");
    // The program gives the machine a new id, and formats its empty disk
    // with the identity of that id.
    machines.bring_back(NodeId(5)).await;
    let start = machines.clock.now();
    let healed = loop {
        machines.clock.sleep(Duration::from_millis(250)).await;
        machines.give_up_after(start, "the heal onto node 5");
        if let Ok(members) = handle.members().await
            && !members.moving
            && members.members == [NodeId(1), NodeId(4), NodeId(5)]
        {
            break members;
        }
    };
    println!(
        "   the controller moved the journal onto nodes {:?}",
        ids(&healed.members)
    );

    let page = handle.read(Seq(2), 10).await.expect("a read is served");
    assert_eq!(
        page.records,
        [
            Value::from(b"charlie".to_vec()),
            Value::from(b"delta".to_vec())
        ]
    );
    println!("   the journal still holds \"charlie\" and \"delta\"");
}
