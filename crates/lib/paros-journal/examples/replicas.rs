//! A journal with a replica tier (Compartmentalized Paxos §3.3): three
//! nodes, three matchmakers, a controller and two replicas.
//!
//! A replica learns each chosen slot on a store of its own, reports how far
//! it learned to the leader, and answers the clients of its slots: replica
//! `slot % 2` answers the writes of a slot. It votes in no configuration and
//! never leads. A node with a tier answers no client, so each write that
//! the handle sees answered was answered by a replica. The handle still
//! reads from the nodes.
//!
//! The module `common` is the one of the example `journal`: disks and a
//! network in memory, a clock that the program moves, and a small executor.
//!
//! Run it with `cargo run -p paros-journal --example replicas`.

#[expect(
    dead_code,
    reason = "the module is shared with the example journal, which uses the rest of it"
)]
mod common;

use paros_consensus::journal::{JournalId, Seq, WriterMode};
use paros_consensus::membership::MatchmakerId;
use paros_consensus::{NodeId, Value};
use paros_journal::config::{Address, JournalConfig};
use paros_journal::handle::{CallError, Handle};
use paros_journal::task::Policy;

use common::clock::VirtualClock;
use common::executor::Executor;
use common::machines::Machines;
use common::wire::Wire;

fn main() {
    let nodes = [1, 2, 3].map(|n| (NodeId(n), Address(format!("node-{n}"))));
    let matchmakers = [0, 1, 2].map(|m| (MatchmakerId(m), Address(format!("matchmaker-{m}"))));
    let replicas = [Address::from("replica-0"), Address::from("replica-1")];
    let config = JournalConfig::new(JournalId(9), nodes, matchmakers)
        .with_controllers([(NodeId(100), Address::from("controller"))])
        .with_replicas(replicas.clone())
        .with_writer_mode(WriterMode::Multi);

    println!("== the tasks of the journal");
    let machines = Machines::new(config);
    let mut executor = Executor::default();
    let policy = Policy {
        max_age: 4,
        silent_windows: 2,
        install_ticks: 16,
    };
    machines.spawn(&mut executor, &[], policy);
    let handle = machines.handle(&mut executor, "writer");

    executor.run(&machines.clock, async {
        println!("== append three records");
        for text in ["alpha", "bravo", "charlie"] {
            let seq = append(&handle, text).await;
            println!("   {text:?} at {}", seq.0);
        }
        read_all(&handle).await;
    });

    println!("== the replicas ran: they answered the writes of their slots");
    let mailboxes = machines.mailboxes.borrow();
    for replica in &replicas {
        let sent = mailboxes.sent_by.get(replica).copied().unwrap_or(0);
        println!("   {replica} sent {sent} packets");
        assert!(
            sent > 0,
            "each replica reports to the leader and answers the writes of its slots"
        );
    }
}

/// Writes `text` with `handle` until the journal answers: a new call after
/// `Unknown` could land two times, so the call waits on its ticket again.
async fn append(handle: &Handle<Wire, VirtualClock>, text: &str) -> Seq {
    let ticket = handle
        .append_ticket(vec![Value::from(text.as_bytes().to_vec())])
        .expect("one small record fits a write");
    loop {
        match ticket.wait().await {
            Ok(written) => return written.seq,
            Err(CallError::Unknown) => println!("   no answer for {text:?}: wait again"),
            Err(error) => panic!("the journal takes the write: {error:?}"),
        }
    }
}

/// The whole journal: each record once, in the order of the writes.
async fn read_all(handle: &Handle<Wire, VirtualClock>) {
    println!("== read: from the first position");
    let page = handle.read(Seq(0), 10).await.expect("a read is served");
    let texts: Vec<String> = page
        .records
        .iter()
        .map(|record| String::from_utf8_lossy(record).into_owned())
        .collect();
    println!("   {texts:?}");
    assert_eq!(texts, ["alpha", "bravo", "charlie"]);
}
