//! A journal whose leader hands Phase 2 to proxy leaders (Compartmentalized
//! Paxos §3.1): three nodes, three matchmakers, a controller and two proxy
//! leaders.
//!
//! The leader only puts each write in a slot. For each slot it sends one
//! `Accept` to a proxy leader (they take turns, past one that is behind), and the
//! proxy leader sends the `Accept`s to the acceptors, folds their
//! `Accepted`s and tells every node that the slot is chosen. A proxy leader
//! votes on nothing and keeps nothing on disk: which one runs a slot cannot
//! change what the journal holds.
//!
//! Then the machine of one proxy leader is gone for good. The program starts
//! that proxy leader on another machine, and tells the running tasks where it is
//! with one call of `JournalConfig::move_helper`: no task restarts. A program
//! learns from its journal controller which one is silent (`Observer::decided`).
//!
//! The module `common` is the one of the example `journal`: disks and a
//! network in memory, a clock that the program moves, and a small executor.
//!
//! Run it with `cargo run -p paros-journal --example proxy_leaders`.

#[expect(
    dead_code,
    reason = "the module is shared with the example journal, which uses the rest of it"
)]
mod common;

use std::future::{Future, poll_fn};
use std::pin::pin;
use std::rc::Rc;

use paros_consensus::journal::{JournalId, Seq};
use paros_consensus::membership::MatchmakerId;
use paros_consensus::{NodeId, Value};
use paros_journal::config::{Address, JournalConfig, Place, Role};
use paros_journal::handle::{CallError, Handle};
use paros_journal::task::{Policy, run_proxy_leader};

use common::clock::VirtualClock;
use common::executor::Executor;
use common::machines::Machines;
use common::wire::Wire;

fn main() {
    let nodes = [1, 2, 3].map(|n| (NodeId(n), Address(format!("node-{n}"))));
    let matchmakers = [0, 1, 2].map(|m| (MatchmakerId(m), Address(format!("matchmaker-{m}"))));
    let proxies = [Address::from("proxy-0"), Address::from("proxy-1")];
    let config = JournalConfig::new(JournalId(9), nodes, matchmakers)
        .with_controllers([(NodeId(100), Address::from("controller"))])
        .with_proxy_leaders(proxies.clone());

    let moved = Address::from("proxy-0-on-another-machine");

    println!("== the tasks of the journal");
    let machines = Machines::new(config.clone());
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
        read_all(&handle, &["alpha", "bravo", "charlie"]).await;

        println!("== the machine of proxy-0 is gone: proxy-0 runs on another one");
        let gone = proxies[0].clone();
        machines.mailboxes.borrow_mut().down.insert(gone);
        // The second machine that has this place.
        let place = Place {
            generation: 2,
            address: moved.clone(),
        };
        // Every task and every handle got a clone of this configuration.
        assert!(config.move_helper(Role::ProxyLeader(0), place));
        let wire = Wire {
            me: moved.clone(),
            mailboxes: Rc::clone(&machines.mailboxes),
        };
        let mut next = pin!(run_proxy_leader(&config, 0, wire));
        let mut writes = pin!(async {
            for text in ["delta", "echo", "foxtrot"] {
                let seq = append(&handle, text).await;
                println!("   {text:?} at {}", seq.0);
            }
        });
        poll_fn(|context| {
            assert!(next.as_mut().poll(context).is_pending(), "it runs for ever");
            writes.as_mut().poll(context)
        })
        .await;
        let all = ["alpha", "bravo", "charlie", "delta", "echo", "foxtrot"];
        read_all(&handle, &all).await;
    });

    println!("== the proxy leaders ran Phase 2");
    let mailboxes = machines.mailboxes.borrow();
    for proxy in proxies.iter().chain([&moved]) {
        let sent = mailboxes.sent_by.get(proxy).copied().unwrap_or(0);
        println!("   {proxy} sent {sent} packets");
    }
    assert!(
        proxies
            .iter()
            .any(|proxy| mailboxes.sent_by.get(proxy).copied().unwrap_or(0) > 0),
        "a proxy leader sent the `Accept`s and the `Commit` of a slot"
    );
    assert!(
        mailboxes.sent_by.get(&moved).copied().unwrap_or(0) > 0,
        "the leader handed a slot to the new place"
    );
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
async fn read_all(handle: &Handle<Wire, VirtualClock>, expected: &[&str]) {
    println!("== read: from the first position");
    let page = handle.read(Seq(0), 10).await.expect("a read is served");
    let texts: Vec<String> = page
        .records
        .iter()
        .map(|record| String::from_utf8_lossy(record).into_owned())
        .collect();
    println!("   {texts:?}");
    assert_eq!(texts, expected);
}
