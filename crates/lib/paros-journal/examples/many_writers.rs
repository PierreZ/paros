//! A journal of many writers: three nodes, three matchmakers, a batcher,
//! an unbatcher and two handles that append at once.
//!
//! Nobody leads a new journal, so anyone writes it. Such a
//! write names no position: the journal gives it the next one, and the
//! answer names it. The log does not deduplicate, so a write that a caller
//! sends again in a new call can land two times. A caller that must not
//! write its records two times takes a ticket
//! ([`Handle::append_ticket`]): each wait on the ticket sends the same
//! request of the client table, and the journal runs it once, however many
//! times the caller waits. After `CallError::Unknown`, the caller waits on
//! the ticket again.
//!
//! Then one writer claims the journal with `set_leader`, and shuts the other
//! out until it releases the journal.
//!
//! The module `common` is the one of the example `journal`: disks and a
//! network in memory, a clock that the program moves, and a small executor.
//!
//! Run it with `cargo run -p paros-journal --example many_writers`.

#[expect(
    dead_code,
    reason = "the module is shared with the example journal, which uses the rest of it"
)]
mod common;

use paros_consensus::journal::{JournalId, LeaderUuid, Seq};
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
    let config = JournalConfig::new(JournalId(8), nodes, matchmakers)
        .with_controllers([(NodeId(100), Address::from("controller"))])
        .with_batchers([Address::from("batcher-0")], [Address::from("unbatcher-0")]);

    println!("== the tasks of the journal");
    let machines = Machines::new(config);
    let mut executor = Executor::default();
    let policy = Policy {
        max_age: 4,
        silent_windows: 2,
        install_ticks: 16,
    };
    machines.spawn(&mut executor, &[], policy);
    let first = machines.handle(&mut executor, "writer-a");
    let second = machines.handle(&mut executor, "writer-b");

    executor.run(&machines.clock, async {
        append_at_once(&first, &second).await;
        wait_twice(&first).await;
        read_all(&first).await;
        claim_and_release(&first, &second).await;
    });
}

/// Writes `text` with `handle` until the journal answers: a new call after
/// `Unknown` could land two times, so the call waits on its ticket again.
async fn append(handle: &Handle<Wire, VirtualClock>, text: &str) -> Seq {
    let ticket = handle
        .append_ticket(vec![Value::from(text.as_bytes().to_vec())])
        .expect("one small record fits a write");
    loop {
        match ticket.wait().await {
            Ok(written) => {
                assert_eq!((written.count, written.duplicate), (1, false));
                return written.seq;
            }
            Err(CallError::Unknown) => println!("   no answer for {text:?}: wait again"),
            Err(error) => panic!("a write of many writers is taken: {error:?}"),
        }
    }
}

/// Two writers append at once. Each answer names the position that the
/// journal gave the write.
async fn append_at_once(first: &Handle<Wire, VirtualClock>, second: &Handle<Wire, VirtualClock>) {
    println!("== two writers append at once");
    let (a, b) = futures_join(append(first, "alpha"), append(second, "bravo")).await;
    assert_ne!(a, b, "two writes take two positions");
    println!("   \"alpha\" at {}, \"bravo\" at {}", a.0, b.0);
}

/// One ticket, two waits: the second wait sends the same request again,
/// and gets the outcome of the first run. The record lands once.
async fn wait_twice(handle: &Handle<Wire, VirtualClock>) {
    println!("== a ticket waited on two times");
    let ticket = handle
        .append_ticket(vec![Value::from(b"charlie".to_vec())])
        .expect("one small record fits a write");
    let once = ticket.wait().await.expect("the journal takes the write");
    let again = ticket.wait().await.expect("the journal answers again");
    assert_eq!(once, again, "a request runs once: the same position");
    println!(
        "   \"charlie\" at {} both times: the journal ran it once",
        once.seq.0
    );
}

/// The first writer claims the journal: only it writes. It releases the
/// journal: the second writer writes again.
async fn claim_and_release(
    first: &Handle<Wire, VirtualClock>,
    second: &Handle<Wire, VirtualClock>,
) {
    println!("== one writer claims the journal, then releases it");
    let me = LeaderUuid(0xA);
    let view = first
        .set_leader(Some(me), None)
        .await
        .expect("nobody leads: the claim wins");
    let record = |text: &str| vec![Value::from(text.as_bytes().to_vec())];
    let shut = second.append(record("shut out")).await;
    assert!(
        matches!(shut, Err(CallError::Refused(view)) if view.leader == Some(me)),
        "a writer leads: {shut:?}"
    );
    let written = first
        .write(me, view.next_seq, record("delta"))
        .await
        .expect("the leader writes at the next position");
    first
        .set_leader(None, Some(me))
        .await
        .expect("the leader releases the journal");
    let echo = append(second, "echo").await;
    assert!(echo > written.seq);
    println!("   \"delta\" at {}, \"echo\" at {}", written.seq.0, echo.0);
}

/// The whole journal: each record once.
async fn read_all(handle: &Handle<Wire, VirtualClock>) {
    println!("== read: from the first position");
    let page = handle.read(Seq(0), 10).await.expect("a read is served");
    let mut texts: Vec<String> = page
        .records
        .iter()
        .map(|record| String::from_utf8_lossy(record).into_owned())
        .collect();
    assert_eq!(page.view.next_seq, Seq(3), "three writes, three records");
    println!("   {texts:?}");
    texts.sort();
    assert_eq!(texts, ["alpha", "bravo", "charlie"]);
}

/// Runs `left` and `right` at once on the executor of the example, and
/// gives both results.
async fn futures_join<A, B>(
    left: impl std::future::Future<Output = A>,
    right: impl std::future::Future<Output = B>,
) -> (A, B) {
    let mut left = std::pin::pin!(left);
    let mut right = std::pin::pin!(right);
    let (mut a, mut b) = (None, None);
    std::future::poll_fn(|cx| {
        if a.is_none()
            && let std::task::Poll::Ready(value) = left.as_mut().poll(cx)
        {
            a = Some(value);
        }
        if b.is_none()
            && let std::task::Poll::Ready(value) = right.as_mut().poll(cx)
        {
            b = Some(value);
        }
        if a.is_some() && b.is_some() {
            std::task::Poll::Ready(())
        } else {
            std::task::Poll::Pending
        }
    })
    .await;
    (a.expect("left ended"), b.expect("right ended"))
}
