//! The four calls of a journal, through the trait that the libraries above
//! a journal use: a writer takes the journal, writes, a second writer takes
//! it over, and the first one can no longer write or truncate. Then the
//! second writer releases the journal, and anyone writes.
//!
//! The journal is a `MemJournal`, in memory; a program gives the handle of
//! paros-journal (or any other client) in its place. Run it with
//! `cargo run -p paros-journal-port --example calls`.

use std::future::Future;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use paros_consensus::Value;
use paros_consensus::journal::{LeaderUuid, Seq};
use paros_journal_port::mem::MemJournal;
use paros_journal_port::{CallError, Journal};

/// The calls of the program, generic over the journal.
async fn show(journal: &impl Journal) {
    let first = LeaderUuid(0x11);
    let second = LeaderUuid(0x22);

    // The first writer claims a new journal, and writes.
    let view = journal
        .set_leader(Some(first), None)
        .await
        .expect("a new journal takes a writer");
    let written = journal
        .write(
            first,
            view.next_seq,
            vec![Value::from(b"hello"), Value::from(b"world")],
        )
        .await
        .expect("the writer writes at the next position");
    assert_eq!((written.seq, written.count), (Seq(0), 2));
    println!(
        "the first writer wrote 2 records at position {}",
        written.seq.0
    );

    // A write sent again unchanged, after an answer that was lost, is a
    // duplicate: the journal took it once.
    let again = journal
        .write(
            first,
            Seq(0),
            vec![Value::from(b"hello"), Value::from(b"world")],
        )
        .await
        .expect("a retry is answered");
    assert!(again.duplicate);

    // A second writer takes over, by a compare-and-set on the first one.
    let view = journal
        .set_leader(Some(second), Some(first))
        .await
        .expect("the takeover wins");
    assert_eq!(view.leader, Some(second));

    // The deposed writer changes nothing.
    let late = journal
        .write(first, Seq(2), vec![Value::from(b"late")])
        .await;
    assert!(matches!(late, Err(CallError::Refused(_))));
    let trim = journal.truncate(first, Seq(2), Seq(2)).await;
    assert!(matches!(trim, Err(CallError::TruncateRefused(_))));
    println!("the deposed writer is refused");

    // The new writer lets the first record go; a read starts at the floor.
    let view = journal
        .truncate(second, Seq(1), view.next_seq)
        .await
        .expect("the writer truncates");
    let page = journal
        .read(view.first_seq, 10)
        .await
        .expect("a read at the floor");
    assert_eq!(page.records, vec![Value::from(b"world")]);
    println!(
        "after the truncate, the journal holds positions {}..{}",
        view.first_seq.0, view.next_seq.0
    );

    // The second writer releases the journal: now anyone writes, under the
    // unset uuid, at the next position.
    let view = journal
        .set_leader(None, Some(second))
        .await
        .expect("the writer releases the journal");
    assert_eq!(view.leader, None);
    for text in [b"one", b"two"] {
        let written = journal
            .write(LeaderUuid::UNSET, Seq(0), vec![Value::from(text)])
            .await
            .expect("anyone writes");
        println!("anyone wrote at position {}", written.seq.0);
    }
    let late = journal
        .write(second, Seq(4), vec![Value::from(b"late")])
        .await;
    assert!(matches!(late, Err(CallError::Refused(_))));
}

fn main() {
    let journal = MemJournal::new();
    // Every call of a MemJournal is ready at its first poll.
    match pin!(show(&journal)).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(()) => {}
        Poll::Pending => panic!("a call of a MemJournal is ready at its first poll"),
    }
}
