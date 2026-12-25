use std::future::Future;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use paros_consensus::Value;
use paros_consensus::journal::{LeaderUuid, Seq};

use super::{Limits, MemJournal};
use crate::{CallError, Journal};

/// Polls `future` once: every call of a `MemJournal` is ready at once.
fn now<T>(future: impl Future<Output = T>) -> T {
    match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(value) => value,
        Poll::Pending => panic!("a call of a MemJournal is ready at its first poll"),
    }
}

fn records(bytes: &[&[u8]]) -> Vec<Value> {
    bytes.iter().map(|b| Value::from(*b)).collect()
}

const A: LeaderUuid = LeaderUuid(1);
const B: LeaderUuid = LeaderUuid(2);

#[test]
fn a_write_goes_only_under_the_writer_at_the_next_position() {
    let journal = MemJournal::new();
    assert!(matches!(
        now(journal.write(A, Seq(0), records(&[b"x"]))),
        Err(CallError::Refused(_))
    ));
    now(journal.set_leader(Some(A), None)).unwrap();
    assert!(matches!(
        now(journal.write(A, Seq(1), records(&[b"x"]))),
        Err(CallError::Refused(_))
    ));
    let written = now(journal.write(A, Seq(0), records(&[b"x", b"y"]))).unwrap();
    assert_eq!(
        (written.seq, written.count, written.duplicate),
        (Seq(0), 2, false)
    );
    assert_eq!(journal.view().next_seq, Seq(2));
}

#[test]
fn a_write_sent_again_unchanged_is_a_duplicate_and_any_other_loses() {
    let journal = MemJournal::new();
    now(journal.set_leader(Some(A), None)).unwrap();
    now(journal.write(A, Seq(0), records(&[b"x"]))).unwrap();
    assert!(
        now(journal.write(A, Seq(0), records(&[b"x"])))
            .unwrap()
            .duplicate
    );
    assert!(matches!(
        now(journal.write(A, Seq(0), records(&[b"z"]))),
        Err(CallError::Refused(_))
    ));
    assert_eq!(journal.view().next_seq, Seq(1));
}

#[test]
fn a_deposed_writer_writes_and_truncates_nothing() {
    let journal = MemJournal::new();
    now(journal.set_leader(Some(A), None)).unwrap();
    assert!(matches!(
        now(journal.set_leader(Some(B), None)),
        Err(CallError::LeaderRefused(_))
    ));
    now(journal.set_leader(Some(B), Some(A))).unwrap();
    assert!(matches!(
        now(journal.write(A, Seq(0), records(&[b"x"]))),
        Err(CallError::Refused(_))
    ));
    assert!(matches!(
        now(journal.truncate(A, Seq(0), Seq(0))),
        Err(CallError::TruncateRefused(_))
    ));
    assert!(matches!(
        now(journal.set_leader(Some(B), Some(B))),
        Err(CallError::LeaderRefused(_))
    ));
}

#[test]
fn a_truncate_is_clamped_to_what_the_caller_saw_and_never_lowers() {
    let journal = MemJournal::new();
    now(journal.set_leader(Some(A), None)).unwrap();
    now(journal.write(A, Seq(0), records(&[b"a", b"b", b"c"]))).unwrap();
    assert_eq!(
        now(journal.truncate(A, Seq(9), Seq(2))).unwrap().first_seq,
        Seq(2)
    );
    assert_eq!(
        now(journal.truncate(A, Seq(1), Seq(3))).unwrap().first_seq,
        Seq(2)
    );
    assert!(matches!(
        now(journal.read(Seq(1), 10)),
        Err(CallError::Truncated(_))
    ));
    let page = now(journal.read(Seq(2), 10)).unwrap();
    assert_eq!(page.records, records(&[b"c"]));
    // A retry below the floor cannot be judged.
    assert!(matches!(
        now(journal.write(A, Seq(0), records(&[b"a"]))),
        Err(CallError::Truncated(_))
    ));
}

#[test]
fn a_page_holds_at_most_max_and_one_write_of_bytes() {
    let limits = Limits {
        write_records: 3,
        write_bytes: 4,
    };
    let journal = MemJournal::with_limits(limits);
    now(journal.set_leader(Some(A), None)).unwrap();
    now(journal.write(A, Seq(0), records(&[b"ab", b"cd"]))).unwrap();
    now(journal.write(A, Seq(2), records(&[b"e"]))).unwrap();
    assert_eq!(now(journal.read(Seq(0), 1)).unwrap().records.len(), 1);
    assert_eq!(now(journal.read(Seq(0), 9)).unwrap().records.len(), 2);
    assert_eq!(now(journal.read(Seq(2), 9)).unwrap().records.len(), 1);
    assert!(matches!(
        now(journal.write(A, Seq(3), records(&[b"abcde"]))),
        Err(CallError::TooLarge)
    ));
}

#[test]
fn anyone_writes_a_journal_that_nobody_leads() {
    let journal = MemJournal::new();
    let first = now(journal.write(LeaderUuid::UNSET, Seq(7), records(&[b"x"]))).unwrap();
    let second = now(journal.write(LeaderUuid::UNSET, Seq(0), records(&[b"x"]))).unwrap();
    assert_eq!((first.seq, second.seq), (Seq(0), Seq(1)));
    assert!(!second.duplicate);
    assert!(matches!(
        now(journal.write(A, Seq(2), records(&[b"x"]))),
        Err(CallError::Refused(_))
    ));
    assert!(matches!(
        now(journal.write(LeaderUuid::UNSET, Seq(2), Vec::new())),
        Err(CallError::Refused(_))
    ));
    assert_eq!(
        now(journal.truncate(LeaderUuid::UNSET, Seq(1), Seq(2)))
            .unwrap()
            .first_seq,
        Seq(1)
    );
}

#[test]
fn a_claim_shuts_out_the_others_until_the_release() {
    let journal = MemJournal::new();
    let open = |bytes: &'static [u8]| journal.write(LeaderUuid::UNSET, Seq(0), records(&[bytes]));
    now(open(b"open")).unwrap();
    assert_eq!(
        now(journal.set_leader(Some(A), None)).unwrap().next_seq,
        Seq(1)
    );
    assert!(matches!(now(open(b"open")), Err(CallError::Refused(_))));
    assert!(matches!(
        now(journal.truncate(LeaderUuid::UNSET, Seq(1), Seq(1))),
        Err(CallError::TruncateRefused(_))
    ));
    now(journal.write(A, Seq(1), records(&[b"a"]))).unwrap();
    assert!(matches!(
        now(journal.set_leader(None, Some(B))),
        Err(CallError::LeaderRefused(_))
    ));
    assert_eq!(now(journal.set_leader(None, Some(A))).unwrap().leader, None);
    // The position is judged before the fence.
    let again = now(journal.write(A, Seq(1), records(&[b"a"]))).unwrap();
    assert!(again.duplicate);
    assert!(matches!(
        now(journal.write(A, Seq(2), records(&[b"a"]))),
        Err(CallError::Refused(_))
    ));
    assert_eq!(now(open(b"open")).unwrap().seq, Seq(2));
}
