use super::*;
use crate::journal::state::Outcome;
use crate::journal::{ClientId, Control, Entry, JournalId, LeaderUuid, Op, RequestId, Seq};
use crate::types::{Slot, Value};

fn journal(n: u64) -> JournalId {
    JournalId(n)
}

fn limits(max_records: usize, max_bytes: usize, flush_requests: usize) -> BatchLimits {
    BatchLimits {
        max_records,
        max_bytes,
        flush_requests,
    }
}

/// Request `id` of client 1: a multi-writer write of `n` records of two
/// bytes each.
fn write(id: u64, n: usize) -> Request {
    Request {
        client: ClientId(1),
        id: RequestId(id),
        reply_to: crate::journal::ClientAddress::default(),
        op: Op::Write(Entry {
            leader: LeaderUuid::UNSET,
            seq: Seq(0),
            records: (0..n)
                .map(|i| Value::from(vec![u8::try_from(i).unwrap(); 2]))
                .collect(),
        }),
    }
}

/// Request `id` of client 1: a control command, which carries no record.
fn control(id: u64) -> Request {
    Request {
        client: ClientId(1),
        id: RequestId(id),
        reply_to: crate::journal::ClientAddress::default(),
        op: Op::Control(Control::Truncate {
            leader: LeaderUuid::UNSET,
            up_to: Seq(0),
            seen: Seq(0),
        }),
    }
}

/// The ids of a batch's requests.
fn ids(batch: &Batch) -> Vec<u64> {
    batch.requests.iter().map(|request| request.id.0).collect()
}

#[test]
fn requests_wait_in_their_lane_until_a_tick() {
    let mut b = Batcher::new(limits(16, 1024, 16));
    assert!(
        b.push(journal(1), write(1, 2)).is_empty(),
        "a request under the limits waits in its lane"
    );
    assert!(
        b.push(journal(1), control(2)).is_empty(),
        "a control command joins the lane of the writes"
    );
    assert!(
        b.push(journal(2), write(3, 1)).is_empty(),
        "a request for another journal opens its own lane"
    );
    assert_eq!(b.pending(), 3);
    let out = b.tick();
    assert_eq!(out.len(), 2, "one batch per journal, never mixed");
    assert_eq!(out[0].journal, journal(1));
    assert_eq!(ids(&out[0]), vec![1, 2]);
    assert_eq!(out[0].records(), 2);
    assert_eq!(out[0].bytes(), 4);
    assert_eq!(ids(&out[1]), vec![3]);
    assert_eq!(b.pending(), 0);
    assert!(b.tick().is_empty(), "a tick on empty lanes sends nothing");
}

#[test]
fn a_full_lane_flushes_and_the_limits_hold() {
    let mut b = Batcher::new(limits(16, 1024, 2));
    assert_eq!(b.push(journal(1), write(1, 1)), []);
    let out = b.push(journal(1), write(2, 1));
    assert_eq!(out.len(), 1, "the flush bound is reached");
    assert_eq!(ids(&out[0]), vec![1, 2]);
    assert_eq!(b.pending(), 0);
    // Past the record limit: the lane goes first, the request starts a new
    // one.
    let mut b = Batcher::new(limits(4, 1024, 16));
    assert_eq!(b.push(journal(1), write(1, 3)), []);
    let out = b.push(journal(1), write(2, 2));
    assert_eq!(out.len(), 1);
    assert_eq!(ids(&out[0]), vec![1]);
    assert_eq!(b.pending(), 1);
    // Past the byte limit likewise: one byte waiting and four more pass a
    // limit of four.
    let mut b = Batcher::new(limits(16, 4, 16));
    assert_eq!(b.push(journal(1), write(1, 1)), []);
    let out = b.push(journal(1), write(2, 2));
    assert_eq!(ids(&out[0]), vec![1], "the waiting lane goes first");
    assert_eq!(b.pending(), 1, "the new request starts a lane of its own");
}

#[test]
fn an_oversized_request_goes_alone_after_its_lane() {
    let mut b = Batcher::new(limits(4, 1024, 4));
    assert_eq!(b.push(journal(1), write(1, 1)), []);
    let out = b.push(journal(1), write(2, 5));
    assert_eq!(out.len(), 2);
    assert_eq!(ids(&out[0]), vec![1]);
    assert_eq!(ids(&out[1]), vec![2]);
    let out = b.push(journal(1), write(3, 5));
    assert_eq!(out.len(), 1, "an empty lane sends only the lone request");
    assert_eq!(b.pending(), 0);
    // An empty write is judged alone at apply, so it batches like any other.
    assert_eq!(b.push(journal(1), write(4, 0)), []);
    assert_eq!(b.pending(), 1);
}

#[test]
fn lowered_limits_only_go_down() {
    let mut b = Batcher::new(limits(8, 100, 6));
    b.lower_limits(4, 1000);
    assert_eq!(b.limits(), limits(4, 100, 6));
    b.lower_limits(0, 0);
    assert_eq!(b.limits(), limits(1, 1, 6));
}

/// A batch a non-leader refused is held, and goes to the next leader once,
/// in the order it was refused (frankenpaxos's re-send).
#[test]
fn a_refused_batch_goes_to_the_next_leader() {
    let mut b = Batcher::new(limits(16, 1024, 1));
    let first = b.push(journal(1), write(1, 1)).remove(0);
    let second = b.push(journal(2), write(2, 1)).remove(0);
    assert!(b.leader_changed().is_empty(), "nothing held yet");
    b.not_leader(first.clone());
    b.not_leader(second.clone());
    assert_eq!(b.held(), 2);
    assert_eq!(b.leader_changed(), vec![first, second]);
    assert_eq!(b.held(), 0);
    assert!(b.leader_changed().is_empty(), "a held batch goes out once");
}

/// Every bound of `BatchLimits` is checked on its own.
#[test]
fn each_batch_limit_is_checked() {
    assert!(limits(4, 8, 4).valid());
    assert!(limits(4, 8, 9).valid(), "a flush bound counts requests");
    assert!(!limits(0, 8, 1).valid(), "no record");
    assert!(!limits(4, 0, 1).valid(), "no byte");
    assert!(!limits(4, 8, 0).valid(), "no flush");
}

fn reply(client: u64, slot: u64) -> Reply {
    Reply {
        client: ClientId(client),
        id: RequestId(1),
        reply_to: crate::journal::ClientAddress::default(),
        slot: Slot(slot),
        outcome: Outcome::Stale,
    }
}

#[test]
fn an_unbatcher_answers_each_client_in_order() {
    let batch = ResultBatch {
        unbatcher: None,
        slot: Slot(4),
        replies: vec![reply(2, 4), reply(1, 4)],
    };
    let out = Unbatcher::scatter(batch);
    let clients: Vec<u64> = out.iter().map(|r| r.client.0).collect();
    assert_eq!(clients, vec![2, 1]);
}

#[test]
#[should_panic(expected = "a reply names its client")]
fn an_unbatcher_refuses_a_reply_of_no_client() {
    let _ = Unbatcher::scatter(ResultBatch {
        unbatcher: None,
        slot: Slot(4),
        replies: vec![reply(0, 4)],
    });
}

#[test]
#[should_panic(expected = "a reply names its batch's slot")]
fn an_unbatcher_refuses_a_reply_of_another_slot() {
    let _ = Unbatcher::scatter(ResultBatch {
        unbatcher: None,
        slot: Slot(4),
        replies: vec![reply(1, 5)],
    });
}
