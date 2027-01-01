//! The judges on hand-written histories.
//!
//! A history is the event stream of a run, written by hand: calls, answers,
//! the [`Event::AppendBlock`] of each acknowledged block, the promises and
//! votes of the acceptors, and the quiet tail. The correct history must
//! leave every judge green. Each other test plants one break in it, and the
//! judge of that rule must turn red at the event of the break. A judge that
//! cannot refuse a broken history judges nothing.

use std::collections::BTreeMap;
use std::time::Duration;

use journal_sim::end::journals::Stream;
use journal_sim::end::{During, Open};
use journal_sim::event::store::NodeWrite;
use journal_sim::event::{
    AcceptorId, Ballot, CallId, ClientId, DamagedRecord, Event, HelperRef, JournalRef, LeadReport,
    MatchmakerRef, MatchmakerReport, NodeReport, Registry, Stamped, VoteRecord,
};
use journal_sim::judge::released::Released;
use journal_sim::judge::settle::{STEADY_WINDOWS, Settle};
use journal_sim::judge::taken_out::TakenOut;
use journal_sim::judge::{self, Verdict};
use journal_sim::operation::{
    Answer, Block, Change, ChangeAnswer, ConfigTag, Digest, LeaderUuid, Operation, Seq, View,
    Writers,
};
use journal_sim::topology::TaskId;
use journal_sim::workload::gate::Gate;
use journal_sim::writes::WriteLimits;
use moonpool_sim::StateHandle;

const L1: LeaderUuid = LeaderUuid(11);
const L2: LeaderUuid = LeaderUuid(22);
const WRITER: ClientId = ClientId(0);
const OTHER: ClientId = ClientId(1);
const READER: ClientId = ClientId(u32::MAX);

/// A history, written one event at a time.
#[derive(Default)]
struct History {
    events: Vec<Stamped>,
    calls: u64,
}

impl History {
    /// Adds `event`, and returns its place in the stream.
    fn push(&mut self, event: Event) -> u64 {
        let seq = self.events.len() as u64;
        self.events.push(Stamped {
            seq,
            time_ms: seq,
            event,
        });
        seq
    }

    /// Sends `op` from `client` and answers it with `answer`. A write that
    /// is acknowledged records the chain after each of its blocks, as the
    /// workload does. Returns the place of the answer.
    fn call(&mut self, client: ClientId, op: Operation, answer: Answer) -> u64 {
        let call = self.send(client, op.clone());
        self.answer(client, call, op, answer)
    }

    /// Sends `op` from `client`, with no answer yet.
    fn send(&mut self, client: ClientId, op: Operation) -> CallId {
        let call = CallId(self.calls);
        self.calls += 1;
        self.push(Event::Call { client, call, op });
        call
    }

    /// `WRITER` sends `blocks` under `L1`, and no answer ever comes: the judge
    /// learns their places only from the reads.
    fn send_unanswered(&mut self, blocks: &[Block]) {
        let write = Operation::Write {
            leader: L1,
            seq: Seq(0),
            blocks: blocks.to_vec(),
        };
        self.send(WRITER, write);
    }

    /// Answers `call` (that sent `op`) with `answer`.
    fn answer(&mut self, client: ClientId, call: CallId, op: Operation, answer: Answer) -> u64 {
        let acked = match (op, &answer) {
            (
                Operation::Write { blocks, .. },
                Answer::Written { seq, .. } | Answer::Duplicate { seq, .. },
            ) => Some((*seq, blocks)),
            _ => None,
        };
        let at = self.push(Event::Answer {
            client,
            call,
            answer,
        });
        if let Some((seq, blocks)) = acked {
            for (n, block) in (1u64..)
                .zip(blocks)
                .map(|(i, block)| (seq.0.saturating_add(i), block))
            {
                self.push(Event::AppendBlock {
                    client,
                    n,
                    h: block.digest(),
                });
            }
        }
        at
    }

    fn verdict(&self, name: &str) -> Verdict {
        judge::judge(judge::all(), &self.events)
            .into_iter()
            .find(|(judge, _)| *judge == name)
            .map(|(_, verdict)| verdict)
            .expect("every judge has a verdict")
    }

    /// Every judge is green.
    fn assert_green(&self) {
        for (name, verdict) in judge::judge(judge::all(), &self.events) {
            assert_eq!(verdict, Verdict::Green, "judge {name}");
        }
    }

    /// The judge `name` is red at the event `at`, for the rule whose
    /// message holds `rule`.
    fn assert_red(&self, name: &str, at: u64, rule: &str) {
        match self.verdict(name) {
            Verdict::Red { at: got, why } => {
                assert_eq!(got, at, "judge {name} is red at the wrong event: {why}");
                assert!(
                    why.contains(rule),
                    "judge {name} is red for another rule: {why}"
                );
            }
            Verdict::Green => panic!("judge {name} did not see the break"),
        }
        self.assert_red_beside_a_correct_journal(name, at, rule);
    }

    /// In a run with two journals, this history as either one of them and
    /// the correct history as the other: the judge `name` is red for this
    /// journal, at `at` and for `rule`, and no judge is red for the correct
    /// one.
    fn assert_red_beside_a_correct_journal(&self, name: &str, at: u64, rule: &str) {
        for (broken, whole) in [(2, 1), (1, 2)] {
            let reds = judge::reds_of_run(&BTreeMap::from([
                (JournalRef(whole), correct().events),
                (JournalRef(broken), self.events.clone()),
            ]));
            let red = format!("journal {broken}: judge {name}: red at event {at}: ");
            assert!(
                reds.iter()
                    .any(|line| line.starts_with(&red) && line.contains(rule)),
                "judge {name} did not see the break in journal {broken}: {reds:?}"
            );
            assert!(
                reds.iter()
                    .all(|line| line.starts_with(&format!("journal {broken}: "))),
                "a judge is red for the correct journal {whole}: {reds:?}"
            );
        }
    }
}

/// Three blocks of one chain, from the empty chain.
fn chain() -> [Block; 3] {
    let b1 = Block {
        n: 1,
        prev: Digest::EMPTY,
        nonce: 1,
        pad: 0,
    };
    let b2 = Block {
        n: 2,
        prev: b1.digest(),
        nonce: 2,
        pad: 0,
    };
    let b3 = Block {
        n: 3,
        prev: b2.digest(),
        nonce: 3,
        pad: 0,
    };
    [b1, b2, b3]
}

fn view(leader: LeaderUuid, next: u64, first: u64) -> View {
    View {
        leader: Some(leader),
        next_seq: Seq(next),
        first_seq: Seq(first),
    }
}

/// The start of every history: `L1` becomes the leader and writes the
/// three blocks, acknowledged. An acceptor promises and votes, and sends
/// each once it is durable.
fn start() -> (History, [Block; 3]) {
    start_in(History::default())
}

/// [`start`], in a run with the write limits `limits`.
fn start_under(limits: WriteLimits) -> (History, [Block; 3]) {
    let mut h = History::default();
    h.push(Event::Limits(limits));
    start_in(h)
}

/// [`start`], after the events of `h`.
fn start_in(mut h: History) -> (History, [Block; 3]) {
    let [b1, b2, b3] = chain();
    h.push(Event::Boot {
        acceptor: AcceptorId(1),
        promise: Ballot::default(),
        votes: vec![],
        damaged: vec![],
    });
    h.call(
        WRITER,
        Operation::SetLeader {
            new: Some(L1),
            old: None,
        },
        Answer::Leader(view(L1, 0, 0)),
    );
    h.push(Event::Promise {
        acceptor: AcceptorId(1),
        ballot: Ballot {
            round: 1,
            node: 1,
            step: 0,
        },
    });
    h.push(Event::PromiseSent {
        acceptor: AcceptorId(1),
        ballot: Ballot {
            round: 1,
            node: 1,
            step: 0,
        },
    });
    h.push(Event::Vote {
        acceptor: AcceptorId(1),
        slot: 0,
        ballot: Ballot {
            round: 1,
            node: 1,
            step: 0,
        },
        value: 7,
    });
    h.push(Event::VoteSent {
        acceptor: AcceptorId(1),
        slot: 0,
        ballot: Ballot {
            round: 1,
            node: 1,
            step: 0,
        },
        value: 7,
    });
    h.call(
        WRITER,
        Operation::Write {
            leader: L1,
            seq: Seq(0),
            blocks: vec![b1, b2],
        },
        Answer::Written {
            seq: Seq(0),
            count: 2,
        },
    );
    h.call(
        WRITER,
        Operation::Write {
            leader: L1,
            seq: Seq(2),
            blocks: vec![b3],
        },
        Answer::Written {
            seq: Seq(2),
            count: 1,
        },
    );
    (h, [b1, b2, b3])
}

/// The quiet tail: the reader reads the whole journal from `from`.
fn tail(h: &mut History, from: u64, blocks: Vec<Block>, view: View) -> u64 {
    h.push(Event::Quiet);
    h.call(
        READER,
        Operation::Read {
            from: Seq(from),
            max: 64,
        },
        Answer::Records {
            from: Seq(from),
            blocks,
            view,
        },
    )
}

/// The correct history: a read, a change of leader, a truncate, and the
/// last reads.
fn correct() -> History {
    let (mut h, [b1, b2, b3]) = start();
    h.call(
        OTHER,
        Operation::Read {
            from: Seq(0),
            max: 16,
        },
        Answer::Records {
            from: Seq(0),
            blocks: vec![b1, b2, b3],
            view: view(L1, 3, 0),
        },
    );
    h.call(
        OTHER,
        Operation::SetLeader {
            new: Some(L2),
            old: Some(L1),
        },
        Answer::Leader(view(L2, 3, 0)),
    );
    h.call(
        OTHER,
        Operation::Truncate {
            leader: L2,
            up_to: Seq(1),
            seen: Seq(3),
        },
        Answer::Trimmed(view(L2, 3, 1)),
    );
    tail(&mut h, 1, vec![b2, b3], view(L2, 3, 1));
    h
}

#[test]
fn a_correct_history_is_green() {
    correct().assert_green();
}

/// Two journals write the same positions, and their calls and acceptors
/// have the same ids. Each stream alone is correct; one stream with the
/// events of both is not a history of one journal, and its judges are red.
#[test]
fn two_journals_are_judged_alone() {
    let (one, two) = (correct().events, correct().events);
    let run = BTreeMap::from([(JournalRef(1), one.clone()), (JournalRef(2), two.clone())]);
    assert_eq!(judge::reds_of_run(&run), Vec::<String>::new());
    let mut mixed = History::default();
    for stamped in one.into_iter().chain(two) {
        mixed.push(stamped.event);
    }
    assert!(
        !judge::reds(&mixed.events).is_empty(),
        "one set of judges took the events of two journals as one history"
    );
}

/// Each journal of a run has a stream of its own, the same one for every
/// process, and the run knows every journal that has one.
#[test]
fn each_journal_has_a_registry_of_its_own() {
    let state = StateHandle::new();
    let (one, two) = (JournalRef(1), JournalRef(2));
    Registry::of(&state, one).record(1, Event::Poll);
    Registry::of(&state, two).record(2, Event::Quiet);
    Registry::of(&state, two).record(3, Event::Poll);
    assert_eq!(Registry::of(&state, one).len(), 1);
    assert_eq!(Registry::of(&state, two).len(), 2);
    assert!(!Registry::of(&state, one).quiet() && Registry::of(&state, two).quiet());
    assert_eq!(
        Registry::all(&state).into_keys().collect::<Vec<_>>(),
        [one, two]
    );
}

/// Two programs in one run both say that the faults stopped. A task reports
/// once after that: one that reports between the two still reported.
#[test]
fn the_faults_of_a_run_stop_once() {
    let state = StateHandle::new();
    let one = Registry::of(&state, JournalRef(1));
    one.record(1, Event::Poll);
    Registry::faults_stopped(&state, 2);
    one.record(2, Event::Poll);
    let two = Registry::of(&state, JournalRef(2));
    let three = Registry::of(&state, JournalRef(3));
    three.record(2, Event::Gap { learned_late_ms: 0 });
    Registry::faults_stopped(&state, 2);
    let events = |registry: &Registry| {
        let stamped = registry.since(0);
        stamped.into_iter().map(|one| one.event).collect::<Vec<_>>()
    };
    assert_eq!(events(&one), [Event::Poll, Event::Quiet, Event::Poll]);
    assert_eq!(
        events(&two),
        [Event::Quiet],
        "a journal that is new at the second call hears it"
    );
    assert_eq!(
        events(&three),
        [Event::Gap { learned_late_ms: 0 }, Event::Quiet],
        "a quiet gap is not the end"
    );
}

#[test]
fn a_hole_breaks_the_chain() {
    let [b1, _, b3] = chain();
    let mut h = History::default();
    h.call(
        WRITER,
        Operation::SetLeader {
            new: Some(L1),
            old: None,
        },
        Answer::Leader(view(L1, 0, 0)),
    );
    h.send_unanswered(&[b1, b3]);
    // The writes are never answered: the judge knows the blocks only from
    // the read, and the block at 1 carries N = 3.
    let at = tail(&mut h, 0, vec![b1, b3], view(L1, 2, 0));
    h.assert_red("chain", at, "carries N");
}

#[test]
fn a_swap_breaks_the_chain() {
    let [b1, b2, _] = chain();
    let mut h = History::default();
    h.call(
        WRITER,
        Operation::SetLeader {
            new: Some(L1),
            old: None,
        },
        Answer::Leader(view(L1, 0, 0)),
    );
    let at = tail(&mut h, 0, vec![b2, b1], view(L1, 2, 0));
    h.assert_red("chain", at, "carries N");
}

#[test]
fn a_second_block_at_one_position_breaks_the_chain() {
    let (mut h, [b1, b2, b3]) = start();
    let other = Block {
        n: 3,
        prev: b2.digest(),
        nonce: 99,
        pad: 0,
    };
    assert_ne!(other, b3);
    let at = tail(&mut h, 0, vec![b1, b2, other], view(L1, 3, 0));
    h.assert_red("chain", at, "holds block");
}

#[test]
fn a_lost_acknowledged_block_breaks_the_chain() {
    let (mut h, [b1, b2, _]) = start();
    // The journal forgot block 3 after it acknowledged it.
    let at = tail(&mut h, 0, vec![b1, b2], view(L1, 2, 0));
    h.assert_red("chain", at, "ends before it");
}

#[test]
fn an_acknowledged_block_missing_from_the_last_reads_breaks_the_chain() {
    let (mut h, [b1, b2, _]) = start();
    h.push(Event::Quiet);
    // The last read stops before block 3 with no reason, and the reader
    // never reads further.
    h.call(
        READER,
        Operation::Read {
            from: Seq(0),
            max: 2,
        },
        Answer::Records {
            from: Seq(0),
            blocks: vec![b1, b2],
            view: view(L1, 3, 0),
        },
    );
    h.assert_red("chain", u64::MAX, "missing from the last reads");
}

#[test]
fn a_second_digest_for_one_block_breaks_the_chain() {
    let (mut h, [_, _, b3]) = start();
    let at = h.push(Event::AppendBlock {
        client: OTHER,
        n: 3,
        h: Digest(b3.digest().0 ^ 1),
    });
    h.assert_red("chain", at, "acknowledged twice");
}

#[test]
fn a_read_block_with_another_digest_than_the_acknowledged_one_breaks_the_chain() {
    let [b1, b2, b3] = chain();
    let mut h = History::default();
    h.call(
        WRITER,
        Operation::SetLeader {
            new: Some(L1),
            old: None,
        },
        Answer::Leader(view(L1, 0, 0)),
    );
    // The write of block 3 is answered Unknown, a read returns the chain,
    // and then a writer records another digest for block 3.
    h.call(
        WRITER,
        Operation::Write {
            leader: L1,
            seq: Seq(0),
            blocks: vec![b1, b2, b3],
        },
        Answer::Unknown,
    );
    h.call(
        OTHER,
        Operation::Read {
            from: Seq(0),
            max: 16,
        },
        Answer::Records {
            from: Seq(0),
            blocks: vec![b1, b2, b3],
            view: view(L1, 3, 0),
        },
    );
    let at = h.push(Event::AppendBlock {
        client: WRITER,
        n: 3,
        h: Digest(b3.digest().0 ^ 1),
    });
    h.assert_red("chain", at, "was acknowledged with H");
}

#[test]
fn a_swap_inside_the_chain_breaks_the_chain() {
    let [b1, b2, b3] = chain();
    let b4 = Block {
        n: 4,
        prev: b3.digest(),
        nonce: 4,
        pad: 0,
    };
    let mut h = History::default();
    h.call(
        WRITER,
        Operation::SetLeader {
            new: Some(L1),
            old: None,
        },
        Answer::Leader(view(L1, 0, 0)),
    );
    h.send_unanswered(&[b1, b2, b3, b4]);
    let at = tail(&mut h, 0, vec![b1, b2, b4, b3], view(L1, 4, 0));
    h.assert_red("chain", at, "carries N");
}

#[test]
fn a_block_that_the_next_block_does_not_link_to_breaks_the_chain() {
    let [b1, b2, b3] = chain();
    let other = Block {
        n: 2,
        prev: b1.digest(),
        nonce: 77,
        pad: 0,
    };
    let mut h = History::default();
    h.call(
        WRITER,
        Operation::SetLeader {
            new: Some(L1),
            old: None,
        },
        Answer::Leader(view(L1, 0, 0)),
    );
    h.send_unanswered(&[b1, other, b3]);
    // The block at 2 is known first; then a read names at 1 a block that
    // links to the chain before it, but block 3 does not link to it.
    h.call(
        OTHER,
        Operation::Read {
            from: Seq(2),
            max: 1,
        },
        Answer::Records {
            from: Seq(2),
            blocks: vec![b3],
            view: view(L1, 3, 0),
        },
    );
    assert_ne!(other, b2);
    let at = tail(&mut h, 0, vec![b1, other, b3], view(L1, 3, 0));
    h.assert_red("chain", at, "a hole, a swap");
}

#[test]
fn a_truncated_answer_above_first_seq_breaks_the_chain() {
    let (mut h, _) = start();
    let at = h.call(
        OTHER,
        Operation::Read {
            from: Seq(1),
            max: 4,
        },
        Answer::Truncated(view(L1, 3, 0)),
    );
    h.assert_red("chain", at, "not below first_seq");
}

#[test]
fn a_refusal_with_the_view_of_a_task_behind_is_green() {
    let (mut h, [_, b2, b3]) = start();
    // A task that is behind refuses a write with its own old view: a
    // refusal is not a read, so the chain judge does not hold it to the
    // blocks acknowledged before.
    h.call(
        OTHER,
        Operation::Write {
            leader: L1,
            seq: Seq(3),
            blocks: vec![Block {
                n: 4,
                prev: b3.digest(),
                nonce: 5,
                pad: 0,
            }],
        },
        Answer::Refused(view(L1, 1, 0)),
    );
    h.call(
        OTHER,
        Operation::SetLeader {
            new: Some(L2),
            old: Some(L1),
        },
        Answer::Leader(view(L2, 3, 0)),
    );
    h.call(
        OTHER,
        Operation::Truncate {
            leader: L2,
            up_to: Seq(1),
            seen: Seq(3),
        },
        Answer::Trimmed(view(L2, 3, 1)),
    );
    tail(&mut h, 1, vec![b2, b3], view(L2, 3, 1));
    h.assert_green();
}

#[test]
fn a_first_seq_with_no_truncate_breaks_the_chain() {
    let (mut h, [_, b2, b3]) = start();
    let at = tail(&mut h, 1, vec![b2, b3], view(L1, 3, 1));
    h.assert_red("chain", at, "no truncate");
}

#[test]
fn a_short_read_breaks_the_chain() {
    let (mut h, [b1, b2, _]) = start();
    let at = h.call(
        OTHER,
        Operation::Read {
            from: Seq(0),
            max: 16,
        },
        Answer::Records {
            from: Seq(0),
            blocks: vec![b1, b2],
            view: view(L1, 3, 0),
        },
    );
    h.assert_red("chain", at, "min(max, next_seq - from, page)");
}

/// Limits of two blocks a write: every write of [`start`] fits them.
const TWO: WriteLimits = WriteLimits {
    records: 2,
    bytes: 1000,
    block: Block::SIZE as u64,
};

#[test]
fn a_read_stops_at_a_page_of_the_write_limits() {
    let (mut h, [b1, b2, b3]) = start_under(TWO);
    h.call(
        OTHER,
        Operation::Read {
            from: Seq(0),
            max: 16,
        },
        Answer::Records {
            from: Seq(0),
            blocks: vec![b1, b2],
            view: view(L1, 3, 0),
        },
    );
    tail_in_pages(&mut h, [b1, b2, b3]);
    h.assert_green();
}

#[test]
fn a_read_short_of_its_page_breaks_the_chain() {
    let (mut h, [b1, _, _]) = start_under(TWO);
    let at = h.call(
        OTHER,
        Operation::Read {
            from: Seq(0),
            max: 16,
        },
        Answer::Records {
            from: Seq(0),
            blocks: vec![b1],
            view: view(L1, 3, 0),
        },
    );
    h.assert_red("chain", at, "min(max, next_seq - from, page)");
}

/// The last reads of a run under [`TWO`]: two pages.
fn tail_in_pages(h: &mut History, [b1, b2, b3]: [Block; 3]) {
    tail(h, 0, vec![b1, b2], view(L1, 3, 0));
    h.call(
        READER,
        Operation::Read {
            from: Seq(2),
            max: 64,
        },
        Answer::Records {
            from: Seq(2),
            blocks: vec![b3],
            view: view(L1, 3, 0),
        },
    );
}

/// Three blocks after the chain of [`start`]: one more than [`TWO`] takes.
fn three_more(b3: Block) -> Vec<Block> {
    let mut prev = b3.digest();
    (4..7)
        .map(|n| {
            let block = Block {
                n,
                prev,
                nonce: n,
                pad: 0,
            };
            prev = block.digest();
            block
        })
        .collect()
}

#[test]
fn a_write_above_the_limits_is_refused_as_too_large() {
    let (mut h, [b1, b2, b3]) = start_under(TWO);
    h.call(
        WRITER,
        Operation::Write {
            leader: L1,
            seq: Seq(3),
            blocks: three_more(b3),
        },
        Answer::TooLarge,
    );
    tail_in_pages(&mut h, [b1, b2, b3]);
    h.assert_green();
}

#[test]
fn a_write_above_the_limits_that_is_taken_breaks_the_chain() {
    let (mut h, [_, _, b3]) = start_under(TWO);
    let at = h.call(
        WRITER,
        Operation::Write {
            leader: L1,
            seq: Seq(3),
            blocks: three_more(b3),
        },
        Answer::Written {
            seq: Seq(3),
            count: 3,
        },
    );
    h.assert_red("chain", at, "too large exactly when it passes the limits");
}

#[test]
fn a_write_inside_the_limits_refused_as_too_large_breaks_the_chain() {
    let (mut h, [_, _, b3]) = start_under(TWO);
    let mut two = three_more(b3);
    two.pop();
    let at = h.call(
        WRITER,
        Operation::Write {
            leader: L1,
            seq: Seq(3),
            blocks: two,
        },
        Answer::TooLarge,
    );
    h.assert_red("chain", at, "too large exactly when it passes the limits");
}

#[test]
fn a_write_above_the_limits_with_no_answer_breaks_the_chain() {
    let (mut h, [_, _, b3]) = start_under(TWO);
    let at = h.call(
        WRITER,
        Operation::Write {
            leader: L1,
            seq: Seq(3),
            blocks: three_more(b3),
        },
        Answer::Unknown,
    );
    h.assert_red("chain", at, "too large exactly when it passes the limits");
}

#[test]
fn a_padded_block_reads_back_whole_and_a_changed_byte_shows() {
    let block = Block {
        n: 1,
        prev: Digest::EMPTY,
        nonce: 9,
        pad: 100,
    };
    let mut bytes = block.to_bytes();
    assert_eq!(bytes.len(), block.record_len());
    assert_eq!(Block::from_bytes(&bytes), Some(block));
    bytes[Block::SIZE + 50] ^= 1;
    assert_eq!(Block::from_bytes(&bytes), None, "a changed byte of padding");
    bytes.pop();
    assert_ne!(
        Block::from_bytes(&block.to_bytes()[..block.record_len() - 1]).map(Block::digest),
        Some(block.digest()),
        "a shorter record is another block"
    );
}

#[test]
fn a_stale_read_is_red() {
    let (mut h, [b1, b2, _]) = start();
    // The read is sent after block 3 was acknowledged, and sees a journal
    // of two blocks.
    let at = h.call(
        OTHER,
        Operation::Read {
            from: Seq(0),
            max: 16,
        },
        Answer::Records {
            from: Seq(0),
            blocks: vec![b1, b2],
            view: view(L1, 2, 0),
        },
    );
    h.assert_red("fresh reads", at, "sees the journal end at");
}

#[test]
fn a_deposed_leader_that_writes_is_red() {
    let (mut h, [_, _, b3]) = start();
    h.call(
        OTHER,
        Operation::SetLeader {
            new: Some(L2),
            old: Some(L1),
        },
        Answer::Leader(view(L2, 3, 0)),
    );
    let at = h.call(
        WRITER,
        Operation::Write {
            leader: L1,
            seq: Seq(3),
            blocks: vec![Block {
                n: 4,
                prev: b3.digest(),
                nonce: 4,
                pad: 0,
            }],
        },
        Answer::Written {
            seq: Seq(3),
            count: 1,
        },
    );
    h.assert_red("fence", at, "was replaced");
}

#[test]
fn a_promise_lost_at_boot_is_red() {
    let (mut h, _) = start();
    let at = h.push(Event::Boot {
        acceptor: AcceptorId(1),
        promise: Ballot::default(),
        votes: vec![],
        damaged: vec![],
    });
    h.assert_red("votes", at, "after it promised");
}

/// The start, then a second acceptor that votes value 8 at slot 1 under
/// ballot (1, 1), and the first acceptor that promises ballot (2, 1).
fn peer_voted_start() -> History {
    let (mut h, _) = start();
    h.push(Event::Boot {
        acceptor: AcceptorId(2),
        promise: Ballot::default(),
        votes: vec![],
        damaged: vec![],
    });
    h.push(Event::Promise {
        acceptor: AcceptorId(2),
        ballot: Ballot {
            round: 1,
            node: 1,
            step: 0,
        },
    });
    h.push(Event::Vote {
        acceptor: AcceptorId(2),
        slot: 1,
        ballot: Ballot {
            round: 1,
            node: 1,
            step: 0,
        },
        value: 8,
    });
    h.push(Event::Promise {
        acceptor: AcceptorId(1),
        ballot: Ballot {
            round: 2,
            node: 1,
            step: 0,
        },
    });
    h
}

#[test]
fn a_wiped_acceptor_that_boots_again_under_its_id_is_red() {
    let (mut h, _) = start();
    h.push(Event::Promise {
        acceptor: AcceptorId(1),
        ballot: Ballot {
            round: 2,
            node: 1,
            step: 0,
        },
    });
    h.push(Event::Wiped {
        acceptor: AcceptorId(1),
    });
    // Another acceptor goes on: only the wiped id is held.
    h.push(Event::Promise {
        acceptor: AcceptorId(2),
        ballot: Ballot {
            round: 3,
            node: 2,
            step: 0,
        },
    });
    assert_eq!(h.verdict("votes"), Verdict::Green);
    // The wiped disk was formatted again under the old id: its promise is
    // back at zero, but the rule names the id itself.
    let at = h.push(Event::Boot {
        acceptor: AcceptorId(1),
        promise: Ballot {
            round: 0,
            node: 0,
            step: 0,
        },
        votes: Vec::new(),
        damaged: vec![],
    });
    h.assert_red(
        "votes",
        at,
        "came back under its id after its disk was wiped",
    );
}

#[test]
fn a_vote_below_the_promise_is_red() {
    let (mut h, _) = start();
    h.push(Event::Promise {
        acceptor: AcceptorId(1),
        ballot: Ballot {
            round: 2,
            node: 1,
            step: 0,
        },
    });
    let at = h.push(Event::Vote {
        acceptor: AcceptorId(1),
        slot: 1,
        ballot: Ballot {
            round: 1,
            node: 1,
            step: 0,
        },
        value: 8,
    });
    h.assert_red("votes", at, "below its");
}

#[test]
fn a_vote_below_the_promise_of_a_value_another_acceptor_voted_is_red() {
    let mut h = peer_voted_start();
    // Acceptor 2 voted 8 at slot 1 under (1, 1). A vote of acceptor 1 there
    // below its promise of (2, 1) is a late accept: the core writes no vote
    // below its promise, even of a value that a peer voted.
    let at = h.push(Event::Vote {
        acceptor: AcceptorId(1),
        slot: 1,
        ballot: Ballot {
            round: 1,
            node: 1,
            step: 0,
        },
        value: 8,
    });
    h.assert_red("votes", at, "a stale accept");
}

#[test]
fn a_vote_below_the_promise_of_a_value_another_acceptor_read_back_is_red() {
    let (mut h, _) = start();
    h.push(Event::Boot {
        acceptor: AcceptorId(2),
        promise: Ballot {
            round: 1,
            node: 1,
            step: 0,
        },
        votes: vec![VoteRecord {
            slot: 1,
            ballot: Ballot {
                round: 1,
                node: 1,
                step: 0,
            },
            value: 8,
        }],
        damaged: vec![],
    });
    h.push(Event::Promise {
        acceptor: AcceptorId(1),
        ballot: Ballot {
            round: 2,
            node: 1,
            step: 0,
        },
    });
    let at = h.push(Event::Vote {
        acceptor: AcceptorId(1),
        slot: 1,
        ballot: Ballot {
            round: 1,
            node: 1,
            step: 0,
        },
        value: 8,
    });
    h.assert_red("votes", at, "a stale accept");
}

#[test]
fn a_stale_accept_synced_before_a_crash_is_red_at_the_boot() {
    // The crash came after the stale vote was synced and before its event:
    // the boot makes it known, judged under the promise of the incarnation
    // that wrote it.
    let mut h = peer_voted_start();
    let vote = VoteRecord {
        slot: 1,
        ballot: Ballot {
            round: 1,
            node: 1,
            step: 0,
        },
        value: 8,
    };
    let at = h.push(Event::Boot {
        acceptor: AcceptorId(1),
        promise: Ballot {
            round: 2,
            node: 1,
            step: 0,
        },
        votes: vec![vote],
        damaged: vec![],
    });
    h.assert_red("votes", at, "a stale accept");
}

#[test]
fn a_record_read_back_below_the_last_promise_that_no_rule_allows_is_red() {
    // The boot reads back a vote that the acceptor wrote below its promise,
    // and it held no such vote.
    let (mut h, _) = start();
    h.push(Event::Promise {
        acceptor: AcceptorId(1),
        ballot: Ballot {
            round: 2,
            node: 1,
            step: 0,
        },
    });
    let at = h.push(Event::Boot {
        acceptor: AcceptorId(1),
        promise: Ballot {
            round: 2,
            node: 1,
            step: 0,
        },
        votes: vec![VoteRecord {
            slot: 1,
            ballot: Ballot {
                round: 1,
                node: 1,
                step: 0,
            },
            value: 8,
        }],
        damaged: vec![],
    });
    h.assert_red("votes", at, "a stale accept");
}

#[test]
fn a_vote_written_at_its_ballot_before_a_higher_promise_may_be_sent() {
    // One batch persists the vote at (1, 1), then a promise of (2, 1); the
    // vote leaves after the batch. It was not below the promise when it
    // was written.
    let (mut h, _) = start();
    let ballot = Ballot {
        round: 1,
        node: 1,
        step: 0,
    };
    h.push(Event::Vote {
        acceptor: AcceptorId(1),
        slot: 1,
        ballot,
        value: 8,
    });
    h.push(Event::Promise {
        acceptor: AcceptorId(1),
        ballot: Ballot {
            round: 2,
            node: 1,
            step: 0,
        },
    });
    h.push(Event::VoteSent {
        acceptor: AcceptorId(1),
        slot: 1,
        ballot,
        value: 8,
    });
    assert_eq!(h.verdict("votes"), Verdict::Green);
}

#[test]
fn a_stale_accept_that_never_answers_is_red() {
    // Acceptor 1 promised (2, 1), then takes a late accept of value 8 at
    // slot 1 under (1, 1), which acceptor 2 accepted, and never answers it.
    // The write itself is red.
    let mut h = peer_voted_start();
    let at = h.push(Event::Vote {
        acceptor: AcceptorId(1),
        slot: 1,
        ballot: Ballot {
            round: 1,
            node: 1,
            step: 0,
        },
        value: 8,
    });
    h.assert_red("votes", at, "a stale accept");
}

#[test]
fn a_rewrite_of_a_held_vote_below_the_promise_is_green() {
    // A scrub writes again the vote that acceptor 1 holds at slot 0 under
    // (1, 1), after its promise went up. No other acceptor voted there.
    let (mut h, _) = start();
    h.push(Event::Promise {
        acceptor: AcceptorId(1),
        ballot: Ballot {
            round: 2,
            node: 1,
            step: 0,
        },
    });
    h.push(Event::Vote {
        acceptor: AcceptorId(1),
        slot: 0,
        ballot: Ballot {
            round: 1,
            node: 1,
            step: 0,
        },
        value: 7,
    });
    assert_eq!(h.verdict("votes"), Verdict::Green);
}

#[test]
fn a_rewrite_of_a_vote_read_back_at_boot_below_the_promise_is_green() {
    let (mut h, _) = start();
    h.push(Event::Boot {
        acceptor: AcceptorId(1),
        promise: Ballot {
            round: 2,
            node: 1,
            step: 0,
        },
        votes: vec![VoteRecord {
            slot: 0,
            ballot: Ballot {
                round: 1,
                node: 1,
                step: 0,
            },
            value: 7,
        }],
        damaged: vec![],
    });
    h.push(Event::Vote {
        acceptor: AcceptorId(1),
        slot: 0,
        ballot: Ballot {
            round: 1,
            node: 1,
            step: 0,
        },
        value: 7,
    });
    assert_eq!(h.verdict("votes"), Verdict::Green);
}

#[test]
fn a_rewrite_with_another_value_than_the_held_vote_is_red() {
    let (mut h, _) = start();
    h.push(Event::Promise {
        acceptor: AcceptorId(1),
        ballot: Ballot {
            round: 2,
            node: 1,
            step: 0,
        },
    });
    let at = h.push(Event::Vote {
        acceptor: AcceptorId(1),
        slot: 0,
        ballot: Ballot {
            round: 1,
            node: 1,
            step: 0,
        },
        value: 8,
    });
    h.assert_red("votes", at, "below its");
}

#[test]
fn a_rewrite_at_another_ballot_than_the_held_vote_is_red() {
    let (mut h, _) = start();
    h.push(Event::Promise {
        acceptor: AcceptorId(1),
        ballot: Ballot {
            round: 2,
            node: 1,
            step: 0,
        },
    });
    let at = h.push(Event::Vote {
        acceptor: AcceptorId(1),
        slot: 0,
        ballot: Ballot {
            round: 1,
            node: 2,
            step: 0,
        },
        value: 7,
    });
    h.assert_red("votes", at, "below its");
}

#[test]
fn a_rewrite_at_another_slot_than_the_held_vote_is_red() {
    let (mut h, _) = start();
    h.push(Event::Promise {
        acceptor: AcceptorId(1),
        ballot: Ballot {
            round: 2,
            node: 1,
            step: 0,
        },
    });
    let at = h.push(Event::Vote {
        acceptor: AcceptorId(1),
        slot: 1,
        ballot: Ballot {
            round: 1,
            node: 1,
            step: 0,
        },
        value: 7,
    });
    h.assert_red("votes", at, "below its");
}

#[test]
fn a_send_after_a_rewrite_below_the_promise_is_green() {
    // The vote at (1, 1) was written at its ballot. A scrub writes it again
    // below a promise of (2, 1). The rewrite adds no vote: the vote was
    // already there, and the promise of (2, 1) reported it. A send of it is
    // no stale accept.
    let (mut h, _) = start();
    h.push(Event::Promise {
        acceptor: AcceptorId(1),
        ballot: Ballot {
            round: 2,
            node: 1,
            step: 0,
        },
    });
    h.push(Event::Vote {
        acceptor: AcceptorId(1),
        slot: 0,
        ballot: Ballot {
            round: 1,
            node: 1,
            step: 0,
        },
        value: 7,
    });
    h.push(Event::VoteSent {
        acceptor: AcceptorId(1),
        slot: 0,
        ballot: Ballot {
            round: 1,
            node: 1,
            step: 0,
        },
        value: 7,
    });
    assert_eq!(h.verdict("votes"), Verdict::Green);
}

#[test]
fn a_rewrite_of_a_vote_that_a_higher_vote_replaced_is_red() {
    // Acceptor 1 voted 7 at slot 0 under (1, 1), then 9 there under (2, 1).
    // It holds 9 at the slot: a write of 7 under (1, 1) lowers its vote.
    let (mut h, _) = start();
    h.push(Event::Promise {
        acceptor: AcceptorId(1),
        ballot: Ballot {
            round: 2,
            node: 1,
            step: 0,
        },
    });
    h.push(Event::Vote {
        acceptor: AcceptorId(1),
        slot: 0,
        ballot: Ballot {
            round: 2,
            node: 1,
            step: 0,
        },
        value: 9,
    });
    h.push(Event::Promise {
        acceptor: AcceptorId(1),
        ballot: Ballot {
            round: 3,
            node: 1,
            step: 0,
        },
    });
    let at = h.push(Event::Vote {
        acceptor: AcceptorId(1),
        slot: 0,
        ballot: Ballot {
            round: 1,
            node: 1,
            step: 0,
        },
        value: 7,
    });
    h.assert_red("votes", at, "below its");
}

/// The start, then acceptor 1 promises (3, 1) and boots with its record of
/// slot 0 under (1, 1) damaged: its value is lost.
fn damaged_start() -> History {
    let (mut h, _) = start();
    h.push(Event::Promise {
        acceptor: AcceptorId(1),
        ballot: Ballot {
            round: 3,
            node: 1,
            step: 0,
        },
    });
    h.push(Event::Boot {
        acceptor: AcceptorId(1),
        promise: Ballot {
            round: 3,
            node: 1,
            step: 0,
        },
        votes: vec![],
        damaged: vec![DamagedRecord {
            slot: 0,
            ballot: Ballot {
                round: 1,
                node: 1,
                step: 0,
            },
        }],
    });
    h
}

#[test]
fn a_write_back_of_a_damaged_record_below_the_promise_is_red() {
    // The disk lost the record of slot 0 under (1, 1). A vote there below
    // the promise is no rewrite: the acceptor holds no record to write
    // again, and a lost vote is repaired only by an accept at the promise.
    let mut h = damaged_start();
    let at = h.push(Event::Vote {
        acceptor: AcceptorId(1),
        slot: 0,
        ballot: Ballot {
            round: 1,
            node: 1,
            step: 0,
        },
        value: 7,
    });
    h.assert_red("votes", at, "a stale accept");
}

#[test]
fn a_record_below_the_promise_that_only_the_same_acceptor_voted_is_red() {
    let (mut h, _) = start();
    // Acceptor 1 voted value 7 at slot 0 under (1, 1) in the start, then
    // booted without it: it holds no such vote, so a write of it below the
    // promise is no rewrite.
    h.push(Event::Promise {
        acceptor: AcceptorId(1),
        ballot: Ballot {
            round: 2,
            node: 1,
            step: 0,
        },
    });
    h.push(Event::Boot {
        acceptor: AcceptorId(1),
        promise: Ballot {
            round: 2,
            node: 1,
            step: 0,
        },
        votes: vec![],
        damaged: vec![],
    });
    let at = h.push(Event::Vote {
        acceptor: AcceptorId(1),
        slot: 0,
        ballot: Ballot {
            round: 1,
            node: 1,
            step: 0,
        },
        value: 7,
    });
    h.assert_red("votes", at, "below its");
}

#[test]
fn two_values_at_one_slot_and_ballot_are_red() {
    let (mut h, _) = start();
    let at = h.push(Event::Vote {
        acceptor: AcceptorId(1),
        slot: 0,
        ballot: Ballot {
            round: 1,
            node: 1,
            step: 0,
        },
        value: 8,
    });
    h.assert_red("votes", at, "two values");
}

#[test]
fn a_promise_sent_before_it_is_durable_is_red() {
    let (mut h, _) = start();
    let ballot = Ballot {
        round: 2,
        node: 1,
        step: 0,
    };
    let at = h.push(Event::PromiseSent {
        acceptor: AcceptorId(1),
        ballot,
    });
    h.push(Event::Promise {
        acceptor: AcceptorId(1),
        ballot,
    });
    h.assert_red("votes", at, "sent a promise");
}

#[test]
fn a_vote_sent_before_it_is_durable_is_red() {
    let (mut h, _) = start();
    let at = h.push(Event::VoteSent {
        acceptor: AcceptorId(1),
        slot: 1,
        ballot: Ballot {
            round: 1,
            node: 1,
            step: 0,
        },
        value: 8,
    });
    h.push(Event::Vote {
        acceptor: AcceptorId(1),
        slot: 1,
        ballot: Ballot {
            round: 1,
            node: 1,
            step: 0,
        },
        value: 8,
    });
    h.assert_red("votes", at, "sent a vote");
}

#[test]
fn a_vote_sent_with_another_value_than_the_durable_one_is_red() {
    let (mut h, _) = start();
    let at = h.push(Event::VoteSent {
        acceptor: AcceptorId(1),
        slot: 0,
        ballot: Ballot {
            round: 1,
            node: 1,
            step: 0,
        },
        value: 8,
    });
    h.assert_red("votes", at, "sent a vote");
}

#[test]
fn a_vote_read_back_at_boot_may_be_sent_again() {
    let (mut h, _) = start();
    let ballot = Ballot {
        round: 2,
        node: 1,
        step: 0,
    };
    let vote = VoteRecord {
        slot: 1,
        ballot,
        value: 9,
    };
    // A crash landed after the vote was synced and before it was recorded.
    h.push(Event::Boot {
        acceptor: AcceptorId(1),
        promise: ballot,
        votes: vec![vote],
        damaged: vec![],
    });
    h.push(Event::VoteSent {
        acceptor: AcceptorId(1),
        slot: 1,
        ballot,
        value: 9,
    });
    assert_eq!(h.verdict("votes"), Verdict::Green);
}

#[test]
fn a_boot_that_reads_another_value_of_a_vote_is_red() {
    let (mut h, _) = start();
    let at = h.push(Event::Boot {
        acceptor: AcceptorId(1),
        promise: Ballot {
            round: 1,
            node: 1,
            step: 0,
        },
        votes: vec![VoteRecord {
            slot: 0,
            ballot: Ballot {
                round: 1,
                node: 1,
                step: 0,
            },
            value: 8,
        }],
        damaged: vec![],
    });
    h.assert_red("votes", at, "two values");
}

#[test]
fn a_block_written_twice_breaks_the_chain() {
    let (mut h, [b1, b2, b3]) = start();
    // The journal applied the write of block 3 twice: N = 3 shows at
    // positions 2 and 3.
    let at = tail(&mut h, 0, vec![b1, b2, b3, b3], view(L1, 4, 0));
    h.assert_red("chain", at, "carries N = 3");
}

#[test]
fn a_reader_after_a_truncate_starts_from_the_block_it_reads() {
    let (mut h, [_, _, b3]) = start();
    h.call(
        OTHER,
        Operation::SetLeader {
            new: Some(L2),
            old: Some(L1),
        },
        Answer::Leader(view(L2, 3, 0)),
    );
    h.call(
        OTHER,
        Operation::Truncate {
            leader: L2,
            up_to: Seq(2),
            seen: Seq(3),
        },
        Answer::Trimmed(view(L2, 3, 2)),
    );
    // A new writer rebuilds N and H from the last block, and goes on.
    let b4 = Block {
        n: b3.n + 1,
        prev: b3.digest(),
        nonce: 4,
        pad: 0,
    };
    h.call(
        OTHER,
        Operation::Write {
            leader: L2,
            seq: Seq(3),
            blocks: vec![b4],
        },
        Answer::Written {
            seq: Seq(3),
            count: 1,
        },
    );
    tail(&mut h, 2, vec![b3, b4], view(L2, 4, 2));
    h.assert_green();
}

#[test]
fn a_block_of_another_chain_breaks_the_chain() {
    let [b1, _, _] = chain();
    // The right N, and a link to a chain that is not the one before it.
    let stranger = Block {
        n: 2,
        prev: Digest(12345),
        nonce: 2,
        pad: 0,
    };
    let mut h = History::default();
    h.call(
        WRITER,
        Operation::SetLeader {
            new: Some(L1),
            old: None,
        },
        Answer::Leader(view(L1, 0, 0)),
    );
    h.send_unanswered(&[b1, stranger]);
    let at = tail(&mut h, 0, vec![b1, stranger], view(L1, 2, 0));
    h.assert_red("chain", at, "a hole, a swap");
}

/// The odd inputs of a careful journal, each with its refusal: the unset
/// leader, an empty write, a write at the last position, a read there, a
/// set leader to the unset uuid or to its old leader or from a leader that
/// never led, and the changes that the journal refuses.
fn refused_inputs() -> History {
    let (mut h, [_, _, b3]) = start();
    let next = Block {
        n: 4,
        prev: b3.digest(),
        nonce: 4,
        pad: 0,
    };
    let at = view(L1, 3, 0);
    h.call(
        OTHER,
        Operation::Write {
            leader: LeaderUuid(0),
            seq: Seq(3),
            blocks: vec![next],
        },
        Answer::Refused(at),
    );
    h.call(
        OTHER,
        Operation::Truncate {
            leader: LeaderUuid(0),
            up_to: Seq(1),
            seen: Seq(3),
        },
        Answer::TruncateRefused(at),
    );
    h.call(
        OTHER,
        Operation::Write {
            leader: L1,
            seq: Seq(3),
            blocks: vec![],
        },
        Answer::Refused(at),
    );
    h.call(
        OTHER,
        Operation::Write {
            leader: L1,
            seq: Seq(u64::MAX),
            blocks: vec![next],
        },
        Answer::Refused(at),
    );
    h.call(
        OTHER,
        Operation::Read {
            from: Seq(u64::MAX),
            max: 4,
        },
        Answer::Records {
            from: Seq(u64::MAX),
            blocks: vec![],
            view: at,
        },
    );
    h.call(
        OTHER,
        Operation::Read {
            from: Seq(1),
            max: 0,
        },
        Answer::Records {
            from: Seq(1),
            blocks: vec![],
            view: at,
        },
    );
    for (new, old) in [
        (Some(LeaderUuid(0)), Some(L1)),
        (Some(L1), Some(L1)),
        (Some(LeaderUuid(99)), Some(LeaderUuid(98))),
        (None, None),
    ] {
        h.call(
            OTHER,
            Operation::SetLeader { new, old },
            Answer::LeaderRefused(at),
        );
    }
    refused_changes(&mut h);
    h
}

/// The changes of [`refused_inputs`], each with its refusal: a move or a
/// handover with a member outside the pool, an empty set, a forged tag or
/// generation, and a retire of a node that retired.
fn refused_changes(h: &mut History) {
    h.push(Event::Change {
        change: Change::Members,
        answer: members(),
    });
    for change in [
        Change::Reconfigure {
            since: ConfigTag(1, 1, 0),
            members: vec![TaskId(0), TaskId(9)],
        },
        Change::HandOver {
            generation: 0,
            matchmakers: vec![TaskId(5), TaskId(9)],
        },
    ] {
        h.push(Event::Change {
            change,
            answer: ChangeAnswer::Refused("unknown member"),
        });
    }
    for change in [
        Change::Reconfigure {
            since: ConfigTag(1, 1, 0),
            members: vec![],
        },
        Change::Reconfigure {
            since: ConfigTag(u64::MAX, 0, 0),
            members: vec![TaskId(0), TaskId(1), TaskId(3)],
        },
        Change::HandOver {
            generation: u64::MAX,
            matchmakers: vec![TaskId(5)],
        },
        Change::HandOver {
            generation: 0,
            matchmakers: vec![],
        },
    ] {
        h.push(Event::Change {
            change,
            answer: ChangeAnswer::Refused("stale"),
        });
    }
    h.push(Event::Change {
        change: Change::Retire(TaskId(3)),
        answer: ChangeAnswer::Retired,
    });
    h.push(Event::Change {
        change: Change::Retire(TaskId(3)),
        answer: ChangeAnswer::Unknown,
    });
}

/// The configuration in force of [`refused_inputs`]: nodes 0 to 3 in the
/// pool, matchmakers 4 to 6.
fn members() -> ChangeAnswer {
    ChangeAnswer::Members {
        since: ConfigTag(1, 1, 0),
        members: vec![TaskId(0), TaskId(1), TaskId(2)],
        pool: vec![TaskId(0), TaskId(1), TaskId(2), TaskId(3)],
        moving: false,
        generation: 0,
        matchmakers: vec![TaskId(4), TaskId(5), TaskId(6)],
        matchmaker_pool: vec![TaskId(4), TaskId(5), TaskId(6)],
    }
}

#[test]
fn odd_inputs_with_their_refusals_are_green() {
    let mut h = refused_inputs();
    let [b1, b2, b3] = chain();
    tail(&mut h, 0, vec![b1, b2, b3], view(L1, 3, 0));
    h.assert_green();
}

#[test]
fn a_write_under_the_unset_leader_that_is_answered_by_position_is_red() {
    let (mut h, _) = start();
    let at = h.call(
        OTHER,
        Operation::Write {
            leader: LeaderUuid(0),
            seq: Seq(0),
            blocks: vec![],
        },
        Answer::Truncated(view(L1, 3, 1)),
    );
    h.assert_red("inputs", at, "is refused while a leader leads");
}

#[test]
fn a_truncate_under_the_unset_leader_that_trims_is_red() {
    let (mut h, _) = start();
    let at = h.call(
        OTHER,
        Operation::Truncate {
            leader: LeaderUuid(0),
            up_to: Seq(1),
            seen: Seq(3),
        },
        Answer::Trimmed(view(L1, 3, 1)),
    );
    h.assert_red("inputs", at, "is refused while a leader leads");
    h.assert_red("fence", at, "was replaced");
}

#[test]
fn a_set_leader_to_the_unset_uuid_that_wins_is_red() {
    let (mut h, _) = start();
    let at = h.call(
        OTHER,
        Operation::SetLeader {
            new: Some(LeaderUuid(0)),
            old: Some(L1),
        },
        Answer::Leader(view(L1, 3, 0)),
    );
    h.assert_red("inputs", at, "set leader to the unset uuid");
}

#[test]
fn a_set_leader_to_its_old_leader_that_wins_is_red() {
    let (mut h, _) = start();
    let at = h.call(
        OTHER,
        Operation::SetLeader {
            new: Some(L1),
            old: Some(L1),
        },
        Answer::Leader(view(L1, 3, 0)),
    );
    h.assert_red("inputs", at, "new leader is its old one");
}

#[test]
fn a_set_leader_from_a_leader_that_never_led_that_wins_is_red() {
    let (mut h, _) = start();
    let at = h.call(
        OTHER,
        Operation::SetLeader {
            new: Some(L2),
            old: Some(LeaderUuid(98)),
        },
        Answer::Leader(view(L2, 3, 0)),
    );
    h.assert_red("inputs", at, "no set leader named before");
}

#[test]
fn an_empty_write_that_is_taken_is_red() {
    let (mut h, _) = start();
    let at = h.call(
        OTHER,
        Operation::Write {
            leader: L1,
            seq: Seq(3),
            blocks: vec![],
        },
        Answer::Written {
            seq: Seq(3),
            count: 0,
        },
    );
    h.assert_red("inputs", at, "a write with no block is refused");
}

#[test]
fn a_write_at_the_last_position_that_is_taken_is_red_and_the_chain_does_not_overflow() {
    let (mut h, [_, _, b3]) = start();
    let blocks = (0..2)
        .map(|nonce| Block {
            n: u64::MAX,
            prev: b3.digest(),
            nonce: 10 + nonce,
            pad: 0,
        })
        .collect();
    let at = h.call(
        OTHER,
        Operation::Write {
            leader: L1,
            seq: Seq(u64::MAX),
            blocks,
        },
        Answer::Written {
            seq: Seq(u64::MAX),
            count: 2,
        },
    );
    h.assert_red("inputs", at, "position u64::MAX is refused");
    assert!(h.verdict("chain").is_red(), "the chain breaks too");
}

#[test]
fn a_view_with_first_seq_above_next_seq_is_red() {
    let (mut h, _) = start();
    h.call(
        OTHER,
        Operation::Truncate {
            leader: L1,
            up_to: Seq(u64::MAX),
            seen: Seq(3),
        },
        Answer::Trimmed(view(L1, 3, 3)),
    );
    let at = h.call(
        OTHER,
        Operation::Read {
            from: Seq(3),
            max: 1,
        },
        Answer::Records {
            from: Seq(3),
            blocks: vec![],
            view: view(L1, 3, 4),
        },
    );
    h.assert_red("inputs", at, "first_seq above its next_seq");
}

/// `refused_inputs` with `answer` in place of the refusal of `change`.
fn change_answered(change: Change, answer: ChangeAnswer) -> (History, u64) {
    let (mut h, _) = start();
    h.push(Event::Change {
        change: Change::Members,
        answer: members(),
    });
    let at = h.push(Event::Change { change, answer });
    (h, at)
}

#[test]
fn a_move_outside_the_pool_refused_for_another_reason_is_red() {
    let (h, at) = change_answered(
        Change::Reconfigure {
            since: ConfigTag(1, 1, 0),
            members: vec![TaskId(0), TaskId(9)],
        },
        ChangeAnswer::Refused("stale"),
    );
    h.assert_red("inputs", at, "outside the pool is refused");
}

#[test]
fn a_retirement_outside_the_pool_that_waits_is_red() {
    let (h, at) = change_answered(Change::Retire(TaskId(9)), ChangeAnswer::Waits("checking"));
    h.assert_red("inputs", at, "outside the pool is refused");
}

#[test]
fn a_retirement_outside_the_pool_with_no_answer_is_red() {
    let (h, at) = change_answered(Change::Retire(TaskId(9)), ChangeAnswer::Unknown);
    h.assert_red("inputs", at, "outside the pool is refused");
}

#[test]
fn a_handover_outside_the_pool_that_starts_is_red() {
    let (h, at) = change_answered(
        Change::HandOver {
            generation: 0,
            matchmakers: vec![TaskId(4), TaskId(9)],
        },
        ChangeAnswer::HandingOver(0),
    );
    h.assert_red("inputs", at, "outside the matchmaker pool");
}

#[test]
fn a_handover_to_a_matchmaker_that_joined_is_judged_in_the_pool() {
    // Matchmaker 9 is outside the pool of the first `Members` answer, and
    // joins it later: a handover that names it may be refused as stale.
    let handover = |joined: u64| {
        let (mut h, _) = start();
        h.push(Event::Change {
            change: Change::Members,
            answer: members(),
        });
        h.push(Event::MatchmakerJoined {
            matchmaker: MatchmakerRef(joined),
        });
        let at = h.push(Event::Change {
            change: Change::HandOver {
                generation: 0,
                matchmakers: vec![TaskId(4), TaskId(9)],
            },
            answer: ChangeAnswer::Refused("stale"),
        });
        (h, at)
    };
    let (h, _) = handover(9);
    assert_eq!(h.verdict("inputs"), Verdict::Green);
    // Another matchmaker joined: 9 is still outside the pool.
    let (h, at) = handover(10);
    h.assert_red("inputs", at, "outside the matchmaker pool");
}

#[test]
fn a_move_with_no_member_that_starts_is_red() {
    let (h, at) = change_answered(
        Change::Reconfigure {
            since: ConfigTag(1, 1, 0),
            members: vec![],
        },
        ChangeAnswer::Started(ConfigTag(2, 1, 0)),
    );
    h.assert_red("inputs", at, "no member never starts");
}

#[test]
fn a_move_to_two_nodes_that_starts_is_red() {
    let (h, at) = change_answered(
        Change::Reconfigure {
            since: ConfigTag(1, 1, 0),
            members: vec![TaskId(1), TaskId(2), TaskId(1)],
        },
        ChangeAnswer::Started(ConfigTag(2, 1, 0)),
    );
    h.assert_red("inputs", at, "fewer than three nodes never starts");
}

#[test]
fn a_move_of_a_single_journal_that_starts_is_red() {
    let (mut h, _) = start();
    h.push(Event::Change {
        change: Change::Members,
        answer: ChangeAnswer::Members {
            since: ConfigTag(1, 1, 0),
            members: vec![TaskId(0)],
            pool: vec![TaskId(0), TaskId(1), TaskId(2), TaskId(3)],
            moving: false,
            generation: 0,
            matchmakers: vec![TaskId(4), TaskId(5), TaskId(6)],
            matchmaker_pool: vec![TaskId(4), TaskId(5), TaskId(6)],
        },
    });
    let at = h.push(Event::Change {
        change: Change::Reconfigure {
            since: ConfigTag(1, 1, 0),
            members: vec![TaskId(0), TaskId(1), TaskId(2)],
        },
        answer: ChangeAnswer::Started(ConfigTag(2, 1, 0)),
    });
    h.assert_red("inputs", at, "a single journal never moves");
}

/// The judge takes a single journal from the drawn first configuration,
/// not from the system's answers: a move that starts before any `Members`
/// answer is red too.
#[test]
fn a_move_of_a_drawn_single_journal_that_starts_is_red() {
    let (mut h, _) = start();
    h.push(Event::FirstMembers(vec![TaskId(0)]));
    let at = h.push(Event::Change {
        change: Change::Reconfigure {
            since: ConfigTag(1, 1, 0),
            members: vec![TaskId(0), TaskId(1), TaskId(2)],
        },
        answer: ChangeAnswer::Started(ConfigTag(2, 1, 0)),
    });
    h.assert_red("inputs", at, "a single journal never moves");
}

#[test]
fn a_move_from_a_forged_tag_that_starts_is_red() {
    let (h, at) = change_answered(
        Change::Reconfigure {
            since: ConfigTag(u64::MAX, 0, 0),
            members: vec![TaskId(1), TaskId(2), TaskId(3)],
        },
        ChangeAnswer::Started(ConfigTag(2, 1, 0)),
    );
    h.assert_red("inputs", at, "no configuration has never starts");
}

#[test]
fn a_handover_to_no_matchmaker_that_starts_is_red() {
    let (h, at) = change_answered(
        Change::HandOver {
            generation: 0,
            matchmakers: vec![],
        },
        ChangeAnswer::HandingOver(0),
    );
    h.assert_red("inputs", at, "no matchmaker never starts");
}

#[test]
fn a_handover_of_a_forged_generation_that_starts_is_red() {
    let (h, at) = change_answered(
        Change::HandOver {
            generation: u64::MAX,
            matchmakers: vec![TaskId(5)],
        },
        ChangeAnswer::HandingOver(u64::MAX),
    );
    h.assert_red("inputs", at, "no set has never starts");
}

#[test]
fn a_retired_node_that_answers_again_as_running_is_red() {
    let (mut h, _) = start();
    h.push(Event::Change {
        change: Change::Retire(TaskId(3)),
        answer: ChangeAnswer::Retired,
    });
    let at = h.push(Event::Change {
        change: Change::Retire(TaskId(3)),
        answer: ChangeAnswer::Waits("member"),
    });
    h.assert_red("inputs", at, "never runs again");
}

#[test]
fn a_set_leader_with_no_old_leader_that_wins_after_a_leader_is_red() {
    let (mut h, _) = start();
    let at = h.call(
        OTHER,
        Operation::SetLeader {
            new: Some(L2),
            old: None,
        },
        Answer::Leader(view(L2, 3, 0)),
    );
    h.assert_red("inputs", at, "with no old leader");
}

#[test]
fn a_set_leader_from_a_replaced_leader_that_wins_is_red() {
    let (mut h, _) = start();
    h.call(
        OTHER,
        Operation::SetLeader {
            new: Some(L2),
            old: Some(L1),
        },
        Answer::Leader(view(L2, 3, 0)),
    );
    let third = LeaderUuid(33);
    let at = h.call(
        WRITER,
        Operation::SetLeader {
            new: Some(third),
            old: Some(L1),
        },
        Answer::Leader(view(third, 3, 0)),
    );
    h.assert_red("inputs", at, "was replaced before it was sent");
}

#[test]
fn a_handover_of_a_generation_below_one_read_that_starts_is_red() {
    let (mut h, _) = start();
    let ChangeAnswer::Members {
        since,
        members,
        pool,
        matchmakers,
        matchmaker_pool,
        ..
    } = members()
    else {
        unreachable!("members() is a Members answer");
    };
    h.push(Event::Change {
        change: Change::Members,
        answer: ChangeAnswer::Members {
            since,
            members,
            pool,
            moving: false,
            generation: 2,
            matchmakers,
            matchmaker_pool,
        },
    });
    let at = h.push(Event::Change {
        change: Change::HandOver {
            generation: 1,
            matchmakers: vec![TaskId(4), TaskId(5)],
        },
        answer: ChangeAnswer::HandingOver(2),
    });
    h.assert_red("inputs", at, "below one read before");
}

#[test]
fn a_refused_truncate_to_the_end_allows_no_first_seq() {
    let (mut h, _) = start();
    h.call(
        OTHER,
        Operation::Truncate {
            leader: L2,
            up_to: Seq(u64::MAX),
            seen: Seq(3),
        },
        Answer::TruncateRefused(view(L1, 3, 0)),
    );
    let at = h.call(
        OTHER,
        Operation::Read {
            from: Seq(2),
            max: 4,
        },
        Answer::Truncated(view(L1, 3, 2)),
    );
    h.assert_red("chain", at, "no truncate up to it");
}

/// A truncate never trims past the end its caller saw: a handle sends
/// the call again (#1731 (repeated client call)), and a copy
/// that applies after more writes must not trim them.
#[test]
fn a_first_seq_past_the_end_the_truncate_saw_is_red() {
    let (mut h, _) = start();
    h.call(
        OTHER,
        Operation::Truncate {
            leader: L1,
            up_to: Seq(u64::MAX),
            seen: Seq(2),
        },
        Answer::Trimmed(view(L1, 3, 2)),
    );
    let at = tail(&mut h, 3, vec![], view(L1, 3, 3));
    h.assert_red("chain", at, "no truncate up to it");
}

/// A caller that names an end past the one it saw permits a copy of its
/// call to trim up to that end: the journal clamps each copy to it.
#[test]
fn a_truncate_that_names_an_end_past_the_log_permits_its_copy() {
    let (mut h, [.., b3]) = start();
    h.call(
        OTHER,
        Operation::Truncate {
            leader: L1,
            up_to: Seq(u64::MAX),
            seen: Seq(u64::MAX),
        },
        Answer::Trimmed(view(L1, 3, 3)),
    );
    h.call(
        WRITER,
        Operation::Write {
            leader: L1,
            seq: Seq(3),
            blocks: vec![fourth(b3)],
        },
        Answer::Written {
            seq: Seq(3),
            count: 1,
        },
    );
    tail(&mut h, 4, vec![], view(L1, 4, 4));
    h.assert_green();
}

// ---- the judge of the quiet tail ------------------------------------------

/// The leader's ballot in the histories of the quiet tail.
const LEADS: Ballot = Ballot {
    round: 5,
    node: 1,
    step: 0,
};
/// The ballot its configuration is bound to.
const SINCE: Ballot = Ballot {
    round: 4,
    node: 1,
    step: 0,
};

fn nodes(ids: &[u64]) -> Vec<AcceptorId> {
    ids.iter().copied().map(AcceptorId).collect()
}

fn matchmakers(ids: &[u64]) -> Vec<MatchmakerRef> {
    ids.iter().copied().map(MatchmakerRef).collect()
}

/// A node that follows the leadership [`LEADS`] of the configuration
/// `members`, bound to [`SINCE`].
fn follows(members: &[u64]) -> NodeReport {
    NodeReport {
        whole: true,
        ballot: LEADS,
        since: SINCE,
        members: nodes(members),
        leading: None,
    }
}

/// The leader of the configuration `members`, settled and alone in force.
fn leads(members: &[u64]) -> NodeReport {
    NodeReport {
        leading: Some(LeadReport {
            settled: true,
            prior: Vec::new(),
            missed: Vec::new(),
        }),
        ..follows(members)
    }
}

/// A matchmaker that serves the set of generation 0, `{10, 11, 12}`.
fn serves() -> MatchmakerReport {
    MatchmakerReport {
        generation: 0,
        members: matchmakers(&[10, 11, 12]),
        active: true,
        stopped: false,
        retired: Vec::new(),
    }
}

/// A journal of nodes 1 (the leader), 2 and 3, the spare 4, and the
/// matchmakers 10, 11 and 12, as their reports say it.
struct Journal {
    nodes: Vec<(u64, NodeReport)>,
    matchmakers: Vec<(u64, MatchmakerReport)>,
}

impl Journal {
    fn new() -> Self {
        Self {
            nodes: vec![
                (1, leads(&[1, 2, 3])),
                (2, follows(&[1, 2, 3])),
                (3, follows(&[1, 2, 3])),
                (4, follows(&[1, 2, 3])),
            ],
            matchmakers: (10..13).map(|id| (id, serves())).collect(),
        }
    }

    /// The report of node `id` is `report`.
    fn node(mut self, id: u64, report: NodeReport) -> Self {
        self.nodes.retain(|(node, _)| *node != id);
        self.nodes.push((id, report));
        self
    }

    /// The report of matchmaker `id` is `report`.
    fn matchmaker(mut self, id: u64, report: MatchmakerReport) -> Self {
        self.matchmakers.retain(|(matchmaker, _)| *matchmaker != id);
        self.matchmakers.push((id, report));
        self
    }

    /// Records every report in `h`.
    fn report(&self, h: &mut History) {
        for (id, report) in &self.nodes {
            h.push(Event::NodeReport {
                acceptor: AcceptorId(*id),
                report: report.clone(),
            });
        }
        for (id, report) in &self.matchmakers {
            h.push(Event::MatchmakerReport {
                matchmaker: MatchmakerRef(*id),
                report: report.clone(),
            });
        }
    }
}

/// What the judge of the nodes that a cell took out says of `events`.
fn taken_out(events: impl IntoIterator<Item = Event>) -> Verdict {
    let mut h = History::default();
    for event in events {
        h.push(event);
    }
    let verdicts = judge::judge(vec![Box::new(TakenOut::default())], &h.events);
    let (_, verdict) = verdicts.into_iter().next().expect("one judge");
    verdict
}

/// Node 1 reports `report`.
fn says(report: NodeReport) -> Event {
    Event::NodeReport {
        acceptor: AcceptorId(1),
        report,
    }
}

/// The report `report` of a leader that needs the configuration `prior` too.
fn with_prior(mut report: NodeReport, prior: &[u64]) -> NodeReport {
    let lead = report.leading.as_mut().expect("a leader");
    lead.prior = vec![nodes(prior)];
    report
}

/// The cell takes node 3 out.
const OUT: Event = Event::TakenOut {
    acceptor: AcceptorId(3),
};

#[test]
fn a_node_that_no_configuration_names_may_be_taken_out() {
    let healed = leads(&[1, 2, 4]);
    let later = NodeReport {
        ballot: Ballot {
            round: LEADS.round + 1,
            ..LEADS
        },
        ..healed.clone()
    };
    // The leader before it still believes in the configuration with node 3.
    let old = leads(&[1, 2, 3]);
    let events = [says(healed), OUT, says(later), says(old)];
    assert_eq!(taken_out(events), Verdict::Green);
}

#[test]
fn a_node_that_is_taken_out_of_a_configuration_in_force_is_red() {
    let is_red = |events: [Event; 2], at: u64| {
        let verdict = taken_out(events);
        assert!(
            matches!(verdict, Verdict::Red { at: seen, .. } if seen == at),
            "{verdict:?}"
        );
    };
    // The leader names it when the cell takes it out, or later.
    is_red([says(leads(&[1, 2, 3])), OUT], 1);
    is_red([OUT, says(leads(&[1, 2, 3]))], 1);
    // The garbage collection of the old configuration is not effective.
    let moved = with_prior(leads(&[1, 2, 4]), &[1, 2, 3]);
    is_red([says(moved), OUT], 1);
}

/// What the judge of the released matchmakers says of `events`.
fn released(events: impl IntoIterator<Item = Event>) -> Verdict {
    let mut h = History::default();
    for event in events {
        h.push(event);
    }
    let verdicts = judge::judge(vec![Box::new(Released::default())], &h.events);
    let (_, verdict) = verdicts.into_iter().next().expect("one judge");
    verdict
}

/// The program wants matchmaker `id` out.
fn leaves(id: u64) -> Event {
    Event::MatchmakerLeaves {
        matchmaker: MatchmakerRef(id),
    }
}

/// Matchmaker `id` ends on a release.
fn ends(id: u64) -> Event {
    Event::MatchmakerReleased {
        matchmaker: MatchmakerRef(id),
    }
}

#[test]
fn a_matchmaker_that_left_and_no_set_names_may_end() {
    // A member leaves: the set of generation 1 goes on without it.
    let member = [
        set_chosen(0, 0, &[0, 1, 2]),
        leaves(0),
        set_chosen(1, 1, &[1, 2, 3]),
        ends(0),
    ];
    assert_eq!(released(member), Verdict::Green);
    // A spare leaves, and a later set names others.
    let spare = [
        set_chosen(0, 0, &[0, 1, 2]),
        leaves(4),
        ends(4),
        set_chosen(1, 1, &[1, 2, 3]),
    ];
    assert_eq!(released(spare), Verdict::Green);
    // A boot finds the older set again.
    let old = [
        set_chosen(1, 1, &[1, 2, 3]),
        leaves(0),
        ends(0),
        set_chosen(2, 0, &[0, 1, 2]),
    ];
    assert_eq!(released(old), Verdict::Green);
}

#[test]
fn a_matchmaker_that_a_set_still_needs_is_red_when_it_ends() {
    let is_red = |events: Vec<Event>, at: u64| {
        let verdict = released(events);
        assert!(
            matches!(verdict, Verdict::Red { at: seen, .. } if seen == at),
            "{verdict:?}"
        );
    };
    // The newest chosen set names it.
    is_red(vec![set_chosen(0, 0, &[0, 1, 2]), leaves(0), ends(0)], 2);
    // A later set names it.
    is_red(
        vec![
            set_chosen(0, 0, &[0, 1, 2]),
            leaves(4),
            ends(4),
            set_chosen(1, 1, &[1, 2, 4]),
        ],
        3,
    );
    // Nobody asked it to leave.
    is_red(vec![set_chosen(0, 0, &[0, 1, 2]), ends(4)], 1);
    // The first set, which only the report of a member shows, names it.
    let serves = Event::MatchmakerReport {
        matchmaker: MatchmakerRef(1),
        report: MatchmakerReport {
            generation: 0,
            members: matchmakers(&[0, 1, 2]),
            active: true,
            ..MatchmakerReport::default()
        },
    };
    is_red(vec![serves, leaves(0), ends(0)], 2);
}

/// The block after `b3` in the chain.
fn fourth(b3: Block) -> Block {
    Block {
        n: 4,
        prev: b3.digest(),
        nonce: 4,
        pad: 0,
    }
}

/// The pace of the journal in a history: an event is one millisecond, and its
/// controllers call a member silent after two windows.
const PACE: Event = Event::Pace {
    window_ms: 1,
    silent_windows: 2,
};

/// A history of the quiet tail: the start, `before` reported while the
/// faults run, `after` reported once they stopped, then `between` (the
/// events of the break), the last write and the last reads.
fn quiet(before: &Journal, after: &Journal, between: impl FnOnce(&mut History)) -> History {
    let (mut h, [b1, b2, b3]) = start();
    before.report(&mut h);
    h.push(PACE);
    h.push(Event::Quiet);
    after.report(&mut h);
    between(&mut h);
    polls(&mut h);
    let b4 = fourth(b3);
    h.call(
        READER,
        Operation::Write {
            leader: L1,
            seq: Seq(3),
            blocks: vec![b4],
        },
        Answer::Written {
            seq: Seq(3),
            count: 1,
        },
    );
    h.call(
        READER,
        Operation::Read {
            from: Seq(0),
            max: 64,
        },
        Answer::Records {
            from: Seq(0),
            blocks: vec![b1, b2, b3, b4],
            view: view(L1, 4, 0),
        },
    );
    h
}

/// The polls of the quiet tail over [`STEADY_WINDOWS`] windows of one
/// millisecond: an event is one millisecond in a history.
fn polls(h: &mut History) {
    for _ in 0..=STEADY_WINDOWS {
        h.push(Event::Poll);
    }
}

/// The quiet tail of [`Journal::new`] before and after the faults stop.
fn settled_with(after: &Journal) -> History {
    quiet(&Journal::new(), after, |_| {})
}

impl History {
    /// The judge of the quiet tail is red at the last event, for `rule`.
    fn assert_unsettled(&self, rule: &str) {
        self.assert_red("settle", self.events.len() as u64 - 1, rule);
    }
}

/// A run in waves: `journal` settles in a quiet gap, where the gap's
/// writer writes block 4; the next window starts. Then, after the faults
/// stop, `tail` adds the events of the last tail.
fn waves(tail: impl FnOnce(&mut History, &Journal, Block)) -> History {
    let journal = Journal::new();
    let (mut h, [_, _, b3]) = start();
    journal.report(&mut h);
    h.push(PACE);
    h.push(Event::Gap { learned_late_ms: 0 });
    journal.report(&mut h);
    polls(&mut h);
    let b4 = fourth(b3);
    h.call(
        READER,
        Operation::Write {
            leader: L1,
            seq: Seq(3),
            blocks: vec![b4],
        },
        Answer::Written {
            seq: Seq(3),
            count: 1,
        },
    );
    h.push(Event::Resume);
    h.push(PACE);
    h.push(Event::Quiet);
    tail(&mut h, &journal, b4);
    h
}

/// The last tail of [`waves`]: the reports, the polls, a write of block 5
/// when `write`, and the last reads.
fn last_tail(h: &mut History, journal: Option<&Journal>, b4: Block, write: bool) {
    if let Some(journal) = journal {
        journal.report(h);
    }
    polls(h);
    let [b1, b2, b3] = chain();
    let mut blocks = vec![b1, b2, b3, b4];
    if write {
        let b5 = Block {
            n: 5,
            prev: b4.digest(),
            nonce: 5,
            pad: 0,
        };
        h.call(
            READER,
            Operation::Write {
                leader: L1,
                seq: Seq(4),
                blocks: vec![b5],
            },
            Answer::Written {
                seq: Seq(4),
                count: 1,
            },
        );
        blocks.push(b5);
    }
    let next = blocks.len() as u64;
    h.call(
        READER,
        Operation::Read {
            from: Seq(0),
            max: 64,
        },
        Answer::Records {
            from: Seq(0),
            blocks,
            view: view(L1, next, 0),
        },
    );
}

#[test]
fn a_journal_that_settles_in_a_gap_and_after_the_faults_is_green() {
    waves(|h, journal, b4| last_tail(h, Some(journal), b4, true)).assert_green();
}

#[test]
fn a_write_of_a_gap_does_not_count_after_the_faults_stop() {
    waves(|h, journal, b4| last_tail(h, Some(journal), b4, false))
        .assert_unsettled("no write sent after the faults stopped was acknowledged");
}

#[test]
fn a_report_of_a_gap_does_not_count_after_the_faults_stop() {
    waves(|h, _, b4| last_tail(h, None, b4, true))
        .assert_unsettled("reported nothing since the faults stopped");
}

#[test]
fn a_journal_that_settled_is_green() {
    settled_with(&Journal::new()).assert_green();
}

#[test]
fn a_history_with_no_report_has_nothing_to_settle() {
    assert_eq!(correct().verdict("settle"), Verdict::Green);
}

#[test]
fn a_move_that_never_ends_is_red() {
    let leader = NodeReport {
        leading: Some(LeadReport {
            settled: true,
            prior: vec![nodes(&[1, 2, 5])],
            missed: Vec::new(),
        }),
        ..follows(&[1, 2, 3])
    };
    settled_with(&Journal::new().node(1, leader)).assert_unsettled("a move did not end");
}

#[test]
fn a_leadership_that_never_settles_is_red() {
    let leader = NodeReport {
        leading: Some(LeadReport {
            settled: false,
            prior: Vec::new(),
            missed: Vec::new(),
        }),
        ..follows(&[1, 2, 3])
    };
    settled_with(&Journal::new().node(1, leader)).assert_unsettled("is not settled");
}

#[test]
fn a_retirement_that_waits_for_its_check_for_ever_is_red() {
    // A matchmaker holds node 5 retired, and a move left it outside: it
    // waits for the check of the other matchmakers, and never retires.
    let held = Journal::new().node(5, follows(&[1, 2, 3])).matchmaker(
        10,
        MatchmakerReport {
            retired: nodes(&[5]),
            ..serves()
        },
    );
    let h = quiet(&held, &held, |_| {});
    h.assert_unsettled(
        "nodes [5] are held retired by a matchmaker or asked to retire, and did not retire",
    );
    // The same node, retired.
    let h = quiet(&held, &held, |h| {
        h.push(Event::Retired {
            acceptor: AcceptorId(5),
        });
    });
    assert_eq!(h.verdict("settle"), Verdict::Green);
}

#[test]
fn a_handover_left_half_done_is_red() {
    let stopped = MatchmakerReport {
        active: false,
        stopped: true,
        ..serves()
    };
    let after = (10..13).fold(Journal::new(), |journal, id| {
        journal.matchmaker(id, stopped.clone())
    });
    settled_with(&after).assert_unsettled("a handover was left half done");
}

#[test]
fn a_member_of_the_set_in_force_that_does_not_serve_it_is_red() {
    let set = matchmakers(&[10, 11, 13]);
    let next = MatchmakerReport {
        generation: 1,
        members: set.clone(),
        ..serves()
    };
    // Matchmaker 13 holds the bootstrap of generation 1, and was never told
    // that it was chosen; 12 left with generation 0.
    let after = Journal::new()
        .matchmaker(10, next.clone())
        .matchmaker(11, next.clone())
        .matchmaker(
            13,
            MatchmakerReport {
                active: false,
                ..next.clone()
            },
        );
    settled_with(&after).assert_unsettled("matchmaker 13 of the set in force (generation 1)");
    // Told, but matchmaker 12 of the old set froze and never heard the
    // successor: the controller tells it (item M3), so it is red (L26).
    let frozen = MatchmakerReport {
        active: false,
        stopped: true,
        ..serves()
    };
    let after = Journal::new()
        .matchmaker(10, next.clone())
        .matchmaker(11, next.clone())
        .matchmaker(13, next.clone())
        .matchmaker(12, frozen.clone());
    settled_with(&after).assert_unsettled("matchmaker 12 froze generation 0 and never learned");
    // Told too: it knows the successor, and serves nothing. Green.
    let after = Journal::new()
        .matchmaker(10, next.clone())
        .matchmaker(11, next.clone())
        .matchmaker(13, next)
        .matchmaker(
            12,
            MatchmakerReport {
                stopped: false,
                ..frozen
            },
        );
    assert_eq!(settled_with(&after).verdict("settle"), Verdict::Green);
}

#[test]
fn a_matchmaker_that_is_held_down_learns_no_set_until_it_reports_again() {
    let down = |id| Event::MatchmakerDown {
        matchmaker: MatchmakerRef(id),
    };
    let next = MatchmakerReport {
        generation: 1,
        members: matchmakers(&[10, 11, 13]),
        ..serves()
    };
    let frozen = MatchmakerReport {
        active: false,
        stopped: true,
        ..serves()
    };
    let after = [10, 11, 13]
        .into_iter()
        .fold(Journal::new(), |journal, id| {
            journal.matchmaker(id, next.clone())
        })
        .matchmaker(12, frozen.clone());
    // Matchmaker 12 of the set before froze, and then its machine is off.
    let off = quiet(&Journal::new(), &after, |h| {
        h.push(down(12));
    });
    assert_eq!(off.verdict("settle"), Verdict::Green);
    // It is back, and nobody tells it the set in force.
    let back = quiet(&Journal::new(), &after, |h| {
        h.push(down(12));
        h.push(Event::MatchmakerReport {
            matchmaker: MatchmakerRef(12),
            report: frozen.clone(),
        });
    });
    back.assert_unsettled("matchmaker 12 froze generation 0 and never learned");
    // Without its successor, the set in force itself is frozen, and a member
    // that is down does not excuse a handover that was left half done.
    let half = (10..13).fold(Journal::new(), |journal, id| {
        journal.matchmaker(id, frozen.clone())
    });
    let half = quiet(&Journal::new(), &half, |h| {
        for id in 10..13 {
            h.push(down(id));
        }
    });
    half.assert_unsettled("a handover was left half done");
}

#[test]
fn a_deposed_leader_that_never_steps_down_is_red() {
    let deposed = NodeReport {
        ballot: Ballot {
            round: 3,
            node: 2,
            step: 0,
        },
        ..leads(&[1, 2, 3])
    };
    settled_with(&Journal::new().node(2, deposed)).assert_unsettled("nodes [1, 2] all lead");
}

#[test]
fn a_booked_spare_that_never_joins_is_red() {
    // The move booked spare 4 in place of 3 and ended on a quorum of 1 and
    // 2, but 4 still believes the old configuration.
    let after = Journal::new()
        .node(1, leads(&[1, 2, 4]))
        .node(2, follows(&[1, 2, 4]))
        .node(
            4,
            NodeReport {
                since: Ballot {
                    round: 2,
                    node: 1,
                    step: 0,
                },
                ..follows(&[1, 2, 3])
            },
        )
        .node(
            3,
            NodeReport {
                ..follows(&[1, 2, 4])
            },
        );
    let h = quiet(&Journal::new(), &after, |h| {
        h.push(Event::Retired {
            acceptor: AcceptorId(3),
        });
    });
    h.assert_unsettled("member 4 does not follow the configuration in force");
}

#[test]
fn a_member_silent_after_the_faults_is_red() {
    let leader = NodeReport {
        leading: Some(LeadReport {
            settled: true,
            prior: Vec::new(),
            missed: vec![(AcceptorId(3), 2)],
        }),
        ..follows(&[1, 2, 3])
    };
    settled_with(&Journal::new().node(1, leader)).assert_unsettled("members [3] missed 2");
}

/// The judge calls a member silent when the controllers of the run do.
#[test]
fn a_member_that_missed_one_window_is_silent_only_when_the_controllers_say_so() {
    let leader = NodeReport {
        leading: Some(LeadReport {
            settled: true,
            prior: Vec::new(),
            missed: vec![(AcceptorId(3), 1)],
        }),
        ..follows(&[1, 2, 3])
    };
    let after = Journal::new().node(1, leader);
    settled_with(&after).assert_green();
    quiet(&Journal::new(), &after, |h| {
        h.push(Event::Pace {
            window_ms: 1,
            silent_windows: 1,
        });
    })
    .assert_unsettled("members [3] missed 1");
}

#[test]
fn a_task_that_reports_nothing_after_the_faults_is_red() {
    let mut after = Journal::new();
    after.nodes.retain(|(id, _)| *id != 2);
    settled_with(&after).assert_unsettled("member 2 reported nothing since the faults stopped");
    let mut after = Journal::new();
    after.matchmakers.retain(|(id, _)| *id != 11);
    settled_with(&after)
        .assert_unsettled("matchmaker 11 reported nothing since the faults stopped");
}

#[test]
fn a_wiped_member_is_red() {
    let wiped = |h: &mut History| {
        h.push(Event::Wiped {
            acceptor: AcceptorId(3),
        });
    };
    let mut after = Journal::new();
    after.nodes.retain(|(id, _)| *id != 3);
    let h = quiet(&Journal::new(), &after, wiped);
    h.assert_unsettled("wiped nodes [3] are members, and spares [4] are free");
    // With no spare left (a matchmaker holds spare 4 retired), a
    // wiped member is still a heal that did not end: the fault engine keeps
    // a spare for each lost member (the node pool).
    let held = MatchmakerReport {
        retired: nodes(&[4]),
        ..serves()
    };
    let held = after.matchmaker(10, held);
    let h = quiet(&Journal::new(), &held, wiped);
    h.assert_unsettled("wiped nodes [3] are members, and spares [] are free");
}

/// A quiet tail where the matchmakers report `set(round)` before each poll.
fn matchmaker_sets_change(set: impl Fn(u64) -> MatchmakerReport) -> Settle {
    let after = Journal::new();
    let (mut h, _) = start();
    after.report(&mut h);
    h.push(PACE);
    h.push(Event::Quiet);
    after.report(&mut h);
    for round in 1..=STEADY_WINDOWS * 2 {
        for id in 10..13 {
            h.push(Event::MatchmakerReport {
                matchmaker: MatchmakerRef(id),
                report: set(round),
            });
        }
        h.push(Event::Poll);
    }
    Settle::of(&h.events)
}

#[test]
fn a_change_of_the_matchmaker_set_restarts_the_steady_count() {
    // A new generation between each two polls.
    let judge = matchmaker_sets_change(|generation| MatchmakerReport {
        generation,
        ..serves()
    });
    assert_eq!(judge.steady_ms(), Some(0));
    assert!(!judge.steady());
    // The same generation, with other members between each two polls.
    let judge = matchmaker_sets_change(|round| MatchmakerReport {
        members: matchmakers(&[10, 11, 12 + round % 2]),
        ..serves()
    });
    assert_eq!(judge.steady_ms(), Some(0));
    assert!(!judge.steady());
}

#[test]
fn a_matchmaker_set_outside_the_pool_of_the_topology_is_red() {
    let h = quiet(&Journal::new(), &Journal::new(), |h| {
        h.push(Event::MatchmakerPool(vec![TaskId(10), TaskId(11)]));
    });
    h.assert_unsettled("names matchmakers [12] outside the pool of the topology");
    quiet(&Journal::new(), &Journal::new(), |h| {
        h.push(Event::MatchmakerPool(vec![
            TaskId(10),
            TaskId(11),
            TaskId(12),
        ]));
    })
    .assert_green();
}

#[test]
fn a_matchmaker_set_with_a_matchmaker_that_joined_is_green() {
    // The topology drew matchmakers 10 and 11; matchmaker 12 joined later.
    quiet(&Journal::new(), &Journal::new(), |h| {
        h.push(Event::MatchmakerPool(vec![TaskId(10), TaskId(11)]));
        h.push(Event::MatchmakerJoined {
            matchmaker: MatchmakerRef(12),
        });
    })
    .assert_green();
    // Matchmaker 13 joined, not 12: the set still names 12 from nowhere.
    let h = quiet(&Journal::new(), &Journal::new(), |h| {
        h.push(Event::MatchmakerPool(vec![TaskId(10), TaskId(11)]));
        h.push(Event::MatchmakerJoined {
            matchmaker: MatchmakerRef(13),
        });
    });
    h.assert_unsettled("names matchmakers [12] outside the pool of the topology");
}

#[test]
fn a_journal_that_does_not_stay_settled_is_red() {
    // The leader takes a new ballot between each two polls: every poll
    // finds the journal settled, and it never stays so.
    let after = Journal::new();
    let (mut h, [b1, b2, b3]) = start();
    after.report(&mut h);
    h.push(PACE);
    h.push(Event::Quiet);
    after.report(&mut h);
    for round in 6..6 + STEADY_WINDOWS * 2 {
        let ballot = Ballot {
            round,
            node: 1,
            step: 0,
        };
        for (id, report) in &after.nodes {
            h.push(Event::NodeReport {
                acceptor: AcceptorId(*id),
                report: NodeReport {
                    ballot,
                    ..report.clone()
                },
            });
        }
        h.push(Event::Poll);
    }
    let b4 = fourth(b3);
    h.call(
        READER,
        Operation::Write {
            leader: L1,
            seq: Seq(3),
            blocks: vec![b4],
        },
        Answer::Written {
            seq: Seq(3),
            count: 1,
        },
    );
    h.call(
        READER,
        Operation::Read {
            from: Seq(0),
            max: 64,
        },
        Answer::Records {
            from: Seq(0),
            blocks: vec![b1, b2, b3, b4],
            view: view(L1, 4, 0),
        },
    );
    h.assert_unsettled("stayed settled in one leadership for 0 ms");
    assert!(!Settle::of(&h.events).steady());
}

#[test]
fn a_quiet_tail_with_no_poll_or_no_window_is_red() {
    let without = |drop: fn(&Event) -> bool| {
        let mut h = History::default();
        for stamped in settled_with(&Journal::new()).events {
            if !drop(&stamped.event) {
                h.push(stamped.event);
            }
        }
        h
    };
    without(|event| *event == Event::Poll)
        .assert_unsettled("the quiet tail never polled the journal");
    without(|event| matches!(event, Event::Pace { .. }))
        .assert_unsettled("no window of beats was recorded");
}

#[test]
fn no_write_after_the_faults_is_red() {
    let (mut h, [_, b2, b3]) = start();
    Journal::new().report(&mut h);
    h.push(PACE);
    h.push(Event::Quiet);
    Journal::new().report(&mut h);
    polls(&mut h);
    h.call(
        READER,
        Operation::Read {
            from: Seq(1),
            max: 64,
        },
        Answer::Records {
            from: Seq(1),
            blocks: vec![b2, b3],
            view: view(L1, 3, 1),
        },
    );
    h.assert_unsettled("no write sent after the faults stopped was acknowledged");
}

#[test]
fn a_node_that_left_is_a_spare_again() {
    // A leader named node 5, and node 5 left: the controller offers it, so
    // the tail books it, and the journal is settled while it waits. A
    // matchmaker that holds it retired makes it no spare.
    let before = Journal::new()
        .node(1, leads(&[1, 2, 5]))
        .node(5, follows(&[1, 2, 5]));
    let after = Journal::new().node(5, follows(&[1, 2, 3]));
    let h = quiet(&before, &after, |_| {});
    assert_eq!(Settle::of(&h.events).spares_again(), nodes(&[5]));
    assert_eq!(h.verdict("settle"), Verdict::Green);
    let held = after.matchmaker(
        10,
        MatchmakerReport {
            retired: nodes(&[5]),
            ..serves()
        },
    );
    let h = quiet(&before, &held, |_| {});
    assert_eq!(Settle::of(&h.events).spares_again(), Vec::new());
    h.assert_unsettled(
        "nodes [5] are held retired by a matchmaker or asked to retire, and did not retire",
    );
}

#[test]
fn a_spare_that_does_not_report_a_whole_store_is_unsettled() {
    // Node 5 left, and its last report says that its scrub has not read
    // all its store: a move may not name it yet (departure M12).
    let before = Journal::new()
        .node(1, leads(&[1, 2, 5]))
        .node(5, follows(&[1, 2, 5]));
    let scrubbing = Journal::new().node(
        5,
        NodeReport {
            whole: false,
            ..follows(&[1, 2, 3])
        },
    );
    let h = quiet(&before, &scrubbing, |_| {});
    h.assert_unsettled("spares [5] do not report a whole store");
    let whole = Journal::new().node(5, follows(&[1, 2, 3]));
    let h = quiet(&before, &whole, |_| {});
    assert_eq!(h.verdict("settle"), Verdict::Green);
}

/// The stores of `nodes` make the chosen index `slot` durable.
fn chooses(h: &mut History, nodes: &[u64], slot: u64) {
    for acceptor in nodes.iter().copied().map(AcceptorId) {
        h.push(Event::Persists {
            acceptor,
            writes: vec![NodeWrite::ChosenIndex(slot)],
        });
        h.push(Event::Persisted { acceptor });
    }
}

/// The quiet tail of [`Journal::new`] whose last write is chosen at slot 7:
/// `before` comes before that write, and `after` after it.
fn last_write_chosen(
    before: impl FnOnce(&mut History),
    after: impl FnOnce(&mut History),
) -> History {
    let mut h = quiet(&Journal::new(), &Journal::new(), |h| {
        chooses(h, &[1, 2, 3], 6);
        before(h);
        chooses(h, &[1], 7);
    });
    after(&mut h);
    h.push(Event::Poll);
    h
}

#[test]
fn a_member_that_does_not_learn_the_log_is_unsettled() {
    let rule = "members [(3, Some(6))] (node, chosen index) did not learn the log up to slot 7";
    last_write_chosen(|_| {}, |h| chooses(h, &[2], 7)).assert_unsettled(rule);
    // A batch that is not durable yet teaches nothing.
    last_write_chosen(
        |_| {},
        |h| {
            chooses(h, &[2], 7);
            h.push(Event::Persists {
                acceptor: AcceptorId(3),
                writes: vec![NodeWrite::ChosenIndex(7)],
            });
        },
    )
    .assert_unsettled(rule);
    // A node that boots without its chosen index must learn it again.
    last_write_chosen(
        |_| {},
        |h| {
            chooses(h, &[2, 3], 7);
            h.push(Event::StoreRead {
                acceptor: AcceptorId(3),
                image: Box::default(),
            });
        },
    )
    .assert_unsettled("members [(3, None)]");
}

#[test]
fn a_member_that_learns_the_log_settles() {
    let h = last_write_chosen(|_| {}, |h| chooses(h, &[2, 3], 7));
    assert_eq!(h.verdict("settle"), Verdict::Green);
    // Node 3 takes the trimmed state of a peer, up to slot 7.
    let h = last_write_chosen(
        |_| {},
        |h| {
            chooses(h, &[2], 7);
            let acceptor = AcceptorId(3);
            let writes = vec![NodeWrite::Trim {
                floor: 8,
                state: Some(1),
                jump: true,
            }];
            h.push(Event::Persists { acceptor, writes });
            h.push(Event::Persisted { acceptor });
        },
    );
    assert_eq!(h.verdict("settle"), Verdict::Green);
    // Node 1 hands its store a chosen index and stops before it is durable:
    // the crash loses the vote and the index, so no member owes that slot.
    let h = last_write_chosen(
        |h| {
            let acceptor = AcceptorId(1);
            let writes = vec![NodeWrite::ChosenIndex(62)];
            h.push(Event::Persists { acceptor, writes });
            h.push(Event::StoreRead {
                acceptor,
                image: Box::default(),
            });
        },
        |h| chooses(h, &[2, 3], 7),
    );
    assert_eq!(h.verdict("settle"), Verdict::Green);
    // Node 5 is no member: its place in the log does not count.
    let h = last_write_chosen(|h| chooses(h, &[5], 2), |h| chooses(h, &[2, 3], 7));
    assert_eq!(h.verdict("settle"), Verdict::Green);
}

#[test]
fn a_node_that_the_operator_asked_to_retire_must_retire() {
    // The operator asked node 5, which left, to retire: it is no spare
    // again, and only its retirement settles the journal.
    let left = Journal::new().node(5, follows(&[1, 2, 3]));
    let asked = |h: &mut History| {
        h.push(Event::Decommissioned {
            acceptor: AcceptorId(5),
        });
    };
    let h = quiet(&left, &left, asked);
    assert_eq!(Settle::of(&h.events).spares_again(), Vec::new());
    assert_eq!(Settle::of(&h.events).to_retire(), nodes(&[5]));
    h.assert_unsettled(
        "nodes [5] are held retired by a matchmaker or asked to retire, and did not retire",
    );
    let h = quiet(&left, &left, |h| {
        asked(h);
        h.push(Event::Retired {
            acceptor: AcceptorId(5),
        });
    });
    assert_eq!(h.verdict("settle"), Verdict::Green);
}

/// Rule 11: node 3 must leave although it works, and node 4 is a spare.
#[test]
fn a_node_that_must_leave_goes_when_a_spare_can_take_its_place() {
    let leaves = |id: u64| Event::Leaves {
        acceptor: AcceptorId(id),
    };
    let retired = |id: u64| Event::Retired {
        acceptor: AcceptorId(id),
    };
    // It is still a member.
    let member = Journal::new().node(4, follows(&[1, 2, 3]));
    let h = quiet(&member, &member, |h| {
        h.push(leaves(3));
    });
    h.assert_unsettled("members [AcceptorId(3)] must leave, and spares [4] can take their place");
    // No spare can take its place: the only one must go too, or retired.
    let h = quiet(&member, &member, |h| {
        h.push(leaves(3));
        h.push(leaves(4));
    });
    h.assert_unsettled("nodes [AcceptorId(4)] had to leave, and did not retire");
    let h = quiet(&member, &member, |h| {
        h.push(leaves(3));
        h.push(retired(4));
    });
    assert_eq!(h.verdict("settle"), Verdict::Green);
    // It left, and is no spare again: only its retirement settles the journal.
    let left = Journal::new().node(5, follows(&[1, 2, 3]));
    let h = quiet(&left, &left, |h| {
        h.push(leaves(5));
    });
    assert_eq!(Settle::of(&h.events).spares_again(), Vec::new());
    h.assert_unsettled("nodes [AcceptorId(5)] had to leave, and did not retire");
    let h = quiet(&left, &left, |h| {
        h.push(leaves(5));
        h.push(retired(5));
    });
    assert_eq!(h.verdict("settle"), Verdict::Green);
}

#[test]
fn a_node_that_left_after_it_voted_is_a_spare_again() {
    // Node 5 voted, left and restarted: its store keeps its vote, and it is
    // a spare again all the same (departure M3).
    let voted = Journal::new().node(5, follows(&[1, 2, 3]));
    let h = quiet(&voted, &voted, |h| {
        h.push(Event::VoteSent {
            acceptor: AcceptorId(5),
            slot: 0,
            ballot: Ballot {
                round: 1,
                node: 1,
                step: 0,
            },
            value: 7,
        });
    });
    assert_eq!(Settle::of(&h.events).spares_again(), nodes(&[5]));
    assert_eq!(h.verdict("settle"), Verdict::Green);
}

#[test]
fn a_spare_that_only_a_campaign_that_lost_named_stays_a_spare() {
    // Node 2 believes a target that a campaign that lost registered, which
    // names spare 4; no leader named 4 (#1718 (a spare stays a spare)). It
    // is no node that left, and it is a spare.
    let lost = Journal::new().node(2, follows(&[1, 2, 4]));
    let h = quiet(&lost, &lost, |_| {});
    assert_eq!(Settle::of(&h.events).spares_again(), Vec::new());
    let wiped = |h: &mut History| {
        h.push(Event::Wiped {
            acceptor: AcceptorId(3),
        });
    };
    let mut after = Journal::new();
    after.nodes.retain(|(id, _)| *id != 3);
    let h = quiet(&lost, &after, wiped);
    h.assert_unsettled("wiped nodes [3] are members, and spares [4] are free");
}

/// The set in force follows a chosen successor as soon as a member of the
/// set it replaces writes it, before any of its members serves. A stale
/// report of an older
/// generation moves nothing back.
#[test]
fn the_set_in_force_follows_a_chosen_successor() {
    let registry = Registry::default();
    let report = |matchmaker: u64, report: MatchmakerReport| Event::MatchmakerReport {
        matchmaker: MatchmakerRef(matchmaker),
        report,
    };
    registry.record(1, report(10, serves()));
    assert_eq!(registry.matchmakers_in_force(), matchmakers(&[10, 11, 12]));
    // Frozen, no successor yet: the set in force stays.
    let stopped = MatchmakerReport {
        active: false,
        stopped: true,
        ..serves()
    };
    registry.record(2, report(10, stopped));
    assert_eq!(registry.matchmakers_in_force(), matchmakers(&[10, 11, 12]));
    // The decree chose {11}; matchmaker 10 wrote it.
    registry.record(
        3,
        Event::SetChosen {
            matchmaker: MatchmakerRef(10),
            generation: 1,
            members: matchmakers(&[11]),
        },
    );
    assert_eq!(registry.matchmakers_in_force(), matchmakers(&[11]));
    // A late report that generation 0 serves moves nothing back.
    registry.record(4, report(12, serves()));
    assert_eq!(registry.matchmakers_in_force(), matchmakers(&[11]));
}

#[test]
fn a_read_that_sees_a_first_seq_below_an_earlier_truncate_is_red() {
    let (mut h, [b1, b2, b3]) = start();
    h.call(
        OTHER,
        Operation::Truncate {
            leader: L1,
            up_to: Seq(1),
            seen: Seq(3),
        },
        Answer::Trimmed(view(L1, 3, 1)),
    );
    // The read is sent after the truncate was answered, and sees the
    // journal start at 0 again.
    let at = h.call(
        OTHER,
        Operation::Read {
            from: Seq(0),
            max: 16,
        },
        Answer::Records {
            from: Seq(0),
            blocks: vec![b1, b2, b3],
            view: view(L1, 3, 0),
        },
    );
    h.assert_red("fresh reads", at, "sees first_seq");
}

#[test]
fn a_write_under_a_leader_that_nobody_named_is_red() {
    let (mut h, [_, _, b3]) = start();
    let at = h.call(
        WRITER,
        Operation::Write {
            leader: LeaderUuid(33),
            seq: Seq(3),
            blocks: vec![Block {
                n: 4,
                prev: b3.digest(),
                nonce: 4,
                pad: 0,
            }],
        },
        Answer::Written {
            seq: Seq(3),
            count: 1,
        },
    );
    h.assert_red(
        "fence",
        at,
        "which no SetLeader that may have applied named",
    );
}

#[test]
fn a_deposed_leader_that_truncates_is_red() {
    let (mut h, _) = start();
    h.call(
        OTHER,
        Operation::SetLeader {
            new: Some(L2),
            old: Some(L1),
        },
        Answer::Leader(view(L2, 3, 0)),
    );
    let at = h.call(
        WRITER,
        Operation::Truncate {
            leader: L1,
            up_to: Seq(1),
            seen: Seq(3),
        },
        Answer::Trimmed(view(L2, 3, 1)),
    );
    h.assert_red("fence", at, "was replaced");
}

#[test]
fn a_written_answer_at_another_position_breaks_the_chain() {
    let (mut h, [_, _, b3]) = start();
    let op = Operation::Write {
        leader: L1,
        seq: Seq(3),
        blocks: vec![Block {
            n: 4,
            prev: b3.digest(),
            nonce: 4,
            pad: 0,
        }],
    };
    let call = h.send(WRITER, op);
    // Pushed by hand: the history would record the chain at the answer's
    // position.
    let at = h.push(Event::Answer {
        client: WRITER,
        call,
        answer: Answer::Written {
            seq: Seq(4),
            count: 1,
        },
    });
    h.assert_red("chain", at, "the answer says");
}

#[test]
fn an_answer_of_another_kind_than_its_call_breaks_the_chain() {
    let (mut h, _) = start();
    let at = h.call(
        OTHER,
        Operation::Read {
            from: Seq(0),
            max: 16,
        },
        Answer::Trimmed(view(L1, 3, 0)),
    );
    h.assert_red("chain", at, "and its answer is");
}

#[test]
fn a_chain_of_zero_blocks_is_red() {
    let (mut h, _) = start();
    let at = h.push(Event::AppendBlock {
        client: WRITER,
        n: 0,
        h: Digest::EMPTY,
    });
    h.assert_red("chain", at, "a chain of 0 blocks");
}

#[test]
fn a_promise_that_goes_down_is_red() {
    let (mut h, _) = start();
    let at = h.push(Event::Promise {
        acceptor: AcceptorId(1),
        ballot: Ballot {
            round: 0,
            node: 1,
            step: 0,
        },
    });
    h.assert_red("votes", at, "after it promised");
}

#[test]
fn a_write_under_a_leader_that_a_view_showed_replaced_is_red() {
    // The SetLeader that replaced L1 has no answer (message faults), but a
    // read shows L2 as the leader: the call applied, and L1 was replaced.
    let (mut h, [_, _, b3]) = start();
    h.call(
        OTHER,
        Operation::SetLeader {
            new: Some(L2),
            old: Some(L1),
        },
        Answer::Unknown,
    );
    h.call(
        OTHER,
        Operation::Read {
            from: Seq(2),
            max: 1,
        },
        Answer::Records {
            from: Seq(2),
            blocks: vec![b3],
            view: view(L2, 3, 0),
        },
    );
    let at = h.call(
        WRITER,
        Operation::Write {
            leader: L1,
            seq: Seq(3),
            blocks: vec![fourth(b3)],
        },
        Answer::Written {
            seq: Seq(3),
            count: 1,
        },
    );
    h.assert_red("fence", at, "was replaced");
}

#[test]
fn a_view_proves_nothing_when_two_calls_named_its_leader() {
    // Two odd calls named L2 as new, from L1 and from another uuid: the
    // view of L2 does not say which one applied.
    let (mut h, [_, _, b3]) = start();
    for old in [L1, LeaderUuid(98)] {
        h.call(
            OTHER,
            Operation::SetLeader {
                new: Some(L2),
                old: Some(old),
            },
            Answer::Unknown,
        );
    }
    h.call(
        OTHER,
        Operation::Read {
            from: Seq(2),
            max: 1,
        },
        Answer::Records {
            from: Seq(2),
            blocks: vec![b3],
            view: view(L2, 3, 0),
        },
    );
    h.call(
        WRITER,
        Operation::Write {
            leader: L1,
            seq: Seq(3),
            blocks: vec![fourth(b3)],
        },
        Answer::Written {
            seq: Seq(3),
            count: 1,
        },
    );
    assert_eq!(h.verdict("fence"), Verdict::Green);
}

#[test]
fn a_refused_set_leader_makes_nobody_the_leader() {
    let (mut h, [_, _, b3]) = start();
    let l3 = LeaderUuid(33);
    h.call(
        OTHER,
        Operation::SetLeader {
            new: Some(l3),
            old: Some(L1),
        },
        Answer::LeaderRefused(view(L1, 3, 0)),
    );
    let at = h.call(
        WRITER,
        Operation::Write {
            leader: l3,
            seq: Seq(3),
            blocks: vec![fourth(b3)],
        },
        Answer::Written {
            seq: Seq(3),
            count: 1,
        },
    );
    h.assert_red(
        "fence",
        at,
        "which no SetLeader that may have applied named",
    );
}

#[test]
fn a_read_that_sees_a_replaced_leader_is_red() {
    let (mut h, [_, _, b3]) = start();
    h.call(
        OTHER,
        Operation::SetLeader {
            new: Some(L2),
            old: Some(L1),
        },
        Answer::Leader(view(L2, 3, 0)),
    );
    let at = h.call(
        WRITER,
        Operation::Read {
            from: Seq(2),
            max: 1,
        },
        Answer::Records {
            from: Seq(2),
            blocks: vec![b3],
            view: view(L1, 3, 0),
        },
    );
    h.assert_red("fresh reads", at, "sees leader 0xb, which event");
}

#[test]
fn a_read_in_flight_across_a_set_leader_may_see_the_old_leader() {
    let (mut h, [_, _, b3]) = start();
    let read = Operation::Read {
        from: Seq(2),
        max: 1,
    };
    let call = h.send(WRITER, read.clone());
    h.call(
        OTHER,
        Operation::SetLeader {
            new: Some(L2),
            old: Some(L1),
        },
        Answer::Leader(view(L2, 3, 0)),
    );
    h.answer(
        WRITER,
        call,
        read,
        Answer::Records {
            from: Seq(2),
            blocks: vec![b3],
            view: view(L1, 3, 0),
        },
    );
    assert_eq!(h.verdict("fresh reads"), Verdict::Green);
}

#[test]
fn a_change_refused_round_exhausted_is_red() {
    let (h, at) = change_answered(
        Change::Reconfigure {
            since: ConfigTag(1, 1, 0),
            members: vec![TaskId(0), TaskId(1), TaskId(3)],
        },
        ChangeAnswer::Refused("round exhausted"),
    );
    h.assert_red("inputs", at, "exhaust the round space");
}

#[test]
fn a_pool_other_than_the_drawn_one_is_red() {
    // The topology drew nodes 0 to 4; the journal answers a pool of 0 to 3.
    let (mut h, _) = start();
    h.push(Event::Pool((0..5).map(TaskId).collect()));
    let at = h.push(Event::Change {
        change: Change::Members,
        answer: members(),
    });
    h.assert_red("inputs", at, "the one that the topology drew");
}

#[test]
fn a_pool_with_a_node_that_joined_is_green() {
    // The topology drew nodes 0 to 2; node 3 joined later, and the journal
    // answers a pool of 0 to 3.
    let (mut h, _) = start();
    h.push(Event::Pool((0..3).map(TaskId).collect()));
    h.push(Event::Joined {
        acceptor: AcceptorId(3),
    });
    h.push(Event::Change {
        change: Change::Members,
        answer: members(),
    });
    assert_eq!(h.verdict("inputs"), Verdict::Green);
}

#[test]
fn a_pool_with_a_node_that_did_not_join_is_red() {
    // The topology drew nodes 0 to 2, and no node joined: node 3 in the
    // answered pool comes from nowhere.
    let (mut h, _) = start();
    h.push(Event::Pool((0..3).map(TaskId).collect()));
    let at = h.push(Event::Change {
        change: Change::Members,
        answer: members(),
    });
    h.assert_red("inputs", at, "the nodes that joined since");
}

#[test]
fn a_move_onto_a_node_that_joined_is_judged_on_the_grown_pool() {
    // Node 9 joined: a move that names it is inside the pool.
    let (mut h, _) = start();
    h.push(Event::Pool((0..4).map(TaskId).collect()));
    h.push(Event::Joined {
        acceptor: AcceptorId(9),
    });
    h.push(Event::Change {
        change: Change::Reconfigure {
            since: ConfigTag(1, 1, 0),
            members: vec![TaskId(0), TaskId(1), TaskId(9)],
        },
        answer: ChangeAnswer::Started(ConfigTag(2, 1, 0)),
    });
    assert_eq!(h.verdict("inputs"), Verdict::Green);
}

#[test]
fn a_move_outside_the_drawn_pool_is_judged_on_the_drawn_pool() {
    // The pool is the drawn one even before any Members answer: node 9 is
    // outside it, and the move starts.
    let (mut h, _) = start();
    h.push(Event::Pool((0..4).map(TaskId).collect()));
    let at = h.push(Event::Change {
        change: Change::Reconfigure {
            since: ConfigTag(1, 1, 0),
            members: vec![TaskId(0), TaskId(9)],
        },
        answer: ChangeAnswer::Started(ConfigTag(2, 1, 0)),
    });
    h.assert_red("inputs", at, "outside the pool is refused");
}

/// The result of request `request` of `client`, with `outcome`.
fn reply(client: u64, request: u64, outcome: &str) -> Event {
    reply_in(0, client, request, outcome)
}

/// [`reply`], of a request that was chosen in `slot`.
fn reply_in(slot: u64, client: u64, request: u64, outcome: &str) -> Event {
    Event::Reply {
        client,
        request,
        slot,
        outcome: outcome.to_owned(),
    }
}

#[test]
fn copies_of_a_request_with_one_outcome_are_green() {
    let mut h = correct();
    // A result to an unbatcher and a copy answered from the client table
    // name the same outcome; another request names its own.
    h.push(reply(7, 1, "Accepted { seq: 3, count: 1 }"));
    h.push(reply(7, 1, "Accepted { seq: 3, count: 1 }"));
    h.push(reply(7, 2, "Refused"));
    h.push(reply(8, 1, "Refused"));
    h.assert_green();
}

#[test]
fn a_request_that_runs_two_times_is_red() {
    let mut h = correct();
    h.push(reply(7, 1, "Accepted { seq: 3, count: 1 }"));
    let at = h.push(reply(7, 1, "Duplicate { seq: 3, count: 1 }"));
    h.assert_red("once", at, "ran two times");
}

/// A block of writer `writer`, its `k`-th: blocks of many writers form no
/// chain, and the nonce names the writer and the write.
fn many_block(writer: u64, k: u64) -> Block {
    Block {
        n: 0,
        prev: Digest::EMPTY,
        nonce: (writer + 1) << 40 | k,
        pad: 0,
    }
}

/// A write of many writers: the unset uuid, no position.
fn append(blocks: Vec<Block>) -> Operation {
    Operation::Write {
        leader: LeaderUuid(0),
        seq: Seq(0),
        blocks,
    }
}

/// A view of a journal with no leader.
fn many_view(next: u64, first: u64) -> View {
    View {
        leader: None,
        next_seq: Seq(next),
        first_seq: Seq(first),
    }
}

/// Two writers append at once on a journal with no leader: `WRITER` writes
/// two blocks, then `OTHER` one, each acknowledged where the journal put
/// it.
fn many_start() -> (History, [Block; 3]) {
    let mut h = History::default();
    h.push(Event::Writers(Writers::Many));
    let (a1, a2, b1) = (many_block(0, 0), many_block(0, 1), many_block(1, 0));
    h.call(
        WRITER,
        append(vec![a1, a2]),
        Answer::Written {
            seq: Seq(0),
            count: 2,
        },
    );
    h.call(
        OTHER,
        append(vec![b1]),
        Answer::Written {
            seq: Seq(2),
            count: 1,
        },
    );
    (h, [a1, a2, b1])
}

#[test]
fn a_correct_history_of_many_writers_is_green() {
    let (mut h, [a1, a2, b1]) = many_start();
    h.call(
        OTHER,
        Operation::Truncate {
            leader: LeaderUuid(0),
            up_to: Seq(1),
            seen: Seq(3),
        },
        Answer::Trimmed(many_view(3, 1)),
    );
    // A write sent while another one is out may land before it.
    let a3 = many_block(0, 2);
    let b2 = many_block(1, 1);
    let early = h.send(WRITER, append(vec![a3]));
    h.call(
        OTHER,
        append(vec![b2]),
        Answer::Written {
            seq: Seq(3),
            count: 1,
        },
    );
    h.answer(
        WRITER,
        early,
        append(vec![a3]),
        Answer::Written {
            seq: Seq(4),
            count: 1,
        },
    );
    // An unknown write lands once, or never.
    h.call(WRITER, append(vec![many_block(0, 3)]), Answer::Unknown);
    tail(&mut h, 1, vec![a2, b1, b2, a3], many_view(5, 1));
    let _ = a1;
    h.assert_green();
}

/// The blocks that one client writes first in two journals differ only by the
/// journal that their nonce names. A read of one journal that gives the block
/// of the other is red, with one writer or many, also when nobody knows how the
/// write at that position ended.
#[test]
fn a_block_of_another_journal_is_red() {
    let first = |journal| Block {
        n: 1,
        prev: Digest::EMPTY,
        nonce: Block::nonce_of(JournalRef(journal), WRITER, 0),
        pad: 0,
    };
    for (judge, writers, leader) in [
        ("chain", Writers::One, L1),
        ("writers", Writers::Many, LeaderUuid(0)),
    ] {
        for shown in [1, 2] {
            let mut h = History::default();
            h.push(Event::Writers(writers));
            let write = Operation::Write {
                leader,
                seq: Seq(0),
                blocks: vec![first(1)],
            };
            h.call(WRITER, write, Answer::Unknown);
            let at = h.call(
                OTHER,
                Operation::Read {
                    from: Seq(0),
                    max: 1,
                },
                Answer::Records {
                    from: Seq(0),
                    blocks: vec![first(shown)],
                    view: many_view(1, 0),
                },
            );
            if shown == 1 {
                assert_eq!(h.verdict(judge), Verdict::Green);
            } else {
                h.assert_red(judge, at, "which no write of this journal sent");
            }
        }
    }
}

#[test]
fn a_write_of_many_writers_that_lands_twice_is_red() {
    let (mut h, [a1, a2, b1]) = many_start();
    // The write of `WRITER` ran again at 3: its first block shows at 3.
    let at = tail(&mut h, 0, vec![a1, a2, b1, a1], many_view(4, 0));
    h.assert_red("writers", at, "lands twice, or in pieces");
}

#[test]
fn a_write_of_many_writers_in_pieces_is_red() {
    let (mut h, [a1, _, b1]) = many_start();
    let at = tail(&mut h, 0, vec![a1, b1], many_view(2, 0));
    h.assert_red("writers", at, "lands twice, or in pieces");
}

#[test]
fn a_block_that_no_writer_sent_is_red() {
    let (mut h, [a1, a2, b1]) = many_start();
    let at = tail(
        &mut h,
        0,
        vec![a1, a2, b1, many_block(7, 0)],
        many_view(4, 0),
    );
    h.assert_red("writers", at, "which no write of this journal sent");
}

#[test]
fn a_refused_write_of_many_writers_that_shows_is_red() {
    let (mut h, [a1, a2, b1]) = many_start();
    let huge = many_block(0, 5);
    h.call(
        WRITER,
        Operation::Write {
            leader: L1,
            seq: Seq(0),
            blocks: vec![huge],
        },
        Answer::Refused(many_view(3, 0)),
    );
    let at = tail(&mut h, 0, vec![a1, a2, b1, huge], many_view(4, 0));
    h.assert_red("writers", at, "was refused");
}

#[test]
fn a_write_of_many_writers_below_an_earlier_acknowledged_write_is_red() {
    let (mut h, _) = many_start();
    // Sent after the write that ends at 3 was acknowledged, and placed at 1.
    let at = h.call(
        WRITER,
        append(vec![many_block(0, 9)]),
        Answer::Written {
            seq: Seq(1),
            count: 1,
        },
    );
    h.assert_red("writers", at, "was sent after a write that ends at 3");
}

#[test]
fn a_duplicate_answer_on_many_writers_is_red() {
    let (mut h, _) = many_start();
    let at = h.call(
        WRITER,
        append(vec![many_block(0, 9)]),
        Answer::Duplicate {
            seq: Seq(3),
            count: 1,
        },
    );
    h.assert_red("writers", at, "is judged for no retry");
    h.assert_red("inputs", at, "names no position");
}

/// A write of one block at position `seq` under `leader`, answered `answer`.
fn write_one(h: &mut History, leader: LeaderUuid, seq: u64, block: Block, answer: Answer) -> u64 {
    h.call(
        WRITER,
        Operation::Write {
            leader,
            seq: Seq(seq),
            blocks: vec![block],
        },
        answer,
    )
}

/// The `SetLeader` from `old` to `new`, that won, in a journal that ends at
/// `next`.
fn moves(h: &mut History, new: Option<LeaderUuid>, old: Option<LeaderUuid>, next: u64) -> u64 {
    h.call(
        WRITER,
        Operation::SetLeader { new, old },
        Answer::Leader(View {
            leader: new,
            ..many_view(next, 0)
        }),
    )
}

/// One record accepted at `seq`.
fn written(seq: u64) -> Answer {
    Answer::Written {
        seq: Seq(seq),
        count: 1,
    }
}

/// [`many_start`], then `WRITER` claims the journal under L1, writes one
/// block at 3, and releases it.
fn claimed_and_released() -> (History, Vec<Block>) {
    let (mut h, start) = many_start();
    let mut blocks = start.to_vec();
    moves(&mut h, Some(L1), None, 3);
    // The other writer does not know it yet: the journal refuses it.
    h.call(
        OTHER,
        append(vec![many_block(1, 7)]),
        Answer::Refused(view(L1, 3, 0)),
    );
    let fenced = many_block(0, 7);
    write_one(&mut h, L1, 3, fenced, written(3));
    blocks.push(fenced);
    moves(&mut h, None, Some(L1), 4);
    (h, blocks)
}

#[test]
fn a_journal_that_switches_between_one_writer_and_many_is_green() {
    let (mut h, mut blocks) = claimed_and_released();
    // Another write under L1 at 3, after the release: the position is taken.
    write_one(
        &mut h,
        L1,
        3,
        many_block(0, 8),
        Answer::Refused(many_view(4, 0)),
    );
    let open = many_block(1, 8);
    h.call(OTHER, append(vec![open]), written(4));
    blocks.push(open);
    // A second claim, under a new uuid.
    moves(&mut h, Some(L2), None, 5);
    let last = many_block(0, 9);
    write_one(&mut h, L2, 5, last, written(5));
    blocks.push(last);
    tail(&mut h, 0, blocks, view(L2, 6, 0));
    h.assert_green();
}

#[test]
fn a_write_under_no_leader_taken_after_a_claim_is_red() {
    let (mut h, _) = many_start();
    moves(&mut h, Some(L1), None, 3);
    let at = h.call(OTHER, append(vec![many_block(1, 9)]), written(3));
    h.assert_red("fence", at, "was replaced");
}

#[test]
fn a_write_under_a_leader_taken_after_its_release_is_red() {
    let (mut h, _) = claimed_and_released();
    let at = write_one(&mut h, L1, 4, many_block(0, 9), written(4));
    h.assert_red("fence", at, "was replaced");
}

#[test]
fn a_claim_that_leads_again_after_its_release_is_red() {
    // A copy of the claim of L1 ran again after the release: the claim was
    // sent once, so it leads once.
    let (mut h, blocks) = claimed_and_released();
    let at = h.call(
        OTHER,
        Operation::Read {
            from: Seq(0),
            max: 16,
        },
        Answer::Records {
            from: Seq(0),
            blocks,
            view: view(L1, 4, 0),
        },
    );
    h.assert_red("fresh reads", at, "was replaced");
}

#[test]
fn a_read_that_sees_no_leader_after_a_claim_is_red() {
    let (mut h, blocks) = many_start();
    moves(&mut h, Some(L1), None, 3);
    let at = h.call(
        OTHER,
        Operation::Read {
            from: Seq(0),
            max: 16,
        },
        Answer::Records {
            from: Seq(0),
            blocks: blocks.to_vec(),
            view: many_view(3, 0),
        },
    );
    h.assert_red("fresh reads", at, "sees no leader, which event");
}

#[test]
fn a_claim_from_no_leader_that_wins_twice_is_red() {
    let (mut h, _) = many_start();
    moves(&mut h, Some(L1), None, 3);
    let at = moves(&mut h, Some(L2), None, 3);
    h.assert_red("inputs", at, "was replaced before it was sent");
}

#[test]
fn a_write_under_a_uuid_that_nobody_claimed_is_red() {
    let (mut h, _) = many_start();
    let at = write_one(&mut h, L2, 3, many_block(0, 9), written(3));
    h.assert_red(
        "fence",
        at,
        "which no SetLeader that may have applied named",
    );
}

#[test]
fn a_call_under_no_leader_refused_with_no_leader_is_red() {
    let (mut h, _) = many_start();
    let at = h.call(
        WRITER,
        append(vec![many_block(0, 9)]),
        Answer::Refused(many_view(3, 0)),
    );
    h.assert_red("views", at, "refused with no reason");
    let (mut h, _) = many_start();
    let at = h.call(
        WRITER,
        Operation::Truncate {
            leader: LeaderUuid(0),
            up_to: Seq(1),
            seen: Seq(3),
        },
        Answer::TruncateRefused(many_view(3, 0)),
    );
    h.assert_red("views", at, "refused with no reason");
}

#[test]
fn a_write_of_many_writers_cut_by_another_write_is_red() {
    let (mut h, [a1, a2, b1]) = many_start();
    // An unknown write of two blocks: its first block shows at 3, and
    // another write sits at 4.
    let (c1, c2) = (many_block(2, 0), many_block(2, 1));
    h.call(WRITER, append(vec![c1, c2]), Answer::Unknown);
    let d1 = many_block(1, 5);
    h.call(OTHER, append(vec![d1]), Answer::Unknown);
    let at = tail(&mut h, 0, vec![a1, a2, b1, c1, d1], many_view(5, 0));
    h.assert_red("writers", at, "a write lands whole");
}

#[test]
fn a_read_that_ends_inside_a_write_of_many_writers_is_red() {
    let (mut h, [a1, a2, b1]) = many_start();
    let (c1, c2) = (many_block(2, 0), many_block(2, 1));
    h.call(WRITER, append(vec![c1, c2]), Answer::Unknown);
    let at = tail(&mut h, 0, vec![a1, a2, b1, c1], many_view(4, 0));
    h.assert_red("writers", at, "a write lands whole");
}

/// A request of the handle with client and id `handle` goes on the wire
/// as `wire`.
fn sent(h: &mut History, handle: (u64, u64), wire: (u64, u64)) -> u64 {
    h.push(Event::Sent { handle, wire })
}

#[test]
fn requests_of_pseudonyms_in_turn_are_green() {
    let mut h = History::default();
    // Two pseudonyms at once, each one request in flight.
    sent(&mut h, (1, 0), (1, 0));
    sent(&mut h, (2, 0), (2, 0));
    // A reply ends request 0 of pseudonym 1; its next id goes out.
    h.push(Event::Replied { wire: (1, 0) });
    sent(&mut h, (1, 1), (1, 1));
    // Pseudonym 2 gave up its request: its next id ends it.
    sent(&mut h, (2, 1), (2, 1));
    h.assert_green();
}

#[test]
fn two_requests_of_one_client_in_flight_are_red() {
    let mut h = History::default();
    // Two pseudonyms of the handle speak as one client on the wire.
    sent(&mut h, (1, 0), (9, 1));
    let at = sent(&mut h, (2, 0), (9, 2));
    h.assert_red("writers", at, "one request in flight for each client");
}

#[test]
fn a_client_speaks_again_once_its_reply_came() {
    let mut h = History::default();
    sent(&mut h, (1, 0), (9, 1));
    h.push(Event::Replied { wire: (9, 1) });
    sent(&mut h, (2, 0), (9, 2));
    h.assert_green();
}

#[test]
fn a_pseudonym_that_gave_up_speaks_again_on_its_wire_client() {
    let mut h = History::default();
    // Pseudonym 1 gives its request up at the call timeout; its next id
    // ends it, also with no reply.
    sent(&mut h, (1, 0), (9, 1));
    sent(&mut h, (1, 1), (9, 2));
    h.assert_green();
}

#[test]
fn another_pseudonym_on_a_client_whose_request_waits_is_red() {
    let mut h = History::default();
    sent(&mut h, (1, 0), (9, 1));
    sent(&mut h, (1, 1), (9, 2));
    // Request 1 of pseudonym 1 still waits on client 9.
    let at = sent(&mut h, (2, 0), (9, 3));
    h.assert_red("writers", at, "one request in flight for each client");
}

#[test]
fn a_reply_to_the_first_copy_ends_a_request_sent_under_two_wire_ids() {
    let mut h = History::default();
    // A copy under a new client, as the break of a re-send under a new id.
    sent(&mut h, (1, 0), (1, 0));
    sent(&mut h, (1, 0), (7, 0));
    h.push(Event::Replied { wire: (1, 0) });
    // A reply to a request never sent changes nothing.
    h.push(Event::Replied { wire: (5, 5) });
    sent(&mut h, (2, 0), (7, 1));
    h.assert_green();
}

/// A write of the block after the last block of [`quiet`], at its end.
fn fifth_write() -> Operation {
    let [_, _, b3] = chain();
    let b5 = Block {
        n: 5,
        prev: fourth(b3).digest(),
        nonce: 5,
        pad: 0,
    };
    Operation::Write {
        leader: L1,
        seq: Seq(4),
        blocks: vec![b5],
    }
}

/// A run with the replicas 30 and 31, where slot 6 is chosen before the faults
/// stop and `after` comes once they stopped, before the last write.
fn with_replicas(after: impl FnOnce(&mut History)) -> History {
    let (mut h, _) = start();
    h.push(Event::Replicas(vec![TaskId(30), TaskId(31)]));
    Journal::new().report(&mut h);
    chooses(&mut h, &[1, 2, 3], 6);
    holds(&mut h, 30, 7);
    holds(&mut h, 31, 2);
    h.push(PACE);
    h.push(Event::Quiet);
    Journal::new().report(&mut h);
    after(&mut h);
    polls(&mut h);
    h
}

/// The store of replica `task` holds each slot below `end`.
fn holds(h: &mut History, task: u16, end: u64) {
    let replica = TaskId(task);
    h.push(Event::ReplicaHolds { replica, end });
}

/// What the judge of the quiet tail still finds open in `h`.
fn open(h: &History) -> Vec<String> {
    Settle::of(&h.events).unsettled()
}

#[test]
fn a_replica_that_does_not_learn_the_log_is_unsettled() {
    let rule = |end: u64| {
        vec![format!(
            "replicas [(31, {end})] (task, first slot that it lacks) did not learn the log up to \
             slot 6"
        )]
    };
    let h = with_replicas(|_| {});
    assert_eq!(open(&h), rule(2));
    assert!(Settle::of(&h.events).waited_for_a_replica());
    // Slot 6 itself is not learned yet.
    assert_eq!(open(&with_replicas(|h| holds(h, 31, 6))), rule(6));
    // A new store in place of a lost one holds nothing.
    let lost = with_replicas(|h| {
        holds(h, 31, 7);
        holds(h, 31, 0);
    });
    assert_eq!(open(&lost), rule(0));
}

#[test]
fn a_replica_that_learns_the_log_settles() {
    let h = with_replicas(|h| holds(h, 31, 7));
    assert_eq!(open(&h), Vec::<String>::new());
    assert!(!Settle::of(&h.events).waited_for_a_replica());
    // The replicas owe the slots that a store of a node holds, not one that a
    // later write of the clients takes meanwhile.
    let h = with_replicas(|h| {
        holds(h, 31, 7);
        chooses(h, &[1, 2, 3], 9);
    });
    assert_eq!(open(&h), Vec::<String>::new());
}

#[test]
fn a_replica_owes_the_last_write_of_the_tail() {
    let mut h = with_replicas(|h| holds(h, 31, 7));
    chooses(&mut h, &[1, 2, 3], 7);
    let written = Answer::Written {
        seq: Seq(4),
        count: 1,
    };
    h.call(WRITER, fifth_write(), written);
    holds(&mut h, 30, 8);
    h.push(Event::Poll);
    h.assert_unsettled("replicas [(31, 7)]");
    holds(&mut h, 31, 8);
    polls(&mut h);
    assert_eq!(h.verdict("settle"), Verdict::Green);
}

/// A journal that is born after the faults stopped: nothing was chosen when they did.
/// Its first write that has its answer binds each member and each replica.
#[test]
fn a_journal_that_is_born_in_the_tail_owes_its_first_write() {
    let (mut h, _) = start();
    h.push(Event::Quiet);
    h.push(Event::Replicas(vec![TaskId(30), TaskId(31)]));
    h.push(PACE);
    Journal::new().report(&mut h);
    chooses(&mut h, &[1, 2], 0);
    holds(&mut h, 30, 1);
    assert_eq!(Settle::of(&h.events).learn_to(), None);
    assert_eq!(open(&h), Vec::<String>::new());
    let written = Answer::Written {
        seq: Seq(4),
        count: 1,
    };
    h.call(WRITER, fifth_write(), written);
    let red = open(&h);
    assert!(
        red.iter().any(|why| why.starts_with("members [(3, None)]")),
        "{red:?}"
    );
    assert!(
        red.iter().any(|why| why.starts_with("replicas [(31, 0)]")),
        "{red:?}"
    );
    chooses(&mut h, &[3], 0);
    holds(&mut h, 31, 1);
    assert_eq!(open(&h), Vec::<String>::new());
}

/// The answer of a write comes before a store holds its slot. The write binds each learner
/// to that slot, not to the one before it, also in a new journal.
#[test]
fn a_write_owes_its_own_slot_when_it_is_stored_after_the_answer() {
    let (mut h, _) = start();
    h.push(Event::Quiet);
    h.push(Event::Replicas(vec![TaskId(30), TaskId(31)]));
    h.push(PACE);
    Journal::new().report(&mut h);
    let written = Answer::Written {
        seq: Seq(4),
        count: 1,
    };
    h.push(reply_in(1, 7, 1, "Accepted"));
    h.call(WRITER, fifth_write(), written);
    assert_eq!(Settle::of(&h.events).learn_to(), Some(1));
    chooses(&mut h, &[1, 2, 3], 0);
    chooses(&mut h, &[1, 2], 1);
    holds(&mut h, 30, 2);
    holds(&mut h, 31, 1);
    let red = open(&h);
    for behind in ["members [(3, Some(0))]", "replicas [(31, 1)]"] {
        assert!(red.iter().any(|why| why.starts_with(behind)), "{red:?}");
    }
    chooses(&mut h, &[3], 1);
    holds(&mut h, 31, 2);
    assert_eq!(open(&h), Vec::<String>::new());
}

/// In a quiet gap a write is acknowledged before the disk of replica 31 and of
/// member 3 holds it. They may be late by the time that the gap names, and no
/// longer. The quiet tail gives no time.
#[test]
fn a_disk_is_late_in_a_gap_for_a_bounded_time() {
    let written = |pause: Event| {
        let (mut h, _) = start();
        h.push(Event::Replicas(vec![TaskId(30), TaskId(31)]));
        Journal::new().report(&mut h);
        chooses(&mut h, &[1, 2, 3], 6);
        holds(&mut h, 30, 7);
        holds(&mut h, 31, 7);
        h.push(PACE);
        h.push(pause);
        Journal::new().report(&mut h);
        chooses(&mut h, &[1, 2], 7);
        holds(&mut h, 30, 8);
        let answer = Answer::Written {
            seq: Seq(4),
            count: 1,
        };
        let at = h.call(WRITER, fifth_write(), answer);
        (h, at)
    };
    let late = |slot| {
        vec![
            format!(
                "members [(3, Some(6))] (node, chosen index) did not learn the log up to slot \
                 {slot}, chosen when the last write was acknowledged"
            ),
            format!(
                "replicas [(31, 7)] (task, first slot that it lacks) did not learn the log up to \
                 slot {slot}"
            ),
        ]
    };
    let gap = Event::Gap {
        learned_late_ms: 100,
    };
    let (mut h, at) = written(gap.clone());
    h.push_at(at + 99, Event::Poll);
    assert_eq!(open(&h), Vec::<String>::new());
    h.push_at(at + 100, Event::Poll);
    assert_eq!(open(&h), late(7));
    // A younger write does not give the older one more time.
    let (mut h, at) = written(gap.clone());
    chooses(&mut h, &[1, 2], 8);
    holds(&mut h, 30, 9);
    let answer = Answer::Written {
        seq: Seq(5),
        count: 1,
    };
    h.call(OTHER, fifth_write(), answer);
    h.push_at(at + 100, Event::Poll);
    assert_eq!(open(&h), late(7));
    // Then the younger one is due too.
    h.push_at(at + 200, Event::Poll);
    assert_eq!(open(&h), late(8));
    // Once the disks hold the write, the gap settles.
    let (mut h, at) = written(gap.clone());
    chooses(&mut h, &[3], 7);
    holds(&mut h, 31, 8);
    h.push_at(at + 100, Event::Poll);
    assert_eq!(open(&h), Vec::<String>::new());
    // The quiet tail gives no time.
    let (mut h, _) = written(Event::Quiet);
    h.push(Event::Poll);
    assert_eq!(open(&h), late(7));
    // Nor does it after a gap that gave some.
    let (mut h, _) = written(gap);
    h.push(Event::Resume);
    h.push(Event::Quiet);
    Journal::new().report(&mut h);
    h.push(Event::Poll);
    assert_eq!(open(&h), vec![late(7).remove(1)]);
}

#[test]
fn a_write_with_no_answer_is_red_once_every_replica_learned_the_log() {
    // A replica answers only for the slots that it applied.
    let mut h = with_replicas(|_| {});
    h.call(WRITER, fifth_write(), Answer::Unknown);
    assert_eq!(h.verdict("answered"), Verdict::Green);
    let mut h = with_replicas(|h| holds(h, 31, 7));
    let at = h.call(WRITER, fifth_write(), Answer::Unknown);
    h.assert_red("answered", at, "got no answer before the call timeout");
}

/// The faults stop when a store knows slot 9 as chosen and lacks slot 7, so its chosen
/// index is 6. A new leader fills the hole, and the replicas then owe every slot up to
/// 9 before they owe an answer.
#[test]
fn a_replica_owes_the_slots_above_a_hole() {
    let hole = |replicas: u64| {
        let (mut h, _) = start();
        h.push(Event::Replicas(vec![TaskId(30), TaskId(31)]));
        Journal::new().report(&mut h);
        chooses(&mut h, &[1, 2, 3], 6);
        h.push(Event::Learned {
            acceptor: AcceptorId(1),
            slot: 9,
            value: 9,
        });
        holds(&mut h, 30, 7);
        holds(&mut h, 31, 7);
        h.push(PACE);
        h.push(Event::Quiet);
        Journal::new().report(&mut h);
        holds(&mut h, 30, replicas);
        holds(&mut h, 31, replicas);
        polls(&mut h);
        h
    };
    // The report of a leader comes before the hole is filled, and changes nothing.
    let mut h = hole(7);
    h.assert_unsettled("replicas [(30, 7), (31, 7)]");
    h.call(WRITER, fifth_write(), Answer::Unknown);
    assert_eq!(h.verdict("answered"), Verdict::Green);
    hole(9).assert_unsettled("did not learn the log up to slot 9");
    let mut h = hole(10);
    assert_eq!(open(&h), Vec::<String>::new());
    // A slot that is learned after the faults stopped does not raise what they owe.
    h.push(Event::Learned {
        acceptor: AcceptorId(1),
        slot: 12,
        value: 12,
    });
    h.push(Event::Poll);
    assert_eq!(open(&h), Vec::<String>::new());
    let at = h.call(WRITER, fifth_write(), Answer::Unknown);
    h.assert_red("answered", at, "got no answer before the call timeout");
}

#[test]
fn a_replica_behind_the_last_write_excuses_no_other_call() {
    // The write of `WRITER` waits, and one of `OTHER` is chosen and
    // acknowledged. A poll comes before replica 31 made that slot durable.
    let mut h = with_replicas(|h| holds(h, 31, 7));
    let lost = h.send(WRITER, fifth_write());
    chooses(&mut h, &[1, 2, 3], 7);
    let written = Answer::Written {
        seq: Seq(4),
        count: 1,
    };
    h.call(OTHER, fifth_write(), written);
    holds(&mut h, 30, 8);
    h.push(Event::Poll);
    h.assert_unsettled("replicas [(31, 7)]");
    let at = h.answer(WRITER, lost, fifth_write(), Answer::Unknown);
    h.assert_red("answered", at, "got no answer before the call timeout");
}

/// A look beside the last reads counts the steady windows as a poll does, but
/// what it finds open excuses no call.
#[test]
fn a_look_beside_the_last_reads_excuses_no_read() {
    let stops = |look: Event| {
        let mut h = with_replicas(|h| {
            h.push(Event::WritePath(vec![TaskId(20)]));
            h.push(Event::Serves { task: TaskId(20) });
            holds(h, 31, 7);
        });
        assert!(Settle::of(&h.events).steady());
        h.push(Event::Stops { task: TaskId(20) });
        h.push(look);
        assert_eq!(Settle::of(&h.events).steady_ms(), None);
        let at = h.call(WRITER, fifth_write(), Answer::Unknown);
        (h, at)
    };
    let (h, _) = stops(Event::Poll);
    assert_eq!(h.verdict("answered"), Verdict::Green);
    let (h, at) = stops(Event::Look);
    h.assert_red("answered", at, "got no answer before the call timeout");
    // The looks alone count the steady windows again.
    let (mut h, _) = stops(Event::Look);
    h.push(Event::Serves { task: TaskId(20) });
    for _ in 0..=STEADY_WINDOWS {
        assert!(!Settle::of(&h.events).steady());
        h.push(Event::Look);
    }
    assert!(Settle::of(&h.events).steady());
}

#[test]
fn a_batcher_that_stops_and_does_not_run_again_is_red() {
    let h = quiet(&Journal::new(), &Journal::new(), |h| {
        h.push(Event::WritePath(vec![TaskId(20), TaskId(21)]));
        h.push(Event::Serves { task: TaskId(20) });
        h.push(Event::Serves { task: TaskId(21) });
        h.push(Event::Stops { task: TaskId(21) });
    });
    h.assert_unsettled("tasks [21] of the write path do not run");
}

#[test]
fn a_stop_of_an_old_boot_after_the_next_boot_serves_is_green() {
    quiet(&Journal::new(), &Journal::new(), |h| {
        h.push(Event::WritePath(vec![TaskId(20)]));
        h.push(Event::Serves { task: TaskId(20) });
        h.push(Event::Serves { task: TaskId(20) });
        h.push(Event::Stops { task: TaskId(20) });
    })
    .assert_green();
}

#[test]
fn a_batcher_that_never_ran_is_red() {
    let h = quiet(&Journal::new(), &Journal::new(), |h| {
        h.push(Event::WritePath(vec![TaskId(20)]));
    });
    h.assert_unsettled("tasks [20] of the write path do not run");
}

#[test]
fn a_batcher_that_runs_again_is_green() {
    quiet(&Journal::new(), &Journal::new(), |h| {
        h.push(Event::WritePath(vec![TaskId(20)]));
        h.push(Event::Serves { task: TaskId(20) });
        h.push(Event::Stops { task: TaskId(20) });
        h.push(Event::Serves { task: TaskId(20) });
    })
    .assert_green();
}

#[test]
fn a_write_with_no_answer_while_every_batcher_is_down_is_green() {
    // The nodes are settled in one leadership, but the only batcher is
    // down: a client sends a write only through a batcher, so the journal
    // is not settled and the write may end unknown.
    let mut h = quiet(&Journal::new(), &Journal::new(), |h| {
        h.push(Event::WritePath(vec![TaskId(20)]));
        h.push(Event::Serves { task: TaskId(20) });
    });
    h.push(Event::Stops { task: TaskId(20) });
    h.push(Event::Poll);
    h.call(WRITER, fifth_write(), Answer::Unknown);
    assert_eq!(h.verdict("answered"), Verdict::Green);
}

#[test]
fn a_write_with_no_answer_while_the_journal_is_settled_is_red() {
    let mut h = settled_with(&Journal::new());
    let at = h.call(WRITER, fifth_write(), Answer::Unknown);
    h.assert_red("answered", at, "got no answer before the call timeout");
}

fn first_read() -> Operation {
    Operation::Read {
        from: Seq(0),
        max: 1,
    }
}

#[test]
fn a_read_with_no_answer_while_the_journal_is_settled_is_red() {
    let mut h = settled_with(&Journal::new());
    let at = h.call(WRITER, first_read(), Answer::Unknown);
    h.assert_red("answered", at, "got no answer before the call timeout");
}

#[test]
fn a_call_with_no_answer_before_the_journal_settled_is_green() {
    // The calls are sent after the faults stopped, before a poll finds the
    // journal settled: a change of leader may still cost a timeout.
    let h = quiet(&Journal::new(), &Journal::new(), |h| {
        h.call(WRITER, fifth_write(), Answer::Unknown);
        h.call(WRITER, first_read(), Answer::Unknown);
    });
    assert_eq!(h.verdict("answered"), Verdict::Green);
}

#[test]
fn a_write_with_no_answer_across_a_change_of_leader_is_green() {
    let mut h = settled_with(&Journal::new());
    let call = h.send(WRITER, fifth_write());
    // Node 2 leads now, on the same configuration: the leadership that the
    // write was sent under ended before its answer.
    Journal::new()
        .node(1, follows(&[1, 2, 3]))
        .node(2, leads(&[1, 2, 3]))
        .report(&mut h);
    h.answer(WRITER, call, fifth_write(), Answer::Unknown);
    assert_eq!(h.verdict("answered"), Verdict::Green);
}

#[test]
fn a_write_sent_again_while_the_journal_is_settled_with_no_answer_is_red() {
    // The write was first sent before the journal settled and ended
    // unknown; the workload sends it again once the journal is settled.
    let mut call = None;
    let mut h = quiet(&Journal::new(), &Journal::new(), |h| {
        let sent = h.send(WRITER, fifth_write());
        h.answer(WRITER, sent, fifth_write(), Answer::Unknown);
        call = Some(sent);
    });
    let call = call.expect("the write was sent");
    h.push(Event::Call {
        client: WRITER,
        call,
        op: fifth_write(),
    });
    let at = h.answer(WRITER, call, fifth_write(), Answer::Unknown);
    h.assert_red("answered", at, "got no answer before the call timeout");
}

#[test]
fn a_move_that_names_a_retired_node_that_starts_is_red() {
    let (mut h, _) = change_answered(Change::Retire(TaskId(3)), ChangeAnswer::Retired);
    let at = h.push(Event::Change {
        change: Change::Reconfigure {
            since: ConfigTag(1, 1, 0),
            members: vec![TaskId(0), TaskId(1), TaskId(3)],
        },
        answer: ChangeAnswer::Started(ConfigTag(1, 2, 0)),
    });
    h.assert_red("inputs", at, "names a node that retired never starts");
}

#[test]
fn a_move_that_names_a_retired_node_that_is_refused_is_green() {
    let (mut h, _) = change_answered(Change::Retire(TaskId(3)), ChangeAnswer::Retired);
    h.push(Event::Change {
        change: Change::Reconfigure {
            since: ConfigTag(1, 1, 0),
            members: vec![TaskId(0), TaskId(1), TaskId(3)],
        },
        answer: ChangeAnswer::Refused("retired member"),
    });
    assert_eq!(h.verdict("inputs"), Verdict::Green);
}

/// [`start`], then L2 replaces L1 and L1 leads again: both answered
/// `Leader`, or the second with no answer (`relead`).
fn led_again(relead: Answer) -> (History, Block) {
    let (mut h, [_, _, b3]) = start();
    h.call(
        OTHER,
        Operation::SetLeader {
            new: Some(L2),
            old: Some(L1),
        },
        Answer::Leader(view(L2, 3, 0)),
    );
    h.call(
        WRITER,
        Operation::SetLeader {
            new: Some(L1),
            old: Some(L2),
        },
        relead,
    );
    (h, b3)
}

/// A write of the fourth block under L1, accepted.
fn write_under_l1(h: &mut History, b3: Block) -> u64 {
    h.call(
        WRITER,
        Operation::Write {
            leader: L1,
            seq: Seq(3),
            blocks: vec![fourth(b3)],
        },
        Answer::Written {
            seq: Seq(3),
            count: 1,
        },
    )
}

#[test]
fn a_uuid_that_leads_again_writes_again() {
    let (mut h, b3) = led_again(Answer::Leader(view(L1, 3, 0)));
    write_under_l1(&mut h, b3);
    h.call(
        OTHER,
        Operation::Read {
            from: Seq(3),
            max: 1,
        },
        Answer::Records {
            from: Seq(3),
            blocks: vec![fourth(b3)],
            view: view(L1, 4, 0),
        },
    );
    for judge in ["fence", "fresh reads", "inputs"] {
        assert_eq!(h.verdict(judge), Verdict::Green, "judge {judge}");
    }
}

#[test]
fn a_uuid_that_may_lead_again_may_write_again() {
    let (mut h, b3) = led_again(Answer::Unknown);
    write_under_l1(&mut h, b3);
    for judge in ["fence", "fresh reads", "inputs"] {
        assert_eq!(h.verdict(judge), Verdict::Green, "judge {judge}");
    }
}

#[test]
fn a_write_under_a_uuid_replaced_after_it_led_again_is_red() {
    let (mut h, b3) = led_again(Answer::Leader(view(L1, 3, 0)));
    let third = LeaderUuid(33);
    h.call(
        OTHER,
        Operation::SetLeader {
            new: Some(third),
            old: Some(L1),
        },
        Answer::Leader(view(third, 3, 0)),
    );
    let at = write_under_l1(&mut h, b3);
    h.assert_red("fence", at, "was replaced");
}

#[test]
fn a_set_leader_from_a_uuid_replaced_after_it_led_again_that_wins_is_red() {
    let (mut h, _) = led_again(Answer::Leader(view(L1, 3, 0)));
    let third = LeaderUuid(33);
    h.call(
        OTHER,
        Operation::SetLeader {
            new: Some(third),
            old: Some(L1),
        },
        Answer::Leader(view(third, 3, 0)),
    );
    let at = h.call(
        OTHER,
        Operation::SetLeader {
            new: Some(LeaderUuid(44)),
            old: Some(L1),
        },
        Answer::Leader(view(LeaderUuid(44), 3, 0)),
    );
    h.assert_red("inputs", at, "was replaced before it was sent");
}

/// [`start`], then a call that replaces L1 with L2 gets no answer, L1
/// leads again, and the same call, sent again, wins again.
fn sent_again_after_a_relead() -> (History, Block) {
    let (mut h, [_, _, b3]) = start();
    let replace = Operation::SetLeader {
        new: Some(L2),
        old: Some(L1),
    };
    let call = h.send(WRITER, replace.clone());
    h.answer(WRITER, call, replace.clone(), Answer::Unknown);
    h.call(
        OTHER,
        Operation::SetLeader {
            new: Some(L1),
            old: Some(L2),
        },
        Answer::Leader(view(L1, 3, 0)),
    );
    h.push(Event::Call {
        client: WRITER,
        call,
        op: replace.clone(),
    });
    h.answer(WRITER, call, replace, Answer::Leader(view(L2, 3, 0)));
    (h, b3)
}

/// A write of the fourth block under L2, accepted.
fn write_under_l2(h: &mut History, b3: Block) -> u64 {
    h.call(
        WRITER,
        Operation::Write {
            leader: L2,
            seq: Seq(3),
            blocks: vec![fourth(b3)],
        },
        Answer::Written {
            seq: Seq(3),
            count: 1,
        },
    )
}

#[test]
fn a_call_sent_again_after_a_relead_may_lead_again() {
    let (mut h, b3) = sent_again_after_a_relead();
    write_under_l2(&mut h, b3);
    for judge in ["fence", "fresh reads", "inputs"] {
        assert_eq!(h.verdict(judge), Verdict::Green, "judge {judge}");
    }
}

#[test]
fn a_write_after_both_leads_of_a_call_sent_again_ended_is_red() {
    let (mut h, b3) = sent_again_after_a_relead();
    for new in [LeaderUuid(33), LeaderUuid(44)] {
        h.call(
            OTHER,
            Operation::SetLeader {
                new: Some(new),
                old: Some(L2),
            },
            Answer::Leader(view(new, 3, 0)),
        );
    }
    let at = write_under_l2(&mut h, b3);
    h.assert_red("fence", at, "was replaced");
}

/// The looks at two journals: one that settled first and unsettles while the other one
/// settles is open until it settled again, also when it unsettles only between two looks.
#[test]
fn a_look_names_a_journal_that_unsettled_since_the_last_one() {
    let state = StateHandle::new();
    let [mut one, mut two] = [JournalRef(1), JournalRef(2)].map(|journal| {
        let registry = Registry::of(&state, journal);
        (Stream::new(registry.clone()), registry)
    });
    // Records `events` after what the journal did, and looks.
    let look = |(stream, registry): &mut (Stream, Registry), events: &[Stamped]| {
        let last = registry.since(0).last().map_or(0, |last| last.time_ms);
        for stamped in events {
            registry.record(last + stamped.time_ms, stamped.event.clone());
        }
        let last = registry.since(0).last().map_or(0, |last| last.time_ms);
        let open = stream.look(last + 1, During::Wait);
        let named = |open: &Open| format!("{}: {}", open.name, open.detail);
        open.iter().map(named).collect::<Vec<_>>()
    };
    let settled = settled_with(&Journal::new()).events;
    assert_eq!(look(&mut one, &settled), Vec::<String>::new());
    assert!(!look(&mut two, &[]).is_empty(), "journal 2 still settles");

    let mut moving = History::default();
    let leader = NodeReport {
        leading: Some(LeadReport {
            settled: true,
            prior: vec![nodes(&[1, 2, 5])],
            missed: Vec::new(),
        }),
        ..follows(&[1, 2, 3])
    };
    Journal::new().node(1, leader).report(&mut moving);
    let open = look(&mut one, &moving.events);
    assert!(
        open[0].starts_with("settle: a move did not end"),
        "{open:?}"
    );
    assert_eq!(look(&mut two, &settled), Vec::<String>::new());

    let mut healed = History::default();
    Journal::new().report(&mut healed);
    polls(&mut healed);
    assert_eq!(look(&mut one, &healed.events), Vec::<String>::new());

    // It moves and heals before the next look, and a note between them saw it.
    moving.push(Event::Poll);
    let time = moving.events.last().map_or(0, |last| last.time_ms);
    let blip = healed.events.iter().map(|stamped| Stamped {
        time_ms: time + stamped.time_ms,
        ..stamped.clone()
    });
    moving.events.extend(blip);
    let open = look(&mut one, &moving.events);
    assert!(open[0].starts_with("changed: "), "{open:?}");
    assert_eq!(look(&mut one, &[]), Vec::<String>::new());
}

/// The quiet tail of a run of two journals: a journal that settled first
/// and unsettles while the other one settles keeps the tail open until it
/// settled again, and the judges read all of it.
#[test]
fn a_journal_that_unsettles_while_it_waits_keeps_the_tail_open() {
    let (one, two) = (JournalRef(1), JournalRef(2));
    let state = StateHandle::new();
    let gate = Gate::new(&state, [one, two].into_iter());
    let record = |journal, events: &[Stamped]| {
        for stamped in events {
            Registry::of(&state, journal).record(stamped.time_ms, stamped.event.clone());
        }
    };
    let settled = settled_with(&Journal::new()).events;
    record(one, &settled);
    assert!(!gate.ready(one), "journal 2 still settles");

    let mut moving = History::default();
    let leader = NodeReport {
        leading: Some(LeadReport {
            settled: true,
            prior: vec![nodes(&[1, 2, 5])],
            missed: Vec::new(),
        }),
        ..follows(&[1, 2, 3])
    };
    Journal::new().node(1, leader).report(&mut moving);
    record(one, &moving.events);
    record(two, &settled);
    assert!(!gate.ready(two), "journal 1 is not settled any more");
    assert!(!gate.closed());

    gate.reopened(one);
    let mut healed = History::default();
    Journal::new().report(&mut healed);
    polls(&mut healed);
    let last = settled.last().map_or(0, |stamped| stamped.time_ms);
    for stamped in &mut healed.events {
        stamped.time_ms += last;
    }
    assert!(!gate.ready(two), "journal 1 settles again");
    record(one, &healed.events);
    assert!(gate.ready(one), "both journals are settled and steady");
    assert_eq!(
        gate.streams()[&one].len(),
        settled.len() + moving.events.len() + healed.events.len(),
        "the judges read what journal 1 did while it waited"
    );
}

fn vote(acceptor: u64, slot: u64, ballot: Ballot, value: u64) -> Event {
    Event::Vote {
        acceptor: AcceptorId(acceptor),
        slot,
        ballot,
        value,
    }
}

fn learned(acceptor: u64, slot: u64, value: u64) -> Event {
    Event::Learned {
        acceptor: AcceptorId(acceptor),
        slot,
        value,
    }
}

fn set_chosen(matchmaker: u64, generation: u64, set: &[u64]) -> Event {
    Event::SetChosen {
        matchmaker: MatchmakerRef(matchmaker),
        generation,
        members: matchmakers(set),
    }
}

const FIFTH: Ballot = Ballot {
    round: 5,
    node: 1,
    step: 0,
};

const SIXTH: Ballot = Ballot { round: 6, ..FIFTH };

#[test]
fn tasks_that_hold_one_thing_agree() {
    let mut h = correct();
    for event in [
        vote(2, 9, FIFTH, 7),
        vote(3, 9, FIFTH, 7),
        // Another ballot, or another slot, may carry another value.
        vote(3, 9, SIXTH, 8),
        vote(2, 10, FIFTH, 9),
        learned(2, 9, 8),
        learned(3, 9, 8),
        learned(2, 10, 9),
        // A set has no order, and each generation has its own.
        set_chosen(10, 1, &[10, 11, 12]),
        set_chosen(11, 1, &[12, 10, 11]),
        set_chosen(11, 2, &[10, 11, 13]),
    ] {
        h.push(event);
    }
    assert_eq!(h.verdict("agreement"), Verdict::Green);
}

#[test]
fn two_acceptors_that_vote_two_values_at_one_ballot_are_red() {
    let mut h = correct();
    h.push(vote(2, 9, FIFTH, 7));
    let at = h.push(vote(3, 9, FIFTH, 8));
    h.assert_red("agreement", at, "vote two values at slot 9");
}

#[test]
fn a_boot_that_reads_another_value_than_a_peer_voted_is_red() {
    let mut h = correct();
    h.push(vote(2, 9, FIFTH, 7));
    let at = h.push(Event::Boot {
        acceptor: AcceptorId(3),
        promise: FIFTH,
        votes: vec![VoteRecord {
            slot: 9,
            ballot: FIFTH,
            value: 8,
        }],
        damaged: vec![],
    });
    h.assert_red("agreement", at, "vote two values at slot 9");
}

#[test]
fn two_nodes_that_learn_two_values_at_one_slot_are_red() {
    let mut h = correct();
    h.push(learned(2, 9, 7));
    let at = h.push(learned(3, 9, 8));
    h.assert_red("agreement", at, "learned two values at slot 9");
}

#[test]
fn two_configurations_of_one_ballot_are_red() {
    let mut h = correct();
    let report = |acceptor, round, members: &[u64]| Event::NodeReport {
        acceptor: AcceptorId(acceptor),
        report: NodeReport {
            since: Ballot { round, ..FIFTH },
            ..follows(members)
        },
    };
    // The first ballot binds no configuration.
    h.push(report(1, 0, &[1, 2, 3]));
    h.push(report(2, 0, &[2, 3, 4]));
    h.push(report(1, 5, &[1, 2, 3]));
    h.push(report(2, 5, &[3, 2, 1]));
    assert_eq!(h.verdict("agreement"), Verdict::Green);
    let at = h.push(report(3, 5, &[3, 4, 5]));
    h.assert_red("agreement", at, "bind two configurations");
}

#[test]
fn two_matchmaker_sets_of_one_generation_are_red() {
    let mut h = correct();
    h.push(set_chosen(10, 1, &[10, 11, 13]));
    let at = h.push(set_chosen(12, 1, &[11, 12, 14]));
    h.assert_red("agreement", at, "two sets of generation 1");
}

#[test]
fn an_active_matchmaker_of_another_set_than_the_chosen_one_is_red() {
    let mut h = correct();
    h.push(set_chosen(10, 1, &[10, 11, 13]));
    let report = |active| Event::MatchmakerReport {
        matchmaker: MatchmakerRef(12),
        report: MatchmakerReport {
            generation: 1,
            members: matchmakers(&[11, 12, 14]),
            active,
            ..MatchmakerReport::default()
        },
    };
    // A matchmaker that does not serve holds a set that may lose.
    h.push(report(false));
    assert_eq!(h.verdict("agreement"), Verdict::Green);
    let at = h.push(report(true));
    h.assert_red("agreement", at, "two sets of generation 1");
}

#[test]
fn a_truncate_that_trims_nothing_is_red() {
    let (mut h, _) = start();
    let at = h.call(
        WRITER,
        Operation::Truncate {
            leader: L1,
            up_to: Seq(2),
            seen: Seq(3),
        },
        Answer::Trimmed(view(L1, 3, 1)),
    );
    h.assert_red("views", at, "below the 2 it asked for");
}

#[test]
fn a_truncate_trims_no_further_than_its_caller_saw() {
    let (mut h, _) = start();
    h.call(
        WRITER,
        Operation::Truncate {
            leader: L1,
            up_to: Seq(9),
            seen: Seq(2),
        },
        Answer::Trimmed(view(L1, 3, 2)),
    );
    assert_eq!(h.verdict("views"), Verdict::Green);
}

/// Each careful call is refused against a view that gives no reason.
#[test]
fn a_refusal_with_no_reason_is_red() {
    let (start, [.., b3]) = start();
    let now = view(L1, 3, 0);
    for (op, answer) in [
        (
            Operation::Write {
                leader: L1,
                seq: Seq(3),
                blocks: vec![fourth(b3)],
            },
            Answer::Refused(now),
        ),
        (
            Operation::Truncate {
                leader: L1,
                up_to: Seq(1),
                seen: Seq(3),
            },
            Answer::TruncateRefused(now),
        ),
        (
            Operation::SetLeader {
                new: Some(L2),
                old: Some(L1),
            },
            Answer::LeaderRefused(now),
        ),
    ] {
        let mut h = History {
            events: start.events.clone(),
            calls: start.calls,
        };
        let at = h.call(WRITER, op, answer);
        h.assert_red("views", at, "refused with no reason");
    }
}

#[test]
fn a_refusal_that_its_view_explains_is_green() {
    let (mut h, [.., b3]) = start();
    for (leader, now) in [(L2, view(L1, 3, 0)), (L1, view(L1, 4, 0))] {
        h.call(
            WRITER,
            Operation::Write {
                leader,
                seq: Seq(3),
                blocks: vec![fourth(b3)],
            },
            Answer::Refused(now),
        );
    }
    h.call(
        OTHER,
        Operation::SetLeader {
            new: Some(L2),
            old: Some(L2),
        },
        Answer::LeaderRefused(view(L2, 4, 0)),
    );
    assert_eq!(h.verdict("views"), Verdict::Green);
}

/// A write of the fourth block at position 3, sent `sends` times and answered
/// `answer`, and a read that holds the block, before or after the answer.
fn landed_against(sends: usize, answer: Answer, read_first: bool) -> (History, u64) {
    let (mut h, [b1, b2, b3]) = start();
    let b4 = fourth(b3);
    let op = Operation::Write {
        leader: L2,
        seq: Seq(3),
        blocks: vec![b4],
    };
    let read = |h: &mut History| {
        h.call(
            OTHER,
            Operation::Read {
                from: Seq(0),
                max: 16,
            },
            Answer::Records {
                from: Seq(0),
                blocks: vec![b1, b2, b3, b4],
                view: view(L1, 4, 0),
            },
        )
    };
    let call = h.send(WRITER, op.clone());
    for _ in 1..sends {
        h.push(Event::Call {
            client: WRITER,
            call,
            op: op.clone(),
        });
    }
    if read_first {
        read(&mut h);
    }
    let mut at = h.answer(WRITER, call, op, answer);
    if !read_first {
        at = read(&mut h);
    }
    (h, at)
}

#[test]
fn a_refused_write_that_lands_is_red() {
    let refused = Answer::Refused(view(L1, 3, 0));
    let past = Answer::Refused(view(L1, 4, 0));
    let truncated = Answer::Truncated(view(L1, 4, 4));
    for (sends, answer) in [
        (1, refused),
        (1, truncated),
        // No send of it can land after this answer, and none landed before.
        (2, past),
        (2, Answer::TooLarge),
    ] {
        let (h, at) = landed_against(sends, answer.clone(), false);
        h.assert_red("views", at, "holds a block of write");
        let (h, at) = landed_against(sends, answer, true);
        h.assert_red("views", at, "is refused, and the read of event");
    }
}

#[test]
fn a_refused_write_that_was_sent_twice_may_land() {
    let refused = Answer::Refused(view(L1, 3, 0));
    let truncated = Answer::Truncated(view(L1, 4, 4));
    for answer in [refused, truncated] {
        let (h, _) = landed_against(2, answer, false);
        assert_eq!(h.verdict("views"), Verdict::Green);
    }
}

#[test]
fn a_call_that_applied_under_another_leader_is_red() {
    let (mut h, _) = start();
    let at = h.call(
        OTHER,
        Operation::SetLeader {
            new: Some(L2),
            old: Some(L1),
        },
        Answer::Leader(view(L1, 3, 0)),
    );
    h.assert_red("views", at, "names another leader");
    let (mut h, _) = start();
    let at = h.call(
        OTHER,
        Operation::Truncate {
            leader: L2,
            up_to: Seq(1),
            seen: Seq(3),
        },
        Answer::Trimmed(view(L1, 3, 1)),
    );
    h.assert_red("views", at, "trimmed under another leader");
}

#[test]
fn a_refusal_that_forgets_the_leader_is_red() {
    let (mut h, [.., b3]) = start();
    let at = h.call(
        WRITER,
        Operation::Write {
            leader: L1,
            seq: Seq(3),
            blocks: vec![fourth(b3)],
        },
        Answer::Refused(View {
            leader: None,
            ..view(L1, 3, 0)
        }),
    );
    h.assert_red("views", at, "sees no leader");
}

#[test]
fn a_journal_that_forgets_its_leader_is_red() {
    let (mut h, blocks) = start();
    let at = h.call(
        OTHER,
        Operation::Read {
            from: Seq(0),
            max: 16,
        },
        Answer::Records {
            from: Seq(0),
            blocks: blocks.to_vec(),
            view: View {
                leader: None,
                ..view(L1, 3, 0)
            },
        },
    );
    h.assert_red("views", at, "sees no leader");
}

/// The re-send period of the handle in the histories of the batchers.
const RESEND_MS: u64 = 500;

/// For how many re-send periods the handle of a history passes over a silent batcher.
const PASSES_OVER: u32 = 10;

impl History {
    /// Adds `event` at `time_ms`, and returns its place in the stream.
    fn push_at(&mut self, time_ms: u64, event: Event) -> u64 {
        let seq = self.push(event);
        if let Some(last) = self.events.last_mut() {
            last.time_ms = time_ms;
        }
        seq
    }

    /// At `time_ms`, the handle sends a copy of `request` to `batcher`, one
    /// of two.
    fn copy(&mut self, time_ms: u64, request: u64, batcher: usize) -> u64 {
        self.copy_of_wait(time_ms, request, batcher, 0)
    }

    /// [`History::copy`], after `waits` waits on a ticket again.
    fn copy_of_wait(&mut self, time_ms: u64, request: u64, batcher: usize, waits: u64) -> u64 {
        self.copy_event(time_ms, request, batcher, waits, 0)
    }

    /// [`History::copy`], on a connection whose data moved for `moved_ms`.
    fn copy_after_moves(
        &mut self,
        time_ms: u64,
        request: u64,
        batcher: usize,
        moved_ms: u64,
    ) -> u64 {
        self.copy_event(time_ms, request, batcher, 0, moved_ms)
    }

    fn copy_event(
        &mut self,
        time_ms: u64,
        request: u64,
        batcher: usize,
        waits: u64,
        moved_ms: u64,
    ) -> u64 {
        self.push_at(
            time_ms,
            Event::Copy {
                connection: 0,
                wire: (request, 0),
                batcher,
                generation: 1,
                batchers: 2,
                resend: Duration::from_millis(RESEND_MS),
                passes_over: PASSES_OVER,
                at: Duration::from_millis(time_ms),
                quiet: Duration::from_millis(time_ms - moved_ms),
                waits,
            },
        )
    }

    /// The same history, of a handle that passes over a silent batcher for
    /// `periods` re-send periods.
    fn passing_over(mut self, periods: u32) -> Self {
        for stamped in &mut self.events {
            if let Event::Copy { passes_over, .. } = &mut stamped.event {
                *passes_over = periods;
            }
        }
        self
    }

    /// At `time_ms`, the reply of `request` reaches the handle.
    fn replied(&mut self, time_ms: u64, request: u64) {
        self.push_at(time_ms, Event::Replied { wire: (request, 0) });
    }
}

/// Batcher 0 leaves request 1 with no reply, and batcher 1 answers its next
/// copy.
fn silent_batcher() -> History {
    let mut h = History::default();
    h.copy(1000, 1, 0);
    h.copy(1500, 1, 1);
    h.replied(1510, 1);
    h
}

#[test]
fn a_copy_to_a_silent_batcher_is_red() {
    let mut h = silent_batcher();
    let at = h.copy(1600, 2, 0);
    h.assert_red("silent batchers", at, "had no reply, and batcher 1 answers");
}

#[test]
fn a_silent_batcher_gets_a_copy_again_after_its_silence() {
    let mut h = silent_batcher();
    h.copy(1500 + 5 * RESEND_MS, 2, 0);
    h.assert_green();
}

/// The wait of request 1 at batcher 1 lasts four periods, because data moves
/// for three of them, and batcher 0 answers. Then, `periods` after the end of that
/// wait, batcher 0 is silent too.
fn silent_after_a_long_wait(periods: u64) -> (History, u64) {
    let mut h = History::default();
    let moved = 3 * RESEND_MS;
    h.copy(1000, 1, 1);
    let end = 1000 + RESEND_MS + moved;
    h.copy_after_moves(end, 1, 0, moved);
    h.replied(end + 10, 1);
    let next = end + periods * RESEND_MS;
    h.copy_after_moves(next - RESEND_MS, 2, 0, moved);
    let at = h.copy_after_moves(next, 2, 0, moved);
    (h, at)
}

#[test]
fn a_batcher_is_silent_from_the_end_of_a_long_wait() {
    let (h, _) = silent_after_a_long_wait(10);
    h.assert_green();
    let (h, at) = silent_after_a_long_wait(12);
    h.assert_red("silent batchers", at, "had no reply, and batcher 1 answers");
}

/// The judge follows the time for which the handle of the run passes over a batcher.
#[test]
fn a_handle_that_passes_over_for_a_shorter_time_is_judged_by_it() {
    let (h, _) = silent_after_a_long_wait(5);
    h.passing_over(4).assert_green();
    let (h, at) = silent_after_a_long_wait(7);
    h.passing_over(4)
        .assert_red("silent batchers", at, "had no reply, and batcher 1 answers");
    // Half of the time of the handle.
    let mut h = silent_batcher();
    h.copy(1500 + 2 * RESEND_MS, 2, 0);
    h.passing_over(4).assert_green();
}

#[test]
fn a_call_with_no_reply_makes_its_batcher_silent_for_a_time_only() {
    let mut h = History::default();
    // The call ends unknown, and its client asks nothing more.
    h.copy(1000, 1, 1);
    h.copy(61_000, 2, 0);
    h.copy(61_500, 2, 1);
    h.replied(61_510, 2);
    let at = h.copy(61_600, 3, 0);
    h.assert_red("silent batchers", at, "had no reply, and batcher 1 answers");
}

#[test]
fn a_silent_batcher_that_brings_a_reply_is_live() {
    let mut h = silent_batcher();
    // Every batcher was silent, so the handle tried batcher 0 again.
    h.copy(1520, 2, 1);
    h.copy(2020, 2, 0);
    h.replied(2030, 2);
    h.copy(2040, 3, 0);
    h.assert_green();
}

#[test]
fn a_copy_when_every_batcher_is_silent_is_green() {
    let mut h = History::default();
    h.copy(1000, 1, 0);
    h.copy(1500, 1, 1);
    h.copy(2000, 1, 0);
    h.assert_green();
}

#[test]
fn a_batcher_with_a_late_reply_is_not_live() {
    let mut h = History::default();
    h.copy(1000, 1, 0);
    h.copy(1500, 1, 1);
    // The handle no longer waits when the reply comes.
    h.replied(2100, 1);
    h.copy(2110, 2, 0);
    h.assert_green();
}

#[test]
fn a_request_sent_again_before_its_period_ends_shows_no_silence() {
    let mut h = History::default();
    h.copy(1000, 1, 0);
    h.copy(1200, 1, 1);
    h.replied(1210, 1);
    h.copy(1220, 2, 0);
    h.assert_green();
}

#[test]
fn a_ticket_that_waits_again_shows_no_silence() {
    let mut h = History::default();
    h.copy(1000, 1, 0);
    // The caller dropped the first wait at once, and waits again later.
    h.copy_of_wait(1900, 1, 1, 1);
    h.replied(1910, 1);
    h.copy_of_wait(1920, 2, 0, 1);
    h.assert_green();
}

#[test]
fn two_waits_on_one_ticket_show_no_silence() {
    let mut h = History::default();
    // Each wait sends its own copy: the second one replaces nothing.
    h.copy(1000, 1, 1);
    h.copy(1000, 1, 0);
    h.copy(1500, 1, 1);
    h.replied(1510, 1);
    h.copy(1520, 2, 0);
    h.assert_green();
}

#[test]
fn a_batcher_with_a_slow_reply_is_not_live() {
    let mut h = History::default();
    h.copy(1000, 1, 0);
    h.copy(1500, 1, 1);
    // The clock of the handle can count half a period here already.
    h.replied(1700, 1);
    h.copy(1710, 2, 0);
    h.assert_green();
}

#[test]
fn a_refusal_that_names_a_leader_that_ended_is_red() {
    let calls = [
        (
            append(vec![many_block(1, 9)]),
            Answer::Refused(view(L1, 4, 0)),
        ),
        (
            Operation::Truncate {
                leader: LeaderUuid(0),
                up_to: Seq(1),
                seen: Seq(4),
            },
            Answer::TruncateRefused(view(L1, 4, 0)),
        ),
        (
            Operation::SetLeader {
                new: Some(L2),
                old: None,
            },
            Answer::LeaderRefused(view(L1, 4, 0)),
        ),
    ];
    for (op, answer) in calls {
        let (mut h, _) = claimed_and_released();
        let at = h.call(OTHER, op, answer);
        h.assert_red("views", at, "was replaced before the call was sent");
    }
}

#[test]
fn a_refusal_that_names_a_uuid_that_nobody_claimed_is_red() {
    let (mut h, _) = many_start();
    let at = h.call(
        OTHER,
        append(vec![many_block(1, 9)]),
        Answer::Refused(view(L2, 3, 0)),
    );
    h.assert_red("views", at, "which no SetLeader named");
}

/// The unbatcher that moves in the histories of the places.
const MOVES: HelperRef = HelperRef {
    role: "unbatcher",
    index: 1,
};

impl History {
    fn moved(&mut self, generation: u64) -> u64 {
        self.push(Event::HelperMoved {
            helper: MOVES,
            generation,
        })
    }

    fn told(&mut self, program: u64, generation: u64) -> u64 {
        self.push(Event::HelperTold {
            program,
            helper: MOVES,
            generation,
        })
    }

    fn sends_to(&mut self, program: u64, generation: u64) -> u64 {
        self.push(Event::ToHelper {
            program,
            helper: MOVES,
            generation,
        })
    }
}

#[test]
fn a_program_that_was_not_told_sends_to_the_old_place() {
    let mut h = History::default();
    h.moved(2);
    h.sends_to(1, 1);
    h.told(1, 2);
    h.sends_to(1, 2);
    // Another program hears later, and a place can be news before it is told.
    h.sends_to(2, 1);
    h.moved(3);
    h.sends_to(1, 2);
    h.told(1, 3);
    h.sends_to(1, 3);
    h.assert_green();
}

#[test]
fn a_packet_to_a_place_known_to_be_old_is_red() {
    let mut h = History::default();
    h.moved(2);
    h.told(1, 2);
    let at = h.sends_to(1, 1);
    h.assert_red(
        "places",
        at,
        "sent a packet to the old place 1 of unbatcher 1",
    );
}

#[test]
fn a_helper_that_moves_twice_for_one_loss_is_red() {
    let mut h = History::default();
    h.moved(2);
    let at = h.moved(2);
    h.assert_red("places", at, "moved to generation 2 after 2");
}

#[test]
fn a_place_that_nobody_booked_is_red() {
    let mut h = History::default();
    let at = h.told(1, 2);
    h.assert_red("places", at, "which is booked at 1");
}

/// A batcher that moved is another machine: the silence of the old one does
/// not count against it.
#[test]
fn a_copy_to_the_new_place_of_a_silent_batcher_is_green() {
    let mut h = silent_batcher();
    h.push_at(
        1600,
        Event::Copy {
            connection: 0,
            wire: (2, 0),
            batcher: 0,
            generation: 2,
            batchers: 2,
            resend: Duration::from_millis(RESEND_MS),
            passes_over: PASSES_OVER,
            at: Duration::from_millis(1600),
            quiet: Duration::from_millis(1600),
            waits: 0,
        },
    );
    h.assert_green();
}

/// The reply to a copy that went to the old place of a batcher says nothing of
/// the new one, which stays silent.
#[test]
fn a_reply_from_the_old_place_does_not_end_the_silence_of_the_new_one() {
    let copy = |time_ms, request, batcher, generation| Event::Copy {
        connection: 0,
        wire: (request, 0),
        batcher,
        generation,
        batchers: 2,
        resend: Duration::from_millis(RESEND_MS),
        passes_over: PASSES_OVER,
        at: Duration::from_millis(time_ms),
        quiet: Duration::from_millis(time_ms),
        waits: 0,
    };
    let mut h = History::default();
    // Request 1 goes to batcher 0, which moves then and leaves request 2 with
    // no reply. Batcher 1 answers.
    h.push_at(1000, copy(1000, 1, 0, 1));
    h.push_at(1010, copy(1010, 2, 0, 2));
    h.push_at(1510, copy(1510, 2, 1, 1));
    h.replied(1520, 2);
    h.replied(1530, 1);
    let at = h.push_at(1540, copy(1540, 3, 0, 2));
    h.assert_red("silent batchers", at, "had no reply, and batcher 1 answers");
}
