//! The scenarios of paros-replicated-state-machine, each one a test on the journal in memory
//! (`MemJournal`). The simulation `replicated-state-machine-sim` runs the same
//! rules on the whole journal under faults; these tests show each rule
//! alone.

use std::cell::{Cell, RefCell};
use std::future::{Future, poll_fn, ready};
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use paros_consensus::Value;
use paros_consensus::journal::{JournalView, LeaderUuid, Seq};
use paros_replicated_state_machine::fold::{FoldError, OPEN_RUNS};
use paros_replicated_state_machine::journal::mem::{Limits, MemJournal};
use paros_replicated_state_machine::journal::{CallError, Journal, Page, WriterMode, Written};
use paros_replicated_state_machine::record::Record;
use paros_replicated_state_machine::{Error, Member, Settled, StateMachine, Tunables};

/// Polls `future` once: every call on a `MemJournal` is ready at once.
fn now<T>(future: impl Future<Output = T>) -> T {
    match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(value) => value,
        Poll::Pending => panic!("a call on a MemJournal is ready at its first poll"),
    }
}

/// A sum: each command adds a number and answers the new sum.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Sum(u64);

impl StateMachine for Sum {
    type Command = u8;
    type Outcome = u64;

    fn encode(command: &u8) -> Vec<u8> {
        vec![*command]
    }

    fn decode(bytes: &[u8]) -> Option<u8> {
        match bytes {
            [n] => Some(*n),
            _ => None,
        }
    }

    fn apply(&mut self, _at: Seq, command: u8) -> u64 {
        self.0 += u64::from(command);
        self.0
    }

    fn checkpoint(&self) -> Vec<u8> {
        self.0.to_le_bytes().to_vec()
    }

    fn restore(bytes: &[u8]) -> Option<Self> {
        Some(Self(u64::from_le_bytes(bytes.try_into().ok()?)))
    }
}

const A: LeaderUuid = LeaderUuid(0xA);
const B: LeaderUuid = LeaderUuid(0xB);

fn member<J: Journal>(journal: J, mode: WriterMode) -> Member<J, Sum> {
    Member::new(journal, mode, Sum::default(), Tunables::DEFAULT)
}

/// A journal whose next `lose` writes and truncates get no answer: the first
/// `applied` of them reach the journal, the others are lost on the way.
struct Lossy<'a> {
    inner: &'a MemJournal,
    lose: Cell<u32>,
    applied: Cell<u32>,
    /// How many writes the journal refused as too large.
    too_large: Cell<u32>,
}

impl<'a> Lossy<'a> {
    fn new(inner: &'a MemJournal) -> Self {
        Self {
            inner,
            lose: Cell::new(0),
            applied: Cell::new(0),
            too_large: Cell::new(0),
        }
    }

    /// From now on every write and truncate reaches the journal, and none
    /// gets an answer.
    fn lose_every_answer(&self) {
        self.lose.set(u32::MAX);
        self.applied.set(u32::MAX);
    }

    /// Whether the next call gets its answer, or else whether it reaches the
    /// journal.
    fn fate(&self) -> Fate {
        if self.lose.get() == 0 {
            return Fate::Answered;
        }
        self.lose.set(self.lose.get() - 1);
        if self.applied.get() == 0 {
            return Fate::Lost;
        }
        self.applied.set(self.applied.get() - 1);
        Fate::Silent
    }
}

/// What the line of [`Lossy`] does with a call.
#[derive(PartialEq, Eq)]
enum Fate {
    Answered,
    Silent,
    Lost,
}

impl Journal for Lossy<'_> {
    async fn write(
        &self,
        leader: LeaderUuid,
        seq: Seq,
        records: Vec<Value>,
    ) -> Result<Written, CallError> {
        let fate = self.fate();
        if fate == Fate::Lost {
            return Err(CallError::Unknown);
        }
        let answer = self.inner.write(leader, seq, records).await;
        if answer == Err(CallError::TooLarge) {
            self.too_large.set(self.too_large.get() + 1);
        }
        if fate == Fate::Silent {
            if answer == Err(CallError::TooLarge) {
                // A handle refuses such a write itself: no answer is lost.
                self.lose.set(self.lose.get() + 1);
                self.applied.set(self.applied.get() + 1);
                return answer;
            }
            return Err(CallError::Unknown);
        }
        answer
    }

    async fn read(&self, from: Seq, max: usize) -> Result<Page, CallError> {
        self.inner.read(from, max).await
    }

    async fn set_leader(
        &self,
        new: LeaderUuid,
        old: Option<LeaderUuid>,
    ) -> Result<JournalView, CallError> {
        self.inner.set_leader(new, old).await
    }

    async fn truncate(
        &self,
        leader: LeaderUuid,
        up_to: Seq,
        seen: Seq,
    ) -> Result<JournalView, CallError> {
        let fate = self.fate();
        if fate == Fate::Lost {
            return Err(CallError::Unknown);
        }
        let answer = self.inner.truncate(leader, up_to, seen).await;
        if fate == Fate::Silent {
            return Err(CallError::Unknown);
        }
        answer
    }
}

/// What happens once, just after a call.
type Hook<'a> = RefCell<Option<Box<dyn FnOnce() + 'a>>>;

/// A journal where something happens just after the next write, or the next
/// read, before its caller reads the answer.
struct Then<'a> {
    inner: &'a MemJournal,
    after_write: Hook<'a>,
    after_read: Hook<'a>,
    /// How many reads go before the one of `after_read`.
    reads_before: Cell<u32>,
}

impl<'a> Then<'a> {
    fn new(inner: &'a MemJournal) -> Self {
        Self {
            inner,
            after_write: RefCell::new(None),
            after_read: RefCell::new(None),
            reads_before: Cell::new(0),
        }
    }
}

impl Journal for Then<'_> {
    async fn write(
        &self,
        leader: LeaderUuid,
        seq: Seq,
        records: Vec<Value>,
    ) -> Result<Written, CallError> {
        let written = self.inner.write(leader, seq, records).await;
        if let Some(then) = self.after_write.take() {
            then();
        }
        written
    }

    async fn read(&self, from: Seq, max: usize) -> Result<Page, CallError> {
        let page = self.inner.read(from, max).await;
        if self.reads_before.get() > 0 {
            self.reads_before.set(self.reads_before.get() - 1);
        } else if let Some(then) = self.after_read.take() {
            then();
        }
        page
    }

    async fn set_leader(
        &self,
        new: LeaderUuid,
        old: Option<LeaderUuid>,
    ) -> Result<JournalView, CallError> {
        self.inner.set_leader(new, old).await
    }

    async fn truncate(
        &self,
        leader: LeaderUuid,
        up_to: Seq,
        seen: Seq,
    ) -> Result<JournalView, CallError> {
        self.inner.truncate(leader, up_to, seen).await
    }
}

/// A new member takes `journal` for B, adds 2, checkpoints and truncates.
fn take_over(journal: &MemJournal) {
    let mut second = member(journal, WriterMode::Single);
    now(second.lead(B)).unwrap();
    now(second.propose(&2)).unwrap();
    now(second.checkpoint()).unwrap();
    now(second.truncate()).unwrap();
}

#[test]
fn every_member_has_the_same_state_at_the_same_position() {
    let journal = MemJournal::new(WriterMode::Single);
    let mut writer = member(&journal, WriterMode::Single);
    let mut reader = member(&journal, WriterMode::Single);
    now(writer.lead(A)).unwrap();
    for n in [3, 4, 5] {
        now(writer.propose(&n)).unwrap();
    }
    assert_eq!(now(reader.sync()).unwrap(), Seq(3));
    assert_eq!(
        (reader.position(), reader.state()),
        (writer.position(), writer.state())
    );
    assert_eq!(reader.state(), Some(&Sum(12)));
}

#[test]
fn a_proposer_learns_the_outcome_of_its_own_record() {
    let journal = MemJournal::new(WriterMode::Single);
    let mut writer = member(&journal, WriterMode::Single);
    assert_eq!(now(writer.propose(&1)), Err(Error::NotWriter));
    now(writer.lead(A)).unwrap();
    let first = now(writer.propose(&2)).unwrap();
    let second = now(writer.propose(&5)).unwrap();
    assert_eq!((first.seq, first.outcome), (Seq(0), 2));
    assert_eq!((second.seq, second.outcome), (Seq(1), 7));
}

#[test]
fn a_command_whose_answer_was_lost_applies_once() {
    let journal = MemJournal::new(WriterMode::Single);
    let lossy = Lossy::new(&journal);
    let mut writer = member(&lossy, WriterMode::Single);
    now(writer.lead(A)).unwrap();
    // The write lands, and its answer is lost.
    lossy.lose.set(1);
    lossy.applied.set(1);
    assert_eq!(
        now(writer.propose(&4)),
        Err(Error::Unsettled { seq: Seq(0) })
    );
    // Nothing else goes before the member knows.
    assert_eq!(
        now(writer.propose(&9)),
        Err(Error::Unsettled { seq: Seq(0) })
    );
    let settled = now(writer.settle()).unwrap();
    assert_eq!(
        settled,
        Some(Settled {
            seq: Seq(0),
            outcome: Some(4)
        })
    );
    assert_eq!(now(writer.propose(&1)).unwrap().outcome, 5);
    assert_eq!(journal.view().next_seq, Seq(2));
}

#[test]
fn a_command_lost_on_the_way_lands_when_it_is_settled() {
    let journal = MemJournal::new(WriterMode::Single);
    let lossy = Lossy::new(&journal);
    let mut writer = member(&lossy, WriterMode::Single);
    now(writer.lead(A)).unwrap();
    lossy.lose.set(2);
    assert_eq!(
        now(writer.propose(&4)),
        Err(Error::Unsettled { seq: Seq(0) })
    );
    assert_eq!(now(writer.settle()), Err(Error::Unsettled { seq: Seq(0) }));
    assert_eq!(
        now(writer.settle()).unwrap(),
        Some(Settled {
            seq: Seq(0),
            outcome: Some(4)
        })
    );
    assert_eq!(now(writer.settle()).unwrap(), None);
}

#[test]
fn a_writer_goes_on_when_every_answer_is_lost() {
    let journal = MemJournal::new(WriterMode::Single);
    let lossy = Lossy::new(&journal);
    let mut writer = member(&lossy, WriterMode::Single);
    now(writer.lead(A)).unwrap();
    lossy.lose_every_answer();
    for at in 0..3 {
        let seq = Seq(at);
        assert_eq!(now(writer.propose(&2)), Err(Error::Unsettled { seq }));
        let outcome = Some(2 * (at + 1));
        assert_eq!(now(writer.settle()), Ok(Some(Settled { seq, outcome })));
    }
    assert_eq!(
        now(writer.checkpoint()),
        Err(Error::Unsettled { seq: Seq(3) })
    );
    let run = Settled {
        seq: Seq(3),
        outcome: None,
    };
    assert_eq!(now(writer.settle()), Ok(Some(run)));
    now(writer.sync()).unwrap();
    assert_eq!(now(writer.truncate()).unwrap().first_seq, Seq(3));
    assert_eq!(journal.view().first_seq, Seq(3));
}

#[test]
fn a_truncate_lost_on_the_way_is_not_done() {
    let journal = MemJournal::new(WriterMode::Single);
    let lossy = Lossy::new(&journal);
    let mut writer = member(&lossy, WriterMode::Single);
    now(writer.lead(A)).unwrap();
    now(writer.propose(&1)).unwrap();
    now(writer.checkpoint()).unwrap();
    lossy.lose.set(2);
    assert_eq!(
        now(writer.truncate()),
        Err(Error::Journal(CallError::Unknown))
    );
    // A writer that was replaced learns it, also with no answer.
    now(member(&journal, WriterMode::Single).lead(B)).unwrap();
    assert!(matches!(now(writer.truncate()), Err(Error::Deposed(view)) if view.leader == Some(B)));
    assert_eq!(writer.writer(), None);
}

/// A writer of A whose write of 4 at position 0 got no answer. The write
/// reached the journal when `landed`.
fn waiting<'a>(lossy: &'a Lossy<'a>, landed: bool) -> Member<&'a Lossy<'a>, Sum> {
    let mut writer = member(lossy, WriterMode::Single);
    now(writer.lead(A)).unwrap();
    lossy.lose.set(1);
    lossy.applied.set(u32::from(landed));
    let seq = Seq(0);
    assert_eq!(now(writer.propose(&4)), Err(Error::Unsettled { seq }));
    writer
}

#[test]
fn a_first_copy_that_lands_after_the_read_applies_once() {
    let records = || vec![Record::Command(vec![4]).encode()];
    for lands_before_the_next_copy in [true, false] {
        let journal = MemJournal::new(WriterMode::Single);
        let lossy = Lossy::new(&journal);
        let mut writer = waiting(&lossy, false);
        let seq = Seq(0);
        // The second copy is lost too, and the read finds nothing.
        lossy.lose.set(1);
        assert_eq!(now(writer.settle()), Err(Error::Unsettled { seq }));
        if lands_before_the_next_copy {
            now(journal.write(A, seq, records())).unwrap();
        }
        let outcome = Some(4);
        assert_eq!(now(writer.settle()), Ok(Some(Settled { seq, outcome })));
        // Each copy that comes later moves nothing.
        assert!(now(journal.write(A, seq, records())).unwrap().duplicate);
        assert_eq!(now(writer.propose(&1)).unwrap().outcome, 5);
        let _ = now(journal.write(A, seq, records()));
        let mut reader = member(&journal, WriterMode::Single);
        now(reader.sync()).unwrap();
        assert_eq!(reader.state(), Some(&Sum(5)));
        assert_eq!(journal.view().next_seq, Seq(2));
    }
}

#[test]
fn a_replaced_writer_with_no_answer_learns_what_became_of_its_write() {
    let seq = Seq(0);
    for landed in [true, false] {
        for next in [None, Some(9), Some(4)] {
            let journal = MemJournal::new(WriterMode::Single);
            let lossy = Lossy::new(&journal);
            let mut first = waiting(&lossy, landed);
            let mut second = member(&journal, WriterMode::Single);
            now(second.lead(B)).unwrap();
            if let Some(n) = next {
                now(second.propose(&n)).unwrap();
            }
            lossy.lose_every_answer();
            let settled = now(first.settle());
            // The bytes of 4 stand at position 0. They do not say who wrote
            // them.
            if landed || next == Some(4) {
                assert!(matches!(settled, Err(Error::Found { seq: at, .. }) if at == seq));
            } else {
                assert!(matches!(settled, Err(Error::Deposed(view)) if view.leader == Some(B)));
                let late = vec![Record::Command(vec![4]).encode()];
                assert!(now(journal.write(A, seq, late)).is_err());
            }
            assert_eq!(first.writer(), None);
            assert_eq!(now(first.settle()), Ok(None));
        }
    }
}

#[test]
fn a_deposed_writer_changes_nothing() {
    let journal = MemJournal::new(WriterMode::Single);
    let mut first = member(&journal, WriterMode::Single);
    let mut second = member(&journal, WriterMode::Single);
    now(first.lead(A)).unwrap();
    now(first.propose(&1)).unwrap();
    now(first.checkpoint()).unwrap();
    now(second.lead(B)).unwrap();
    let before = journal.view();
    assert!(
        matches!(now(first.propose(&100)), Err(Error::Deposed(view)) if view.leader == Some(B))
    );
    assert_eq!(first.writer(), None);
    assert_eq!(now(first.truncate()), Err(Error::NotWriter));
    assert_eq!(journal.view(), before);
    // The new writer folded every record of the first one.
    assert_eq!(second.state(), Some(&Sum(1)));
    assert_eq!(now(second.propose(&2)).unwrap().outcome, 3);
}

#[test]
fn a_deposed_writer_below_the_new_floor_learns_that_it_was_deposed() {
    let journal = MemJournal::new(WriterMode::Single);
    let mut first = member(&journal, WriterMode::Single);
    let mut second = member(&journal, WriterMode::Single);
    now(first.lead(A)).unwrap();
    now(first.propose(&1)).unwrap();
    now(second.lead(B)).unwrap();
    now(second.propose(&2)).unwrap();
    now(second.checkpoint()).unwrap();
    now(second.truncate()).unwrap();
    // The tail of `first` is below the floor: the journal answers
    // `Truncated` before it judges the writer, and that view names B.
    assert!(
        matches!(now(first.propose(&100)), Err(Error::Deposed(view)) if view.leader == Some(B))
    );
    assert_eq!(first.writer(), None);
    now(first.sync()).unwrap();
    assert_eq!(first.state(), second.state());
}

#[test]
fn a_checkpoint_of_a_writer_whose_fold_was_passed_says_that_it_was_deposed() {
    let journal = MemJournal::new(WriterMode::Single);
    let then = Then::new(&journal);
    let mut first = member(&then, WriterMode::Single);
    now(first.lead(A)).unwrap();
    then.after_write
        .replace(Some(Box::new(|| take_over(&journal))));
    // The command landed, and the floor passed it before the member read it:
    // its fold holds no state now.
    assert_eq!(now(first.propose(&1)), Err(Error::Jumped { seq: Seq(0) }));
    assert_eq!(first.state(), None);
    assert!(matches!(now(first.checkpoint()), Err(Error::Deposed(view)) if view.leader == Some(B)));
    assert_eq!(first.writer(), None);
    now(first.sync()).unwrap();
    assert_eq!(first.state(), Some(&Sum(3)));
}

#[test]
fn a_truncate_of_a_writer_whose_fold_was_passed_says_that_it_was_deposed() {
    let journal = MemJournal::new(WriterMode::Single);
    let then = Then::new(&journal);
    let mut first = member(&then, WriterMode::Single);
    now(first.lead(A)).unwrap();
    then.after_write
        .replace(Some(Box::new(|| take_over(&journal))));
    assert_eq!(now(first.propose(&1)), Err(Error::Jumped { seq: Seq(0) }));
    assert!(matches!(now(first.truncate()), Err(Error::Deposed(view)) if view.leader == Some(B)));
    assert_eq!(first.writer(), None);
}

#[test]
fn a_checkpoint_that_the_floor_passed_says_that_its_writer_was_deposed() {
    let journal = MemJournal::new(WriterMode::Single);
    let then = Then::new(&journal);
    let mut first = member(&then, WriterMode::Single);
    now(first.lead(A)).unwrap();
    now(first.propose(&1)).unwrap();
    then.after_write
        .replace(Some(Box::new(|| take_over(&journal))));
    // The run landed whole, and the floor passed it before the member read
    // it.
    assert!(matches!(now(first.checkpoint()), Err(Error::Deposed(view)) if view.leader == Some(B)));
    assert_eq!(first.writer(), None);
    now(first.sync()).unwrap();
    assert_eq!(first.state(), Some(&Sum(3)));
}

#[test]
fn a_member_with_a_write_in_flight_settles_it_before_it_leads_again() {
    let journal = MemJournal::new(WriterMode::Single);
    let lossy = Lossy::new(&journal);
    let mut writer = member(&lossy, WriterMode::Single);
    now(writer.lead(A)).unwrap();
    lossy.lose.set(1);
    lossy.applied.set(1);
    assert_eq!(
        now(writer.propose(&4)),
        Err(Error::Unsettled { seq: Seq(0) })
    );
    // Leading again would drop the write that may still land, and its
    // outcome with it.
    assert_eq!(now(writer.lead(A)), Err(Error::Unsettled { seq: Seq(0) }));
    assert_eq!(
        now(writer.settle()).unwrap(),
        Some(Settled {
            seq: Seq(0),
            outcome: Some(4)
        })
    );
    assert_eq!(now(writer.propose(&1)).unwrap().outcome, 5);
}

#[test]
fn a_write_refused_under_its_own_writer_moves_to_the_end_of_the_journal() {
    let journal = MemJournal::new(WriterMode::Single);
    let mut writer = member(&journal, WriterMode::Single);
    now(writer.lead(A)).unwrap();
    // A write under the uuid of the member lands that it does not know of
    // (a program that shares its uuid between two members breaks the rule
    // of fresh uuids; the member must still not loop on one position).
    now(journal.write(A, Seq(0), vec![Record::Command(Sum::encode(&3)).encode()])).unwrap();
    assert!(matches!(
        now(writer.propose(&1)),
        Err(Error::Journal(CallError::Refused(_)))
    ));
    let applied = now(writer.propose(&1)).unwrap();
    assert_eq!((applied.seq, applied.outcome), (Seq(1), 4));
}

#[test]
fn a_member_that_lost_the_race_to_lead_is_refused() {
    let journal = MemJournal::new(WriterMode::Single);
    let mut first = member(&journal, WriterMode::Single);
    let mut second = member(&journal, WriterMode::Single);
    // Both saw a journal with no writer.
    now(first.sync()).unwrap();
    now(second.sync()).unwrap();
    now(first.lead(A)).unwrap();
    now(first.propose(&1)).unwrap();
    // The second one sees the writer at its own catch-up, so its
    // compare-and-set names A and wins.
    now(second.lead(B)).unwrap();
    assert_eq!(second.state(), Some(&Sum(1)));
    assert!(matches!(now(first.propose(&1)), Err(Error::Deposed(_))));
}

#[test]
fn a_win_whose_answer_was_lost_is_found_again() {
    let journal = MemJournal::new(WriterMode::Single);
    now(journal.set_leader(A, None)).unwrap();
    let mut member = member(&journal, WriterMode::Single);
    // The journal already names A: the member holds it.
    assert_eq!(now(member.lead(A)).unwrap().leader, Some(A));
    assert_eq!(now(member.propose(&3)).unwrap().seq, Seq(0));
}

#[test]
fn a_new_member_that_starts_from_a_checkpoint_has_the_same_state() {
    let journal = MemJournal::new(WriterMode::Single);
    let mut writer = member(&journal, WriterMode::Single);
    now(writer.lead(A)).unwrap();
    for n in 1..=5 {
        now(writer.propose(&n)).unwrap();
    }
    let covers = now(writer.checkpoint()).unwrap();
    assert_eq!(covers, Seq(5));
    assert_eq!(now(writer.truncate()).unwrap().first_seq, covers);
    now(writer.propose(&10)).unwrap();

    let mut late = member(&journal, WriterMode::Single);
    now(late.sync()).unwrap();
    assert_eq!(late.checkpoint_taken(), Some(covers));
    assert_eq!(
        (late.position(), late.state()),
        (writer.position(), writer.state())
    );
    assert_eq!(late.state(), Some(&Sum(25)));
}

#[test]
fn a_large_checkpoint_goes_in_several_writes() {
    let limits = Limits {
        write_records: 2,
        write_bytes: 1024,
    };
    let journal = MemJournal::with_limits(WriterMode::Single, limits);
    let tunables = Tunables {
        read_max: 1024,
        chunk_bytes: 1,
    };
    let mut writer = Member::new(&journal, WriterMode::Single, Sum::default(), tunables);
    now(writer.lead(A)).unwrap();
    now(writer.propose(&7)).unwrap();
    // Eight chunks of one byte, a Begin and an End: five writes of two.
    assert_eq!(now(writer.checkpoint()).unwrap(), Seq(1));
    assert_eq!(journal.view().next_seq, Seq(11));
    now(writer.truncate()).unwrap();
    let mut late = Member::new(&journal, WriterMode::Single, Sum::default(), tunables);
    now(late.sync()).unwrap();
    assert_eq!(late.state(), Some(&Sum(7)));
}

#[test]
fn a_truncate_goes_only_to_a_checkpoint_that_the_fold_took() {
    let journal = MemJournal::new(WriterMode::Single);
    let mut writer = member(&journal, WriterMode::Single);
    now(writer.lead(A)).unwrap();
    now(writer.propose(&1)).unwrap();
    assert_eq!(now(writer.truncate()), Err(Error::NoCheckpoint));
    assert_eq!(journal.view().first_seq, Seq(0));
}

#[test]
fn a_journal_truncated_to_no_checkpoint_stops_a_new_member() {
    let journal = MemJournal::new(WriterMode::Single);
    let mut writer = member(&journal, WriterMode::Single);
    now(writer.lead(A)).unwrap();
    now(writer.propose(&1)).unwrap();
    now(writer.propose(&2)).unwrap();
    // A client other than the state machine truncates (the precondition of
    // the library is broken).
    now(journal.truncate(A, Seq(1), Seq(2))).unwrap();
    let mut late = member(&journal, WriterMode::Single);
    assert!(matches!(now(late.sync()), Err(Error::Fold(_))));
    assert_eq!(late.state(), None);
}

#[test]
fn a_journal_truncated_to_a_run_with_no_end_stops_a_new_member() {
    let journal = MemJournal::new(WriterMode::Multi);
    let mut writer = member(&journal, WriterMode::Multi);
    now(writer.propose(&1)).unwrap();
    // A run with no end, then commands. A client other than the state
    // machine truncates to the run.
    let begin = Record::Begin {
        covers_up_to: Seq(1),
    };
    now(journal.write(LeaderUuid::UNSET, Seq(1), vec![begin.encode()])).unwrap();
    now(writer.propose(&2)).unwrap();
    now(journal.truncate(LeaderUuid::UNSET, Seq(1), Seq(3))).unwrap();
    // Commands that land after the truncate do not hide the damage.
    now(writer.propose(&3)).unwrap();
    let mut late = member(&journal, WriterMode::Multi);
    let damaged = Err(Error::Fold(FoldError::NoCheckpointAtFloor { at: Seq(3) }));
    assert_eq!(now(late.sync()), damaged);
    assert_eq!(now(late.sync()), damaged);
    assert_eq!(late.state(), None);
}

#[test]
fn many_writers_see_one_order() {
    let journal = MemJournal::new(WriterMode::Multi);
    let mut one = member(&journal, WriterMode::Multi);
    let mut two = member(&journal, WriterMode::Multi);
    assert_eq!(now(one.lead(A)), Err(Error::ManyWriters));
    let a = now(one.propose(&1)).unwrap();
    let b = now(two.propose(&2)).unwrap();
    let c = now(one.propose(&3)).unwrap();
    assert_eq!((a.seq, b.seq, c.seq), (Seq(0), Seq(1), Seq(2)));
    assert_eq!((a.outcome, b.outcome, c.outcome), (1, 3, 6));
    now(two.sync()).unwrap();
    assert_eq!((one.state(), one.position()), (two.state(), two.position()));
}

#[test]
fn a_checkpoint_goes_on_when_another_member_truncates_while_it_reads() {
    let journal = MemJournal::new(WriterMode::Multi);
    let mut two = member(&journal, WriterMode::Multi);
    let then = Then::new(&journal);
    for n in [1, 2, 3] {
        now(two.propose(&n)).unwrap();
    }
    let tunables = Tunables {
        read_max: 1,
        ..Tunables::DEFAULT
    };
    let mut one = Member::new(&then, WriterMode::Multi, Sum::default(), tunables);
    // The first read of member one names the end 3; the floor then goes to
    // the checkpoint at 3, and no record below it is left.
    then.after_read.replace(Some(Box::new(|| {
        now(two.checkpoint()).unwrap();
        now(two.truncate()).unwrap();
    })));
    let taken = now(one.checkpoint()).unwrap();
    assert!(taken > Seq(3));
    assert_eq!(one.state(), Some(&Sum(6)));
}

/// A journal with many writers where another writer appends `cut_in` just
/// before each write of the member.
struct Busy<'a> {
    inner: &'a MemJournal,
    cut_in: RefCell<Option<Record>>,
}

impl Journal for Busy<'_> {
    async fn write(
        &self,
        leader: LeaderUuid,
        seq: Seq,
        records: Vec<Value>,
    ) -> Result<Written, CallError> {
        let other = self.cut_in.borrow().as_ref().map(Record::encode);
        if let Some(other) = other {
            self.inner
                .write(LeaderUuid::UNSET, seq, vec![other])
                .await?;
        }
        self.inner.write(leader, seq, records).await
    }

    async fn read(&self, from: Seq, max: usize) -> Result<Page, CallError> {
        self.inner.read(from, max).await
    }

    async fn set_leader(
        &self,
        new: LeaderUuid,
        old: Option<LeaderUuid>,
    ) -> Result<JournalView, CallError> {
        self.inner.set_leader(new, old).await
    }

    async fn truncate(
        &self,
        leader: LeaderUuid,
        up_to: Seq,
        seen: Seq,
    ) -> Result<JournalView, CallError> {
        self.inner.truncate(leader, up_to, seen).await
    }
}

#[test]
fn a_checkpoint_counts_while_others_write_before_each_of_its_records() {
    // One record in a write: a command lands before each record of the run.
    let limits = Limits {
        write_records: 1,
        ..Limits::DEFAULT
    };
    let journal = MemJournal::with_limits(WriterMode::Multi, limits);
    let busy = Busy {
        inner: &journal,
        cut_in: RefCell::new(None),
    };
    let mut one = member(&busy, WriterMode::Multi);
    now(one.propose(&5)).unwrap();
    busy.cut_in.replace(Some(Record::Command(Sum::encode(&1))));
    assert_eq!(now(one.checkpoint()), Ok(Seq(1)));
    busy.cut_in.replace(None);
    // Four commands that add one: before the write of the whole run, which
    // the journal refuses as too large, and before each of its records.
    assert_eq!(one.state(), Some(&Sum(9)));
    // The truncate keeps the commands that the run does not cover.
    assert_eq!(now(one.truncate()).unwrap().first_seq, Seq(1));
    let mut late = member(&journal, WriterMode::Multi);
    now(late.sync()).unwrap();
    assert_eq!(late.checkpoint_taken(), Some(Seq(1)));
    assert_eq!(
        (late.state(), late.position()),
        (one.state(), one.position())
    );
}

#[test]
fn a_checkpoint_that_another_run_spoils_is_not_taken() {
    let limits = Limits {
        write_records: 1,
        ..Limits::DEFAULT
    };
    let journal = MemJournal::with_limits(WriterMode::Multi, limits);
    let busy = Busy {
        inner: &journal,
        cut_in: RefCell::new(None),
    };
    let mut one = member(&busy, WriterMode::Multi);
    now(one.propose(&5)).unwrap();
    let older = now(one.checkpoint()).unwrap();
    now(one.propose(&5)).unwrap();
    // Other bytes land under the same position before each record of this
    // run.
    busy.cut_in.replace(Some(Record::Chunk {
        covers_up_to: one.position(),
        offset: 0,
        bytes: b"no".to_vec(),
    }));
    assert_eq!(now(one.checkpoint()), Err(Error::NotTaken));
    assert_eq!(one.checkpoint_taken(), Some(older));
}

#[test]
fn a_checkpoint_answers_the_later_run_that_the_fold_took_first() {
    let journal = MemJournal::new(WriterMode::Multi);
    let mut two = member(&journal, WriterMode::Multi);
    let then = Then::new(&journal);
    let mut one = member(&then, WriterMode::Multi);
    now(one.propose(&5)).unwrap();
    // Member one reads up to position 1, and the run for position 2 lands
    // before its own.
    then.after_read.replace(Some(Box::new(|| {
        now(two.propose(&6)).unwrap();
        now(two.checkpoint()).unwrap();
    })));
    assert_eq!(now(one.checkpoint()), Ok(Seq(2)));
    assert_eq!(one.state(), Some(&Sum(11)));
}

#[test]
fn a_checkpoint_reads_on_when_the_floor_passes_its_run() {
    let journal = MemJournal::new(WriterMode::Multi);
    let mut two = member(&journal, WriterMode::Multi);
    let then = Then::new(&journal);
    let tunables = Tunables {
        read_max: 1,
        ..Tunables::DEFAULT
    };
    let mut one = Member::new(&then, WriterMode::Multi, Sum::default(), tunables);
    now(one.propose(&5)).unwrap();
    // The run of member one lands after one read, and the next read names the
    // end of the journal. The floor then goes to that end.
    then.reads_before.set(1);
    then.after_read.replace(Some(Box::new(|| {
        now(two.checkpoint()).unwrap();
        now(two.truncate()).unwrap();
    })));
    let taken = now(one.checkpoint()).unwrap();
    assert!(taken > Seq(1));
    assert_eq!(one.state(), Some(&Sum(5)));
}

/// A write of the writer landed and has no answer, and another member takes
/// the journal. The truncate of the first member waits for the settle, so a
/// refusal does not make it forget the write.
#[test]
fn a_truncate_waits_for_the_write_with_no_answer() {
    let journal = MemJournal::new(WriterMode::Single);
    let lossy = Lossy::new(&journal);
    let mut writer = member(&lossy, WriterMode::Single);
    now(writer.lead(A)).unwrap();
    now(writer.propose(&1)).unwrap();
    now(writer.checkpoint()).unwrap();
    let seq = journal.view().next_seq;
    lossy.lose.set(1);
    lossy.applied.set(1);
    assert_eq!(now(writer.propose(&4)), Err(Error::Unsettled { seq }));
    let mut second = member(&journal, WriterMode::Single);
    now(second.lead(B)).unwrap();
    assert_eq!(second.state(), Some(&Sum(5)));

    assert_eq!(now(writer.truncate()), Err(Error::Unsettled { seq }));
    let landed = Settled {
        seq,
        outcome: Some(5),
    };
    assert_eq!(now(writer.settle()), Ok(Some(landed)));
    assert!(matches!(now(writer.truncate()), Err(Error::Deposed(view)) if view.leader == Some(B)));
}

/// Every write of a checkpoint in several writes lands, and none gets its
/// answer. The member calls `checkpoint` again, with one writer after a
/// `settle` that gets its answer, and each write lands one time.
#[test]
fn a_checkpoint_ends_when_every_answer_is_lost() {
    for mode in [WriterMode::Single, WriterMode::Multi] {
        let limits = Limits {
            write_records: 2,
            write_bytes: 1024,
        };
        let journal = MemJournal::with_limits(mode, limits);
        let lossy = Lossy::new(&journal);
        let tunables = Tunables {
            read_max: 1024,
            chunk_bytes: 1,
        };
        let mut writer = Member::new(&lossy, mode, Sum::default(), tunables);
        if mode == WriterMode::Single {
            now(writer.lead(A)).unwrap();
        }
        now(writer.propose(&7)).unwrap();
        let mut calls = 0;
        let taken = loop {
            lossy.lose.set(1);
            lossy.applied.set(1);
            match now(writer.checkpoint()) {
                Ok(taken) => break taken,
                Err(Error::Unsettled { .. }) => assert!(now(writer.settle()).unwrap().is_some()),
                Err(Error::Journal(CallError::Unknown)) => {}
                Err(error) => panic!("{mode:?}: {error:?}"),
            }
            calls += 1;
            assert!(calls < 20, "{mode:?}: the checkpoint goes on");
        };
        assert_eq!(taken, Seq(1), "{mode:?}");
        let mut late = Member::new(&journal, mode, Sum::default(), tunables);
        now(late.sync()).unwrap();
        assert_eq!(late.checkpoint_taken(), Some(Seq(1)), "{mode:?}");
    }
}

/// A write of a checkpoint is lost on its way, commands land, and the member
/// goes on: its run still covers up to the first position. The next
/// checkpoint is a new one.
#[test]
fn a_checkpoint_goes_on_with_its_run_and_then_starts_a_new_one() {
    let limits = Limits {
        write_records: 2,
        ..Limits::DEFAULT
    };
    let journal = MemJournal::with_limits(WriterMode::Multi, limits);
    let lossy = Lossy::new(&journal);
    let tunables = Tunables {
        read_max: 1024,
        chunk_bytes: 1,
    };
    let mut one = Member::new(&lossy, WriterMode::Multi, Sum::default(), tunables);
    let mut two = member(&journal, WriterMode::Multi);
    now(one.propose(&5)).unwrap();
    // The run is five writes, and only the first one lands.
    lossy.lose.set(5);
    lossy.applied.set(1);
    let unknown = Err(Error::Journal(CallError::Unknown));
    assert_eq!(now(one.checkpoint()), unknown);
    now(two.propose(&6)).unwrap();
    // Four are left, and again only the first one lands.
    lossy.lose.set(4);
    lossy.applied.set(1);
    assert_eq!(now(one.checkpoint()), unknown);
    now(two.propose(&7)).unwrap();
    assert_eq!(now(one.checkpoint()), Ok(Seq(1)));
    assert_eq!(one.state(), Some(&Sum(18)));
    let end = one.position();
    assert_eq!(now(one.checkpoint()), Ok(end));
}

/// A member did not end its run, and another program wrote other bytes under
/// the position of the run. The member does not go on with that run: it
/// writes a new one. With one writer, the other program took the journal.
#[test]
fn a_checkpoint_does_not_go_on_with_the_bytes_of_another_program() {
    for mode in [WriterMode::Single, WriterMode::Multi] {
        let limits = Limits {
            write_records: 1,
            ..Limits::DEFAULT
        };
        let journal = MemJournal::with_limits(mode, limits);
        let lossy = Lossy::new(&journal);
        let mut one = member(&lossy, mode);
        let single = mode == WriterMode::Single;
        if single {
            now(one.lead(A)).unwrap();
        }
        now(one.propose(&5)).unwrap();
        // The `Begin` lands with no answer, and the rest does not land.
        lossy.lose.set(u32::MAX);
        lossy.applied.set(1);
        assert!(now(one.checkpoint()).is_err());
        lossy.lose.set(0);
        let other = if single { B } else { LeaderUuid::UNSET };
        if single {
            now(journal.set_leader(B, Some(A))).unwrap();
        }
        let bytes = Record::Chunk {
            covers_up_to: Seq(1),
            offset: 0,
            bytes: b"no".to_vec(),
        };
        let end = journal.view().next_seq;
        now(journal.write(other, end, vec![bytes.encode()])).unwrap();
        if single {
            now(one.settle()).unwrap();
            now(one.lead(LeaderUuid(0xC))).unwrap();
        }
        let end = journal.view().next_seq;
        assert_eq!(now(one.checkpoint()), Ok(end), "{mode:?}");
        assert_eq!(one.checkpoint_taken(), Some(end), "{mode:?}");
    }
}

/// A journal with many writers where each write gets no answer and lands
/// just after the next read, and where a command of another member lands
/// with it.
struct Late<'a> {
    inner: &'a MemJournal,
    waits: RefCell<Vec<Vec<Value>>>,
}

impl Journal for Late<'_> {
    fn write(
        &self,
        _leader: LeaderUuid,
        _seq: Seq,
        records: Vec<Value>,
    ) -> impl Future<Output = Result<Written, CallError>> {
        ready(Err(if records.len() > 2 {
            CallError::TooLarge
        } else {
            self.waits.borrow_mut().push(records);
            CallError::Unknown
        }))
    }

    async fn read(&self, from: Seq, max: usize) -> Result<Page, CallError> {
        let page = self.inner.read(from, max).await;
        let command = Record::Command(vec![1]).encode();
        for records in self.waits.take().into_iter().chain([vec![command]]) {
            self.inner.write(LeaderUuid::UNSET, Seq(0), records).await?;
        }
        page
    }

    async fn set_leader(
        &self,
        new: LeaderUuid,
        old: Option<LeaderUuid>,
    ) -> Result<JournalView, CallError> {
        self.inner.set_leader(new, old).await
    }

    async fn truncate(
        &self,
        leader: LeaderUuid,
        up_to: Seq,
        seen: Seq,
    ) -> Result<JournalView, CallError> {
        self.inner.truncate(leader, up_to, seen).await
    }
}

#[test]
fn a_checkpoint_ends_when_each_write_lands_after_the_next_read() {
    let journal = MemJournal::new(WriterMode::Multi);
    let late = Late {
        inner: &journal,
        waits: RefCell::default(),
    };
    let tunables = Tunables {
        read_max: 1024,
        chunk_bytes: 1,
    };
    let mut one = Member::new(&late, WriterMode::Multi, Sum::default(), tunables);
    let taken = (0..50).find_map(|_| now(one.checkpoint()).ok());
    assert_eq!(taken, Some(Seq(0)));
}

/// The fold drops the run of a member for one run too many before the member
/// reads it: the member does not go on with it.
#[test]
fn a_checkpoint_dropped_before_the_member_read_it_starts_again() {
    let journal = MemJournal::new(WriterMode::Multi);
    let lossy = Lossy::new(&journal);
    let mut one = member(&lossy, WriterMode::Multi);
    lossy.lose.set(1);
    lossy.applied.set(0);
    assert!(now(one.checkpoint()).is_err());
    let begin = |covers| {
        let begin = Record::Begin {
            covers_up_to: Seq(covers),
        };
        now(journal.write(LeaderUuid::UNSET, Seq(0), vec![begin.encode()])).unwrap();
    };
    // The run lands late, and four runs that never end begin after it.
    (0..5).for_each(begin);
    assert_eq!(now(one.checkpoint()), Ok(Seq(5)));
}

/// Another member cuts the same state into chunks of another size, and one of
/// them lands inside the run: the member goes on from there.
#[test]
fn a_checkpoint_goes_on_from_a_chunk_of_another_size() {
    let limits = Limits {
        write_records: 1,
        ..Limits::DEFAULT
    };
    let journal = MemJournal::with_limits(WriterMode::Multi, limits);
    let busy = Busy {
        inner: &journal,
        cut_in: RefCell::new(None),
    };
    let tunables = Tunables {
        read_max: 1024,
        chunk_bytes: 5,
    };
    let mut one = Member::new(&busy, WriterMode::Multi, Sum::default(), tunables);
    now(one.propose(&5)).unwrap();
    busy.cut_in.replace(Some(Record::Chunk {
        covers_up_to: Seq(1),
        offset: 0,
        bytes: 5_u64.to_le_bytes()[..3].to_vec(),
    }));
    assert_eq!(now(one.checkpoint()), Ok(Seq(1)));
}

/// The first write of a run is lost, and as many runs for higher positions
/// as a fold keeps open begin: the run has no room any more, so the member
/// writes a new one. With one writer, another program took the journal.
#[test]
fn a_checkpoint_with_no_room_left_starts_again() {
    for mode in [WriterMode::Single, WriterMode::Multi] {
        let journal = MemJournal::new(mode);
        let lossy = Lossy::new(&journal);
        let mut one = member(&lossy, mode);
        let single = mode == WriterMode::Single;
        if single {
            now(one.lead(A)).unwrap();
        }
        lossy.lose.set(1);
        assert!(now(one.checkpoint()).is_err());
        let other = if single { B } else { LeaderUuid::UNSET };
        if single {
            now(journal.set_leader(B, Some(A))).unwrap();
        }
        let first = Record::Command(vec![5]).encode();
        now(journal.write(other, Seq(0), vec![first])).unwrap();
        let open = u64::try_from(OPEN_RUNS).unwrap();
        for covers in 1..=open {
            let begin = Record::Begin {
                covers_up_to: Seq(covers),
            };
            now(journal.write(other, Seq(covers), vec![begin.encode()])).unwrap();
        }
        if single {
            assert!(matches!(now(one.settle()), Err(Error::Deposed(_))));
            now(one.lead(LeaderUuid(0xC))).unwrap();
        }
        assert_eq!(now(one.checkpoint()), Ok(Seq(open + 1)), "{mode:?}");
    }
}

/// A deposed member that does not know it reads the commands of the new
/// writer, and its checkpoint is refused. The run that it keeps covers up to
/// where its state stands, so a new member applies each command once.
#[test]
fn a_run_of_a_deposed_member_covers_what_its_state_holds() {
    let journal = MemJournal::new(WriterMode::Single);
    let mut one = member(&journal, WriterMode::Single);
    let mut two = member(&journal, WriterMode::Single);
    now(one.lead(A)).unwrap();
    now(one.propose(&5)).unwrap();
    now(two.lead(B)).unwrap();
    now(two.propose(&7)).unwrap();
    now(one.sync()).unwrap();
    assert!(matches!(now(one.checkpoint()), Err(Error::Deposed(_))));
    now(one.lead(LeaderUuid(0xC))).unwrap();
    assert_eq!(now(one.checkpoint()), Ok(Seq(2)));
    now(one.truncate()).unwrap();
    let mut late = member(&journal, WriterMode::Single);
    now(late.sync()).unwrap();
    assert_eq!(late.state(), Some(&Sum(12)));
}

/// The calls of one kind that are under way, the most at once, and how many
/// there were.
#[derive(Default)]
struct UnderWay {
    calls: Cell<usize>,
    most: Cell<usize>,
    all: Cell<usize>,
}

impl UnderWay {
    /// One call: it is under way for `polls` polls.
    async fn call(&self, mut polls: usize) {
        self.all.set(self.all.get() + 1);
        self.calls.set(self.calls.get() + 1);
        self.most.set(self.most.get().max(self.calls.get()));
        poll_fn(|_| {
            if polls == 0 {
                return Poll::Ready(());
            }
            polls -= 1;
            Poll::Pending
        })
        .await;
        self.calls.set(self.calls.get() - 1);
    }
}

/// A journal whose reads each stay under way for one poll, and whose writes
/// stay for the numbers of `delays`, in turn. Its pages have the lengths of
/// `pages`, in turn.
struct Slow<'a> {
    inner: &'a MemJournal,
    writes: UnderWay,
    reading: UnderWay,
    delays: Vec<usize>,
    pages: Vec<usize>,
    /// Another client truncates to this position just before the read of this
    /// number, which stays under way one poll longer.
    truncate: Option<(usize, Seq)>,
}

impl<'a> Slow<'a> {
    fn new(inner: &'a MemJournal, pages: &[usize]) -> Self {
        Self {
            inner,
            writes: UnderWay::default(),
            reading: UnderWay::default(),
            delays: vec![1],
            truncate: None,
            pages: pages.to_vec(),
        }
    }
}

impl Journal for Slow<'_> {
    async fn write(
        &self,
        leader: LeaderUuid,
        seq: Seq,
        records: Vec<Value>,
    ) -> Result<Written, CallError> {
        let delay = self.delays[self.writes.all.get() % self.delays.len()];
        self.writes.call(delay).await;
        self.inner.write(leader, seq, records).await
    }

    async fn read(&self, from: Seq, max: usize) -> Result<Page, CallError> {
        let nth = self.reading.all.get();
        let length = self.pages[nth % self.pages.len()];
        self.reading.call(1).await;
        if let Some((read, up_to)) = self.truncate
            && read == nth
        {
            self.reading.call(1).await;
            let view = self.inner.view();
            let truncated = self.inner.truncate(LeaderUuid::UNSET, up_to, view.next_seq);
            truncated.await?;
        }
        self.inner.read(from, max.min(length)).await
    }

    async fn set_leader(
        &self,
        new: LeaderUuid,
        old: Option<LeaderUuid>,
    ) -> Result<JournalView, CallError> {
        self.inner.set_leader(new, old).await
    }

    async fn truncate(
        &self,
        leader: LeaderUuid,
        up_to: Seq,
        seen: Seq,
    ) -> Result<JournalView, CallError> {
        self.inner.truncate(leader, up_to, seen).await
    }
}

/// Polls `future` to its end, and returns also how many polls it took.
fn polls<T>(future: impl Future<Output = T>) -> (T, usize) {
    let mut future = pin!(future);
    for polls in 1..10_000 {
        if let Poll::Ready(value) = future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        {
            return (value, polls);
        }
    }
    panic!("the call does not end");
}

/// With many writers, a member sends eight writes of a checkpoint run at
/// once. With one writer, each write waits for the one before it.
#[test]
fn a_checkpoint_of_many_writes_sends_eight_at_once() {
    for (mode, most) in [(WriterMode::Single, 1), (WriterMode::Multi, 8)] {
        let limits = Limits {
            write_records: 1,
            ..Limits::DEFAULT
        };
        let journal = MemJournal::with_limits(mode, limits);
        let slow = Slow::new(&journal, &[1024]);
        let tunables = Tunables {
            read_max: 1024,
            chunk_bytes: 1,
        };
        let mut one = Member::new(&slow, mode, Sum::default(), tunables);
        if mode == WriterMode::Single {
            polls(one.lead(A)).0.unwrap();
        }
        polls(one.propose(&5)).0.unwrap();
        assert_eq!(polls(one.checkpoint()).0, Ok(Seq(1)), "{mode:?}");
        assert_eq!(slow.writes.most.get(), most, "{mode:?}");
    }
}

/// The journal refuses a write that is too large, and the answer of the
/// smaller one is lost. The next pass starts with the size that the journal
/// takes, and no write is refused again.
#[test]
fn a_checkpoint_that_goes_on_keeps_the_size_that_the_journal_takes() {
    for mode in [WriterMode::Single, WriterMode::Multi] {
        let limits = Limits {
            write_records: 2,
            ..Limits::DEFAULT
        };
        let journal = MemJournal::with_limits(mode, limits);
        let lossy = Lossy::new(&journal);
        let tunables = Tunables {
            read_max: 1024,
            chunk_bytes: 1,
        };
        let mut one = Member::new(&lossy, mode, Sum::default(), tunables);
        if mode == WriterMode::Single {
            now(one.lead(A)).unwrap();
        }
        now(one.propose(&5)).unwrap();
        lossy.lose.set(u32::MAX);
        lossy.applied.set(1);
        assert!(now(one.checkpoint()).is_err());
        assert!(lossy.too_large.get() > 0, "{mode:?}");
        lossy.too_large.set(0);
        lossy.lose.set(0);
        if mode == WriterMode::Single {
            now(one.settle()).unwrap();
        }
        assert_eq!(now(one.checkpoint()), Ok(Seq(1)), "{mode:?}");
        assert_eq!(lossy.too_large.get(), 0, "{mode:?}");
    }
}

/// A member far behind the end reads eight pages at once, and its state is
/// right when the pages are shorter or longer than the one before.
#[test]
fn a_member_far_behind_reads_eight_pages_at_once() {
    let journal = MemJournal::new(WriterMode::Multi);
    let mut one = member(&journal, WriterMode::Multi);
    for n in 0..200 {
        now(one.propose(&n)).unwrap();
    }
    for pages in [&[4][..], &[1], &[7, 2, 5, 1, 9], &[1, 8, 3], &[1024]] {
        let slow = Slow::new(&journal, pages);
        let mut two = member(&slow, WriterMode::Multi);
        let (synced, took) = polls(two.sync());
        synced.unwrap();
        assert_eq!(two.state(), one.state(), "{pages:?}");
        assert_eq!(two.position(), one.position(), "{pages:?}");
        if pages == [4] {
            assert_eq!(slow.reading.most.get(), 8);
            assert!(took < 12, "50 pages took {took} polls");
        }
    }
}

/// A read ahead meets the floor of another member, below the position that
/// the first page brought the fold to. The member goes on from its fold.
#[test]
fn a_read_ahead_that_meets_a_floor_behind_the_fold_is_no_error() {
    let journal = MemJournal::new(WriterMode::Multi);
    let mut one = member(&journal, WriterMode::Multi);
    let mut two = member(&journal, WriterMode::Multi);
    // The page of this command holds one record, so `three` reads ahead one
    // record at a time.
    let then = Then::new(&journal);
    let mut three = member(&then, WriterMode::Multi);
    now(three.propose(&0)).unwrap();
    for n in 1..12 {
        now(one.propose(&n)).unwrap();
    }
    now(two.sync()).unwrap();
    let floor = now(two.checkpoint()).unwrap();
    for n in 12..20 {
        now(one.propose(&n)).unwrap();
    }
    then.after_read.replace(Some(Box::new(|| {
        now(two.truncate()).unwrap();
    })));
    now(three.propose(&20)).unwrap();
    assert_eq!(journal.view().first_seq, floor);
    now(one.sync()).unwrap();
    assert_eq!(three.state(), one.state());
}

/// The writes that go at once land in another order than they went. No chunk
/// goes again: only the `End` does, when it landed before a chunk.
#[test]
fn a_checkpoint_whose_writes_land_in_any_order_sends_each_chunk_once() {
    for delays in [&[8, 7, 6, 5, 4, 3, 2][..], &[1, 9, 2, 5], &[3, 1, 2]] {
        let limits = Limits {
            write_records: 1,
            ..Limits::DEFAULT
        };
        let journal = MemJournal::with_limits(WriterMode::Multi, limits);
        let mut slow = Slow::new(&journal, &[1024]);
        slow.delays = delays.to_vec();
        let tunables = Tunables {
            read_max: 1024,
            chunk_bytes: 1,
        };
        let mut one = Member::new(&slow, WriterMode::Multi, Sum::default(), tunables);
        polls(one.propose(&5)).0.unwrap();
        assert_eq!(polls(one.checkpoint()).0, Ok(Seq(1)), "{delays:?}");
        // The command, the `Begin`, eight chunks, the `End` and its copy.
        let landed = journal.view().next_seq.0;
        assert!((11..=12).contains(&landed), "{delays:?}: {landed}");
    }
}

/// A member near the end reads one page for each command: a page that ends
/// with the journal does not make the member read ahead.
#[test]
fn a_member_near_the_end_reads_no_page_ahead() {
    let journal = MemJournal::new(WriterMode::Multi);
    let slow = Slow::new(&journal, &[1024]);
    let mut one = member(&slow, WriterMode::Multi);
    let mut two = member(&journal, WriterMode::Multi);
    for round in 0..20 {
        for n in 0..round {
            now(two.propose(&n)).unwrap();
        }
        polls(one.propose(&1)).0.unwrap();
    }
    assert_eq!(slow.reading.all.get(), 20);
}

/// Reads that are under way at once take effect in any order: the view of an
/// older one does not replace the view of a newer one.
#[test]
fn an_older_view_does_not_replace_a_newer_one() {
    let journal = MemJournal::new(WriterMode::Multi);
    let mut one = member(&journal, WriterMode::Multi);
    now(one.propose(&1)).unwrap();
    let floor = now(one.checkpoint()).unwrap();
    for n in 0..30 {
        now(one.propose(&n)).unwrap();
    }
    // The third read is the first one of a round that reads ahead.
    let mut slow = Slow::new(&journal, &[4]);
    slow.truncate = Some((2, floor));
    let mut two = member(&slow, WriterMode::Multi);
    polls(two.sync()).0.unwrap();
    assert_eq!(journal.view().first_seq, floor);
    assert_eq!(two.view(), Some(journal.view()));
}

/// A sum whose checkpoint holds it three times: more chunks than a member
/// sends at once.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Wide(Sum);

impl StateMachine for Wide {
    type Command = u8;
    type Outcome = u64;

    fn encode(command: &u8) -> Vec<u8> {
        Sum::encode(command)
    }

    fn decode(bytes: &[u8]) -> Option<u8> {
        Sum::decode(bytes)
    }

    fn apply(&mut self, at: Seq, command: u8) -> u64 {
        self.0.apply(at, command)
    }

    fn checkpoint(&self) -> Vec<u8> {
        self.0.checkpoint().repeat(3)
    }

    fn restore(bytes: &[u8]) -> Option<Self> {
        Sum::restore(bytes.get(..8)?).map(Self)
    }
}

/// The chunks that got no answer can still land. So the next pass sends the
/// chunks after them first, and these again only at the end.
#[test]
fn a_checkpoint_with_no_answer_goes_on_after_the_chunks_that_it_sent() {
    let limits = Limits {
        write_records: 1,
        ..Limits::DEFAULT
    };
    let journal = MemJournal::with_limits(WriterMode::Multi, limits);
    let lossy = Lossy::new(&journal);
    let tunables = Tunables {
        read_max: 1024,
        chunk_bytes: 1,
    };
    let mut one = Member::new(&lossy, WriterMode::Multi, Wide::default(), tunables);
    now(one.propose(&5)).unwrap();
    // The `Begin` lands, and the first eight chunks do not.
    lossy.lose.set(u32::MAX);
    lossy.applied.set(1);
    let unknown = Err(Error::Journal(CallError::Unknown));
    assert_eq!(now(one.checkpoint()), unknown);
    assert_eq!(now(one.checkpoint()), unknown);
    lossy.lose_every_answer();
    let mut passes = 0;
    while now(one.checkpoint()) == unknown {
        passes += 1;
        assert!(passes < 10, "the checkpoint does not end");
    }
    assert_eq!(one.checkpoint_taken(), Some(Seq(1)));
    let offsets = (0..journal.view().next_seq.0).filter_map(|at| {
        let page = now(journal.read(Seq(at), 1)).unwrap();
        match Record::decode(&page.records[0]) {
            Some(Record::Chunk { offset, .. }) => Some(offset),
            _ => None,
        }
    });
    let offsets: Vec<_> = offsets.collect();
    let expected: Vec<_> = (8..24).chain(0..8).collect();
    assert_eq!(offsets, expected);
}
