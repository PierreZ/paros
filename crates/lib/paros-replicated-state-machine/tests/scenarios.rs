//! The scenarios of paros-replicated-state-machine, each one a test on the journal in memory
//! (`MemJournal`). The simulation `replicated-state-machine-sim` runs the same
//! rules on the whole journal under faults; these tests show each rule
//! alone.

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use paros_consensus::Value;
use paros_consensus::journal::{JournalView, LeaderUuid, Seq};
use paros_replicated_state_machine::fold::FoldError;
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

/// A journal whose next `lose` writes get no answer: the first `applied`
/// of them reach the journal, the others are lost on the way.
struct Lossy<'a> {
    inner: &'a MemJournal,
    lose: Cell<u32>,
    applied: Cell<u32>,
}

impl<'a> Lossy<'a> {
    fn new(inner: &'a MemJournal) -> Self {
        Self {
            inner,
            lose: Cell::new(0),
            applied: Cell::new(0),
        }
    }
}

impl Journal for Lossy<'_> {
    async fn write(
        &self,
        leader: LeaderUuid,
        seq: Seq,
        records: Vec<Value>,
    ) -> Result<Written, CallError> {
        if self.lose.get() == 0 {
            return self.inner.write(leader, seq, records).await;
        }
        self.lose.set(self.lose.get() - 1);
        if self.applied.get() > 0 {
            self.applied.set(self.applied.get() - 1);
            let _ = self.inner.write(leader, seq, records).await;
        }
        Err(CallError::Unknown)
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
    // A run for the same position begins before each record of this one.
    busy.cut_in.replace(Some(Record::Begin {
        covers_up_to: one.position(),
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
