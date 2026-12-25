//! Members that make random calls on one journal in memory, behind a line
//! that loses writes and answers and lands some writes late. Members whose
//! folds stand at the same position hold the same state, also a new one that
//! starts from the last checkpoint.

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use paros_consensus::Value;
use paros_consensus::journal::{JournalView, LeaderUuid, Seq};
use paros_replicated_state_machine::journal::mem::{Limits, MemJournal};
use paros_replicated_state_machine::journal::{CallError, Journal, Page, Written};
use paros_replicated_state_machine::{Error, Member, StateMachine, Tunables, WriterMode};

/// Polls `future` once: every call on a `MemJournal` is ready at once.
fn now<T>(future: impl Future<Output = T>) -> T {
    match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(value) => value,
        Poll::Pending => panic!("a call on a MemJournal is ready at its first poll"),
    }
}

/// A hash of every command and its position, so a command that applies two
/// times, or not at all, shows. Its checkpoint holds the hash three times.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Log(u64);

impl StateMachine for Log {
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

    fn apply(&mut self, at: Seq, command: u8) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(31)
            .wrapping_add(u64::from(command) + at.0);
        self.0
    }

    fn checkpoint(&self) -> Vec<u8> {
        self.0.to_le_bytes().repeat(3)
    }

    fn restore(bytes: &[u8]) -> Option<Self> {
        let state = Self(u64::from_le_bytes(bytes.get(..8)?.try_into().ok()?));
        (state.checkpoint() == bytes).then_some(state)
    }
}

/// A linear congruential generator: the test needs no more.
struct Draws(Cell<u64>);

impl Draws {
    fn below(&self, end: u64) -> u64 {
        let next = self
            .0
            .get()
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        self.0.set(next);
        (next >> 33) % end
    }
}

/// A write that lands after some more reads.
struct Late {
    reads: u64,
    leader: LeaderUuid,
    seq: Seq,
    records: Vec<Value>,
}

/// The line of a member to the journal.
struct Line<'a> {
    journal: &'a MemJournal,
    draws: &'a Draws,
    late: &'a RefCell<Vec<Late>>,
}

impl Journal for Line<'_> {
    async fn write(
        &self,
        leader: LeaderUuid,
        seq: Seq,
        records: Vec<Value>,
    ) -> Result<Written, CallError> {
        if records.len() > 2 {
            return Err(CallError::TooLarge);
        }
        match self.draws.below(4) {
            // The write is lost.
            0 => return Err(CallError::Unknown),
            1 => {
                self.late.borrow_mut().push(Late {
                    reads: 1 + self.draws.below(5),
                    leader,
                    seq,
                    records,
                });
                return Err(CallError::Unknown);
            }
            _ => {}
        }
        let answer = self.journal.write(leader, seq, records).await;
        if self.draws.below(3) == 0 {
            return Err(CallError::Unknown);
        }
        answer
    }

    async fn read(&self, from: Seq, max: usize) -> Result<Page, CallError> {
        let page = self.journal.read(from, max).await;
        let mut late = self.late.take();
        for write in &mut late {
            write.reads -= 1;
        }
        let (landing, waiting) = late.into_iter().partition(|write| write.reads == 0);
        self.late.replace(waiting);
        for Late {
            leader,
            seq,
            records,
            ..
        } in landing
        {
            // The journal refuses a write of a deposed writer.
            let _ = self.journal.write(leader, seq, records).await;
        }
        page
    }

    async fn set_leader(
        &self,
        new: Option<LeaderUuid>,
        old: Option<LeaderUuid>,
    ) -> Result<JournalView, CallError> {
        self.journal.set_leader(new, old).await
    }

    async fn truncate(
        &self,
        leader: LeaderUuid,
        up_to: Seq,
        seen: Seq,
    ) -> Result<JournalView, CallError> {
        self.journal.truncate(leader, up_to, seen).await
    }
}

/// One call of `member`. True when it was a checkpoint that ended.
fn one_call(
    member: &mut Member<Line<'_>, Log>,
    mode: WriterMode,
    draws: &Draws,
    uuid: &mut u128,
) -> bool {
    if mode == WriterMode::Single {
        if matches!(now(member.settle()), Err(Error::Unsettled { .. })) {
            return false;
        }
        if member.writer().is_none() {
            if draws.below(8) == 0 {
                *uuid += 1;
                // A refused lead goes again with another uuid.
                let _ = now(member.lead(LeaderUuid(*uuid)));
            }
            return false;
        }
    }
    // The agreement at the end judges the calls: only the errors of a
    // checkpoint have a rule here.
    match draws.below(10) {
        0..3 => drop(now(member.propose(&7))),
        3 => drop(now(member.truncate())),
        4 => drop(now(member.sync())),
        _ => match now(member.checkpoint()) {
            Ok(taken) => {
                assert_eq!(member.checkpoint_taken(), Some(taken));
                return true;
            }
            Err(Error::Deposed(_) | Error::Unsettled { .. } | Error::Journal(_)) => {}
            // The run of one of many writers can lose its room.
            Err(Error::NotTaken) if mode == WriterMode::Multi => {}
            Err(error) => panic!("{mode:?}: a checkpoint ended {error:?}"),
        },
    }
    false
}

/// 200 journals, each with `count` members and 600 calls.
fn members_agree(mode: WriterMode, count: usize) {
    let mut taken = 0;
    for start in 0..200 {
        let draws = Draws(Cell::new(start));
        let journal = MemJournal::with_limits(Limits::DEFAULT);
        let late = RefCell::default();
        let mut members: Vec<_> = [3, 5, 8, 1]
            .into_iter()
            .take(count)
            .map(|chunk_bytes| {
                let line = Line {
                    journal: &journal,
                    draws: &draws,
                    late: &late,
                };
                let read_max = usize::try_from(1 + draws.below(9)).unwrap();
                let tunables = Tunables {
                    read_max,
                    chunk_bytes,
                };
                Member::new(line, mode, Log::default(), tunables)
            })
            .collect();
        let mut uuid = 0;
        for _ in 0..600 {
            let which = usize::try_from(draws.below(count as u64)).unwrap();
            let ended = one_call(&mut members[which], mode, &draws, &mut uuid);
            taken += u32::from(ended);
        }
        late.take();
        let mut new = Member::new(&journal, mode, Log::default(), Tunables::DEFAULT);
        now(new.sync()).unwrap();
        for member in &mut members {
            now(member.sync()).unwrap();
            assert_eq!(member.position(), new.position(), "{mode:?} {start}");
            assert_eq!(member.state(), new.state(), "{mode:?} {start}");
        }
    }
    assert!(taken > 1_000, "{mode:?}: the checkpoints end: {taken}");
}

#[test]
fn members_with_one_writer_agree() {
    for count in 1..=4 {
        members_agree(WriterMode::Single, count);
    }
}

#[test]
fn members_with_many_writers_agree() {
    for count in 1..=4 {
        members_agree(WriterMode::Multi, count);
    }
}
