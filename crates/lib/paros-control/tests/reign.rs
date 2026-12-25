//! The rules of a reign, one test for each, and two controllers on one
//! control journal in memory.

use std::future::Future;
use std::net::SocketAddr;
use std::pin::pin;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use paros_consensus::journal::{JournalId, JournalView, LeaderUuid, Seq, WriterMode};
use paros_control::cell::reign::{Answer, Reign, Rules, Step, Turn};
use paros_control::cell::{
    Cell, CellId, CellIds, Creation, MachineId, Plan, RequestId, TenantId, TenantName, UniverseId,
    WriteLimits,
};
use paros_replicated_state_machine::journal::mem::MemJournal;
use paros_replicated_state_machine::journal::{CallError, Journal};
use paros_replicated_state_machine::{Error, FoldError, Member, Tunables};

const RULES: Rules = Rules {
    takeover: Duration::from_secs(8),
    pause: Duration::ZERO,
};

fn at(seconds: u64) -> Duration {
    Duration::from_secs(seconds)
}

/// The term is held, and its last renewal left at `sent`.
fn held(sent: u64) -> Turn {
    Turn {
        held: true,
        sent: at(sent),
    }
}

/// The lease ran out.
fn lost(sent: u64) -> Turn {
    Turn {
        held: false,
        ..held(sent)
    }
}

/// A reign that serves since second 0, under the uuid 1.
fn serving(rules: Rules) -> Reign {
    let mut reign = Reign::new(rules, at(0));
    for step in [
        Step::Lead(LeaderUuid(1)),
        Step::Sync,
        Step::Unbook,
        Step::Serve,
    ] {
        assert_eq!(reign.next(at(0), held(0), LeaderUuid(1)), step);
        reign.ended(Answer::Done, at(0));
    }
    reign
}

#[test]
fn a_call_needs_the_term() {
    // R1, in each part of the reign.
    let mut reign = Reign::new(RULES, at(0));
    for step in [
        Step::Lead(LeaderUuid(1)),
        Step::Sync,
        Step::Unbook,
        Step::Serve,
    ] {
        assert_eq!(reign.next(at(1), lost(0), LeaderUuid(1)), Step::Wait);
        assert_eq!(reign.next(at(1), held(0), LeaderUuid(1)), step);
        reign.ended(Answer::Done, at(1));
    }
    reign.ended(Answer::Unknown, at(1));
    assert_eq!(reign.next(at(1), lost(0), LeaderUuid(1)), Step::Wait);
    assert_eq!(reign.next(at(1), held(0), LeaderUuid(1)), Step::Settle);
}

#[test]
fn a_refusal_waits_for_a_later_renewal() {
    // R2, for a refused write and for a refused `lead`.
    let mut reign = serving(RULES);
    for (uuid, refused) in [(1, 2), (2, 4)] {
        reign.ended(Answer::Refused, at(refused));
        // A read that ends during the wait does not end it.
        reign.ended(Answer::Done, at(refused));
        let next = LeaderUuid(uuid + 1);
        for old in [held(0), held(refused), lost(refused + 1)] {
            assert_eq!(reign.next(at(refused + 1), old, next), Step::Wait);
        }
        // The renewal left after the refusal: the term is still this one. The
        // uuid is a new one.
        let turn = held(refused + 1);
        for bad in [LeaderUuid::UNSET, LeaderUuid(uuid)] {
            assert_eq!(reign.next(at(refused + 1), turn, bad), Step::Wait);
        }
        assert_eq!(reign.next(at(refused + 1), turn, next), Step::Lead(next));
    }
}

#[test]
fn a_pause_makes_the_wait_after_a_refusal_longer() {
    let mut reign = serving(Rules {
        pause: at(3),
        ..RULES
    });
    reign.ended(Answer::Refused, at(1));
    let uuid = LeaderUuid(2);
    assert_eq!(reign.next(at(5), held(4), uuid), Step::Wait);
    assert_eq!(reign.next(at(5), held(5), uuid), Step::Lead(uuid));
}

#[test]
fn a_call_with_no_answer_is_settled_first() {
    // R3. The controller looks at the state again only after a whole read.
    let mut reign = serving(RULES);
    let drawn = LeaderUuid(9);
    reign.ended(Answer::Unknown, at(1));
    assert_eq!(reign.next(at(1), held(1), drawn), Step::Settle);
    reign.ended(Answer::Unknown, at(1));
    assert_eq!(reign.next(at(1), held(1), drawn), Step::Settle);
    reign.ended(Answer::Done, at(1));
    assert_eq!(reign.next(at(1), held(1), drawn), Step::Sync);
    reign.ended(Answer::Unknown, at(1));
    for step in [Step::Settle, Step::Sync, Step::Unbook] {
        assert_eq!(reign.next(at(1), held(1), drawn), step);
        reign.ended(Answer::Done, at(1));
    }
    assert_eq!(reign.next(at(1), held(1), drawn), Step::Serve);
}

#[test]
fn a_lead_with_no_answer_goes_again_with_its_uuid() {
    // R3, for the journal itself.
    let mut reign = Reign::new(RULES, at(0));
    for drawn in 1..4 {
        let step = reign.next(at(0), held(0), LeaderUuid(drawn));
        assert_eq!(step, Step::Lead(LeaderUuid(1)));
        reign.ended(Answer::Unknown, at(0));
    }
}

#[test]
fn a_holder_that_cannot_work_resigns() {
    // R4, from the start of the term: some calls end, but the reign never
    // comes to `Serve`.
    let mut reign = Reign::new(RULES, at(10));
    let uuid = LeaderUuid(1);
    assert_eq!(reign.next(at(10), held(10), uuid), Step::Lead(uuid));
    reign.ended(Answer::Done, at(12));
    reign.ended(Answer::Unknown, at(14));
    assert_eq!(reign.next(at(17), held(17), uuid), Step::Settle);
    assert_eq!(reign.next(at(18), held(18), uuid), Step::Resign);

    // From the first call that failed, also over a refusal.
    let mut reign = serving(RULES);
    assert_eq!(reign.next(at(100), held(100), uuid), Step::Serve);
    reign.ended(Answer::Unknown, at(100));
    reign.ended(Answer::Refused, at(104));
    let next = LeaderUuid(2);
    assert_eq!(reign.next(at(107), held(105), next), Step::Lead(next));
    assert_eq!(reign.next(at(108), held(108), next), Step::Resign);
}

#[test]
fn a_holder_that_works_stays() {
    // A failure that ended does not count for a later one.
    let mut reign = serving(RULES);
    let drawn = LeaderUuid(9);
    for second in (10..100).step_by(6) {
        reign.ended(Answer::Unknown, at(second));
        for step in [Step::Settle, Step::Sync, Step::Unbook, Step::Serve] {
            assert_eq!(reign.next(at(second + 1), held(second), drawn), step);
            reign.ended(Answer::Done, at(second + 1));
        }
    }
}

#[test]
fn every_error_of_a_member_has_its_answer() {
    let view = JournalView {
        leader: Some(LeaderUuid(2)),
        first_seq: Seq(0),
        next_seq: Seq(4),
    };
    let seq = Seq(3);
    let of = |error| Answer::of::<()>(&Err(error));
    assert_eq!(Answer::of(&Ok(())), Some(Answer::Done));
    for error in [
        Error::Deposed(view),
        Error::Found { seq, view },
        Error::NotWriter,
        Error::Journal(CallError::LeaderRefused(view)),
    ] {
        assert_eq!(of(error), Some(Answer::Refused));
    }
    for error in [
        Error::Unsettled { seq },
        Error::Jumped { seq },
        Error::NotTaken,
        Error::NoCheckpoint,
        Error::Journal(CallError::Unknown),
        Error::Journal(CallError::Refused(view)),
        Error::Journal(CallError::Truncated(view)),
        Error::Journal(CallError::TruncateRefused(view)),
    ] {
        assert_eq!(of(error), Some(Answer::Unknown));
    }
    for error in [
        Error::ManyWriters,
        Error::Fold(FoldError::NoCheckpointAtFloor { at: seq }),
        Error::Journal(CallError::WrongMode(view)),
        Error::Journal(CallError::TooLarge),
        Error::Journal(CallError::Unexpected),
    ] {
        assert_eq!(of(error), None);
    }
}

/// One controller: its reign and its copy of the control journal.
struct Controller<J> {
    reign: Reign,
    member: Member<J, Cell>,
    drawn: LeaderUuid,
}

impl<J: Journal> Controller<J> {
    fn new(journal: J, first: u128) -> Self {
        let socket = |n: u8| SocketAddr::from(([10, 0, 1, n], 4500));
        let machines = (1..=5).map(|n| (MachineId(u64::from(n)), socket(n)));
        let ids = CellIds {
            universe: UniverseId(0x0A11),
            cell: CellId(0xCE),
            tenant: TenantId(0xCE11),
            control: JournalId(0xC0),
            election: JournalId(0xE1),
        };
        let plan = Plan::new(ids, machines, WriteLimits::DEFAULT).expect("a plan");
        let cell = Cell::formed(&plan);
        Self {
            reign: Reign::new(RULES, at(0)),
            member: Member::new(journal, WriterMode::Single, cell, Tunables::DEFAULT),
            drawn: LeaderUuid(first),
        }
    }

    /// Does the next step at `now`, and answers it. `Serve` creates the
    /// tenant `name`.
    async fn step(&mut self, now: u64, turn: Turn, name: &str) -> Step {
        self.drawn = LeaderUuid(self.drawn.0 + 1);
        let step = self.reign.next(at(now), turn, self.drawn);
        let answer = match step {
            Step::Wait | Step::Resign => return step,
            Step::Lead(uuid) => Answer::of(&self.member.lead(uuid).await),
            Step::Settle => Answer::of(&self.member.settle().await),
            Step::Sync => Answer::of(&self.member.sync().await),
            Step::Unbook => Some(Answer::Done),
            Step::Serve => {
                let cell = self.member.state().expect("the state is known");
                let name = TenantName::new(name).expect("a name");
                let id = TenantId(u64::try_from(self.drawn.0).expect("a small draw"));
                match cell.create_tenant(&name, RequestId(self.drawn.0), id) {
                    Ok(Creation::Write(command)) => {
                        Answer::of(&self.member.propose(&command).await)
                    }
                    other => panic!("a new name: {other:?}"),
                }
            }
        };
        self.reign
            .ended(answer.expect("a correct journal"), at(now));
        step
    }
}

async fn two_controllers<J: Journal + Copy>(journal: J) {
    // The old one asked for its step while it had the term, and calls `lead`
    // after the new one took the journal.
    let (mut old, mut new) = (Controller::new(journal, 100), Controller::new(journal, 200));
    let Step::Lead(late) = old.reign.next(at(0), held(0), LeaderUuid(100)) else {
        panic!("the first step takes the journal");
    };
    for _ in 0..3 {
        new.step(1, held(1), "").await;
    }
    assert_eq!(new.step(1, held(1), "acme").await, Step::Serve);
    old.member.lead(late).await.expect("the slow one wins it");

    // The new one learns it at its next write, and writes nothing.
    assert_eq!(new.step(2, held(1), "zeta").await, Step::Serve);
    assert_eq!(new.step(2, held(1), "zeta").await, Step::Wait);
    // It still has the term, so it takes the journal again and stays.
    let step = new.step(3, held(3), "zeta").await;
    assert!(matches!(step, Step::Lead(uuid) if uuid != late));
    assert_eq!(new.step(3, held(3), "zeta").await, Step::Sync);
    assert_eq!(new.step(3, held(3), "zeta").await, Step::Unbook);
    assert_eq!(new.step(3, held(3), "zeta").await, Step::Serve);
    assert_eq!(old.step(4, lost(0), "").await, Step::Wait);

    let tenants = new.member.state().expect("the state").tenants();
    let names: Vec<&str> = tenants.keys().map(TenantName::as_str).collect();
    assert_eq!(names, ["acme", "zeta"]);
}

#[test]
fn the_holder_of_the_term_takes_the_journal_again() {
    let journal = MemJournal::new(WriterMode::Single);
    // Every call of a MemJournal is ready at its first poll.
    let run = pin!(two_controllers(&journal));
    let ready = run.poll(&mut Context::from_waker(Waker::noop()));
    assert_eq!(ready, Poll::Ready(()));
}
