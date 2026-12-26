//! The rules of a catalog: the names of the journals of a namespace.

use paros_consensus::journal::{JournalId, Seq};
use paros_control::catalog::{Catalog, Command};
use paros_control::cell::{JournalName, RequestId};
use paros_control::creation::{Next, Refusal, State};
use paros_replicated_state_machine::StateMachine;

const ONE: RequestId = RequestId(1);
const TWO: RequestId = RequestId(2);

fn name(text: &str) -> JournalName {
    JournalName::new(text).expect("a name")
}

/// A catalog and the position of its next record.
struct Log {
    catalog: Catalog,
    next: u64,
}

impl Log {
    fn new() -> Self {
        let catalog = Catalog::new();
        Self { catalog, next: 0 }
    }

    /// Writes `command`, through its bytes. The state stays one that a checkpoint
    /// keeps.
    fn write(&mut self, command: &Command) -> Result<(), Refusal> {
        let command = Catalog::decode(&Catalog::encode(command)).expect("a command");
        let before = self.catalog.clone();
        let done = self.catalog.apply(Seq(self.next), command);
        self.next += 1;
        if done.is_err() {
            assert_eq!(self.catalog, before, "a refusal changes nothing");
        }
        let kept = Catalog::restore(&self.catalog.checkpoint());
        assert_eq!(kept.as_ref(), Some(&self.catalog));
        done
    }

    /// What the controller does next to create `orders` for `request`.
    fn orders(&self, request: RequestId, drawn: u64) -> Result<Next<Command>, Refusal> {
        self.catalog
            .create(&name("orders"), request, JournalId(drawn))
    }

    /// Writes what the controller asks to write.
    fn go(&mut self, request: RequestId, drawn: u64) {
        let Ok(Next::Write(command)) = self.orders(request, drawn) else {
            panic!("the name is new");
        };
        self.write(&command).expect("the name is free");
    }
}

fn change(from: u64, to: u64) -> Command {
    Command::Change {
        name: name("orders"),
        from: JournalId(from),
        to: JournalId(to),
    }
}

fn finish(id: u64) -> Command {
    Command::Finish {
        name: name("orders"),
        journal: JournalId(id),
    }
}

#[test]
fn a_creation_takes_the_name_then_the_machines_then_ends() {
    let mut log = Log::new();
    log.go(ONE, 7);
    // A repeat draws another id, and goes on with the one of the state.
    assert_eq!(log.orders(ONE, 8), Ok(Next::Place(JournalId(7))));
    assert_eq!(log.catalog.unfinished().count(), 1);
    log.write(&finish(7)).expect("the cell booked it");
    let done = Next::Done {
        id: JournalId(7),
        at: Some(Seq(1)),
    };
    assert_eq!(log.orders(ONE, 9), Ok(done));
    assert_eq!(log.catalog.unfinished().count(), 0);
    assert_eq!(log.catalog.position(), Seq(2));
}

#[test]
fn a_name_belongs_to_one_request() {
    let mut log = Log::new();
    log.go(ONE, 7);
    assert_eq!(log.orders(TWO, 8), Err(Refusal::NameTaken));
    // Two controllers wrote at the same time: the second record is late.
    let create = |request, id| Command::Create {
        name: name("orders"),
        request,
        journal: JournalId(id),
    };
    assert_eq!(log.write(&create(TWO, 8)), Err(Refusal::NameTaken));
    assert_eq!(log.write(&create(ONE, 8)), Ok(()));
    assert_eq!(log.orders(ONE, 9), Ok(Next::Place(JournalId(7))));
}

#[test]
fn an_id_names_one_journal() {
    let mut log = Log::new();
    log.go(ONE, 7);
    let other = |id| {
        let id = JournalId(id);
        log.catalog.create(&name("bills"), TWO, id)
    };
    assert_eq!(other(7), Err(Refusal::UsedId));
    assert_eq!(other(0), Err(Refusal::UsedId));
    let late = Command::Create {
        name: name("bills"),
        request: TWO,
        journal: JournalId(7),
    };
    assert_eq!(log.write(&late), Err(Refusal::UsedId));
}

#[test]
fn a_changed_id_is_new_too() {
    let mut log = Log::new();
    log.go(ONE, 7);
    let bills = Command::Create {
        name: name("bills"),
        request: TWO,
        journal: JournalId(8),
    };
    log.write(&bills).expect("a new name");
    assert_eq!(log.write(&change(7, 8)), Err(Refusal::UsedId));
    assert_eq!(log.write(&change(7, 0)), Err(Refusal::UsedId));
}

#[test]
fn a_command_ends_where_its_bytes_end() {
    let create = Command::Create {
        name: name("orders"),
        request: ONE,
        journal: JournalId(7),
    };
    for command in [create, change(7, 8), finish(7)] {
        let mut bytes = Catalog::encode(&command);
        for end in 0..bytes.len() {
            assert_eq!(Catalog::decode(&bytes[..end]), None);
        }
        bytes.push(0);
        assert_eq!(Catalog::decode(&bytes), None, "{command:?}");
    }
}

#[test]
fn a_name_takes_another_id_only_while_it_waits_with_the_old_one() {
    let mut log = Log::new();
    assert_eq!(log.write(&change(7, 8)), Err(Refusal::Stale));
    log.go(ONE, 7);
    assert_eq!(log.write(&change(6, 8)), Err(Refusal::Stale));
    log.write(&change(7, 8))
        .expect("the cell gave 7 to another one");
    // Another task of the controller finishes with the old id, too late.
    assert_eq!(log.write(&finish(7)), Err(Refusal::Stale));
    assert_eq!(log.write(&change(7, 9)), Err(Refusal::Stale));
    log.write(&finish(8)).expect("the cell booked 8");
    assert_eq!(log.write(&change(8, 9)), Err(Refusal::Stale));
    assert_eq!(log.write(&finish(8)), Err(Refusal::Stale));
    let entry = log.catalog.journals()[&name("orders")];
    let live = State::Live { at: Some(Seq(6)) };
    assert_eq!((entry.id(), entry.state()), (JournalId(8), live));
    // The catalog does not hold the old id.
    let bills = log.catalog.create(&name("bills"), TWO, JournalId(7));
    assert!(matches!(bills, Ok(Next::Write(_))));
}

#[test]
fn bytes_that_no_record_builds_are_no_catalog() {
    let mut log = Log::new();
    log.go(ONE, 7);
    let bytes = log.catalog.checkpoint();
    for end in 0..bytes.len() {
        assert_eq!(Catalog::restore(&bytes[..end]), None);
    }
    // The same catalog, which read nothing: no record finished the name then.
    log.write(&finish(7)).expect("the cell booked it");
    let mut early = log.catalog.checkpoint();
    assert_eq!(early[1], 1, "the flag of the last position");
    early.splice(1..10, [0]);
    assert_eq!(Catalog::restore(&early), None);
}
