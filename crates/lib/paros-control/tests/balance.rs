//! The balance of a real cell: the record that the controller writes, and what the fold
//! takes.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::time::Duration;

use paros_consensus::NodeId;
use paros_consensus::journal::{JournalId, Seq};
use paros_control::cell::balance::{
    Balance, Balancer, EvenHelpers, JournalKey, Move as BalanceMove, Snapshot, Team,
};
use paros_control::cell::health::{Heard, TaskHealth};
use paros_control::cell::placement::Fault;
use paros_control::cell::{
    Booking, Cell, CellId, CellIds, Command, Creation, Decided, Done, IndexSeat, JournalName, Load,
    MachineId, Move, NamespacePath, Plan, Refusal, Report, RequestId, Task, TenantId, TenantName,
    UniverseId, View, WriteLimits,
};
use paros_journal::config::{Role, Tunables};
use paros_journal::task::Kind;
use paros_replicated_state_machine::StateMachine;

/// The time after which a machine that answers takes helpers.
const STEADY: Duration = Tunables::DEFAULT.replica_silence;

fn socket(n: u64) -> SocketAddr {
    SocketAddr::from(([10, 0, 1, u8::try_from(n).expect("small")], 4500))
}

/// A cell of the machines 1 to 5 with its two journals. The machines 6 and 7 joined after
/// that, and carry nothing.
fn cell() -> Cell {
    let mut cell = born(WriteLimits::DEFAULT);
    two_join(&mut cell);
    cell
}

fn born(limits: WriteLimits) -> Cell {
    let machines = (1..=5).map(|n| (MachineId(n), socket(n)));
    let ids = CellIds {
        universe: UniverseId(0x0A11),
        cell: CellId(0xCE),
        tenant: TenantId(0xCE11),
        control: JournalId(0xC0),
        election: JournalId(0xE1),
    };
    Cell::formed(&Plan::new(ids, machines, limits).expect("a plan"))
}

/// The machines 6 and 7 join `cell`.
fn two_join(cell: &mut Cell) {
    for n in 6..=7 {
        let command = cell.join(MachineId(n), socket(n)).expect("a new id");
        let outcome = cell.apply(Seq(0), command.expect("a record"));
        assert_eq!(outcome, Ok(Done::Registered));
    }
}

/// Adds the tenant `acme` with `count` journals to `cell`.
fn add_journals(cell: &mut Cell, count: u64) {
    let acme = TenantName::new("acme").expect("a name");
    let Ok(Creation::Write(born)) = cell.create_tenant(&acme, RequestId(1), TenantId(7)) else {
        panic!("a new tenant");
    };
    assert!(cell.apply(Seq(0), born).is_ok());
    let path = NamespacePath::default_of(acme);
    for n in 1..=count {
        let name = JournalName::new(&format!("j{n}")).expect("a name");
        let born = cell.create(&path, &name, RequestId(1), JournalId(1_000 + n), |_| true);
        let Ok(Creation::Write(born)) = born else {
            panic!("a new journal: {born:?}");
        };
        assert!(cell.apply(Seq(0), born).is_ok());
    }
}

/// `command` is one write of a cell with [`WriteLimits::LEAST`].
fn is_one_write(command: &Command) {
    let least = usize::try_from(WriteLimits::LEAST.bytes).expect("a small limit");
    let len = command.to_bytes().len();
    assert!(len <= least, "{len} bytes");
}

fn is_helper(role: Role) -> bool {
    match IndexSeat::of(role) {
        Some(seat) => seat.role.keeps_nothing(),
        None => matches!(role, Role::Controller(_)),
    }
}

/// How many helpers each machine in service has.
fn helpers(cell: &Cell) -> BTreeMap<MachineId, usize> {
    let mut of: BTreeMap<_, _> = cell.machines().keys().map(|id| (*id, 0)).collect();
    let tasks = cell.bookings().flat_map(Booking::tasks);
    for (_, on) in tasks.filter(|(role, _)| is_helper(*role)) {
        *of.get_mut(&on).expect("in the cell") += 1;
    }
    of
}

fn spread(cell: &Cell) -> usize {
    let counts = helpers(cell);
    let (most, few) = (counts.values().max(), counts.values().min());
    most.expect("a machine") - few.expect("a machine")
}

/// The report of `machine`: it runs each of its tasks in `cell`, and its controllers decide
/// `kind`. Its process `runs` for this long.
fn report(cell: &Cell, machine: MachineId, kind: Kind, runs: Duration) -> Heard {
    let (mut tasks, mut decided) = (BTreeMap::new(), BTreeMap::new());
    for booking in cell.bookings() {
        for (role, _) in booking.tasks().filter(|(_, on)| *on == machine) {
            let (tenant, journal) = (booking.tenant, booking.journal);
            let task = Task {
                tenant,
                journal,
                role,
            };
            tasks.insert(task.name(), TaskHealth::Runs);
            if let Role::Controller(_) = role {
                let one = Decided {
                    kind,
                    nodes: Vec::new(),
                    matchmakers: Vec::new(),
                    lasts: Duration::ZERO,
                    silent: BTreeMap::new(),
                };
                decided.insert(task.name(), one);
            }
        }
    }
    Heard::Report(Box::new(Report {
        machine,
        runs,
        position: None,
        tasks,
        holds: BTreeMap::new(),
        decided,
        load: Load::default(),
    }))
}

/// Each machine answers at `now`, and runs what `cell` gives it.
fn all_answer(view: &mut View, cell: &Cell, kind: Kind, now: Duration) {
    view.follow(cell);
    for id in cell.machines().keys() {
        view.hears(*id, report(cell, *id, kind, now), now);
    }
}

/// A cell whose machines answer since [`STEADY`].
fn steady() -> (Cell, View) {
    let cell = cell();
    let mut view = View::new(&cell);
    all_answer(&mut view, &cell, Kind::Steady, Duration::ZERO);
    (cell, view)
}

fn next(cell: &Cell, view: &View, now: Duration) -> Option<Command> {
    let command = match cell.balance(&EvenHelpers::default(), view, now) {
        Balance::Moves(command) => Some(*command),
        Balance::OnItsWay | Balance::Waits(_) | Balance::Even => None,
    };
    let bytes = command.as_ref().map(Command::to_bytes);
    let read = bytes.and_then(|bytes| Command::from_bytes(&bytes));
    assert_eq!(read, command, "the bytes of the record give it back");
    command
}

fn moves(command: &Command) -> &[Move] {
    let Command::Balance { moves } = command else {
        panic!("another command: {command:?}");
    };
    moves
}

/// The fold refuses `one` with `refusal`, and changes nothing.
fn refused(cell: &Cell, one: Move, refusal: Refusal) {
    let mut after = cell.clone();
    let moves = vec![one];
    let outcome = after.apply(Seq(9), Command::Balance { moves });
    assert_eq!(outcome, Err(refusal));
    assert_eq!(after, *cell, "a refused command changes nothing");
}

#[test]
fn two_new_machines_get_their_part_of_the_helpers() {
    let (mut cell, mut view) = steady();
    assert!(spread(&cell) > 1, "the new machines have none");
    let all: usize = helpers(&cell).into_values().sum();
    let mut records = 0;
    while let Some(command) = next(&cell, &view, STEADY) {
        let mut roles = BTreeSet::new();
        for one in moves(&command) {
            let places = one.places.keys().map(|seat| seat.role.name());
            let controller = one.controller.map(|_| "controller");
            for role in places.chain(controller) {
                assert!(roles.insert((one.journal, role)), "one of each role");
            }
        }
        assert_eq!(cell.apply(Seq(0), command), Ok(Done::Moved));
        assert_eq!(
            next(&cell, &view, STEADY),
            None,
            "the moved tasks do not run yet"
        );
        all_answer(&mut view, &cell, Kind::Steady, STEADY);
        records += 1;
        assert!(records < 100, "the records end");
    }
    assert!(spread(&cell) <= 1, "{:?}", helpers(&cell));
    assert_eq!(helpers(&cell).into_values().sum::<usize>(), all);
    let bytes = cell.checkpoint();
    assert_eq!(Cell::restore(&bytes), Some(cell), "a cell keeps its rules");
}

/// The balance says what it waits for when it has no record: a helper on its way, a
/// machine that is not steady yet, a journal that heals. Only a cell with no move left is
/// even.
#[test]
fn the_balance_says_why_it_has_no_record() {
    let balance = |cell: &Cell, view: &View, now| cell.balance(&EvenHelpers::default(), view, now);
    let (mut cell, mut view) = steady();
    let before = STEADY.saturating_sub(Duration::from_millis(1));
    let Balance::Waits(waits) = balance(&cell, &view, before) else {
        panic!("the new machines are not steady yet");
    };
    let BalanceMove::Task { to, .. } = waits else {
        panic!("a helper moves");
    };
    assert!([MachineId(6), MachineId(7)].contains(&to), "{to:?}");

    let Balance::Moves(command) = balance(&cell, &view, STEADY) else {
        panic!("the new machines are steady");
    };
    assert_eq!(cell.apply(Seq(0), *command), Ok(Done::Moved));
    assert_eq!(balance(&cell, &view, STEADY), Balance::OnItsWay);
    all_answer(&mut view, &cell, Kind::Steady, STEADY);
    while let Some(command) = next(&cell, &view, STEADY) {
        assert_eq!(cell.apply(Seq(0), command), Ok(Done::Moved));
        all_answer(&mut view, &cell, Kind::Steady, STEADY);
    }
    assert_eq!(balance(&cell, &view, STEADY), Balance::Even);

    // A journal that heals keeps its places, and its moves wait.
    let (cell, mut view) = steady();
    all_answer(&mut view, &cell, Kind::Configure, STEADY);
    assert!(matches!(balance(&cell, &view, STEADY), Balance::Waits(_)));

    // A first move that no record carries waits too.
    let (cell, view) = steady();
    let journal = (cell.control().tenant, cell.control().journal);
    let to = Team::new(vec![MachineId(1), MachineId(2), MachineId(3)], Vec::new());
    let carried = cell.balance(&Carries(journal, to.clone()), &view, STEADY);
    assert_eq!(
        carried,
        Balance::Waits(BalanceMove::Journal { journal, to })
    );
}

/// A balancer that always carries one journal to one team: a move that no record has yet.
struct Carries(JournalKey, Team);

impl Balancer for Carries {
    fn next(&self, _: &Snapshot) -> Option<BalanceMove> {
        Some(BalanceMove::Journal {
            journal: self.0,
            to: self.1.clone(),
        })
    }
}

#[test]
fn a_machine_takes_helpers_only_after_answers_without_a_break() {
    let (cell, mut view) = steady();
    let before = STEADY.saturating_sub(Duration::from_millis(1));
    assert_eq!(next(&cell, &view, before), None);

    // Only the machines 6 and 7 can take a helper, and 6 breaks: it takes none.
    let six = MachineId(6);
    for heard in [Heard::Nothing, Heard::Dead, Heard::OtherCell] {
        view.hears(six, heard, STEADY);
        view.hears(six, report(&cell, six, Kind::Steady, STEADY), STEADY);
        let command = next(&cell, &view, STEADY).expect("7 takes");
        for one in moves(&command) {
            let mut to = one
                .places
                .values()
                .chain(one.controller.iter().map(|(_, on)| on));
            assert!(to.all(|on| *on != six));
        }
    }
    view.resumes(STEADY);
    assert_eq!(next(&cell, &view, STEADY), None, "nobody asked since");
    // An older report of the others says nothing: one of them can be dead now.
    for id in [MachineId(1), six] {
        view.hears(id, report(&cell, id, Kind::Steady, STEADY), STEADY);
    }
    assert_eq!(next(&cell, &view, STEADY), None, "two of seven answered");
    all_answer(&mut view, &cell, Kind::Steady, STEADY);
    assert!(next(&cell, &view, STEADY).is_some());
}

/// The controller before it had seen the machines for long, and this one asks for the first
/// time. The start of each process counts, and not the start of the controller.
#[test]
fn a_new_controller_counts_from_the_start_of_each_process() {
    let (cell, _) = steady();
    let (six, now) = (MachineId(6), STEADY * 5);
    let takes = |command: Option<Command>| {
        let command = command.expect("7 takes");
        moves(&command).iter().any(|one| {
            let controller = one.controller.iter().map(|(_, on)| on);
            one.places.values().chain(controller).any(|on| *on == six)
        })
    };
    let mut view = View::new(&cell);
    assert_eq!(next(&cell, &view, now), None, "it heard nobody yet");
    let others = cell.machines().keys().filter(|id| **id != six);
    for id in others {
        view.hears(*id, report(&cell, *id, Kind::Steady, STEADY), now);
    }
    assert!(!takes(next(&cell, &view, now)), "it did not hear 6 yet");

    // The process of 6 started a moment too late, then it started long ago.
    let short = STEADY.saturating_sub(Duration::from_millis(1));
    for (runs, taken) in [(short, false), (STEADY, true)] {
        let mut view = view.clone();
        view.hears(six, report(&cell, six, Kind::Steady, runs), now);
        assert_eq!(takes(next(&cell, &view, now)), taken, "{runs:?}");

        // It starts again between two asks: no ask finds the break.
        let later = now + Duration::from_secs(1);
        view.hears(six, report(&cell, six, Kind::Steady, Duration::ZERO), later);
        assert!(!takes(next(&cell, &view, later)), "a new process");
    }

    // This controller saw a break: a process that runs since long does not hide it.
    view.hears(six, Heard::Nothing, now);
    view.hears(six, report(&cell, six, Kind::Steady, now), now);
    assert!(!takes(next(&cell, &view, now)), "a break");
}

#[test]
fn a_journal_that_heals_keeps_its_places() {
    let (cell, mut view) = steady();
    all_answer(&mut view, &cell, Kind::Configure, STEADY);
    assert_eq!(next(&cell, &view, STEADY), None);

    // A replica does not run yet: only its journal keeps its helpers.
    let (cell, mut view) = steady();
    let of_control = |cell: &Cell, view: &View| {
        let command = next(cell, view, STEADY).expect("the other journal moves");
        let control = cell.control().journal;
        moves(&command).iter().any(|one| one.journal == control)
    };
    assert!(of_control(&cell, &view));
    let mut holders = cell.control().tasks();
    let replica = holders.find(|(role, _)| matches!(role, Role::Replica(_)));
    let (role, on) = replica.expect("a replica");
    let Heard::Report(mut said) = report(&cell, on, Kind::Steady, STEADY) else {
        panic!("a report");
    };
    let task = Task {
        tenant: cell.control().tenant,
        journal: cell.control().journal,
        role,
    };
    said.tasks.remove(&task.name()).expect("it runs");
    view.hears(on, Heard::Report(said), STEADY);
    assert!(!of_control(&cell, &view));

    // A machine is dead: each journal has a task there.
    let (cell, mut view) = steady();
    let mut every = cell.bookings().map(|booking| {
        let tasks = booking
            .tasks()
            .filter(|(role, _)| !matches!(role, Role::Node(_) | Role::Matchmaker(_)));
        tasks.map(|(_, on)| on).collect::<BTreeSet<_>>()
    });
    let first = every.next().expect("the control journal");
    let of_all = every.fold(first, |all, one| all.intersection(&one).copied().collect());
    let dead = *of_all.first().expect("a machine that all of them use");
    view.hears(dead, Heard::Dead, STEADY);
    assert_eq!(next(&cell, &view, STEADY), None);
}

/// The old controller can still run when the new one starts, so they never share an id.
#[test]
fn a_controller_that_moves_gets_a_new_id() {
    let (mut cell, mut view) = steady();
    let ids = |cell: &Cell| -> BTreeSet<NodeId> {
        let of = cell.bookings().flat_map(|one| one.controllers.keys());
        of.copied().collect()
    };
    let (mut before, mut moved) = (ids(&cell), 0);
    while let Some(command) = next(&cell, &view, STEADY) {
        for (id, _) in moves(&command).iter().filter_map(|one| one.controller) {
            assert!(before.insert(id), "a new id");
            moved += 1;
        }
        assert_eq!(cell.apply(Seq(0), command), Ok(Done::Moved));
        all_answer(&mut view, &cell, Kind::Steady, STEADY);
    }
    assert!(moved > 0, "a controller moves");
    assert_eq!(ids(&cell).len(), 6, "each journal keeps three");
}

#[test]
fn the_fold_checks_each_move() {
    let cell = cell();
    let booking = cell.control();
    let seat_of = |keeps: bool| {
        let mut seats = booking.holders();
        let seat = seats.find(|(seat, ..)| seat.role.keeps_nothing() == keeps);
        seat.expect("a seat of each kind")
    };
    let ((helper, from, _), (replica, holder, _)) = (seat_of(true), seat_of(false));
    let new = MachineId(6);
    let one = |seat, from, to| Move {
        tenant: booking.tenant,
        journal: booking.journal,
        from,
        places: BTreeMap::from([(seat, to)]),
        node: None,
        matchmaker: None,
        controller: None,
    };
    let mut after = cell.clone();
    let good = Command::Balance {
        moves: vec![one(helper, from, new)],
    };
    assert_eq!(after.apply(Seq(0), good.clone()), Ok(Done::Moved));
    assert_eq!(after.apply(Seq(1), good), Err(Refusal::Stale));

    refused(&cell, one(replica, holder, new), Refusal::HasAStore);
    let (_, voter) = booking.nodes.held().next().expect("a node");
    let node = Move {
        places: BTreeMap::new(),
        node: Some((NodeId(1_000), new)),
        ..one(helper, voter, new)
    };
    refused(&cell, node, Refusal::HasAStore);
    let shared = Refusal::BadBooking(Fault::SharedMachine);
    refused(&cell, one(helper, from, from), shared);
    let mut others = booking.holders();
    let other = others.find(|(seat, ..)| seat.role == helper.role && *seat != helper);
    refused(
        &cell,
        one(helper, from, other.expect("three of them").1),
        shared,
    );
    refused(
        &cell,
        one(helper, from, MachineId(99)),
        Refusal::UnknownMachine(MachineId(99)),
    );
    let empty = Command::Balance { moves: Vec::new() };
    let outcome = cell.clone().apply(Seq(0), empty);
    assert_eq!(outcome, Err(Refusal::BadBooking(Fault::WrongCount)));
}

/// The records of a cell with many journals are each one write, and together they even out the
/// machines.
#[test]
fn a_record_is_one_write() {
    let mut cell = born(WriteLimits::LEAST);
    add_journals(&mut cell, 200);
    two_join(&mut cell);
    let mut view = View::new(&cell);
    all_answer(&mut view, &cell, Kind::Steady, STEADY);
    let mut records = 0;
    while let Some(command) = next(&cell, &view, STEADY) {
        is_one_write(&command);
        assert_eq!(cell.apply(Seq(0), command), Ok(Done::Moved));
        all_answer(&mut view, &cell, Kind::Steady, STEADY);
        records += 1;
        assert!(records < 10, "a record has many moves");
    }
    assert!(records > 1, "one write does not carry them all");
    assert!(spread(&cell) <= 1, "{:?}", helpers(&cell));
}
