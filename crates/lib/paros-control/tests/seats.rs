//! The rules of the seats: the machine that replaces a lost one takes its
//! seats, in each journal.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;

use paros_consensus::NodeId;
use paros_consensus::journal::{JournalId, Seq};
use paros_consensus::membership::MatchmakerId;
use paros_control::cell::placement::Fault;
use paros_control::cell::state::Missing;
use paros_control::cell::{
    Booking, Cell, CellId, CellIds, Command, Creation, Description, Done, Entry, IndexSeat,
    JournalName, MachineId, Manifest, Move, NamespacePath, Plan, Refusal, RequestId, Shape, Start,
    Task, TenantId, TenantName, UniverseId, WriteLimits, lost, stops, work,
};
use paros_journal::config::Role;
use paros_replicated_state_machine::StateMachine;

const CELL: TenantId = TenantId(0xCE11);
const CONTROL: JournalId = JournalId(0xC0);
const ELECTION: JournalId = JournalId(0xE1);
const ACME: TenantId = TenantId(0xACE);

fn socket(n: u8) -> SocketAddr {
    SocketAddr::from(([10, 0, 1, n], 4500))
}

fn plan(machines: u8) -> Plan {
    let machines = (1..=machines).map(|n| (MachineId(u64::from(n)), socket(n)));
    let ids = CellIds {
        universe: UniverseId(0x0A11),
        cell: CellId(0xCE),
        tenant: CELL,
        control: CONTROL,
        election: ELECTION,
    };
    Plan::new(ids, machines, WriteLimits::DEFAULT).expect("a plan")
}

fn acme() -> TenantName {
    TenantName::new("acme").expect("a name")
}

fn namespace() -> NamespacePath {
    NamespacePath::default_of(acme())
}

/// A cell with the tenant `acme` and `journals` journals in it, 1 and up.
fn cell(machines: u8, journals: u64) -> Cell {
    let mut cell = Cell::formed(&plan(machines));
    match cell.create_tenant(&acme(), RequestId(1), ACME) {
        Ok(Creation::Write(command)) => done(&mut cell, command),
        other => panic!("a new tenant: {other:?}"),
    }
    create(&mut cell, 1..=journals);
    cell
}

fn create(cell: &mut Cell, journals: impl Iterator<Item = u64>) {
    for id in journals {
        let name = JournalName::new(&format!("journal-{id}")).expect("a name");
        match cell.create(&namespace(), &name, RequestId(1), JournalId(id), |_| true) {
            Ok(Creation::Write(command)) => done(cell, command),
            other => panic!("a new journal: {other:?}"),
        }
    }
}

fn done(cell: &mut Cell, command: Command) {
    let outcome = cell.apply(Seq(0), command);
    assert!(outcome.is_ok(), "{outcome:?}");
}

/// The machine at the address of `n` loses its disk and comes back as `new`.
fn replace(cell: &mut Cell, n: u8, new: u64) {
    let command = cell.join(MachineId(new), socket(n)).expect("a new id");
    done(cell, command.expect("a record"));
}

/// Writes every missing seat, as the controller does.
fn seat_all(cell: &mut Cell) -> usize {
    let mut written = 0;
    while let Some(missing) = cell.missing().first().cloned() {
        let command = cell.seat(&missing);
        assert_eq!(cell.apply(Seq(0), command), Ok(Done::Seated));
        written += 1;
        assert!(written < 1000, "a seat that landed is still missing");
    }
    written
}

fn booking(cell: &Cell, journal: JournalId) -> &Booking {
    let mut bookings = cell.bookings();
    let found = bookings.find(|one| one.journal == journal);
    found.expect("a journal of the cell")
}

/// The machines in service with a node, a matchmaker and a controller of
/// `booking`.
fn live(cell: &Cell, booking: &Booking) -> [BTreeSet<u64>; 3] {
    let kinds = ["node", "matchmaker", "controller"];
    kinds.map(|kind| {
        let of_kind = booking.tasks().filter(|(role, _)| role.name() == kind);
        let live = of_kind.filter(|(_, on)| cell.machines()[on].in_service);
        live.map(|(_, on)| on.0).collect()
    })
}

/// The fold refuses `command` with `refusal`, and changes nothing.
fn refused(cell: &mut Cell, command: Command, refusal: Refusal) {
    let before = cell.clone();
    assert_eq!(cell.apply(Seq(9), command), Err(refusal));
    assert_eq!(*cell, before, "a refused command changes nothing");
}

/// A record that gives a node of the control journal to `on`.
fn node_seat(on: u64, id: u64) -> Command {
    Command::Seat {
        tenant: CELL,
        journal: CONTROL,
        on: MachineId(on),
        node: Some(NodeId(id)),
        matchmaker: None,
        controller: None,
        places: BTreeSet::new(),
    }
}

const FREE: u64 = 1000;

#[test]
fn a_replacement_takes_the_seats_of_the_lost_machine() {
    let mut cell = cell(5, 3);
    assert_eq!(cell.missing().len(), 0);
    let before: Vec<Booking> = cell.bookings().cloned().collect();
    replace(&mut cell, 5, 50);
    // Every journal is on each of the five machines. The ones of the cell
    // come first, the control journal before the one of the election.
    let missing: Vec<Missing> = cell.missing();
    let journals: Vec<u64> = missing.iter().map(|one| one.journal.0).collect();
    assert_eq!(journals, [0xC0, 0xE1, 1, 2, 3]);
    for (missing, booking) in missing.iter().zip(&before) {
        let lost = MachineId(5);
        assert_eq!(
            (missing.tenant, missing.on),
            (booking.tenant, MachineId(50))
        );
        assert!(missing.node && missing.matchmaker);
        // Three of the five machines have a controller.
        let controller = booking.controllers.values().any(|on| *on == lost);
        assert_eq!(missing.controller, controller);
    }
    assert_eq!(seat_all(&mut cell), 5);
    for (before, after) in before.iter().zip(cell.bookings()) {
        // Nothing left the booking, and the first members are the same.
        assert_eq!(before.nodes.members, after.nodes.members);
        assert_eq!(before.matchmakers.members, after.matchmakers.members);
        let old: BTreeSet<_> = before.tasks().collect();
        let new: BTreeSet<_> = after.tasks().collect();
        // Of a task with an index, only the machine that has it now is there.
        let mut left = old.difference(&new);
        assert!(left.all(|(role, on)| IndexSeat::of(*role).is_some() && *on == MachineId(5)));
        assert!(new.difference(&old).all(|(_, on)| *on == MachineId(50)));
        let [nodes, matchmakers, controllers] = live(&cell, after);
        assert_eq!(
            (nodes.len(), matchmakers.len(), controllers.len()),
            (5, 5, 3)
        );
    }
}

#[test]
fn a_silent_machine_and_a_new_one_miss_nothing() {
    let mut cell = cell(5, 1);
    replace(&mut cell, 6, 6);
    assert_eq!(cell.missing().len(), 0);
}

#[test]
fn only_the_journals_of_the_lost_machine_miss_a_seat() {
    let mut cell = cell(9, 6);
    let carried = |cell: &Cell| {
        let on_it = |one: &&Booking| one.tasks().any(|(_, on)| on == MachineId(9));
        cell.bookings().filter(on_it).count()
    };
    let expected = carried(&cell);
    assert!((1..8).contains(&expected));
    replace(&mut cell, 9, 90);
    assert_eq!(cell.missing().len(), expected);
}

#[test]
fn a_journal_survives_more_losses_than_its_first_spares() {
    // Two losses at each address, and the second one before the seats of the
    // first one land, at one address in two.
    let mut cell = cell(5, 1);
    for n in 1..=5 {
        for round in [10, 100] {
            replace(&mut cell, n, u64::from(n) * round);
            if round == 100 || n % 2 == 0 {
                seat_all(&mut cell);
            }
        }
    }
    assert_eq!(cell.missing().len(), 0);
    for booking in cell.bookings() {
        let all = BTreeSet::from([100, 200, 300, 400, 500]);
        let [nodes, matchmakers, controllers] = live(&cell, booking);
        assert_eq!((nodes, matchmakers), (all.clone(), all));
        assert_eq!(controllers.len(), 3);
    }
    let copy = Cell::restore(&cell.checkpoint());
    assert_eq!(copy, Some(cell), "a grown booking reads back");
}

#[test]
fn a_seat_is_taken_once() {
    let mut cell = cell(5, 0);
    replace(&mut cell, 5, 50);
    let missing = cell.missing().first().cloned().expect("a seat");
    let command = cell.seat(&missing);
    assert_eq!(cell.apply(Seq(0), command.clone()), Ok(Done::Seated));
    // The same record, and one of another controller with other ids.
    refused(&mut cell, command, Refusal::Seated);
    refused(&mut cell, node_seat(50, FREE), Refusal::Seated);
    // The next record of the cell gets new ids.
    seat_all(&mut cell);
    let ids: Vec<u64> = cell.bookings().flat_map(ids).collect();
    let distinct: BTreeSet<&u64> = ids.iter().collect();
    assert_eq!(distinct.len(), ids.len());
}

/// The ids of the tasks of `booking`.
fn ids(booking: &Booking) -> Vec<u64> {
    let nodes = booking.nodes.all().map(|(id, _)| id.0);
    let matchmakers = booking.matchmakers.all().map(|(id, _)| id.0);
    let controllers = booking.controllers.keys().map(|id| id.0);
    nodes.chain(matchmakers).chain(controllers).collect()
}

#[test]
fn only_a_missed_seat_is_given() {
    let mut cell = cell(7, 0);
    let carries = |n: &u64| {
        let nodes = &booking(&cell, CONTROL).nodes;
        nodes.all().any(|(_, on)| on.0 == *n)
    };
    let without = (1..=7).find(|n| !carries(n)).expect("six of seven");
    let with = (1..=7).find(carries).expect("six of seven");
    // Nobody lost the seat of a machine that runs, or of one with no seat.
    refused(&mut cell, node_seat(with, FREE), Refusal::Seated);
    refused(&mut cell, node_seat(without, FREE), Refusal::Seated);
    let address = |n: u64| u8::try_from(n).expect("a small number");
    replace(&mut cell, address(without), 60);
    refused(&mut cell, node_seat(60, FREE), Refusal::Seated);
    // Another machine lost it: the seat stays at its address.
    replace(&mut cell, address(with), 70);
    refused(&mut cell, node_seat(60, FREE), Refusal::Seated);
    done(&mut cell, node_seat(70, FREE));
}

#[test]
fn a_seat_of_each_kind_is_judged_alone() {
    let mut cell = cell(5, 0);
    let runs_one = |on: &MachineId| {
        let controllers = &booking(&cell, CONTROL).controllers;
        controllers.values().any(|other| other == on)
    };
    let quiet = (1..=5).find(|n| !runs_one(&MachineId(*n)));
    let quiet = quiet.expect("two machines have no controller");
    replace(&mut cell, u8::try_from(quiet).expect("small"), 50);
    let seat = |matchmaker, controller| Command::Seat {
        tenant: CELL,
        journal: CONTROL,
        on: MachineId(50),
        node: None,
        matchmaker,
        controller,
        places: BTreeSet::new(),
    };
    // One kind that is not missing spoils the record.
    let matchmaker = Some(MatchmakerId(FREE));
    let spoiled = seat(matchmaker, Some(NodeId(FREE + 1)));
    refused(&mut cell, spoiled, Refusal::Seated);
    refused(&mut cell, seat(None, None), Refusal::Seated);
    done(&mut cell, seat(matchmaker, None));
    refused(
        &mut cell,
        seat(Some(MatchmakerId(FREE + 1)), None),
        Refusal::Seated,
    );
    let missing = cell.missing().first().cloned().expect("the node");
    assert_eq!((missing.journal, missing.node), (CONTROL, true));
    assert!(!missing.matchmaker && !missing.controller);
}

#[test]
fn a_seat_goes_to_a_machine_in_service() {
    let mut cell = cell(5, 0);
    replace(&mut cell, 5, 50);
    let late = node_seat(50, FREE);
    replace(&mut cell, 5, 51);
    refused(&mut cell, late, Refusal::Replaced);
    let nobody = MachineId(99);
    let unknown = Refusal::UnknownMachine(nobody);
    refused(&mut cell, node_seat(nobody.0, FREE), unknown);
    done(&mut cell, node_seat(51, FREE));
}

#[test]
fn a_seat_is_in_a_journal_of_the_cell() {
    let mut cell = cell(5, 1);
    replace(&mut cell, 5, 50);
    for (tenant, journal) in [(CELL, 1), (ACME, CONTROL.0), (ACME, 9), (TenantId(7), 1)] {
        let command = Command::Seat {
            tenant,
            journal: JournalId(journal),
            on: MachineId(50),
            node: Some(NodeId(FREE)),
            matchmaker: None,
            controller: None,
            places: BTreeSet::new(),
        };
        refused(&mut cell, command, Refusal::UnknownJournal);
    }
}

#[test]
fn a_seat_has_new_ids() {
    let mut cell = cell(5, 0);
    replace(&mut cell, 5, 50);
    let used = ids(cell.election())[0];
    let fault = Refusal::BadBooking(Fault::UsedId);
    for id in [0, used, u64::MAX] {
        refused(&mut cell, node_seat(50, id), fault);
    }
    // One id for two tasks of the record.
    let twice = Command::Seat {
        tenant: CELL,
        journal: CONTROL,
        on: MachineId(50),
        node: Some(NodeId(FREE)),
        matchmaker: Some(MatchmakerId(FREE)),
        controller: None,
        places: BTreeSet::new(),
    };
    refused(&mut cell, twice, fault);
}

/// Adds one task on a machine to a booking.
type Change = fn(&mut Booking, MachineId);

#[test]
fn a_new_journal_has_the_counts_of_a_birth() {
    // A booking grows only by a `Seat`.
    let cell = cell(7, 0);
    let name = JournalName::new("orders").expect("a name");
    let asked = cell.create(&namespace(), &name, RequestId(1), JournalId(1), |_| true);
    let Ok(Creation::Write(command)) = asked else {
        panic!("a new journal: {asked:?}");
    };
    let changes: [Change; 3] = [
        |booking, on| booking.nodes.spares.extend([(NodeId(FREE), on)]),
        |booking, on| {
            booking
                .matchmakers
                .spares
                .extend([(MatchmakerId(FREE), on)]);
        },
        |booking, on| booking.controllers.extend([(NodeId(FREE), on)]),
    ];
    for change in changes {
        let mut command = command.clone();
        let Command::Create { booking, .. } = &mut command else {
            panic!("a creation");
        };
        let free = |id: &MachineId| booking.tasks().all(|(_, on)| on != *id);
        let free = cell.machines().keys().copied().find(free);
        change(booking, free.expect("two machines are free"));
        let fault = Refusal::BadBooking(Fault::WrongCount);
        refused(&mut cell.clone(), command, fault);
    }
}

/// The bytes of a task and its machine in a booking.
fn seat_bytes(id: u64, on: u64) -> Vec<u8> {
    [id.to_le_bytes(), on.to_le_bytes()].concat()
}

/// Where the bytes of a task are in `bytes`.
fn seat_at(bytes: &[u8], id: u64, on: u64) -> usize {
    let seat = seat_bytes(id, on);
    let at = bytes.windows(seat.len()).position(|window| window == seat);
    at.expect("the task")
}

#[test]
fn a_state_with_a_seat_at_a_new_address_is_refused() {
    let mut cell = cell(8, 0);
    let before = booking(&cell, CONTROL).clone();
    // A machine with a node, a matchmaker and a controller.
    let matchmakers: Vec<MachineId> = before.matchmakers.all().map(|(_, on)| on).collect();
    let lost = before
        .controllers
        .values()
        .find(|on| matchmakers.contains(on));
    let lost = lost.expect("one machine with the three").0;
    replace(&mut cell, u8::try_from(lost).expect("small"), 70);
    let missing = cell.missing();
    let command = cell.seat(missing.first().expect("the control journal"));
    done(&mut cell, command);
    let bytes = cell.checkpoint();
    assert_eq!(Cell::restore(&bytes).as_ref(), Some(&cell));
    // The same state, with one new task on a machine at another address.
    let other = (1..=8).find(|n| before.tasks().all(|(_, on)| on.0 != *n));
    let other = other.expect("two machines are free");
    let old = ids(&before);
    let new: Vec<u64> = ids(booking(&cell, CONTROL))
        .into_iter()
        .filter(|id| !old.contains(id))
        .collect();
    assert_eq!(new.len(), 3);
    for id in new {
        let at = seat_at(&bytes, id, 70);
        let mut moved = bytes.clone();
        moved[at..at + 16].copy_from_slice(&seat_bytes(id, other));
        assert_eq!(Cell::restore(&moved), None);
    }
}

#[test]
fn a_lost_machine_with_no_replacement_is_no_state() {
    let bytes = cell(5, 1).checkpoint();
    // The flag "in service" is the byte before the next machine.
    let mut next = 5_u64.to_le_bytes().to_vec();
    next.push(4);
    let next = bytes.windows(9).position(|window| window == next);
    let flag = next.expect("machine 5") - 1;
    let mut lost = bytes;
    assert_eq!(lost[flag], 1);
    lost[flag] = 0;
    assert_eq!(Cell::restore(&lost), None);
}

#[test]
fn a_state_with_two_members_at_one_address_is_refused() {
    let control = booking(&cell(5, 0), CONTROL).clone();
    let nodes = control.nodes.members.iter();
    let nodes: Vec<_> = nodes.map(|(id, on)| (id.0, on.0)).collect();
    let matchmakers = control.matchmakers.members.iter();
    let matchmakers: Vec<_> = matchmakers.map(|(id, on)| (id.0, on.0)).collect();
    for members in [nodes, matchmakers] {
        let [(_, lost), (id, on), ..] = members[..] else {
            panic!("the members: {members:?}");
        };
        let mut cell = cell(5, 0);
        replace(&mut cell, u8::try_from(lost).expect("small"), 50);
        let mut bytes = cell.checkpoint();
        assert_eq!(Cell::restore(&bytes).as_ref(), Some(&cell));
        // The second member moves to the replacement of the first one.
        let at = seat_at(&bytes, id, on);
        bytes[at..at + 16].copy_from_slice(&seat_bytes(id, 50));
        assert_eq!(Cell::restore(&bytes), None);
    }
}

#[test]
fn a_description_has_three_controllers_or_more() {
    let mut cell = cell(4, 0);
    replace(&mut cell, 3, 30);
    seat_all(&mut cell);
    let opened = cell.describe(cell.control());
    let bytes = opened.to_bytes();
    assert_eq!(opened.booking().controllers.len(), 4);
    assert_eq!(Description::from_bytes(&bytes), Some(opened.clone()));
    // Take the two first ones out: their count is just before them.
    let (first, on) = opened.booking().controllers.iter().next().expect("one");
    let at = seat_at(&bytes, first.0, on.0);
    assert_eq!(bytes[at - 4..at], 4_u32.to_le_bytes());
    let mut few = bytes[..at - 4].to_vec();
    few.extend(2_u32.to_le_bytes());
    few.extend(&bytes[at + 32..]);
    assert_eq!(Description::from_bytes(&few), None);
}

/// The addresses of a journal at its birth: the members, the spares and the
/// controllers.
fn addresses(cell: &Cell, journal: u64) -> [Vec<SocketAddr>; 3] {
    let booking = booking(cell, JournalId(journal));
    let nodes = &booking.nodes;
    let kinds = [&nodes.members, &nodes.spares, &booking.controllers];
    kinds.map(|seats| {
        let sockets = seats.values().map(|on| cell.machines()[on].socket);
        sockets.collect()
    })
}

/// Two cells get the same journals. In one of them, the machine at one address
/// is lost two times, and `early` of 80 journals come before the seats of each
/// replacement land. The placement is the same in both.
///
/// The new ids are the highest ones, as the id of the first machine there: a
/// tie goes to the lowest id.
fn places_as_before(early: u64) {
    let (mut steady, mut lossy) = (cell(9, 60), cell(9, 60));
    for (new, first) in [(90, 1000), (91, 2000)] {
        replace(&mut lossy, 9, new);
        create(&mut steady, first..first + 80);
        create(&mut lossy, first..first + early);
        seat_all(&mut lossy);
        create(&mut lossy, first + early..first + 80);
        for id in first..first + 80 {
            let placed = addresses(&lossy, id);
            // The later seats of a grown booking are not part of its birth.
            let [members, spares, controllers] = addresses(&steady, id);
            assert_eq!(placed[0], members, "journal {id}");
            assert!(placed[1].starts_with(&spares), "journal {id}");
            assert!(placed[2].starts_with(&controllers), "journal {id}");
        }
    }
}

#[test]
fn a_replacement_changes_no_placement_before_its_seats() {
    places_as_before(40);
}

#[test]
fn a_replacement_changes_no_placement_after_its_seats() {
    places_as_before(0);
}

#[test]
fn a_replacement_starts_its_new_tasks() {
    let mut cell = cell(5, 1);
    replace(&mut cell, 5, 50);
    let mut manifest = Manifest::new(MachineId(50), socket(5));
    manifest.take(plan(5)).expect("no plan before");
    // Before it has a seat, it runs only what keeps nothing on disk.
    let before = work(&manifest, Some(&cell));
    assert!(before.values().all(|work| work.start == Start::Inherited));
    seat_all(&mut cell);
    let work = work(&manifest, Some(&cell));
    let booked = cell
        .bookings()
        .flat_map(|one| one.tasks().collect::<Vec<_>>());
    let mine = booked.filter(|(_, on)| *on == MachineId(50)).count();
    assert!(mine >= 6, "a node and a matchmaker of three journals");
    assert_eq!(work.len(), mine);
    assert!(work.values().all(|work| work.start == Start::First));
    for (task, work) in work {
        assert!(work.journal.config_of(task.role).is_some());
    }
}

/// The tasks with an index of each journal at the address of machine `n`.
fn index_tasks(cell: &Cell, n: u64) -> BTreeSet<Task> {
    let of = |booking: &Booking| {
        let (tenant, journal) = (booking.tenant, booking.journal);
        let seats = booking.places.iter();
        let here = seats.filter(|(_, on)| on[0] == MachineId(n));
        let task = |(seat, _): (&IndexSeat, _)| Task {
            tenant,
            journal,
            role: seat.task(),
        };
        here.map(task).collect::<Vec<_>>()
    };
    cell.bookings().flat_map(of).collect()
}

/// The tasks of [`index_tasks`] that keep nothing on disk. A replica has a
/// store, so only a machine with its seat runs it.
fn diskless(cell: &Cell, n: u64) -> BTreeSet<Task> {
    let mut tasks = index_tasks(cell, n);
    tasks.retain(|task| !matches!(task.role, Role::Replica(_)));
    tasks
}

/// The tasks that the machine of `manifest` runs, all with no seat.
fn inherits(manifest: &Manifest, cell: &Cell) -> BTreeSet<Task> {
    let work = work(manifest, Some(cell));
    for (task, work) in &work {
        assert_eq!(work.start, Start::Inherited, "{task:?}");
        let config = work.journal.config_of(task.role).expect("its task");
        let at = config.address(task.role).expect("a task of the journal");
        assert!(at.0.starts_with(&manifest.socket().to_string()), "{at:?}");
    }
    work.into_keys().collect()
}

/// Machine 50 is empty, at the address of machine 5. It has the plan and
/// nothing else, then the control journal, then its seats.
#[test]
fn an_empty_machine_runs_the_tasks_with_no_disk_of_its_address() {
    let mut cell = cell(5, 3);
    let mut manifest = Manifest::new(MachineId(50), socket(5));
    assert!(work(&manifest, None).is_empty(), "it knows no cell");
    manifest.take(plan(5)).expect("no plan before");

    // No node, no matchmaker and no controller of a journal.
    let formed = Cell::formed(&plan(5));
    assert_eq!(work(&manifest, None), work(&manifest, Some(&formed)));
    assert_eq!(inherits(&manifest, &formed), diskless(&formed, 5));
    let all = diskless(&cell, 5);
    assert_eq!(inherits(&manifest, &cell), all);
    // The controller took it, and gave no seat.
    replace(&mut cell, 5, 50);
    assert_eq!(inherits(&manifest, &cell), all);

    seat_all(&mut cell);
    let seated = work(&manifest, Some(&cell));
    let seats = index_tasks(&cell, 5);
    assert!(seats.len() > all.len(), "a replica waits for its seat");
    for task in &seats {
        assert_eq!(seated[task].start, Start::First, "{task:?}");
    }
    // A cell that it read before the seats takes nothing away.
    for (task, work) in seated {
        manifest.formatted(task.role, work.journal);
    }
    let old = Cell::formed(&plan(5));
    let again = work(&manifest, Some(&old));
    assert!(all.iter().all(|task| again[task].start == Start::Again));
}

/// An empty machine runs a helper of the machine that had its address, and its manifest
/// does not name the journal. The machine stops it when the cell gives it to another one.
#[test]
fn an_inherited_task_that_moves_stops() {
    let mut cell = cell(6, 1);
    let booking = cell.bookings().last().expect("a journal").clone();
    let mut holders = booking.holders();
    let helper = holders.find(|(seat, _, _)| seat.role.keeps_nothing());
    let (seat, gone, generation) = helper.expect("a helper");
    let mut manifest = Manifest::new(MachineId(50), cell.machines()[&gone].socket);
    manifest.take(plan(6)).expect("no plan before");
    let task = Task {
        tenant: booking.tenant,
        journal: booking.journal,
        role: seat.task(),
    };
    let runs = work(&manifest, Some(&cell));
    assert_eq!(runs[&task].start, Start::Inherited);
    assert!(!stops(&runs, &BTreeMap::new(), &task, generation));

    let has_role: BTreeSet<_> = booking
        .holders()
        .filter(|(one, _, _)| one.role == seat.role)
        .map(|(_, on, _)| on)
        .collect();
    let mut others = cell.machines().keys().copied();
    let other = others.find(|on| !has_role.contains(on));
    let places = BTreeMap::from([(seat, other.expect("another machine"))]);
    let command = Command::from(Move {
        tenant: booking.tenant,
        journal: booking.journal,
        from: gone,
        places,
        node: None,
        matchmaker: None,
        controller: None,
    });
    done(&mut cell, command);
    assert_eq!(
        manifest.news(&cell),
        [],
        "its disk does not carry the journal"
    );
    assert!(stops(
        &work(&manifest, Some(&cell)),
        &BTreeMap::new(),
        &task,
        generation
    ));
}

/// A machine runs no task of another address, and a task that another machine
/// at its own address had runs one time.
#[test]
fn a_machine_that_lost_two_disks_inherits_each_task_one_time() {
    let mut cell = cell(5, 1);
    replace(&mut cell, 5, 50);
    seat_all(&mut cell);
    replace(&mut cell, 5, 51);
    let mut manifest = Manifest::new(MachineId(51), socket(5));
    manifest.take(plan(5)).expect("no plan before");
    assert_eq!(inherits(&manifest, &cell), diskless(&cell, 5));
    let mut stranger = Manifest::new(MachineId(9), socket(9));
    stranger.take(plan(5)).expect("no plan before");
    assert!(inherits(&stranger, &cell).is_empty());
}

/// Each machine of a cell of five loses its disk, one after the other, and its
/// replacement takes the seats.
fn replace_all(cell: &mut Cell, round: u64) {
    for n in 1..=5 {
        replace(cell, n, round * 10 + u64::from(n));
        seat_all(cell);
    }
}

#[test]
fn a_configuration_does_not_grow_with_each_loss() {
    let mut cell = cell(5, 1);
    for round in 1..=4 {
        replace_all(&mut cell, round);
        for booking in cell.bookings() {
            let config = cell.describe(booking).config();
            assert!(config.nodes.len() <= Shape::CELL.most_nodes());
            assert!(config.matchmakers.len() <= Shape::MOST_MATCHMAKERS);
            // The first configuration stays, and each task that runs is there.
            for id in booking.nodes.members.keys() {
                assert!(config.nodes.contains_key(id));
            }
            for (role, on) in booking.tasks() {
                let runs = cell.machines()[&on].in_service;
                assert!(!runs || config.address(role).is_some(), "{role:?}");
            }
        }
    }
    assert!(booking(&cell, CONTROL).nodes.all().count() > Shape::CELL.most_nodes());
}

#[test]
fn a_machine_answers_for_a_lost_node_that_the_configuration_leaves_out() {
    let mut cell = cell(5, 1);
    replace_all(&mut cell, 1);
    replace_all(&mut cell, 2);
    let mut manifest = Manifest::new(MachineId(21), socket(1));
    manifest.take(plan(5)).expect("no plan before");
    let mut left_out = 0;
    for (task, journal) in lost(&manifest, Some(&cell)) {
        let config = journal.config_of(task.role).expect("a task of the journal");
        let address = config.address(task.role).expect("its own address");
        assert!(address.0.starts_with(&socket(1).to_string()));
        left_out += usize::from(journal.config().address(task.role).is_none());
    }
    assert!(left_out > 0, "no lost node is left out");
    for booking in cell.bookings() {
        let journal = cell.describe(booking);
        for (role, on) in booking.tasks() {
            let config = journal.config_of(role).expect("a task of the journal");
            let at = config.address(role).expect("its own address");
            assert!(at.0.starts_with(&journal.machines()[&on].to_string()));
        }
        assert_eq!(journal.config_of(Role::Node(NodeId(u64::MAX))), None);
    }
}

/// Machine 5 knows only its disk after each other machine was replaced, and
/// the entries of its disk give the same manifest.
#[test]
fn a_machine_keeps_the_newest_description_of_its_journals() {
    let mut cell = cell(5, 2);
    let mut manifest = Manifest::new(MachineId(5), socket(5));
    let mut entries = vec![Entry::New {
        machine: MachineId(5),
        socket: socket(5),
    }];
    manifest.take(plan(5)).expect("no plan before");
    entries.push(Entry::Plan(Box::new(plan(5))));
    for (task, work) in work(&manifest, Some(&cell)) {
        entries.push(Entry::Formatted {
            role: task.role,
            journal: work.journal.clone(),
        });
        manifest.formatted(task.role, work.journal);
    }
    assert!(manifest.news(&cell).is_empty(), "nothing grew");
    for n in 1..=4 {
        replace(&mut cell, n, 10 + u64::from(n));
        seat_all(&mut cell);
    }
    let news = manifest.news(&cell);
    let grew: BTreeSet<JournalId> = news.iter().map(|one| one.now.booking().journal).collect();
    let carries = manifest.tasks().keys().map(|task| task.journal);
    assert_eq!(grew, carries.chain([CONTROL, ELECTION]).collect());
    for journal in news {
        entries.push(Entry::Seats(journal.now.clone()));
        manifest.grew(journal.now);
    }
    assert!(manifest.news(&cell).is_empty(), "each one is on the disk");
    // An older description changes nothing.
    let before = manifest.clone();
    let old = Cell::formed(&plan(5));
    manifest.grew(old.describe(old.control()));
    assert_eq!(manifest, before);

    let stored = entries.iter().map(|entry| {
        let entry = Entry::from_bytes(&entry.to_bytes());
        entry.expect("an entry")
    });
    let restarted = Manifest::replay(stored).expect("the entries of one machine");
    assert_eq!(restarted, manifest);
    let journals = restarted.cell_journals().expect("it has a plan");
    assert_eq!(
        journals,
        [cell.control(), cell.election()].map(|one| cell.describe(one))
    );
    for (task, work) in work(&restarted, None) {
        assert_eq!(work.start, Start::Again);
        let config = work.journal.config_of(task.role).expect("its task");
        assert!(config.address(task.role).is_some());
        let live = config.nodes.values().filter(|at| at.0.contains("10.0.1."));
        assert!(live.count() >= 5, "it knows the nodes that run");
        assert_eq!(work.journal, cell.describe(booking(&cell, task.journal)));
    }
}

/// A machine stops after it wrote the descriptions of a cell that it joins, and
/// before the plan: it has no task yet, and it asks for the plan again.
#[test]
fn a_machine_with_descriptions_and_no_plan_has_no_task() {
    let mut cell = cell(5, 2);
    replace(&mut cell, 1, 11);
    let mut manifest = Manifest::new(MachineId(11), socket(1));
    for journal in [cell.control(), cell.election()] {
        manifest.grew(cell.describe(journal));
    }
    assert!(lost(&manifest, None).is_empty());
    assert!(work(&manifest, None).is_empty());
    assert_eq!(manifest.cell_journals(), None);

    manifest.take(plan(5)).expect("no plan before");
    assert!(!lost(&manifest, None).is_empty(), "machine 1 had a node");
}
