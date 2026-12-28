//! The rules of the replacement: another machine takes the helpers and the
//! controllers of a journal from a machine that is silent for long.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::time::Duration;

use paros_consensus::NodeId;
use paros_consensus::journal::{JournalId, Seq};
use paros_control::cell::health::{SILENT_AFTER, TaskHealth};
use paros_control::cell::placement::Fault;
use paros_control::cell::replace::CONTROLLER_SILENT_AFTER;
use paros_control::cell::{
    Booking, Cell, CellId, CellIds, Command, Decided, Done, Entry, IndexRole, IndexSeat, Load,
    MachineId, Manifest, Plan, Refusal, Report, Start, Task, TenantId, UniverseId, View,
    WriteLimits, lost, stops, work,
};
use paros_journal::config::Role;
use paros_journal::task::Kind;
use paros_replicated_state_machine::StateMachine;

const CELL: TenantId = TenantId(0xCE11);
const CONTROL: JournalId = JournalId(0xC0);

fn socket(n: u64) -> SocketAddr {
    SocketAddr::from(([10, 0, 1, u8::try_from(n).expect("small")], 4500))
}

fn plan(machines: u64) -> Plan {
    let machines = (1..=machines).map(|n| (MachineId(n), socket(n)));
    let ids = CellIds {
        universe: UniverseId(0x0A11),
        cell: CellId(0xCE),
        tenant: CELL,
        control: CONTROL,
        election: JournalId(0xE1),
    };
    Plan::new(ids, machines, WriteLimits::DEFAULT).expect("a plan")
}

fn cell(machines: u64) -> Cell {
    Cell::formed(&plan(machines))
}

/// The tasks of `booking` with no vote, by role: the machines that have them now.
fn movable(booking: &Booking) -> BTreeMap<&'static str, Vec<MachineId>> {
    let mut of: BTreeMap<_, Vec<_>> = BTreeMap::new();
    let votes = ["node", "matchmaker"];
    let tasks = booking.tasks();
    for (role, on) in tasks.filter(|(role, _)| !votes.contains(&role.name())) {
        of.entry(role.name()).or_default().push(on);
    }
    of
}

/// The machines of a cell as its controller sees them. The machines `gone` do not
/// answer, and each controller of a journal elsewhere finds their tasks silent.
struct Sees {
    view: View,
    gone: BTreeSet<MachineId>,
    /// Whether the controllers of the journals call the tasks silent.
    witness: bool,
}

impl Sees {
    fn new(cell: &Cell, gone: &[u64]) -> Self {
        Self {
            view: View::new(cell, SILENT_AFTER),
            gone: gone.iter().copied().map(MachineId).collect(),
            witness: true,
        }
    }

    fn report(&self, cell: &Cell, machine: MachineId) -> Report {
        let mut decided = BTreeMap::new();
        for booking in cell.bookings() {
            for (id, _) in booking.controllers.iter().filter(|(_, on)| **on == machine) {
                let task = Task {
                    tenant: booking.tenant,
                    journal: booking.journal,
                    role: Role::Controller(*id),
                };
                let silent = booking.holders();
                let silent = silent.filter(|(_, on, _)| self.witness && self.gone.contains(on));
                let silent = silent.map(|(seat, _, generation)| (seat, generation));
                let one = Decided {
                    kind: Kind::Steady,
                    nodes: Vec::new(),
                    matchmakers: Vec::new(),
                    lasts: Duration::ZERO,
                    silent: silent.collect(),
                };
                decided.insert(task.name(), one);
            }
        }
        Report {
            machine,
            position: None,
            tasks: BTreeMap::from([(String::new(), TaskHealth::Runs)]),
            holds: BTreeMap::new(),
            decided,
            load: Load::default(),
        }
    }

    /// `count` rounds of the health check.
    fn rounds(&mut self, cell: &Cell, count: u32) {
        self.view.follow(cell);
        for _ in 0..count {
            let machines: Vec<MachineId> = self.view.machines().keys().copied().collect();
            let asked = machines.into_iter().map(|id| {
                let answers = !self.gone.contains(&id);
                (id, answers.then(|| self.report(cell, id)))
            });
            let asked = asked.collect();
            self.view.round(asked);
        }
    }

    fn next(&self, cell: &Cell) -> Option<Command> {
        cell.replace(&self.view, CONTROLLER_SILENT_AFTER)
    }

    /// Writes every record, as the controller does.
    fn replace_all(&mut self, cell: &mut Cell) -> usize {
        let mut written = 0;
        while let Some(command) = self.next(cell) {
            let bytes = Command::from_bytes(&command.to_bytes());
            assert_eq!(bytes, Some(command.clone()));
            let versions: Vec<u64> = cell.bookings().map(Booking::version).collect();
            assert_eq!(cell.apply(Seq(0), command), Ok(Done::Moved));
            let after: Vec<u64> = cell.bookings().map(Booking::version).collect();
            let grew = versions.iter().zip(&after).filter(|(old, new)| old < new);
            assert_eq!(grew.count(), 1, "one journal has a newer version");
            written += 1;
            assert!(written < 1000, "a task that moved still moves");
            self.rounds(cell, 1);
        }
        written
    }
}

/// The fold refuses `command` with `refusal`, and changes nothing.
fn refused(cell: &Cell, command: Command, refusal: Refusal) {
    let mut after = cell.clone();
    assert_eq!(after.apply(Seq(9), command), Err(refusal));
    assert_eq!(after, *cell, "a refused command changes nothing");
}

#[test]
fn each_task_of_machines_that_die_one_after_the_other_moves() {
    let mut cell = cell(7);
    let born: Vec<_> = cell.bookings().map(movable).collect();
    let mut dead = Vec::new();
    for gone in 1..=4 {
        dead.push(gone);
        let mut sees = Sees::new(&cell, &dead);
        sees.rounds(&cell, CONTROLLER_SILENT_AFTER);
        assert!(sees.replace_all(&mut cell) <= 2, "one record for a journal");
        for (booking, born) in cell.bookings().zip(&born) {
            let now = movable(booking);
            for (role, on) in &now {
                assert_eq!(on.len(), born[role].len());
                assert_eq!(on.iter().collect::<BTreeSet<_>>().len(), on.len());
                assert!(on.iter().all(|on| on.0 > gone), "{role}: {on:?}");
            }
        }
        assert_eq!(Cell::restore(&cell.checkpoint()), Some(cell.clone()));
        assert_eq!(cell.missing(), []);
    }
}

#[test]
fn a_task_with_an_index_needs_two_witnesses_and_a_controller_more_rounds() {
    let cell = cell(6);
    let gone = *cell.control().controllers.values().next().expect("one");
    let kinds = |command: Option<Command>| match command {
        Some(Command::Replace {
            gone: from,
            places,
            controller,
            ..
        }) => {
            assert_eq!(from, gone);
            (!places.is_empty(), controller.is_some())
        }
        other => {
            assert_eq!(other, None);
            (false, false)
        }
    };
    let mut sees = Sees::new(&cell, &[gone.0]);
    // One miss is no silence of the machine, whatever the journal says.
    sees.rounds(&cell, SILENT_AFTER - 1);
    assert_eq!(kinds(sees.next(&cell)), (false, false));
    sees.rounds(&cell, 1);
    assert_eq!(kinds(sees.next(&cell)), (true, false));
    sees.rounds(&cell, CONTROLLER_SILENT_AFTER - SILENT_AFTER);
    assert_eq!(kinds(sees.next(&cell)), (true, true));

    // The machine is silent, and the journal still hears its helpers.
    let mut alone = Sees::new(&cell, &[gone.0]);
    alone.witness = false;
    alone.rounds(&cell, CONTROLLER_SILENT_AFTER);
    assert_eq!(kinds(alone.next(&cell)), (false, true));
}

#[test]
fn a_witness_counts_only_now_and_for_the_place_of_now() {
    let mut cell = cell(6);
    let seat = IndexSeat {
        role: IndexRole::Batcher,
        index: 0,
    };
    let gone = cell.control().places[&seat][0];
    let mut sees = Sees::new(&cell, &[gone.0]);
    sees.rounds(&cell, SILENT_AFTER);
    let names = |command: Option<Command>| {
        matches!(command, Some(Command::Replace { journal: CONTROL, places, .. })
            if places.contains_key(&seat))
    };
    assert!(names(sees.next(&cell)));
    // The reports of the controllers of the journal are old: every machine misses
    // the next round.
    let every: Vec<u64> = (1..=6).collect();
    let mut late = Sees::new(&cell, &every);
    late.view = sees.view.clone();
    late.rounds(&cell, 1);
    assert!(!names(late.next(&cell)));

    // The batcher moves to a machine that then dies too. What the journal said of
    // the place before counts no more.
    let command = sees.next(&cell).expect("a record");
    assert_eq!(cell.apply(Seq(0), command), Ok(Done::Moved));
    let second = cell.control().places[&seat][1];
    let old = sees.view.clone();
    let mut sees = Sees::new(&cell, &[gone.0, second.0]);
    sees.view = old;
    sees.witness = false;
    sees.rounds(&cell, SILENT_AFTER);
    assert!(!names(sees.next(&cell)));
    sees.witness = true;
    sees.rounds(&cell, 1);
    assert!(names(sees.next(&cell)));
}

#[test]
fn no_free_machine_moves_nothing() {
    // Three machines of five are left, and each one has a task of each role.
    let mut cell = cell(5);
    let mut sees = Sees::new(&cell, &[1, 2]);
    sees.rounds(&cell, CONTROLLER_SILENT_AFTER);
    sees.replace_all(&mut cell);
    let mut sees = Sees::new(&cell, &[1, 2, 3]);
    sees.rounds(&cell, CONTROLLER_SILENT_AFTER);
    let before = cell.clone();
    assert_eq!(sees.replace_all(&mut cell), 0);
    assert_eq!(cell, before);
}

#[test]
fn a_machine_of_the_journal_goes_first() {
    let mut cell = cell(9);
    for gone in 1..=3 {
        let carried = |booking: &Booking| -> BTreeSet<MachineId> {
            booking.tasks().map(|(_, on)| on).collect()
        };
        let before: Vec<_> = cell.bookings().map(carried).collect();
        let every: Vec<u64> = (1..=gone).collect();
        let mut sees = Sees::new(&cell, &every);
        sees.rounds(&cell, CONTROLLER_SILENT_AFTER);
        assert_ne!(sees.replace_all(&mut cell), 0);
        for (before, after) in before.iter().zip(cell.bookings()) {
            assert!(carried(after).is_subset(before), "{gone}");
        }
    }
}

#[test]
fn the_fold_judges_each_record() {
    let mut cell = cell(6);
    let gone = *cell.control().controllers.values().next().expect("one");
    let mut sees = Sees::new(&cell, &[gone.0]);
    sees.rounds(&cell, CONTROLLER_SILENT_AFTER);
    let good = sees.next(&cell).expect("a record");
    let Command::Replace {
        places, controller, ..
    } = good.clone()
    else {
        panic!("another command: {good:?}");
    };
    let (id, on) = controller.expect("a controller");
    let with = |places: &BTreeMap<IndexSeat, MachineId>, controller, gone| Command::Replace {
        tenant: CELL,
        journal: CONTROL,
        gone,
        places: places.clone(),
        controller,
    };
    let count = Refusal::BadBooking(Fault::WrongCount);
    refused(&cell, with(&BTreeMap::new(), None, gone), count);
    let unknown = MachineId(77);
    refused(
        &cell,
        with(&places, None, unknown),
        Refusal::UnknownMachine(unknown),
    );
    refused(&cell, with(&places, None, on), Refusal::Stale);
    let runs_none = |on: &MachineId| !cell.control().controllers.values().any(|one| one == on);
    let none = (1..=6).map(MachineId).find(runs_none).expect("one of six");
    refused(
        &cell,
        with(&BTreeMap::new(), controller, none),
        Refusal::Stale,
    );

    let (seat, _) = places.first_key_value().expect("a helper");
    let to = |on| BTreeMap::from([(*seat, on)]);
    refused(
        &cell,
        with(&to(unknown), None, gone),
        Refusal::UnknownMachine(unknown),
    );
    let crowded = Refusal::BadBooking(Fault::SharedMachine);
    let another = |(other, ..): &(IndexSeat, _, _)| other.role == seat.role && other != seat;
    let another = cell.control().holders().find(another);
    let (_, holder, _) = another.expect("another one of the role");
    refused(&cell, with(&to(holder), None, gone), crowded);
    let other = *cell.control().controllers.values().last().expect("one");
    refused(
        &cell,
        with(&BTreeMap::new(), Some((id, other)), gone),
        crowded,
    );
    let used = Refusal::BadBooking(Fault::UsedId);
    refused(
        &cell,
        with(&BTreeMap::new(), Some((NodeId(1), on)), gone),
        used,
    );
    let nowhere = Command::Replace {
        tenant: CELL,
        journal: JournalId(9),
        gone,
        places: places.clone(),
        controller: None,
    };
    refused(&cell, nowhere, Refusal::UnknownJournal);

    // The good one, and then again.
    assert_eq!(cell.apply(Seq(1), good.clone()), Ok(Done::Moved));
    refused(&cell, good.clone(), Refusal::Stale);
    // A new machine at the address of the lost one: it takes the seats itself.
    let mut cell = self::cell(6);
    let join = cell.join(MachineId(60), socket(gone.0)).expect("a new id");
    let done = cell.apply(Seq(0), join.expect("a record"));
    assert_eq!(done, Ok(Done::Registered));
    refused(&cell, good, Refusal::Replaced);
}

/// The manifest of `machine`, in a cell of six, which formatted each store of its
/// tasks.
fn started(machine: MachineId) -> Manifest {
    let new = Entry::New {
        machine,
        socket: socket(machine.0),
    };
    let mut manifest = Manifest::replay([new, Entry::Plan(plan(6))]).expect("a machine");
    for (task, work) in work(&manifest, None) {
        manifest.formatted(task.role, work.journal);
    }
    manifest
}

/// The machine comes back, with its disk or with a new one: nothing that another
/// machine has now is its own again.
#[test]
fn a_machine_that_comes_back_does_not_run_what_moved() {
    let mut cell = cell(6);
    let gone = *cell.control().controllers.values().next().expect("one");
    let mut manifest = started(gone);
    let of_control = |cell: &Cell, manifest: &Manifest| -> BTreeMap<&str, Start> {
        let work = work(manifest, Some(cell)).into_iter();
        let work = work.filter(|(task, _)| task.journal == CONTROL);
        work.map(|(task, work)| (task.role.name(), work.start))
            .collect()
    };
    let had = of_control(&cell, &manifest);
    let mut sees = Sees::new(&cell, &[gone.0]);
    sees.rounds(&cell, CONTROLLER_SILENT_AFTER);
    assert_eq!(sees.replace_all(&mut cell), 2);

    let has = of_control(&cell, &manifest);
    let votes = |(role, _): &(&&str, &Start)| ["node", "matchmaker"].contains(*role);
    assert!(has.iter().all(|one| votes(&one)));
    let kept: BTreeMap<_, _> = had.iter().filter(votes).collect();
    assert_eq!(has.iter().collect::<BTreeMap<_, _>>(), kept);
    // The description of the cell is news, and a restart then stops nothing more.
    let news = manifest.news(&cell);
    assert_eq!(news.len(), 2);
    let must_run = work(&manifest, Some(&cell));
    for journal in news {
        // Its controller never runs again, and nothing that moved runs on.
        assert_eq!(journal.left().count(), 1);
        for (role, on) in journal.before.booking().tasks() {
            let task = Task {
                tenant: CELL,
                journal: journal.now.booking().journal,
                role,
            };
            let has_store = matches!(role, Role::Node(_) | Role::Matchmaker(_) | Role::Replica(_));
            assert_eq!(stops(&must_run, &task, 1), !has_store, "{role:?} {on}");
        }
        manifest.grew(journal.now);
    }
    assert_eq!(manifest.news(&cell), []);
    let alone = work(&manifest, None).into_keys();
    assert!(alone.eq(work(&manifest, Some(&cell)).into_keys()));

    // With a new disk, it misses only what votes.
    let join = cell.join(MachineId(60), socket(gone.0)).expect("a new id");
    assert!(cell.apply(Seq(0), join.expect("a record")).is_ok());
    for missing in cell.missing() {
        assert!(!missing.controller);
        assert!(missing.places.is_empty());
    }
}

/// The machine of a replica comes back with its disk. It runs the replica from its
/// store until it deletes that store, and a replica that comes back after that
/// starts with a new one.
#[test]
fn a_former_store_stays_until_the_machine_deletes_it() {
    let mut cell = cell(6);
    let replicas = cell.control().holders();
    let mut replicas = replicas.filter(|(seat, ..)| seat.role == IndexRole::Replica);
    let (_, gone, _) = replicas.next().expect("a replica");
    drop(replicas);
    let mut manifest = started(gone);
    let mut sees = Sees::new(&cell, &[gone.0]);
    sees.rounds(&cell, CONTROLLER_SILENT_AFTER);
    sees.replace_all(&mut cell);
    let cell = &cell;
    let now = |manifest: &Manifest, cell: &Cell| work(manifest, Some(cell));
    let formers = now(&manifest, cell).into_iter();
    let formers = formers.filter(|(_, work)| work.start == Start::Former);
    let formers: Vec<_> = formers.collect();
    assert_ne!(formers.len(), 0, "the machine had a replica");
    for (task, former) in formers {
        let Role::Replica(index) = task.role else {
            panic!("a {} has no former store", task.role.name());
        };
        // It runs at its own address, and knows the new place.
        let config = former.journal.replica_config(index, manifest.machine());
        let config = config.expect("it had the replica");
        let mine = config.address(task.role).expect("its address").clone();
        assert!(mine.0.starts_with(&manifest.socket().to_string()));
        let place = config.place(task.role).expect("a place");
        assert!(place.generation == 2 && place.address != mine);

        // The place comes back while the store is there: the replica goes on.
        let mut back = cell.clone();
        let (seat, holder, _) = (former.journal.booking().holders())
            .find(|(seat, ..)| seat.task() == task.role)
            .expect("the machine that has it");
        let command = Command::Replace {
            tenant: task.tenant,
            journal: task.journal,
            gone: holder,
            places: BTreeMap::from([(seat, manifest.machine())]),
            controller: None,
        };
        assert_eq!(back.apply(Seq(5), command), Ok(Done::Moved));
        assert_eq!(now(&manifest, &back)[&task].start, Start::Again);

        assert!(manifest.left(&task) && !manifest.left(&task));
        assert!(!now(&manifest, cell).contains_key(&task));
        assert_eq!(now(&manifest, &back)[&task].start, Start::First);
    }
}

/// A replica went to a machine with no node of its journal, and that machine then
/// lost its disk. Nothing else of the journal names it, and each machine still reads the
/// state. The new machine there says that the store is lost.
#[test]
fn a_former_machine_that_lost_its_disk_stops_no_machine() {
    let mut cell = cell(8);
    let nodes: BTreeSet<MachineId> = (cell.control().tasks())
        .filter(|(role, _)| matches!(role, Role::Node(_)))
        .map(|(_, on)| on)
        .collect();
    let replica = |cell: &Cell| {
        let mut replicas = cell.control().holders();
        let first = replicas.find(|(seat, ..)| seat.role == IndexRole::Replica);
        first.map(|(seat, on, _)| (seat, on)).expect("a replica")
    };
    let mut others = (1..=8).map(MachineId).filter(|on| !nodes.contains(on));
    let (seat, first) = replica(&cell);
    let outside = others.next().expect("a machine with no node");
    let moves = |gone, to| Command::Replace {
        tenant: CELL,
        journal: CONTROL,
        gone,
        places: BTreeMap::from([(seat, to)]),
        controller: None,
    };
    assert_eq!(cell.apply(Seq(0), moves(first, outside)), Ok(Done::Moved));
    let join = cell.join(MachineId(60), socket(outside.0));
    let join = join.expect("a new id").expect("a record");
    assert!(cell.apply(Seq(1), join).is_ok());
    while let Some(missing) = cell.missing().first().cloned() {
        let command = cell.seat(&missing);
        assert!(cell.apply(Seq(2), command).is_ok());
    }
    assert_eq!(replica(&cell).1, MachineId(60));
    let is_gone = !cell
        .describe(cell.control())
        .machines()
        .contains_key(&outside);
    assert!(is_gone, "the description has no address for it");

    let task = Task {
        tenant: CELL,
        journal: CONTROL,
        role: seat.task(),
    };
    let new = |machine, at| {
        let socket = socket(at);
        let entries = [Entry::New { machine, socket }, Entry::Plan(plan(8))];
        Manifest::replay(entries).expect("a machine")
    };
    let says = |manifest: &Manifest| lost(manifest, Some(&cell)).contains_key(&task);
    assert!(says(&new(MachineId(60), outside.0)));
    assert!(!says(&new(first, first.0)));
}

/// The registers of the election are on the team of its journal: two candidates with
/// different descriptions must have the same ones.
#[test]
fn a_move_changes_no_team() {
    let mut cell = cell(9);
    let teams = |cell: &Cell| -> Vec<BTreeSet<SocketAddr>> {
        let teams = cell.bookings().map(|one| cell.describe(one).team());
        teams.collect()
    };
    let born = teams(&cell);
    for booking in cell.bookings() {
        let machines = cell
            .describe(booking)
            .machines()
            .values()
            .copied()
            .collect();
        assert!(born.contains(&machines), "a journal is born on its team");
    }
    let mut left_the_team = false;
    for gone in 1..=6 {
        let every: Vec<u64> = (1..=gone).collect();
        let mut sees = Sees::new(&cell, &every);
        sees.rounds(&cell, CONTROLLER_SILENT_AFTER);
        sees.replace_all(&mut cell);
        assert_eq!(teams(&cell), born);
        let mut out = cell.bookings().zip(&born);
        left_the_team |= out.any(|(booking, team)| {
            let journal = cell.describe(booking);
            journal.machines().values().any(|at| !team.contains(at))
        });
    }
    assert!(left_the_team, "a task is on a machine with no node");
}

/// Every configuration of the journal names the new place with its generation, and
/// one that shares its places learns it while its tasks run.
#[test]
fn a_configuration_learns_the_new_place() {
    let mut cell = cell(6);
    let born = cell.describe(cell.control());
    let running = born.config();
    let seat = IndexSeat {
        role: IndexRole::ProxyLeader,
        index: 0,
    };
    let gone = cell.control().places[&seat][0];
    let mut sees = Sees::new(&cell, &[gone.0]);
    sees.rounds(&cell, SILENT_AFTER);
    sees.replace_all(&mut cell);
    let now = cell.describe(cell.control());
    assert!(now.is_newer(&born) && !born.is_newer(&now));
    let place = now.config().place(seat.task()).expect("a place");
    let on = cell.control().places[&seat][1];
    assert_eq!(place.generation, 2);
    assert!(place.address.0.starts_with(&socket(on.0).to_string()));
    assert_ne!(running.place(seat.task()), Some(place.clone()));
    now.tell(&running);
    assert_eq!(running.place(seat.task()), Some(place.clone()));
    // An old description changes nothing.
    born.tell(&running);
    assert_eq!(running.place(seat.task()), Some(place));
}
