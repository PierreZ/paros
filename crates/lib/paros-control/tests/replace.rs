//! The rules of the replacement: another machine takes the seats of a machine that
//! is silent for long.

use std::collections::{BTreeMap, BTreeSet};
use std::mem;
use std::net::SocketAddr;
use std::time::Duration;

use paros_consensus::NodeId;
use paros_consensus::journal::{JournalId, Seq};
use paros_control::cell::health::{Heard, TaskHealth};
use paros_control::cell::placement::Fault;
use paros_control::cell::{
    Booking, Cell, CellId, CellIds, Command, Creation, Decided, Done, Entry, IndexRole, IndexSeat,
    JournalName, Load, MachineId, Manifest, Move, NamespacePath, Open, Plan, Refusal, Report,
    RequestId, Start, Task, TenantId, TenantName, UniverseId, View, WriteLimits, lost, open, stops,
    work,
};
use paros_journal::config::{Role, Tunables};
use paros_journal::task::Kind;
use paros_replicated_state_machine::StateMachine;

const CELL: TenantId = TenantId(0xCE11);
const CONTROL: JournalId = JournalId(0xC0);

fn socket(n: u64) -> SocketAddr {
    SocketAddr::from(([10, 0, 1, u8::try_from(n).expect("small")], 4500))
}

fn plan(machines: u64) -> Plan {
    plan_with(machines, WriteLimits::DEFAULT)
}

fn plan_with(machines: u64, limits: WriteLimits) -> Plan {
    let machines = (1..=machines).map(|n| (MachineId(n), socket(n)));
    let ids = CellIds {
        universe: UniverseId(0x0A11),
        cell: CellId(0xCE),
        tenant: CELL,
        control: CONTROL,
        election: JournalId(0xE1),
    };
    Plan::new(ids, machines, limits).expect("a plan")
}

fn cell(machines: u64) -> Cell {
    Cell::formed(&plan(machines))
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
    /// The clock of the controller.
    now: Duration,
}

impl Sees {
    fn new(cell: &Cell, gone: &[u64]) -> Self {
        Self {
            view: View::new(cell),
            now: Duration::ZERO,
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
                let silent = booking.tasks();
                let silent = silent.filter(|(role, on)| {
                    let asks = !matches!(role, Role::Controller(_));
                    asks && self.witness && self.gone.contains(on)
                });
                let silent = silent.map(|(role, _)| {
                    let seat = IndexSeat::of(role);
                    (
                        role,
                        seat.map_or(1, |seat| booking.places[&seat].len() as u64),
                    )
                });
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
            runs: Duration::ZERO,
            position: None,
            tasks: BTreeMap::from([(String::new(), TaskHealth::Runs)]),
            holds: BTreeMap::new(),
            decided,
            load: Load::default(),
        }
    }

    /// The controller asks each machine.
    fn asks(&mut self, cell: &Cell) {
        self.view.follow(cell);
        let machines: Vec<MachineId> = self.view.machines().keys().copied().collect();
        for id in &machines {
            let heard = if self.gone.contains(id) {
                Heard::Dead
            } else {
                Heard::Report(Box::new(self.report(cell, *id)))
            };
            self.view.hears(*id, heard, self.now);
        }
    }

    fn next(&self, cell: &Cell) -> Option<Command> {
        cell.replace(&self.view)
    }

    /// Writes every record, as the controller does.
    fn replace_all(&mut self, cell: &mut Cell) -> usize {
        let mut written = 0;
        while let Some(command) = self.next(cell) {
            let bytes = Command::from_bytes(&command.to_bytes());
            assert_eq!(bytes, Some(command.clone()));
            let Command::Replace { moves } = &command else {
                panic!("another command: {command:?}");
            };
            let journals: BTreeSet<JournalId> = moves.iter().map(|one| one.journal).collect();
            let versions: Vec<u64> = cell.bookings().map(Booking::version).collect();
            assert_eq!(cell.apply(Seq(0), command), Ok(Done::Moved));
            let after: Vec<u64> = cell.bookings().map(Booking::version).collect();
            let grew = versions.iter().zip(&after).filter(|(old, new)| old < new);
            assert_eq!(
                grew.count(),
                journals.len(),
                "each journal of a move is newer"
            );
            written += 1;
            assert!(written < 1000, "a task that moved still moves");
            self.asks(cell);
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
        sees.asks(&cell);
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
fn a_task_with_an_index_needs_two_witnesses_and_a_controller_one() {
    let cell = cell(6);
    let gone = *cell.control().controllers.values().next().expect("one");
    let kinds = |command: Option<Command>| match command {
        Some(Command::Replace { moves }) => {
            assert!(moves.iter().all(|one| one.from == gone), "{moves:?}");
            let places = moves.iter().any(|one| !one.places.is_empty());
            (places, moves.iter().any(|one| one.controller.is_some()))
        }
        other => {
            assert_eq!(other, None);
            (false, false)
        }
    };
    let mut sees = Sees::new(&cell, &[gone.0]);
    // A connection that ends is no silence of the machine, whatever the journal says.
    sees.asks(&cell);
    let dead = mem::replace(&mut sees.view, View::new(&cell));
    for id in dead.machines().keys() {
        let heard = match (*id == gone, dead.machines()[id].last()) {
            (false, Some(report)) => Heard::Report(Box::new(report.clone())),
            _ => Heard::Nothing,
        };
        sees.view.hears(*id, heard, sees.now);
    }
    assert_eq!(kinds(sees.next(&cell)), (false, false));
    sees.asks(&cell);
    assert_eq!(kinds(sees.next(&cell)), (true, true));

    // The machine is silent, and the journal still hears its helpers.
    let mut alone = Sees::new(&cell, &[gone.0]);
    alone.witness = false;
    alone.asks(&cell);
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
    sees.asks(&cell);
    let names = |command: Option<Command>| {
        matches!(command, Some(Command::Replace { moves }) if moves.iter().any(|one| {
            one.journal == CONTROL && one.places.contains_key(&seat)
        }))
    };
    assert!(names(sees.next(&cell)));
    // The reports of the controllers of the journal are old: the next ask of
    // every machine brings none.
    let kept = sees.view.clone();
    for id in kept.machines().keys() {
        sees.view.hears(*id, Heard::Nothing, sees.now);
    }
    assert!(!names(sees.next(&cell)));
    // What they said before the machine was silent is old too.
    let reports = |view: &mut View, now| {
        for (id, seen) in kept.machines().iter().filter(|(id, _)| **id != gone) {
            let report = seen.last().expect("a report").clone();
            view.hears(*id, Heard::Report(Box::new(report)), now);
        }
    };
    let (now, later) = (sees.now, sees.now + Duration::from_secs(1));
    sees.view = View::new(&cell);
    reports(&mut sees.view, now);
    sees.view.hears(gone, Heard::Dead, later);
    assert!(!names(sees.next(&cell)));
    reports(&mut sees.view, later);
    assert!(names(sees.next(&cell)));
    sees.view = kept;

    // The batcher moves to a machine that then dies too. What the journal said of
    // the place before counts no more.
    let command = sees.next(&cell).expect("a record");
    assert_eq!(cell.apply(Seq(0), command), Ok(Done::Moved));
    let second = cell.control().places[&seat][1];
    let old = sees.view.clone();
    let mut sees = Sees::new(&cell, &[gone.0, second.0]);
    sees.view = old;
    sees.witness = false;
    sees.asks(&cell);
    assert!(!names(sees.next(&cell)));
    sees.witness = true;
    sees.asks(&cell);
    assert!(names(sees.next(&cell)));
}

#[test]
fn one_record_moves_the_tasks_of_two_silent_machines() {
    let mut cell = cell(8);
    let mut sees = Sees::new(&cell, &[1, 2]);
    sees.asks(&cell);
    let command = sees.next(&cell).expect("a record");
    let Command::Replace { moves } = &command else {
        panic!("another command: {command:?}");
    };
    let pairs: Vec<(JournalId, MachineId)> =
        moves.iter().map(|one| (one.journal, one.from)).collect();
    let journals: Vec<JournalId> = pairs.iter().map(|(journal, _)| *journal).collect();
    assert_eq!(journals.first(), Some(&CONTROL), "{pairs:?}");
    assert!(
        journals.is_sorted_by_key(|journal| *journal != CONTROL),
        "{pairs:?}"
    );
    for gone in [MachineId(1), MachineId(2)] {
        assert!(pairs.contains(&(CONTROL, gone)), "{pairs:?}");
    }
    // Each new task has its own id and goes to a machine that answers.
    let ids: Vec<u64> = moves
        .iter()
        .flat_map(|one| {
            let node = one.node.map(|(id, _)| id.0);
            let matchmaker = one.matchmaker.map(|(id, _)| id.0);
            [node, matchmaker, one.controller.map(|(id, _)| id.0)]
        })
        .flatten()
        .collect();
    assert_eq!(
        ids.iter().collect::<BTreeSet<_>>().len(),
        ids.len(),
        "{ids:?}"
    );
    let to = moves.iter().flat_map(|one| one.places.values().copied());
    assert!(to.clone().all(|on| on.0 > 2), "{moves:?}");
    assert_eq!(cell.apply(Seq(0), command), Ok(Done::Moved));
    sees.asks(&cell);
    assert_eq!(sees.next(&cell), None);
}

#[test]
fn no_free_machine_moves_nothing() {
    // Three machines of five are left, and each one has a task of each role.
    let mut cell = cell(5);
    let mut sees = Sees::new(&cell, &[1, 2]);
    sees.asks(&cell);
    sees.replace_all(&mut cell);
    let mut sees = Sees::new(&cell, &[1, 2, 3]);
    sees.asks(&cell);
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
        sees.asks(&cell);
        assert_ne!(sees.replace_all(&mut cell), 0);
        // Each of these machines has a node or a matchmaker already, so a new one goes to
        // another machine.
        for (before, after) in before.iter().zip(cell.bookings()) {
            let on: Vec<_> = movable(after).into_values().flatten().collect();
            assert!(on.iter().all(|on| before.contains(on)), "{gone}");
        }
    }
}

#[test]
fn the_fold_judges_each_record() {
    let mut cell = cell(6);
    let gone = *cell.control().controllers.values().next().expect("one");
    let mut sees = Sees::new(&cell, &[gone.0]);
    sees.asks(&cell);
    let good = sees.next(&cell).expect("a record");
    let Command::Replace { moves } = good.clone() else {
        panic!("another command: {good:?}");
    };
    let Move {
        journal: CONTROL,
        places,
        controller,
        ..
    } = moves[0].clone()
    else {
        panic!("the control journal moves first: {moves:?}");
    };
    let (id, on) = controller.expect("a controller");
    let with = |places: &BTreeMap<IndexSeat, MachineId>, controller, gone| {
        Command::from(Move {
            tenant: CELL,
            journal: CONTROL,
            from: gone,
            places: places.clone(),
            node: None,
            matchmaker: None,
            controller,
        })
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
    let nowhere = Move {
        tenant: CELL,
        journal: JournalId(9),
        from: gone,
        places: places.clone(),
        node: None,
        matchmaker: None,
        controller: None,
    };
    refused(&cell, nowhere.clone().into(), Refusal::UnknownJournal);
    // The fold takes every move of a record, or none.
    refused(&cell, Command::Replace { moves: Vec::new() }, count);
    let mut and_nowhere = moves.clone();
    and_nowhere.push(nowhere);
    let and_nowhere = Command::Replace { moves: and_nowhere };
    refused(&cell, and_nowhere, Refusal::UnknownJournal);
    let twice = Command::Replace {
        moves: [moves.clone(), moves.clone()].concat(),
    };
    refused(&cell, twice, Refusal::Stale);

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
    let mut manifest = Manifest::replay([new, Entry::Plan(Box::new(plan(6)))]).expect("a machine");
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
    sees.asks(&cell);
    // One record moves the tasks of both journals.
    assert_eq!(sees.replace_all(&mut cell), 1);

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
        let tasks = journal.before.booking().tasks();
        for (role, _) in tasks.filter(|(_, on)| *on == gone) {
            let task = Task {
                tenant: CELL,
                journal: journal.now.booking().journal,
                role,
            };
            let has_store = matches!(role, Role::Node(_) | Role::Matchmaker(_) | Role::Replica(_));
            let stops = stops(&must_run, &BTreeMap::new(), &task, 1);
            assert_eq!(stops, !has_store, "{role:?}");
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
    sees.asks(&cell);
    sees.replace_all(&mut cell);
    let cell = &cell;
    let now = |manifest: &Manifest, cell: &Cell| work(manifest, Some(cell));
    let formers = now(&manifest, cell).into_iter();
    let formers = formers.filter(|(_, work)| work.start == Start::Former);
    let formers: Vec<_> = formers.collect();
    assert_ne!(formers.len(), 0, "the machine had a replica");
    // It runs all that it must, and still hands the replicas over.
    let runs = now(&manifest, cell)
        .into_keys()
        .map(|task| (task, TaskHealth::Runs));
    let handed = formers.iter().map(|(task, _)| *task).collect();
    let left = open(&manifest, Some(cell), &runs.collect());
    assert_eq!(left, Some(Open::HandsOver(handed)));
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
        let command = Command::from(Move {
            tenant: task.tenant,
            journal: task.journal,
            from: holder,
            places: BTreeMap::from([(seat, manifest.machine())]),
            node: None,
            matchmaker: None,
            controller: None,
        });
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
    let moves = |gone, to| {
        Command::from(Move {
            tenant: CELL,
            journal: CONTROL,
            from: gone,
            places: BTreeMap::from([(seat, to)]),
            node: None,
            matchmaker: None,
            controller: None,
        })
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
        let entries = [
            Entry::New { machine, socket },
            Entry::Plan(Box::new(plan(8))),
        ];
        Manifest::replay(entries).expect("a machine")
    };
    let says = |manifest: &Manifest| lost(manifest, Some(&cell)).contains_key(&task);
    assert!(says(&new(MachineId(60), outside.0)));
    assert!(!says(&new(first, first.0)));
}

/// The machines that hold a seat of a node, and of a matchmaker, of `booking`.
fn seats(booking: &Booking) -> [BTreeSet<MachineId>; 2] {
    [
        booking.nodes.held().map(|(_, on)| on).collect(),
        booking.matchmakers.held().map(|(_, on)| on).collect(),
    ]
}

/// A cell of eight loses four machines, one after the other. Each journal keeps its two
/// spares of each kind while a machine is free.
#[test]
fn a_silent_machine_leaves_its_node_and_its_matchmaker() {
    let mut cell = cell(8);
    let alive = |on: &BTreeSet<MachineId>, gone| on.iter().filter(|on| on.0 > gone).count();
    for gone in 1..=4 {
        let every: Vec<u64> = (1..=gone).collect();
        let mut sees = Sees::new(&cell, &every);
        sees.asks(&cell);
        assert_ne!(sees.replace_all(&mut cell), 0);
        let left = usize::try_from(8 - gone).expect("small");
        for booking in cell.bookings() {
            let [nodes, matchmakers] = seats(booking);
            assert_eq!(alive(&nodes, gone), left.min(6), "nodes after {gone}");
            assert_eq!(alive(&matchmakers, gone), left.min(5), "matchmakers");
            assert!(nodes.len() <= 6 && matchmakers.len() <= 5, "no fourth copy");
            let config = cell.describe(booking).config();
            assert!(config.nodes.len() <= booking.shape.most_nodes());
            // The first configuration stays whole, and each seat is in it.
            let ids = booking.nodes.held().map(|(id, _)| id);
            let mut ids = ids.chain(booking.nodes.members.keys().copied());
            assert!(ids.all(|id| config.nodes.contains_key(&id)));
        }
        assert_eq!(cell.missing(), []);
        assert_eq!(Cell::restore(&cell.checkpoint()), Some(cell.clone()));
    }
}

/// The machine comes back with its disk after another one took its seats: it goes on
/// with its node and its matchmaker, and takes no second one.
#[test]
fn a_machine_that_comes_back_keeps_its_votes_and_takes_no_second_node() {
    let mut cell = cell(8);
    let gone = MachineId(1);
    let mut sees = Sees::new(&cell, &[gone.0]);
    sees.asks(&cell);
    sees.replace_all(&mut cell);
    let votes = |cell: &Cell, on| {
        let tasks = cell.control().tasks();
        let tasks = tasks.filter(|(role, at)| *at == on && matches!(role, Role::Node(_)));
        tasks.map(|(role, _)| role).collect::<Vec<_>>()
    };
    let mine = votes(&cell, gone);
    assert_eq!(mine.len(), 1);
    assert!(!seats(cell.control())[0].contains(&gone));
    let mut manifest = Manifest::replay([
        Entry::New {
            machine: gone,
            socket: socket(1),
        },
        Entry::Plan(Box::new(plan(8))),
    ])
    .expect("a machine");
    for (task, work) in work(&manifest, None) {
        manifest.formatted(task.role, work.journal);
    }
    let task = Task {
        tenant: CELL,
        journal: CONTROL,
        role: mine[0],
    };
    let work = work(&manifest, Some(&cell));
    assert_eq!(work[&task].start, Start::Again);
    let config = work[&task].journal.config_of(mine[0]);
    assert!(
        config
            .expect("a node of the journal")
            .address(mine[0])
            .is_some()
    );

    // Every other machine dies in turn: the machine still has one node of the journal.
    for dead in [2, 3] {
        let mut sees = Sees::new(&cell, &(2..=dead).collect::<Vec<_>>());
        sees.asks(&cell);
        sees.replace_all(&mut cell);
        assert_eq!(votes(&cell, gone), mine);
    }
}

/// A machine gets the seat of a lost one, and stops before it has the store. Another machine
/// then takes the seat. The first one comes back, and still runs that node: its own
/// configuration names it, and the one of the journal does not.
#[test]
fn a_machine_that_was_silent_since_it_got_a_seat_can_run_it() {
    let mut cell = cell(8);
    let before = cell.clone();
    let has = |cell: &Cell| seats(cell.control())[0].clone();
    let lose = |cell: &mut Cell, gone: &[u64]| {
        let mut sees = Sees::new(cell, gone);
        sees.asks(cell);
        sees.replace_all(cell);
    };
    lose(&mut cell, &[1]);
    let late = *has(&cell).difference(&has(&before)).next().expect("a seat");
    lose(&mut cell, &[1, late.0]);
    assert!(!has(&cell).contains(&late));

    let new = Entry::New {
        machine: late,
        socket: socket(late.0),
    };
    let mut manifest = Manifest::replay([new, Entry::Plan(Box::new(plan(8)))]).expect("a machine");
    for (task, work) in work(&manifest, Some(&before)) {
        manifest.formatted(task.role, work.journal);
    }
    let mut left_out = 0;
    for (task, work) in work(&manifest, Some(&cell)) {
        let Role::Node(node) = task.role else {
            continue;
        };
        let config = work.journal.config_of(task.role).expect("its task");
        assert!(config.node_config(node).nodes.contains(&node));
        let is_left_out = !work.journal.config().nodes.contains_key(&node);
        left_out += usize::from(is_left_out && work.start == Start::First);
    }
    assert_ne!(left_out, 0, "the machine did not run the node before");
}

/// The machine comes back with an empty disk: it takes no seat that another one has, and
/// it can take the next one that is free.
#[test]
fn an_empty_machine_takes_the_next_free_seat() {
    let mut cell = cell(7);
    let mut sees = Sees::new(&cell, &[1]);
    sees.asks(&cell);
    sees.replace_all(&mut cell);
    let join = cell.join(MachineId(50), socket(1)).expect("a new id");
    let done = cell.apply(Seq(1), join.expect("a record"));
    assert_eq!(done, Ok(Done::Registered));
    for missing in cell.missing() {
        assert!(!missing.node && !missing.matchmaker, "{missing:?}");
    }
    let mut sees = Sees::new(&cell, &[2]);
    sees.asks(&cell);
    sees.replace_all(&mut cell);
    for booking in cell.bookings() {
        let [nodes, _] = seats(booking);
        assert!(nodes.contains(&MachineId(50)) && !nodes.contains(&MachineId(2)));
    }
    assert_eq!(Cell::restore(&cell.checkpoint()), Some(cell.clone()));
}

/// The fold judges the new node as it judges the other seats.
#[test]
fn the_fold_judges_a_new_node() {
    let mut cell = cell(8);
    let with = |gone, id, on| {
        Command::from(Move {
            tenant: CELL,
            journal: CONTROL,
            from: MachineId(gone),
            places: BTreeMap::new(),
            node: Some((NodeId(id), MachineId(on))),
            matchmaker: None,
            controller: None,
        })
    };
    // Machines 7 and 8 have no node of the journal.
    let shared = Refusal::BadBooking(Fault::SharedMachine);
    refused(&cell, with(1, 1000, 2), shared);
    refused(&cell, with(7, 1000, 8), Refusal::Stale);
    let used = Refusal::BadBooking(Fault::UsedId);
    refused(&cell, with(1, 1, 7), used);
    let unknown = Refusal::UnknownMachine(MachineId(77));
    refused(&cell, with(1, 1000, 77), unknown);
    assert_eq!(cell.apply(Seq(1), with(1, 1000, 7)), Ok(Done::Moved));
    refused(&cell, with(1, 1001, 8), Refusal::Stale);
    // Machine 1 still runs its node: it takes no other one.
    refused(&cell, with(2, 1001, 1), shared);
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
    sees.asks(&cell);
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

/// Another machine has the address of a machine and does not register. It answers, so no
/// controller of a journal finds a dead address. The controller waits for as long as for a
/// store, and then gives every seat to machines that answer.
#[test]
fn a_machine_whose_address_another_one_has_leaves_its_seats() {
    let gone = MachineId(1);
    let mut cell = cell(8);
    let mut sees = Sees::new(&cell, &[]);
    sees.asks(&cell);
    let old = |cell: &Cell| {
        let tasks = cell.bookings().flat_map(Booking::tasks);
        let moves = tasks.filter(|(role, on)| *on == gone && !matches!(role, Role::Controller(_)));
        let moves = moves.filter(|(role, _)| !["node", "matchmaker"].contains(&role.name()));
        moves.count()
    };
    let (before, window) = (old(&cell), Tunables::DEFAULT.replica_silence);
    assert_ne!(before, 0);
    let second = Duration::from_secs(1);
    for now in [second, window, window + second] {
        assert_eq!(old(&cell), before, "nothing moves before {now:?}");
        sees.now = now;
        // Each ask of the others brings a report that finds no task silent.
        for id in sees.view.clone().machines().keys() {
            let heard = if *id == gone {
                Heard::OtherCell
            } else {
                Heard::Report(Box::new(sees.report(&cell, *id)))
            };
            sees.view.hears(*id, heard, now);
        }
        while let Some(command) = sees.next(&cell) {
            assert_eq!(cell.apply(Seq(0), command), Ok(Done::Moved));
        }
    }
    assert_eq!(old(&cell), 0);
    for booking in cell.bookings() {
        assert!(seats(booking).iter().all(|on| !on.contains(&gone)));
    }
}

/// A machine with a task of many journals dies: each record is one write, and together they
/// move the same tasks as one large record.
#[test]
fn a_record_is_one_write() {
    let dies = |limits| {
        let mut cell = Cell::formed(&plan_with(7, limits));
        add_journals(&mut cell, 250);
        let sees = Sees::new(&cell, &[3]);
        (cell, sees)
    };
    let (mut cell, mut sees) = dies(WriteLimits::LEAST);
    sees.asks(&cell);
    is_one_write(&sees.next(&cell).expect("the tasks of 3 move"));
    let records = sees.replace_all(&mut cell);
    assert!(records > 1, "one write does not carry them all");
    let (mut whole, mut sees) = dies(WriteLimits::DEFAULT);
    sees.asks(&whole);
    assert_eq!(sees.replace_all(&mut whole), 1);
    assert!(cell.bookings().eq(whole.bookings()));
}
