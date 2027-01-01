//! The rules of the withdrawal: a node or a matchmaker whose seat another machine has
//! leaves the booking once it retired.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::time::Duration;

use paros_consensus::NodeId;
use paros_consensus::journal::{JournalId, Seq};
use paros_consensus::membership::MatchmakerId;
use paros_control::cell::health::{Heard, TaskHealth};
use paros_control::cell::{
    Booking, Cell, CellId, CellIds, Command, Description, Done, Entry, Load, MachineId, Manifest,
    Move, Open, Plan, Refusal, Report, Start, Task, TenantId, UniverseId, View, WriteLimits, lost,
    open, stops, work,
};
use paros_journal::config::Role;
use paros_replicated_state_machine::StateMachine;

const CELL: TenantId = TenantId(0xCE11);
const CONTROL: JournalId = JournalId(0xC0);

fn socket(n: u64) -> SocketAddr {
    SocketAddr::from(([10, 0, 1, u8::try_from(n).expect("small")], 4500))
}

fn plan() -> Plan {
    let ids = CellIds {
        universe: UniverseId(0x0A11),
        cell: CellId(0xCE),
        tenant: CELL,
        control: CONTROL,
        election: JournalId(0xE1),
    };
    let machines = (1..=7).map(|n| (MachineId(n), socket(n)));
    Plan::new(ids, machines, WriteLimits::DEFAULT).expect("a plan")
}

fn task(node: NodeId) -> Task {
    task_of(Role::Node(node))
}

fn task_of(role: Role) -> Task {
    Task {
        tenant: CELL,
        journal: CONTROL,
        role,
    }
}

/// The record that takes `node` out of the control journal.
fn takes_out(node: NodeId, on: MachineId) -> Command {
    takes_out_role(Role::Node(node), on)
}

/// The record that takes the node or the matchmaker `role` out of the control journal.
fn takes_out_role(role: Role, on: MachineId) -> Command {
    Command::Withdraw {
        tenant: CELL,
        journal: CONTROL,
        role,
        on,
    }
}

/// A machine of the control journal that has no node of it.
fn free(cell: &Cell) -> MachineId {
    let taken: BTreeSet<MachineId> = cell.control().nodes.all().map(|(_, on)| on).collect();
    let mut machines = cell.machines().iter().filter(|(_, one)| one.in_service);
    let free = machines.find(|(id, _)| !taken.contains(id));
    *free.expect("a free machine").0
}

/// The machine `to` takes the seat of the node of `gone` in the control journal.
fn moves(cell: &mut Cell, gone: MachineId, to: MachineId) -> NodeId {
    let new = NodeId(1000 + cell.control().version());
    let one = Move {
        tenant: CELL,
        journal: CONTROL,
        from: gone,
        places: BTreeMap::new(),
        node: Some((new, to)),
        matchmaker: None,
        controller: None,
    };
    assert_eq!(cell.apply(Seq(0), one.into()), Ok(Done::Moved));
    new
}

/// What the controller sees when the machine `on` reports `health` for `node`.
fn sees(cell: &Cell, on: MachineId, node: NodeId, health: TaskHealth) -> View {
    sees_role(cell, on, Role::Node(node), health)
}

/// [`sees`], for the node or the matchmaker `role`.
fn sees_role(cell: &Cell, on: MachineId, role: Role, health: TaskHealth) -> View {
    let mut view = View::new(cell);
    let report = Report {
        machine: on,
        runs: Duration::ZERO,
        position: None,
        tasks: BTreeMap::from([(task_of(role).name(), health)]),
        decided: BTreeMap::new(),
        holds: BTreeMap::new(),
        load: Load::default(),
    };
    view.hears(on, Heard::Report(Box::new(report)), Duration::ZERO);
    view
}

/// The manifest of `machine`, which formatted all its tasks of the plan.
fn started(machine: MachineId) -> Manifest {
    let mut manifest = Manifest::new(machine, socket(machine.0));
    manifest.take(plan()).expect("a new machine");
    for (task, work) in work(&manifest, None) {
        manifest.formatted(task.role, work.journal);
    }
    manifest
}

/// Applies `command`, which the controller builds, and checks that each reader of the
/// state takes the result.
fn withdraws(cell: &mut Cell, command: Command) {
    assert_eq!(
        Command::from_bytes(&command.to_bytes()),
        Some(command.clone())
    );
    let before = cell.control().version();
    assert_eq!(cell.apply(Seq(1), command), Ok(Done::Withdrawn));
    assert!(cell.control().version() > before, "the booking is newer");
    assert_eq!(Cell::restore(&cell.checkpoint()), Some(cell.clone()));
    let journal = cell.describe(cell.control());
    assert_eq!(Description::from_bytes(&journal.to_bytes()), Some(journal));
}

#[test]
fn only_a_node_that_retired_and_lost_its_seat_leaves() {
    let mut cell = Cell::formed(&plan());
    let (node, on) = cell.control().nodes.all().next().expect("a node");
    let next = |cell: &Cell, health| cell.withdraw(&sees(cell, on, node, health));
    assert_eq!(next(&cell, TaskHealth::Retired), None, "it has its seat");
    assert_eq!(
        cell.clone().apply(Seq(0), takes_out(node, on)),
        Err(Refusal::Stale)
    );
    let to = free(&cell);
    let new = moves(&mut cell, on, to);
    assert_eq!(cell.withdraw(&View::new(&cell)), None, "nobody said it");
    assert_eq!(next(&cell, TaskHealth::Runs), None);
    assert_eq!(next(&cell, TaskHealth::Lost), None);
    assert_eq!(next(&cell, TaskHealth::Retired), Some(takes_out(node, on)));
    let elsewhere = cell.clone().apply(Seq(1), takes_out(node, to));
    assert_eq!(elsewhere, Err(Refusal::Stale), "another machine");
    withdraws(&mut cell, takes_out(node, on));
    assert_eq!(next(&cell, TaskHealth::Retired), None, "one time");
    for (again, on) in [(node, on), (new, to), (NodeId(7777), on)] {
        let before = cell.clone();
        let refused = cell.apply(Seq(2), takes_out(again, on));
        assert_eq!((refused, &cell), (Err(Refusal::Stale), &before));
    }
}

#[test]
fn the_configuration_keeps_the_first_members_and_loses_the_others() {
    let mut cell = Cell::formed(&plan());
    let (first, on) = cell.control().nodes.all().next().expect("a node");
    let config = |cell: &Cell| cell.describe(cell.control()).config();
    let members = config(&cell).members;
    let to = free(&cell);
    let second = moves(&mut cell, on, to);
    assert_eq!(config(&cell).leaving(), [first].into());
    withdraws(&mut cell, takes_out(first, on));
    let now = config(&cell);
    assert_eq!(now.members, members);
    assert!(
        now.nodes.contains_key(&first),
        "the first configuration names it"
    );
    assert!(now.leaving().is_empty());
    let has = |booking: &Booking, id| booking.tasks().any(|(role, _)| role == Role::Node(id));
    assert!(!has(cell.control(), first) && has(cell.control(), second));

    // The machine is free: it can take a seat again. The second node then goes, and
    // nothing keeps its name.
    let third = moves(&mut cell, to, on);
    withdraws(&mut cell, takes_out(second, to));
    assert!(!config(&cell).nodes.contains_key(&second));
    assert!(has(cell.control(), third));
    assert_eq!(cell.control().withdrawals, 2);
}

#[test]
fn a_machine_stops_the_node_and_deletes_its_store() {
    let mut cell = Cell::formed(&plan());
    let (node, on) = cell.control().nodes.all().next().expect("a node");
    let task = task(node);
    let mut manifest = started(on);
    let to = free(&cell);
    moves(&mut cell, on, to);
    let goes = |manifest: &Manifest, cell: &Cell| {
        let (runs, lost) = (work(manifest, Some(cell)), lost(manifest, Some(cell)));
        assert_eq!(runs.contains_key(&task), !stops(&runs, &lost, &task, 1));
        (
            stops(&runs, &lost, &task, 1),
            manifest.withdrawn(Some(cell)),
        )
    };
    // It can still be a member.
    assert_eq!(goes(&manifest, &cell), (false, vec![]));
    let old = cell.clone();
    withdraws(&mut cell, takes_out(node, on));
    assert_eq!(goes(&manifest, &cell), (true, vec![task]));
    // An older state of the cell brings it back only while the disk does not know.
    assert_eq!(goes(&manifest, &old), (false, vec![]));
    for journal in manifest.news(&cell) {
        manifest.grew(journal.now);
    }
    assert_eq!(goes(&manifest, &old), (true, vec![task]));
    assert_eq!(
        manifest.withdrawn(None),
        [task],
        "also before it read the cell"
    );

    let entry = Entry::Left(task);
    assert_eq!(Entry::from_bytes(&entry.to_bytes()), Some(entry));
    assert!(manifest.left(&task) && !manifest.left(&task));
    assert_eq!(goes(&manifest, &cell), (true, vec![]));

    // The machine gets a new node of the journal.
    let new = moves(&mut cell, to, on);
    let new = Task {
        role: Role::Node(new),
        ..task
    };
    assert_eq!(work(&manifest, Some(&cell))[&new].start, Start::First);
}

/// A node that retired is open work of its machine until its store is deleted.
#[test]
fn a_machine_says_that_a_node_leaves() {
    let mut cell = Cell::formed(&plan());
    let (node, on) = cell.control().nodes.all().next().expect("a node");
    let mut manifest = started(on);
    let to = free(&cell);
    moves(&mut cell, on, to);
    let tasks = work(&manifest, Some(&cell)).into_keys();
    let mut tasks: BTreeMap<_, _> = tasks.map(|task| (task, TaskHealth::Runs)).collect();
    assert_eq!(open(&manifest, Some(&cell), &tasks), None);
    let leaves = Some(Open::Leaves(vec![task(node)]));
    tasks.insert(task(node), TaskHealth::Retired);
    assert_eq!(open(&manifest, Some(&cell), &tasks), leaves);
    withdraws(&mut cell, takes_out(node, on));
    assert_eq!(open(&manifest, Some(&cell), &tasks), leaves);
    tasks.remove(&task(node));
    assert_eq!(open(&manifest, Some(&cell), &tasks), leaves);
    assert!(manifest.left(&task(node)));
    assert_eq!(open(&manifest, Some(&cell), &tasks), None);
}

/// A machine that lost its disk answers for the node of the machine before it, until
/// the cell withdraws the node.
#[test]
fn a_machine_answers_for_a_lost_node_that_is_booked() {
    let mut cell = Cell::formed(&plan());
    let (node, on) = cell.control().nodes.all().next().expect("a node");
    let to = free(&cell);
    moves(&mut cell, on, to);
    let join = cell.join(MachineId(60), socket(on.0)).expect("a new id");
    assert!(cell.apply(Seq(0), join.expect("a record")).is_ok());
    let mut manifest = Manifest::new(MachineId(60), socket(on.0));
    manifest.take(plan()).expect("a new machine");
    let goes = |cell: &Cell| {
        let (runs, lost) = (work(&manifest, Some(cell)), lost(&manifest, Some(cell)));
        stops(&runs, &lost, &task(node), 1)
    };
    assert!(!goes(&cell));
    withdraws(&mut cell, takes_out(node, on));
    assert!(goes(&cell));
    assert_eq!(manifest.withdrawn(Some(&cell)), []);
}

/// A machine of the control journal that has no matchmaker of it.
fn free_of_matchmakers(cell: &Cell) -> MachineId {
    let taken: BTreeSet<MachineId> = cell.control().matchmakers.all().map(|(_, on)| on).collect();
    let mut machines = cell.machines().iter().filter(|(_, one)| one.in_service);
    let free = machines.find(|(id, _)| !taken.contains(id));
    *free.expect("a free machine").0
}

/// The machine `to` takes the seat of the matchmaker of `gone` in the control journal.
fn moves_matchmaker(cell: &mut Cell, gone: MachineId, to: MachineId) -> MatchmakerId {
    let new = MatchmakerId(1000 + cell.control().version());
    let one = Move {
        tenant: CELL,
        journal: CONTROL,
        from: gone,
        places: BTreeMap::new(),
        node: None,
        matchmaker: Some((new, to)),
        controller: None,
    };
    assert_eq!(cell.apply(Seq(0), one.into()), Ok(Done::Moved));
    new
}

#[test]
fn only_a_matchmaker_that_retired_and_lost_its_seat_leaves() {
    let mut cell = Cell::formed(&plan());
    let (id, on) = cell
        .control()
        .matchmakers
        .all()
        .next()
        .expect("a matchmaker");
    let role = Role::Matchmaker(id);
    let next = |cell: &Cell, health| cell.withdraw(&sees_role(cell, on, role, health));
    assert_eq!(next(&cell, TaskHealth::Retired), None, "it has its seat");
    let to = free_of_matchmakers(&cell);
    let new = moves_matchmaker(&mut cell, on, to);
    let config = |cell: &Cell| cell.describe(cell.control()).config();
    assert_eq!(config(&cell).matchmakers_leaving(), [id].into());
    assert_eq!(next(&cell, TaskHealth::Runs), None);
    assert_eq!(next(&cell, TaskHealth::Lost), None);
    assert_eq!(
        next(&cell, TaskHealth::Retired),
        Some(takes_out_role(role, on))
    );
    let elsewhere = cell.clone().apply(Seq(1), takes_out_role(role, to));
    assert_eq!(elsewhere, Err(Refusal::Stale), "another machine");
    let first = config(&cell).matchmakers;
    withdraws(&mut cell, takes_out_role(role, on));
    assert_eq!(next(&cell, TaskHealth::Retired), None, "one time");
    assert_eq!(
        config(&cell).matchmakers,
        first,
        "the first set names its address for ever"
    );
    let has = |booking: &Booking, id| booking.tasks().any(|(one, _)| one == Role::Matchmaker(id));
    assert!(!has(cell.control(), id) && has(cell.control(), new));
    let refused = cell
        .clone()
        .apply(Seq(2), takes_out_role(Role::Matchmaker(new), to));
    assert_eq!(refused, Err(Refusal::Stale), "the new one has its seat");
    let controller = cell
        .control()
        .controllers
        .iter()
        .next()
        .map(|(id, on)| (*id, *on));
    let (controller, at) = controller.expect("a controller");
    let refused = cell
        .clone()
        .apply(Seq(2), takes_out_role(Role::Controller(controller), at));
    assert_eq!(refused, Err(Refusal::Stale), "only a node or a matchmaker");
}

#[test]
fn a_machine_stops_the_matchmaker_and_deletes_its_store() {
    let mut cell = Cell::formed(&plan());
    let (id, on) = cell
        .control()
        .matchmakers
        .all()
        .next()
        .expect("a matchmaker");
    let task = task_of(Role::Matchmaker(id));
    let mut manifest = started(on);
    let to = free_of_matchmakers(&cell);
    moves_matchmaker(&mut cell, on, to);
    let goes = |manifest: &Manifest, cell: &Cell| {
        let (runs, lost) = (work(manifest, Some(cell)), lost(manifest, Some(cell)));
        (
            stops(&runs, &lost, &task, 1),
            manifest.withdrawn(Some(cell)),
        )
    };
    assert_eq!(
        goes(&manifest, &cell),
        (false, vec![]),
        "it can still serve"
    );
    withdraws(&mut cell, takes_out_role(task.role, on));
    assert_eq!(goes(&manifest, &cell), (true, vec![task]));
    assert!(manifest.left(&task));
    assert_eq!(goes(&manifest, &cell), (true, vec![]));
}

/// Records of a withdraw hold only a node or a matchmaker.
#[test]
fn the_bytes_of_a_withdraw_name_a_node_or_a_matchmaker() {
    for role in [Role::Node(NodeId(3)), Role::Matchmaker(MatchmakerId(4))] {
        let command = takes_out_role(role, MachineId(1));
        assert_eq!(Command::from_bytes(&command.to_bytes()), Some(command));
    }
    let replica = takes_out_role(Role::Replica(0), MachineId(1));
    assert_eq!(Command::from_bytes(&replica.to_bytes()), None);
}
