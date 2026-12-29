//! The rules of the placement for any shape, not only [`Shape::CELL`]. The
//! files of `tests/` hold the rules that need no other shape.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;

use paros_consensus::NodeId;
use paros_consensus::journal::{JournalId, Seq};
use paros_consensus::membership::QuorumSystem;
use paros_journal::config::{Address, Role};
use paros_replicated_state_machine::StateMachine;

use super::placement::{Fault, Wanted, place};
use super::team::Now;
use super::*;

const CELL: TenantId = TenantId(0xCE11);
const ACME: TenantId = TenantId(0xACE);
const ORDERS: JournalId = JournalId(7);

fn socket(n: u64) -> SocketAddr {
    SocketAddr::from(([10, 0, 1, u8::try_from(n).expect("small")], 4500))
}

/// A 2 x 2 grid with two batchers and two unbatchers.
fn grid() -> Shape {
    let shape = Shape::new(QuorumSystem::grid(2, 2));
    let shape = shape.with(IndexRole::Batcher, 2);
    shape.with(IndexRole::Unbatcher, 2)
}

/// Places a journal of `shape` on `machines` machines next to `booked`. The
/// machines of `silent` do not answer.
fn placed(shape: Shape, machines: u64, booked: &[Booking], silent: &[u64]) -> Option<Booking> {
    let ids = booked.iter().flat_map(Booking::ids);
    let next = ids.max().map_or(1, |last| last + 1);
    placed_from(next, shape, machines, booked, silent)
}

/// [`placed`], with task ids from `next`.
fn placed_from(
    next: u64,
    shape: Shape,
    machines: u64,
    booked: &[Booking],
    silent: &[u64],
) -> Option<Booking> {
    let wanted = Wanted {
        tenant: ACME,
        journal: JournalId(next),
        shape,
    };
    let machines = (1..=machines).map(|n| (MachineId(n), !silent.contains(&n)));
    place(wanted, machines, booked.iter(), &Now::default(), next)
}

/// The roles on each machine.
fn table(booking: &Booking) -> BTreeMap<u64, Vec<String>> {
    let mut table: BTreeMap<u64, Vec<String>> = BTreeMap::new();
    for (role, on) in booking.tasks() {
        let spare = match role {
            Role::Node(id) => booking.nodes.spares.contains_key(&id),
            Role::Matchmaker(id) => booking.matchmakers.spares.contains_key(&id),
            _ => false,
        };
        let text = match role {
            Role::Batcher(index) | Role::Unbatcher(index) => format!("{} {index}", role.name()),
            _ if spare => format!("spare {}", role.name()),
            _ => role.name().to_owned(),
        };
        table.entry(on.0).or_default().push(text);
    }
    table
}

fn rows(rows: &[(u64, &[&str])]) -> BTreeMap<u64, Vec<String>> {
    let row = |(on, roles): &(u64, &[&str])| {
        let roles = roles.iter().map(|role| (*role).to_owned());
        (*on, roles.collect())
    };
    rows.iter().map(row).collect()
}

#[test]
fn a_grid_on_five_machines_has_this_table() {
    let booking = placed(grid(), 5, &[], &[]).expect("five machines");
    let expected = rows(&[
        (1, &["node", "matchmaker", "controller", "unbatcher 0"]),
        (2, &["node", "matchmaker", "controller", "unbatcher 1"]),
        (3, &["node", "matchmaker", "controller"]),
        (4, &["node", "spare matchmaker", "batcher 0"]),
        (5, &["spare node", "spare matchmaker", "batcher 1"]),
    ]);
    assert_eq!(table(&booking), expected);
}

#[test]
fn a_grid_on_four_machines_has_no_spare_node() {
    let booking = placed(grid(), 4, &[], &[]).expect("four machines");
    let expected = rows(&[
        (1, &["node", "matchmaker", "controller", "batcher 1"]),
        (2, &["node", "matchmaker", "controller", "unbatcher 0"]),
        (3, &["node", "matchmaker", "controller", "unbatcher 1"]),
        (4, &["node", "spare matchmaker", "batcher 0"]),
    ]);
    assert_eq!(table(&booking), expected);
}

/// The replicas of the first journal go on the machines that are the last ones
/// of the team, each on its own.
#[test]
fn the_replicas_go_on_three_machines() {
    for (machines, on) in [(4, [4, 3, 2]), (5, [5, 4, 3]), (6, [6, 5, 4])] {
        let booking = placed(Shape::CELL, machines, &[], &[]).expect("enough machines");
        let replicas = booking.tasks().filter_map(|(role, on)| match role {
            Role::Replica(index) => Some((index, on.0)),
            _ => None,
        });
        let replicas: BTreeMap<usize, u64> = replicas.collect();
        assert_eq!(
            replicas.into_values().collect::<Vec<_>>(),
            on,
            "{machines} machines"
        );
    }
}

/// Machine 6 has no matchmaker, so it has one task with data and gets the first
/// task without data.
#[test]
fn a_grid_on_six_machines_fills_the_quiet_one() {
    let booking = placed(grid(), 6, &[], &[]).expect("six machines");
    let expected = rows(&[
        (1, &["node", "matchmaker", "controller"]),
        (2, &["node", "matchmaker", "controller"]),
        (3, &["node", "matchmaker", "batcher 0"]),
        (4, &["node", "spare matchmaker", "batcher 1"]),
        (5, &["spare node", "spare matchmaker", "unbatcher 0"]),
        (6, &["spare node", "controller", "unbatcher 1"]),
    ]);
    assert_eq!(table(&booking), expected);
}

#[test]
fn a_grid_needs_a_machine_that_answers_for_each_member() {
    assert_eq!(placed(grid(), 3, &[], &[]), None);
    assert_eq!(placed(grid(), 5, &[], &[1, 2]), None);
    // The silent machine is the spare, and no task without data goes there.
    let booking = placed(grid(), 5, &[], &[2]).expect("four machines answer");
    let on_it = &table(&booking)[&2];
    assert_eq!(on_it, &["spare node", "spare matchmaker"]);
}

/// The rules of the placement, on a cell with many journals.
#[test]
fn every_journal_of_a_grid_keeps_the_rules_of_the_placement() {
    let mut most_tasks = grid();
    for role in IndexRole::ALL {
        most_tasks = most_tasks.with(role, 4);
    }
    let shapes = [grid(), most_tasks, Shape::CELL];
    for machines in [4, 5, 6, 9, 12] {
        let mut booked: Vec<Booking> = Vec::new();
        for n in 0..45 {
            let shape = shapes[n % shapes.len()];
            let new = placed(shape, machines, &booked, &[]).expect("enough machines");
            assert_eq!(new.check_birth(|_| true), Ok(()));
            let nodes: BTreeSet<MachineId> = new.nodes.all().map(|(_, on)| on).collect();
            let spares = Shape::SPARES.min(usize::try_from(machines).unwrap() - shape.members());
            assert_eq!(nodes.len(), shape.members() + spares);
            assert!(new.tasks().all(|(_, on)| nodes.contains(&on)), "one team");
            let members: Vec<MachineId> = new.nodes.members.values().copied().collect();
            // The members with no matchmaker are the ones that carry the most.
            let carried = |on: &MachineId| {
                let seats = booked.iter().flat_map(|one| {
                    let nodes = one.nodes.members.values();
                    nodes.chain(one.matchmakers.members.values())
                });
                seats.filter(|seat| *seat == on).count()
            };
            let with: Vec<&MachineId> = new.matchmakers.members.values().collect();
            let (with, without): (Vec<&MachineId>, Vec<&MachineId>) =
                members.iter().partition(|on| with.contains(on));
            assert_eq!(with.len(), Shape::MATCHMAKERS, "each on a member");
            let most = with.iter().map(|on| carried(on)).max();
            assert!(without.iter().all(|on| Some(carried(on)) >= most));
            let spares = new.matchmakers.spares.values();
            let others = without.into_iter().chain(new.nodes.spares.values());
            assert!(spares.eq(others.take(Shape::SPARES)));
            booked.push(new);
        }
        // The journals of one size share few teams.
        let of_grid = booked.iter().filter(|one| one.shape.members() == 4);
        let teams: BTreeSet<BTreeSet<MachineId>> = of_grid
            .map(|one| one.nodes.members.values().copied().collect())
            .collect();
        let wanted = team::TEAMS_PER_MACHINE * usize::try_from(machines).unwrap();
        assert!(teams.len() <= wanted.div_ceil(4), "{} teams", teams.len());
    }
}

/// The groups of members of `booked`.
fn groups(booked: &[Booking]) -> Vec<BTreeSet<MachineId>> {
    let members = booked.iter().map(|one| one.nodes.members.values());
    let groups: BTreeSet<_> = members.map(|on| on.copied().collect()).collect();
    groups.into_iter().collect()
}

/// The pairs of groups that share two machines or more.
fn overlaps(groups: &[BTreeSet<MachineId>]) -> usize {
    let after = |(at, one)| groups[at + 1..].iter().map(move |other| (one, other));
    let pairs = groups.iter().enumerate().flat_map(after);
    let shared = pairs.map(|(one, other): (&BTreeSet<_>, _)| one.intersection(other).count());
    shared.filter(|shared| *shared > 1).count()
}

/// Three members, and a grid of four.
fn sizes() -> [Shape; 2] {
    [Shape::new(QuorumSystem::Majority), grid()]
}

/// A team of four has six pairs of machines, and one of three has three. So a
/// grid needs more machines before two teams never share a pair.
#[test]
fn two_teams_share_one_machine_at_most() {
    for (shape, enough) in sizes().into_iter().zip([14, 26]) {
        for machines in enough..=40 {
            let mut booked: Vec<Booking> = Vec::new();
            for _ in 0..70 {
                booked.push(placed(shape, machines, &booked, &[]).expect("enough machines"));
            }
            let groups = groups(&booked);
            let wanted = team::TEAMS_PER_MACHINE * usize::try_from(machines).unwrap();
            assert_eq!(groups.len(), wanted.div_ceil(shape.members()).min(70));
            assert_eq!(overlaps(&groups), 0, "{shape:?} on {machines}");
        }
    }
}

#[test]
fn silent_machines_add_few_overlaps() {
    for (shape, machines) in sizes().into_iter().zip([30, 40]) {
        let mut booked: Vec<Booking> = Vec::new();
        for _ in 0..100 {
            booked.push(placed(shape, machines, &booked, &[]).expect("enough machines"));
        }
        let steady = groups(&booked).len();
        for silent in 1..=machines {
            for _ in 0..10 {
                let new = placed(shape, machines, &booked, &[silent]).expect("enough answer");
                assert!(new.tasks().all(|(_, on)| on != MachineId(silent)));
                booked.push(new);
            }
        }
        let groups = groups(&booked);
        assert!(groups.len() <= steady + 15, "{} groups", groups.len());
        assert_eq!(overlaps(&groups), 0, "{shape:?}");
    }
}

#[test]
fn a_shape_survives_one_lost_machine() {
    let with = |quorum, batchers| Shape::new(quorum).with(IndexRole::Batcher, batchers);
    let (two, three) = (QuorumSystem::grid(2, 2), QuorumSystem::grid(3, 3));
    for (shape, tolerates) in [(Shape::CELL, 1), (grid(), 1), (with(three, 2), 1)] {
        assert!(shape.valid(), "{shape:?}");
        assert_eq!(shape.tolerates(), tolerates);
    }
    for shape in [
        with(two, 1),
        with(two, 5),
        with(QuorumSystem::Majority, 4),
        Shape::new(QuorumSystem::grid(1, 4)),
        Shape::new(QuorumSystem::grid(4, 1)),
        Shape::new(QuorumSystem::grid(0, 0)),
        Shape::new(QuorumSystem::grid(usize::MAX, usize::MAX)),
    ] {
        assert!(!shape.valid(), "{shape:?}");
    }
}

/// `check` of the booking of a grid that `change` spoils.
fn spoiled(change: impl FnOnce(&mut Booking)) -> Result<(), Fault> {
    let mut booking = placed(grid(), 5, &[], &[]).expect("five machines");
    change(&mut booking);
    booking.check(|_| true)
}

#[test]
fn a_booking_that_does_not_fit_its_shape_is_refused() {
    let batcher = |index| IndexSeat {
        role: IndexRole::Batcher,
        index,
    };
    assert_eq!(spoiled(|_| ()), Ok(()));
    let two_nodes_on_one_machine = spoiled(|booking| {
        let member = *booking.nodes.members.values().next().unwrap();
        *booking.nodes.spares.values_mut().next().unwrap() = member;
    });
    assert_eq!(two_nodes_on_one_machine, Err(Fault::SharedMachine));
    let two_batchers_on_one_machine = spoiled(|booking| {
        let on = booking.places[&batcher(0)].clone();
        booking.places.insert(batcher(1), on);
    });
    assert_eq!(two_batchers_on_one_machine, Err(Fault::SharedMachine));
    let changes: [fn(&mut Booking); 5] = [
        |booking| booking.shape = Shape::CELL,
        |booking| booking.shape = booking.shape.with(IndexRole::Batcher, 3),
        |booking| booking.shape.quorum = QuorumSystem::grid(1, 4),
        |booking| {
            booking.nodes.members.pop_first();
        },
        |booking| {
            booking.places.pop_last();
        },
    ];
    for change in changes {
        assert_eq!(spoiled(change), Err(Fault::WrongCount));
    }
    let no_machine = spoiled(|booking| {
        booking.places.insert(batcher(0), Vec::new());
    });
    assert_eq!(no_machine, Err(Fault::WrongCount));
    // A birth has one machine for each task with an index.
    let mut booking = placed(grid(), 5, &[], &[]).expect("five machines");
    booking
        .places
        .get_mut(&batcher(0))
        .unwrap()
        .push(MachineId(1));
    assert_eq!(booking.check(|_| true), Ok(()));
    assert_eq!(booking.check_birth(|_| true), Err(Fault::WrongCount));
}

/// A cell of five machines with the journal `orders` of a grid, placed as in
/// [`a_grid_on_five_machines_has_this_table`].
fn cell() -> Cell {
    cell_of(grid())
}

fn plan() -> Plan {
    let ids = CellIds {
        universe: UniverseId(0x0A11),
        cell: CellId(0xCE),
        tenant: CELL,
        control: JournalId(0xC0),
        election: JournalId(0xE1),
    };
    let machines = (1..=5).map(|n| (MachineId(n), socket(n)));
    Plan::new(ids, machines, WriteLimits::DEFAULT).expect("a plan")
}

/// [`cell`], with `orders` of `shape`.
fn cell_of(shape: Shape) -> Cell {
    let mut cell = Cell::formed(&plan());
    let tenant = Command::CreateTenant {
        name: TenantName::new("acme").expect("a name"),
        request: RequestId(1),
        tenant: ACME,
    };
    assert!(cell.apply(Seq(0), tenant).is_ok());
    let mut booking = placed_from(100, shape, 5, &[], &[]).expect("five machines");
    booking.journal = ORDERS;
    let create = Command::Create {
        namespace: NamespaceName::default(),
        name: JournalName::new("orders").expect("a name"),
        request: RequestId(1),
        booking,
    };
    assert_eq!(
        Command::from_bytes(&create.to_bytes()),
        Some(create.clone())
    );
    assert!(cell.apply(Seq(1), create).is_ok());
    cell
}

fn orders(cell: &Cell) -> &Booking {
    let found = cell.bookings().find(|one| one.journal == ORDERS);
    found.expect("the journal")
}

/// The machine at the address of `n` comes back as `new`.
fn replace(cell: &mut Cell, n: u64, new: u64) {
    let register = cell.join(MachineId(new), socket(n)).expect("a new id");
    let done = cell.apply(Seq(2), register.expect("a record"));
    assert_eq!(done, Ok(Done::Registered));
}

/// The addresses of the tasks of `orders` that have an index.
fn index_addresses(cell: &Cell) -> [Vec<Address>; 2] {
    let config = cell.describe(orders(cell)).config();
    [config.batchers, config.unbatchers]
}

fn missing(cell: &Cell) -> Missing {
    let missing = cell.missing().into_iter();
    let mut missing = missing.filter(|one| one.journal == ORDERS);
    missing.next().expect("the journal misses a seat")
}

#[test]
fn a_new_machine_takes_the_index_of_the_lost_one() {
    let mut cell = cell();
    let before = index_addresses(&cell);
    let batcher = IndexSeat {
        role: IndexRole::Batcher,
        index: 1,
    };
    // Two losses at the address of batcher 1, the second one before the seats
    // of the first one land.
    for new in [50, 51] {
        replace(&mut cell, 5, new);
        let missing = missing(&cell);
        assert_eq!(missing.on, MachineId(new));
        assert!(missing.node && missing.matchmaker && !missing.controller);
        assert_eq!(missing.places, BTreeSet::from([batcher]));
    }
    let seat = cell.seat(&missing(&cell));
    assert_eq!(Command::from_bytes(&seat.to_bytes()), Some(seat.clone()));
    assert_eq!(cell.apply(Seq(3), seat.clone()), Ok(Done::Seated));
    assert_eq!(
        orders(&cell).places[&batcher],
        [MachineId(5), MachineId(51)]
    );
    assert!(cell.missing().iter().all(|one| one.journal != ORDERS));
    // The address of the task is the same one, so no configuration changes.
    assert_eq!(index_addresses(&cell), before);
    let after = cell.clone();
    assert_eq!(cell.apply(Seq(4), seat), Err(Refusal::Seated));
    assert_eq!(cell, after);
    assert_eq!(Cell::restore(&cell.checkpoint()), Some(cell.clone()));

    // The new machine starts the task, and its manifest keeps it.
    let machine = MachineId(51);
    let new = Entry::New {
        machine,
        socket: socket(5),
    };
    let mut entries = vec![new, Entry::Plan(Box::new(plan()))];
    let mut manifest = Manifest::replay(entries.clone()).expect("a machine that joined");
    let started = work(&manifest, Some(&cell));
    let task = Task {
        tenant: ACME,
        journal: ORDERS,
        role: Role::Batcher(1),
    };
    assert_eq!(started[&task].start, Start::First);
    let inherited = |work: &Work| work.start == Start::Inherited;
    assert!(started.values().any(inherited));
    for (task, work) in started {
        if work.start == Start::Inherited {
            // The manifest takes no task that is booked on another machine.
            let wrong = Entry::Formatted {
                role: task.role,
                journal: work.journal,
            };
            let entries = entries.iter().cloned().chain([wrong]);
            assert_eq!(Manifest::replay(entries), None);
            continue;
        }
        let (role, journal) = (task.role, work.journal);
        let entry = Entry::Formatted {
            role,
            journal: journal.clone(),
        };
        assert_eq!(Entry::from_bytes(&entry.to_bytes()), Some(entry.clone()));
        entries.push(entry);
        manifest.formatted(role, journal);
    }
    assert_eq!(Manifest::replay(entries), Some(manifest));
}

#[test]
fn a_manifest_entry_of_each_role_reads_back() {
    let cell = cell();
    let journal = cell.describe(orders(&cell));
    let mut read = BTreeSet::new();
    for (role, _) in orders(&cell).tasks() {
        let journal = journal.clone();
        let entry = Entry::Formatted { role, journal };
        assert_eq!(Entry::from_bytes(&entry.to_bytes()), Some(entry));
        read.insert(role.name());
    }
    assert_eq!(read.len(), 5);
}

#[test]
fn a_task_with_an_index_leaves_its_address() {
    let cell = cell();
    let sockets: BTreeMap<_, _> = (1..=5).map(|n| (MachineId(n), socket(n))).collect();
    // Machine 1 has none of the two roles that it gets.
    for (role, booking) in [
        (IndexRole::Replica, cell.control()),
        (IndexRole::Batcher, orders(&cell)),
    ] {
        let mut booking = booking.clone();
        let on = booking.places.get_mut(&IndexSeat { role, index: 0 });
        on.expect("a place").push(MachineId(1));
        assert_eq!(booking.check(|_| true), Ok(()));
        // Only a replica left a store on the machine before.
        let formers = usize::from(role == IndexRole::Replica);
        assert_eq!(booking.formers().count(), formers, "{role:?}");
        let described = Description::new(booking, sockets.clone(), WriteLimits::DEFAULT);
        assert!(described.is_some(), "{role:?}");
    }
}

#[test]
fn only_a_missed_index_is_given() {
    let mut cell = cell();
    replace(&mut cell, 5, 50);
    let seat = |role, index| IndexSeat { role, index };
    let give = |places: &[IndexSeat], node| Command::Seat {
        tenant: ACME,
        journal: ORDERS,
        on: MachineId(50),
        node,
        matchmaker: None,
        controller: None,
        places: places.iter().copied().collect(),
    };
    let mine = seat(IndexRole::Batcher, 1);
    let before = cell.clone();
    // Another index of the role, another role, and an index that the journal
    // does not have. One of them spoils the record.
    for bad in [
        seat(IndexRole::Batcher, 0),
        seat(IndexRole::Unbatcher, 1),
        seat(IndexRole::Batcher, 2),
    ] {
        for places in [&[bad][..], &[mine, bad]] {
            let given = cell.apply(Seq(3), give(places, None));
            assert_eq!(given, Err(Refusal::Seated));
        }
    }
    assert_eq!(cell, before);
    // Each role is judged alone: the index first, then the node.
    assert!(cell.apply(Seq(3), give(&[mine], None)).is_ok());
    assert!(missing(&cell).places.is_empty() && missing(&cell).node);
    assert!(cell.apply(Seq(4), give(&[], Some(NodeId(1000)))).is_ok());
}

/// A journal that misses one seat only, whichever it is, is not whole.
#[test]
fn each_seat_alone_is_missed() {
    let kinds: [fn(&mut Missing); 4] = [
        |one| one.node = false,
        |one| one.matchmaker = false,
        |one| one.controller = false,
        |one| one.places.clear(),
    ];
    let mut reached = [false; 4];
    for (n, kind) in (1..=5).flat_map(|n| (0..kinds.len()).map(move |kind| (n, kind))) {
        let mut cell = cell();
        replace(&mut cell, n, 50);
        let all = missing(&cell);
        let mut given = all.clone();
        kinds[kind](&mut given);
        if given == all {
            continue;
        }
        reached[kind] = true;
        if given.any() {
            assert_eq!(cell.apply(Seq(3), cell.seat(&given)), Ok(Done::Seated));
        }
        let mut left = missing(&cell);
        assert!(left.any());
        kinds[kind](&mut left);
        assert!(!left.any(), "{left:?}");
    }
    assert_eq!(reached, [true; 4]);
}

#[test]
fn each_index_role_has_its_own_count() {
    let shape = Shape::new(QuorumSystem::grid(2, 2)).with(IndexRole::Batcher, 2);
    let counts: Vec<_> = shape.counts().collect();
    assert_eq!(counts, [(IndexRole::Batcher, 2)]);

    let cell = cell_of(shape.with(IndexRole::Unbatcher, 3));
    assert_eq!(Cell::restore(&cell.checkpoint()), Some(cell.clone()));
    let names = index_addresses(&cell).map(|addresses| {
        let name = |one: Address| one.0.rsplit('/').next().map(str::to_owned);
        addresses.into_iter().filter_map(name).collect::<Vec<_>>()
    });
    let task = |role| Task {
        tenant: ACME,
        journal: ORDERS,
        role,
    };
    let batchers = [0, 1].map(|index| task(Role::Batcher(index)).name());
    let unbatchers = [0, 1, 2].map(|index| task(Role::Unbatcher(index)).name());
    assert_eq!(names, [batchers.to_vec(), unbatchers.to_vec()]);
}

#[test]
fn a_place_on_a_machine_that_the_cell_lacks_is_no_state() {
    let mut good = cell();
    replace(&mut good, 5, 50);
    let first = good.missing().swap_remove(0);
    assert_eq!(first.journal, good.control().journal);
    assert!(good.apply(Seq(3), good.seat(&first)).is_ok());
    let restored = |cell: &Cell| Cell::restore(&cell.checkpoint());
    assert_eq!(restored(&good), Some(good.clone()));
    // The bytes of replica 0 on machine 50: machine 1 has no replica, so it can
    // take the place.
    let place = |on: u64| [&[1][..], &0_u32.to_le_bytes(), &on.to_le_bytes()].concat();
    let mut bytes = good.checkpoint();
    let at = bytes.windows(13).position(|window| window == place(50));
    let at = at.expect("the place");
    bytes[at..at + 13].copy_from_slice(&place(1));
    assert!(Cell::restore(&bytes).is_some());
    // The machine that has the place, and the one before it.
    for on in [50, 5] {
        let mut bytes = good.checkpoint();
        let at = bytes.windows(13).position(|window| window == place(on));
        let at = at.expect("the place");
        bytes[at..at + 13].copy_from_slice(&place(77));
        assert_eq!(Cell::restore(&bytes), None, "{on}");
    }
    // Two indexes at one address: batcher 0 on the replacement of machine 5,
    // and batcher 1 on machine 5 only.
    let mut fresh = cell();
    replace(&mut fresh, 5, 50);
    let mut bytes = fresh.checkpoint();
    let place = |on: u64| [&[3][..], &0_u32.to_le_bytes(), &on.to_le_bytes()].concat();
    let at = bytes.windows(13).position(|window| window == place(4));
    let at = at.expect("the place");
    bytes[at..at + 13].copy_from_slice(&place(50));
    assert_eq!(Cell::restore(&bytes), None);
}

#[test]
fn damaged_bytes_of_a_grid_give_no_panic() {
    let cell = cell();
    let description = cell.describe(orders(&cell));
    let bytes = description.to_bytes();
    assert_eq!(Description::from_bytes(&bytes), Some(description));
    for at in 0..bytes.len() {
        assert_eq!(Description::from_bytes(&bytes[..at]), None, "cut at {at}");
        for flip in [0x01, 0x02, 0x80, 0xFF] {
            let mut damaged = bytes.clone();
            damaged[at] ^= flip;
            let _ = Description::from_bytes(&damaged).map(|one| one.config());
        }
    }
    let bytes = cell.checkpoint();
    for at in 0..bytes.len() {
        assert_eq!(Cell::restore(&bytes[..at]), None, "cut at {at}");
    }
}

#[test]
fn a_shape_has_one_form_in_bytes() {
    let cell = cell();
    let bytes = cell.describe(orders(&cell)).to_bytes();
    // The grid 2 x 2, then two roles: 2 batchers and 2 unbatchers.
    let good = [
        1, 2, 0, 0, 0, 2, 0, 0, 0, 2, 0, 0, 0, 3, 2, 0, 0, 0, 4, 2, 0, 0, 0,
    ];
    let at = bytes.windows(good.len()).position(|window| window == good);
    let at = at.expect("the shape");
    let with = |changes: &[(usize, u8)]| {
        let mut bytes = bytes.clone();
        for (offset, value) in changes {
            bytes[at + offset] = *value;
        }
        Description::from_bytes(&bytes)
    };
    assert!(with(&[]).is_some());
    // An unknown quorum system, an unknown role, a role there two times, roles
    // out of order, and a role with no task.
    let bad: [&[(usize, u8)]; 5] = [
        &[(0, 2)],
        &[(13, 1)],
        &[(18, 3)],
        &[(13, 4), (18, 3)],
        &[(14, 0)],
    ];
    for changes in bad {
        assert_eq!(with(changes), None, "{changes:?}");
    }
}

#[test]
fn a_journal_runs_with_the_limits_of_its_cell() {
    let limits = WriteLimits {
        records: 3,
        bytes: 20_000,
    };
    let sockets = (1..=5).map(|n| (MachineId(n), socket(n))).collect();
    let booking = placed(grid(), 5, &[], &[]).expect("five machines");
    let described = Description::new(booking, sockets, limits).expect("a description");
    let tunables = described.config().tunables;
    assert_eq!((tunables.write_records, tunables.write_bytes), (3, 20_000));
}
