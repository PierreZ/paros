//! The rules of a cell, one test for each.

use std::collections::BTreeSet;
use std::net::SocketAddr;

use paros_consensus::NodeId;
use paros_consensus::journal::{JournalId, Seq};
use paros_control::cell::placement::Fault;
use paros_control::cell::plan::PlanError;
use paros_control::cell::team::TEAMS_PER_MACHINE;
use paros_control::cell::{
    Booking, Cell, Command, Creation, Description, Done, JournalName, MachineId, Manifest, Plan,
    Refusal, RequestId, Service, Start, Task, WriteLimits, work,
};
use paros_journal::config::Role;
use paros_replicated_state_machine::StateMachine;

fn socket(n: u8) -> SocketAddr {
    SocketAddr::from(([10, 0, 1, n], 4500))
}

fn plan(machines: u8) -> Plan {
    let first = (1..=machines).map(|n| (MachineId(u64::from(n)), socket(n)));
    Plan::new(first, WriteLimits::DEFAULT).expect("a plan")
}

fn name(text: &str) -> JournalName {
    JournalName::new(text).expect("a name")
}

/// Folds `command` at a position that no rule reads, except a renewal.
fn apply(cell: &mut Cell, command: Command) -> Result<Done, Refusal> {
    cell.apply(Seq(0), command)
}

/// The command that creates `text`, as the controller writes it.
fn creation(cell: &Cell, text: &str, request: u128) -> Command {
    match cell.create(&name(text), RequestId(request)) {
        Ok(Creation::Write(command)) => command,
        other => panic!("not a new journal: {other:?}"),
    }
}

fn create(cell: &mut Cell, text: &str) -> JournalId {
    let command = creation(cell, text, 1);
    match apply(cell, command) {
        Ok(Done::Created(id)) => id,
        other => panic!("not created: {other:?}"),
    }
}

fn register(cell: &mut Cell, machine: u64, n: u8) -> Result<Done, Refusal> {
    let command = Command::Register {
        machine: MachineId(machine),
        socket: socket(n),
    };
    apply(cell, command)
}

/// `create` with a booking that `change` spoils: the fold must refuse it
/// and stay as it was.
fn refused_booking(change: impl FnOnce(&mut Booking)) -> Fault {
    let mut cell = Cell::formed(&plan(5));
    let mut command = creation(&cell, "orders", 1);
    let Command::Create { booking, .. } = &mut command else {
        panic!("a creation");
    };
    change(booking);
    let before = cell.clone();
    let outcome = apply(&mut cell, command);
    assert_eq!(cell, before, "a refused command changes nothing");
    match outcome {
        Err(Refusal::BadBooking(fault)) => fault,
        other => panic!("not refused: {other:?}"),
    }
}

#[test]
fn a_name_is_short_ascii() {
    for good in ["a", "orders", "Orders-2.eu_west", &"x".repeat(64)] {
        assert_eq!(name(good).as_str(), good);
    }
    for bad in ["", "a b", "a/b", "é", "a\n", &"x".repeat(65)] {
        assert_eq!(JournalName::new(bad), None, "{bad:?}");
    }
}

#[test]
fn a_plan_names_three_different_machines() {
    let of = |machines: &[(u64, u8)]| {
        let machines = machines.iter().map(|(id, n)| (MachineId(*id), socket(*n)));
        Plan::new(machines, WriteLimits::DEFAULT)
    };
    assert!(of(&[(1, 1), (2, 2), (3, 3)]).is_ok());
    assert_eq!(of(&[(1, 1), (2, 2)]), Err(PlanError::TooFewMachines));
    assert_eq!(of(&[(1, 1), (2, 2), (2, 3)]), Err(PlanError::Repeated));
    assert_eq!(of(&[(1, 1), (2, 2), (3, 2)]), Err(PlanError::Repeated));
    let most = WriteLimits::MOST;
    for (records, bytes) in [(0, 1), (1, 0), (most.records + 1, 1), (1, most.bytes + 1)] {
        let limits = WriteLimits { records, bytes };
        let machines = (1..=3).map(|n| (MachineId(u64::from(n)), socket(n)));
        assert_eq!(Plan::new(machines, limits), Err(PlanError::WriteLimits));
    }
}

#[test]
fn a_creation_is_safe_to_repeat() {
    let mut cell = Cell::formed(&plan(5));
    let first = creation(&cell, "orders", 1);
    let Ok(Done::Created(id)) = apply(&mut cell, first.clone()) else {
        panic!("a new name");
    };
    let after = cell.clone();
    // The same record two times in the journal, then the same request at
    // the controller.
    assert_eq!(apply(&mut cell, first), Ok(Done::Created(id)));
    let again = cell.create(&name("orders"), RequestId(1));
    assert_eq!(again, Ok(Creation::Done(id)));
    assert_eq!(cell, after);
}

#[test]
fn another_request_never_gets_the_name() {
    let mut cell = Cell::formed(&plan(5));
    let (mine, theirs) = (creation(&cell, "orders", 1), creation(&cell, "orders", 2));
    assert!(apply(&mut cell, mine).is_ok());
    // The controller refuses it, and so does the fold for a record that
    // was placed before.
    let asked = cell.create(&name("orders"), RequestId(2));
    assert_eq!(asked, Err(Refusal::NameTaken));
    assert_eq!(apply(&mut cell, theirs), Err(Refusal::NameTaken));
}

#[test]
fn an_id_is_used_once_in_the_life_of_the_cell() {
    let mut cell = Cell::formed(&plan(5));
    // Two creations placed from the same state name the same ids: only
    // one of them lands.
    let late = creation(&cell, "late", 1);
    create(&mut cell, "orders");
    let refused = apply(&mut cell, late);
    assert_eq!(refused, Err(Refusal::BadBooking(Fault::UsedId)));

    for n in 0..20 {
        create(&mut cell, &format!("journal-{n}"));
    }
    let mut seen = BTreeSet::new();
    for booking in cell.bookings() {
        assert!(seen.insert(booking.journal.0), "a journal id is new");
        for (role, _) in booking.tasks() {
            let id = match role {
                Role::Node(id) | Role::Controller(id) => id.0,
                Role::Matchmaker(id) => id.0,
                Role::Batcher(_) | Role::Unbatcher(_) => panic!("not booked"),
            };
            assert!(seen.insert(id), "a task id is new");
        }
    }
    assert!(!seen.contains(&0), "zero is no id");
}

#[test]
fn a_booking_that_does_not_fit_is_refused() {
    let shared = refused_booking(|booking| {
        let machine = *booking.nodes.members.values().next().expect("a member");
        for on in booking.nodes.spares.values_mut() {
            *on = machine;
        }
    });
    assert_eq!(shared, Fault::SharedMachine);
    let unknown = refused_booking(|booking| {
        let on = booking.controllers.values_mut().next();
        *on.expect("a controller") = MachineId(99);
    });
    assert_eq!(unknown, Fault::NotInService(MachineId(99)));
    let few = refused_booking(|booking| {
        booking.nodes.members.pop_first();
    });
    assert_eq!(few, Fault::WrongCount);
    let last = refused_booking(|booking| {
        let (_, on) = booking.controllers.pop_first().expect("a controller");
        booking.controllers.insert(NodeId(u64::MAX), on);
    });
    assert_eq!(last, Fault::UsedId, "no id is left after this one");
}

#[test]
fn a_journal_gets_three_members_and_the_spares_that_exist() {
    for (machines, spares) in [(3, 0), (4, 1), (5, 2), (9, 2)] {
        let mut cell = Cell::formed(&plan(machines));
        create(&mut cell, "orders");
        for booking in cell.bookings() {
            assert_eq!(booking.nodes.members.len(), 3);
            assert_eq!(booking.nodes.spares.len(), spares);
            assert_eq!(booking.matchmakers.members.len(), 3);
            assert_eq!(booking.matchmakers.spares.len(), spares);
            assert_eq!(booking.controllers.len(), 3);
        }
    }
}

/// The members of a journal, and its spares in their order.
type Machines = (BTreeSet<MachineId>, Vec<MachineId>);

/// The machines of each journal.
fn teams(cell: &Cell) -> Vec<Machines> {
    let of = |booking: &Booking| {
        let members = booking.nodes.members.values().copied().collect();
        (members, booking.nodes.spares.values().copied().collect())
    };
    cell.bookings().map(of).collect()
}

/// Creates `count` journals whose names start with `prefix`.
fn create_many(cell: &mut Cell, prefix: &str, count: usize) {
    for n in 0..count {
        create(cell, &format!("{prefix}-{n}"));
    }
}

#[test]
fn a_journal_has_one_copyset() {
    let mut cell = Cell::formed(&plan(12));
    create_many(&mut cell, "journal", 40);
    for booking in cell.bookings() {
        let (nodes, matchmakers) = (&booking.nodes, &booking.matchmakers);
        assert!(nodes.members.values().eq(matchmakers.members.values()));
        assert!(nodes.spares.values().eq(matchmakers.spares.values()));
        let team: BTreeSet<MachineId> = nodes.all().map(|(_, on)| on).collect();
        assert!(booking.controllers.values().all(|on| team.contains(on)));
    }
}

#[test]
fn many_journals_share_few_teams() {
    for machines in [6, 9, 20, 30] {
        let mut cell = Cell::formed(&plan(machines));
        create_many(&mut cell, "journal", 200);
        let all = teams(&cell);
        let distinct: BTreeSet<&Machines> = all.iter().collect();
        let wanted = (TEAMS_PER_MACHINE * usize::from(machines)).div_ceil(3);
        assert_eq!(distinct.len(), wanted, "{machines} machines");
        // The journals of a team have the same spares too.
        let members: BTreeSet<&BTreeSet<MachineId>> = all.iter().map(|(on, _)| on).collect();
        assert_eq!(members.len(), wanted);
        // The scatter width of the paper.
        for id in cell.machines().keys() {
            let with = members.iter().filter(|team| team.contains(id));
            let near: BTreeSet<&MachineId> = with.copied().flatten().collect();
            assert!(near.len() - 1 <= (TEAMS_PER_MACHINE + 1) * 2);
        }
    }
}

#[test]
fn two_teams_share_one_machine_at_most() {
    let mut cell = Cell::formed(&plan(30));
    create_many(&mut cell, "journal", 60);
    let members: BTreeSet<BTreeSet<MachineId>> = teams(&cell).into_iter().map(|t| t.0).collect();
    let members: Vec<_> = members.into_iter().collect();
    for (at, one) in members.iter().enumerate() {
        for other in &members[at + 1..] {
            assert!(one.intersection(other).count() <= 1, "{one:?} {other:?}");
        }
    }
}

#[test]
fn teams_spread_the_journals_over_the_machines() {
    for machines in [3, 5, 6, 12, 20] {
        let mut cell = Cell::formed(&plan(machines));
        create_many(&mut cell, "journal", 199);
        let all = teams(&cell);
        let carried = |id| all.iter().filter(|(on, _)| on.contains(id)).count();
        let counts: Vec<usize> = cell.machines().keys().map(carried).collect();
        let mean = 200 * 3 / usize::from(machines);
        for count in &counts {
            assert!(count.abs_diff(mean) <= mean / 4 + 1, "{counts:?}");
        }
    }
}

#[test]
fn a_new_machine_gets_journals() {
    let mut cell = Cell::formed(&plan(3));
    create_many(&mut cell, "before", 20);
    for n in 4..=8 {
        assert!(register(&mut cell, u64::from(n), n).is_ok());
    }
    create_many(&mut cell, "after", 40);
    // A team of the small cell has no spare: it gets no new journal.
    let all = teams(&cell);
    assert_eq!(
        all.iter().skip(1).filter(|team| team.1.len() == 2).count(),
        40
    );
    for n in 4..=8 {
        assert!(all.iter().any(|(on, _)| on.contains(&MachineId(n))));
    }
}

#[test]
fn a_team_with_a_lost_machine_gets_no_new_journal() {
    let mut cell = Cell::formed(&plan(9));
    create_many(&mut cell, "before", 50);
    let before = teams(&cell).len();
    assert_eq!(register(&mut cell, 90, 9), Ok(Done::Registered));
    create_many(&mut cell, "after", 50);
    let lost = MachineId(9);
    let carries = |(on, spares): &Machines| on.contains(&lost) || spares.contains(&lost);
    let after = cell.journals().iter();
    let after = after.filter(|(name, _)| name.as_str().starts_with("after"));
    let mut teams_after = BTreeSet::new();
    for (_, entry) in after {
        assert!(entry.booking.tasks().all(|(_, on)| on != lost));
        let on: BTreeSet<MachineId> = entry.booking.nodes.members.values().copied().collect();
        teams_after.insert(on);
    }
    assert!(teams_after.iter().any(|on| on.contains(&MachineId(90))));
    // The old bookings stay.
    assert_eq!(teams(&cell).len(), before + 50);
    assert!(teams(&cell).iter().any(carries));
}

#[test]
fn a_machine_registers_once_at_one_address() {
    let mut cell = Cell::formed(&plan(3));
    assert_eq!(register(&mut cell, 4, 4), Ok(Done::Registered));
    let after = cell.clone();
    assert_eq!(register(&mut cell, 4, 4), Ok(Done::Registered));
    assert_eq!(register(&mut cell, 4, 5), Err(Refusal::Moved));
    assert_eq!(cell, after);
}

#[test]
fn a_machine_that_lost_its_disk_gets_no_new_booking() {
    let mut cell = Cell::formed(&plan(5));
    let old = create(&mut cell, "old");
    assert_eq!(register(&mut cell, 50, 5), Ok(Done::Registered));
    assert_eq!(register(&mut cell, 5, 5), Err(Refusal::Replaced));
    let renew = Command::Renew {
        machine: MachineId(5),
        service: Service(vec![1]),
    };
    assert_eq!(apply(&mut cell, renew), Err(Refusal::Replaced));

    let new = create(&mut cell, "new");
    let on = |journal: JournalId, machine: u64| {
        let mut bookings = cell.bookings();
        let booking = bookings.find(|booking| booking.journal == journal);
        let mut tasks = booking.expect("a booking").tasks();
        tasks.any(|(_, on)| on == MachineId(machine))
    };
    assert!(on(old, 5) && !on(old, 50), "a booking is never withdrawn");
    assert!(!on(new, 5) && on(new, 50));
}

#[test]
fn a_cell_never_has_too_few_machines_for_a_journal() {
    // A machine leaves the service only for its replacement.
    let mut cell = Cell::formed(&plan(3));
    assert_eq!(register(&mut cell, 30, 3), Ok(Done::Registered));
    assert!(cell.create(&name("orders"), RequestId(1)).is_ok());
}

#[test]
fn the_controller_is_where_its_last_renewal_says() {
    let mut cell = Cell::formed(&plan(3));
    assert_eq!(cell.renewal(), None);
    for (at, machine) in [(7, 1), (9, 2)] {
        let renew = Command::Renew {
            machine: MachineId(machine),
            service: Service(vec![9; 3]),
        };
        assert_eq!(cell.apply(Seq(at), renew), Ok(Done::Renewed));
        let renewal = cell.renewal().expect("a renewal");
        assert_eq!((renewal.at, renewal.machine), (Seq(at), MachineId(machine)));
    }
}

#[test]
fn a_configuration_names_each_task_at_its_machine() {
    let mut cell = Cell::formed(&plan(5));
    create(&mut cell, "orders");
    let entry = &cell.journals()[&name("orders")];
    let opened = cell.open(&name("orders")).expect("a known journal");
    let config = opened.config();
    config.tunables.assert_valid();
    assert_eq!(config.journal, entry.booking.journal);
    assert_eq!((config.members.len(), config.spares().len()), (3, 2));
    assert_eq!(config.matchmaker_members.len(), 3);
    assert_eq!(config.spare_matchmakers().len(), 2);
    let booked: BTreeSet<(Role, MachineId)> = entry.booking.tasks().collect();
    assert_eq!(config.tasks().len(), booked.len());
    for (role, machine) in booked {
        let address = config.address(role).expect("a booked task");
        let at = cell.machines()[&machine].socket.to_string();
        assert!(address.0.starts_with(&format!("{at}/{}-", role.name())));
    }
    assert_eq!(cell.open(&name("unknown")), None);
}

/// A machine of the plan of `cell`, after it started everything.
fn running(plan: &Plan, n: u8, cell: Option<&Cell>) -> Manifest {
    let mut manifest = Manifest::new(MachineId(u64::from(n)), socket(n));
    manifest.take(plan.clone()).expect("no plan before");
    for (task, work) in work(&manifest, cell) {
        assert_eq!(work.start, Start::First);
        manifest.started(task, work.config);
    }
    manifest
}

#[test]
fn a_machine_runs_what_the_cell_books_on_it() {
    let plan = plan(5);
    let mut cell = Cell::formed(&plan);
    create(&mut cell, "orders");
    let mut booked = 0;
    for n in 1..=5 {
        let manifest = running(&plan, n, Some(&cell));
        for (Task { journal, role }, config) in manifest.tasks() {
            assert_eq!(config.journal, *journal);
            let address = config.address(*role).expect("a task of the journal");
            assert!(address.0.starts_with(&socket(n).to_string()));
        }
        booked += manifest.tasks().len();
    }
    let all: usize = cell.bookings().map(|booking| booking.tasks().count()).sum();
    assert_eq!(booked, all, "each task runs on one machine");
}

#[test]
fn a_state_that_is_not_known_changes_nothing() {
    let plan = plan(5);
    let mut cell = Cell::formed(&plan);
    create(&mut cell, "orders");
    let manifest = running(&plan, 1, Some(&cell));
    // It read nothing yet, or it reads an old state: what ran still runs,
    // from its own disk.
    let old = Cell::formed(&plan);
    for known in [None, Some(&old), Some(&cell)] {
        let work = work(&manifest, known);
        assert!(work.keys().eq(manifest.tasks().keys()));
        assert!(work.values().all(|work| work.start == Start::Again));
    }
}

#[test]
fn only_a_machine_of_the_plan_forms_the_control_journal() {
    let plan = plan(5);
    let cell = Cell::formed(&plan);
    assert!(!running(&plan, 1, None).tasks().is_empty());
    // The same address with a new id: the machine lost its disk.
    let mut blank = Manifest::new(MachineId(10), socket(1));
    assert!(work(&blank, None).is_empty());
    blank.take(plan.clone()).expect("no plan before");
    assert!(work(&blank, None).is_empty());
    assert!(work(&blank, Some(&cell)).is_empty());
}

#[test]
fn a_machine_takes_one_plan() {
    let mut manifest = Manifest::new(MachineId(1), socket(1));
    assert!(manifest.take(plan(5)).is_ok());
    assert!(manifest.take(plan(5)).is_ok());
    assert!(manifest.take(plan(4)).is_err());
    assert_eq!(manifest.plan(), Some(&plan(5)));
}

/// A cell with one of everything.
fn full() -> Cell {
    let mut cell = Cell::formed(&plan(5));
    create(&mut cell, "orders");
    assert!(register(&mut cell, 50, 5).is_ok());
    create(&mut cell, "bills");
    let renew = Command::Renew {
        machine: MachineId(2),
        service: Service(vec![1, 2, 3]),
    };
    assert!(cell.apply(Seq(12), renew).is_ok());
    cell
}

#[test]
fn a_command_reads_back_from_its_bytes() {
    let cell = full();
    let commands = [
        creation(&cell, "new", 9),
        Command::Register {
            machine: MachineId(7),
            socket: "[2001:db8::1]:4500".parse().expect("an address"),
        },
        Command::Renew {
            machine: MachineId(7),
            service: Service(vec![0; 40]),
        },
    ];
    for command in commands {
        let bytes = Cell::encode(&command);
        assert_eq!(Cell::decode(&bytes), Some(command));
        for cut in 0..bytes.len() {
            assert_eq!(Cell::decode(&bytes[..cut]), None, "cut at {cut}");
        }
        let longer = [bytes.as_slice(), &[0]].concat();
        assert_eq!(Cell::decode(&longer), None);
    }
}

#[test]
fn a_cell_reads_back_from_its_checkpoint() {
    let cell = full();
    let bytes = cell.checkpoint();
    assert_eq!(Cell::restore(&bytes), Some(cell));
    for cut in 0..bytes.len() {
        assert_eq!(Cell::restore(&bytes[..cut]), None, "cut at {cut}");
    }
    // Any damaged byte gives no state, or a state that every call can use.
    for at in 0..bytes.len() {
        for flip in [0x01, 0x80, 0xFF] {
            let mut damaged = bytes.clone();
            damaged[at] ^= flip;
            if let Some(cell) = Cell::restore(&damaged) {
                for booking in cell.bookings() {
                    let _ = cell.describe(booking).config();
                }
                let _ = cell.create(&name("new"), RequestId(3));
            }
        }
    }
}

#[test]
fn a_plan_and_a_description_read_back_from_their_bytes() {
    let cell = full();
    let opened = cell.open(&name("bills")).expect("a known journal");
    let bytes = opened.to_bytes();
    assert_eq!(Description::from_bytes(&bytes), Some(opened));
    for at in 0..bytes.len() {
        assert_eq!(Description::from_bytes(&bytes[..at]), None, "cut at {at}");
        let mut damaged = bytes.clone();
        damaged[at] ^= 0xFF;
        // A client builds a configuration from any description it takes.
        let _ = Description::from_bytes(&damaged).map(|opened| opened.config());
    }
    let bytes = plan(5).to_bytes();
    assert_eq!(Plan::from_bytes(&bytes), Some(plan(5)));
    for cut in 0..bytes.len() {
        assert_eq!(Plan::from_bytes(&bytes[..cut]), None, "cut at {cut}");
    }
}
