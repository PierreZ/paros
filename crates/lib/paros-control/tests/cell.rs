//! The rules of a cell, one test for each.

use std::collections::{BTreeMap, BTreeSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::net::{Ipv6Addr, SocketAddr, SocketAddrV6};

use paros_consensus::journal::{JournalId, Seq};
use paros_consensus::membership::{MatchmakerGeneration, MatchmakerId, MatchmakerSet};
use paros_consensus::{Ballot, NodeId};
use paros_control::cell::health::{Report, TaskHealth};
use paros_control::cell::placement::Fault;
use paros_control::cell::plan::PlanError;
use paros_control::cell::team::TEAMS_PER_MACHINE;
use paros_control::cell::{
    BadId, Booking, Cell, CellId, CellIds, Command, Created, Creation, Description, Done, Entry,
    IndexRole, IndexSeat, JournalEntry, JournalName, MachineId, Manifest, NamespaceName,
    NamespacePath, Owner, Plan, Refusal, RequestId, Start, Task, TenantId, TenantName, UniverseId,
    WriteLimits, lost, work,
};
use paros_control::universe::{self, Directory, Origin};
use paros_journal::config::Role;
use paros_journal::wire::Members;
use paros_replicated_state_machine::StateMachine;

fn socket(n: u8) -> SocketAddr {
    SocketAddr::from(([10, 0, 1, n], 4500))
}

fn plan(machines: u8) -> Plan {
    let first = (1..=machines).map(|n| (MachineId(u64::from(n)), socket(n)));
    Plan::new(IDS, first, WriteLimits::DEFAULT).expect("a plan")
}

/// The tenant `paros`.
const CELL: TenantId = TenantId(0xCE11);

/// The ids of the cell.
const IDS: CellIds = CellIds {
    universe: UniverseId(0x0A11),
    cell: CellId(0xCE),
    tenant: CELL,
    control: JournalId(0xC0),
    election: JournalId(0xE1),
    catalog: JournalId(0xCA),
};

/// The tenant of the journals of these tests.
const ACME: TenantId = TenantId(0xACE);

fn tenant(text: &str) -> TenantName {
    TenantName::new(text).expect("a name")
}

/// The namespace `default` of the tenant `text`.
fn default_of(text: &str) -> NamespacePath {
    NamespacePath::default_of(tenant(text))
}

/// The namespace `text` of the tenant `of`.
fn namespace(of: &str, text: &str) -> NamespacePath {
    NamespacePath {
        tenant: tenant(of),
        namespace: NamespaceName::new(text).expect("a name"),
    }
}

/// The cell of `plan`, with the tenant `acme`.
fn formed(plan: &Plan) -> Cell {
    let mut cell = Cell::formed(plan);
    assert_eq!(
        found(&mut cell, "acme", ACME),
        Ok(Done::CreatedTenant(first(ACME)))
    );
    cell
}

/// Creates the tenant `text`, as the controller does.
fn found(cell: &mut Cell, text: &str, id: TenantId) -> Result<Done, Refusal> {
    let catalog = JournalId(id.0 | 1 << 40);
    match cell.create_tenant(&tenant(text), RequestId(1), (id, catalog))? {
        Creation::Done(known) => Ok(Done::CreatedTenant(known)),
        Creation::Write(command) => apply(cell, command),
    }
}

/// The journal `text` of `acme`.
fn entry<'a>(cell: &'a Cell, text: &str) -> &'a JournalEntry {
    let namespace = cell.namespace(&default_of("acme"));
    &namespace.expect("a namespace").journals[&name(text)]
}

fn name(text: &str) -> JournalName {
    JournalName::new(text).expect("a name")
}

/// `id`, created by a record at the position of [`apply`].
fn first<I>(id: I) -> Created<I> {
    Created { id, at: Seq(0) }
}

/// The id that the controller draws for the journal `text`.
fn drawn(text: &str) -> JournalId {
    let mut hasher = DefaultHasher::new();
    text.hash(&mut hasher);
    JournalId(hasher.finish())
}

/// What the controller does to create `text` in `acme`, when every machine
/// answers.
fn ask(cell: &Cell, text: &str, request: u128) -> Result<Creation<JournalId>, Refusal> {
    let request = RequestId(request);
    cell.create(
        &default_of("acme"),
        &name(text),
        request,
        drawn(text),
        |_| true,
    )
}

/// Folds `command` at a position that most rules do not read.
fn apply(cell: &mut Cell, command: Command) -> Result<Done, Refusal> {
    cell.apply(Seq(0), command)
}

/// The command that creates `text`, as the controller writes it.
fn creation(cell: &Cell, text: &str, request: u128) -> Command {
    match ask(cell, text, request) {
        Ok(Creation::Write(command)) => command,
        other => panic!("not a new journal: {other:?}"),
    }
}

fn create(cell: &mut Cell, text: &str) -> JournalId {
    let command = creation(cell, text, 1);
    match apply(cell, command) {
        Ok(Done::Created(new)) => new.id,
        other => panic!("not created: {other:?}"),
    }
}

fn register(cell: &mut Cell, machine: u64, n: u8) -> Result<Done, Refusal> {
    match cell.join(MachineId(machine), socket(n))? {
        Some(command) => apply(cell, command),
        None => Ok(Done::Registered),
    }
}

/// `create` with a booking that `change` spoils: the fold must refuse it
/// and stay as it was.
fn refused_booking(change: impl FnOnce(&mut Booking)) -> Fault {
    let mut cell = formed(&plan(5));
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
fn a_plan_names_four_different_machines() {
    let of = |machines: &[(u64, u8)]| {
        let machines = machines.iter().map(|(id, n)| (MachineId(*id), socket(*n)));
        Plan::new(IDS, machines, WriteLimits::DEFAULT)
    };
    let of = |machines: &[(u64, u8)]| of(&[&[(8, 8)], machines].concat());
    assert!(of(&[(1, 1), (2, 2), (3, 3)]).is_ok());
    assert_eq!(of(&[(1, 1), (2, 2)]), Err(PlanError::TooFewMachines));
    assert_eq!(of(&[(1, 1), (2, 2), (2, 3)]), Err(PlanError::Repeated));
    assert_eq!(of(&[(1, 1), (2, 2), (3, 2)]), Err(PlanError::Repeated));
    let (least, most) = (WriteLimits::LEAST, WriteLimits::MOST);
    for (records, bytes) in [
        (0, least.bytes),
        (1, least.bytes - 1),
        (most.records + 1, least.bytes),
        (1, most.bytes + 1),
    ] {
        let limits = WriteLimits { records, bytes };
        let machines = (1..=4).map(|n| (MachineId(u64::from(n)), socket(n)));
        assert_eq!(
            Plan::new(IDS, machines, limits),
            Err(PlanError::WriteLimits)
        );
    }
}

#[test]
fn a_plan_books_the_two_journals_of_the_cell() {
    let plan = plan(5);
    let (control, election) = (plan.control(), plan.election());
    assert_eq!(
        (control.journal, election.journal),
        (IDS.control, IDS.election)
    );
    assert_eq!((control.tenant, election.tenant), (CELL, CELL));
    let zero = JournalId(0);
    for ids in [
        CellIds {
            universe: UniverseId(0),
            ..IDS
        },
        CellIds {
            cell: CellId(0),
            ..IDS
        },
        CellIds {
            tenant: TenantId(0),
            ..IDS
        },
        CellIds {
            control: zero,
            ..IDS
        },
        CellIds {
            election: zero,
            ..IDS
        },
        CellIds {
            election: IDS.control,
            ..IDS
        },
        CellIds {
            catalog: zero,
            ..IDS
        },
        CellIds {
            catalog: IDS.election,
            ..IDS
        },
    ] {
        let machines = (1..=4).map(|n| (MachineId(u64::from(n)), socket(n)));
        let refused = Plan::new(ids, machines, WriteLimits::DEFAULT);
        assert_eq!(refused, Err(PlanError::BadIds));
    }
}

#[test]
fn a_journal_healed_when_its_move_ended_and_its_quorums_run() {
    let plan = plan(5);
    let control = plan.control();
    let seats = &control.matchmakers;
    let first: Vec<_> = seats.members.iter().map(|(id, on)| (*id, *on)).collect();
    let (spare, on) = seats.spares.iter().next().expect("a spare");
    let members = |set: &[(MatchmakerId, MachineId)], moving| Members {
        since: Ballot::zero(),
        members: control.nodes.members.keys().copied().collect(),
        pool: Vec::new(),
        moving,
        matchmakers: MatchmakerSet::new(
            MatchmakerGeneration(0),
            set.iter().map(|(id, _)| *id).collect(),
        ),
        addresses: BTreeMap::new(),
    };
    // Each machine answers, and the tasks of `lost` lost their stores.
    let reports = |lost: &[Role]| -> Vec<Report> {
        let report = |machine: &MachineId| Report {
            machine: *machine,
            position: None,
            tasks: control
                .tasks()
                .filter(|(_, on)| on == machine)
                .map(|(role, _)| {
                    let health = if lost.contains(&role) {
                        TaskHealth::Lost
                    } else {
                        TaskHealth::Runs
                    };
                    let task = Task {
                        tenant: control.tenant,
                        journal: control.journal,
                        role,
                    };
                    (task.name(), health)
                })
                .collect(),
        };
        plan.machines().keys().map(report).collect()
    };
    let healed = |set: &[_], lost: &[Role]| control.healed(&members(set, false), &reports(lost));
    let one = Role::Matchmaker(first[0].0);
    let two = [one, Role::Matchmaker(first[1].0)];
    assert!(healed(&first, &[one]), "one loss");
    let moving = control.healed(&members(&first, true), &reports(&[]));
    assert!(!moving, "a move goes on");
    assert!(!healed(&first, &two), "two losses before a handover");
    // The set that took the place of the first one names the spare.
    let next = [(*spare, *on), first[1], first[2]];
    assert!(healed(&next, &two));
    let three = [two[0], two[1], Role::Matchmaker(first[2].0)];
    assert!(!healed(&next, &three));
    // A matchmaker that this booking does not name proves nothing.
    let unknown = (MatchmakerId(u64::MAX), first[2].1);
    assert!(!healed(&[unknown, first[1], first[2]], &two));
    // The first and the third node are a column of the 2 x 2 grid: the leader
    // still answers, and no other node can take its place.
    let nodes: Vec<Role> = control
        .nodes
        .members
        .keys()
        .map(|id| Role::Node(*id))
        .collect();
    assert!(healed(&first, &nodes[..1]));
    assert!(!healed(&first, &[nodes[0], nodes[2]]));
}

#[test]
fn a_plan_carries_the_place_of_its_control_journal() {
    let before = plan(5);
    let control = before.control();
    assert_eq!(control.tenant, CELL);
    // A version that places in another way gives another booking. The plan
    // that the machines hold still decides.
    let mut bytes = before.to_bytes();
    let mut seats: Vec<usize> = Vec::new();
    for (id, machine) in control.nodes.all().take(2) {
        let seat = [id.0.to_le_bytes(), machine.0.to_le_bytes()].concat();
        let at = bytes.windows(16).position(|bytes| bytes == seat);
        seats.push(at.expect("the seat of a node") + 8);
    }
    for at in 0..8 {
        bytes.swap(seats[0] + at, seats[1] + at);
    }
    let moved = Plan::from_bytes(&bytes).expect("a plan");
    assert_ne!(moved.control(), before.control());
    assert_eq!(Cell::formed(&moved).control(), moved.control());
}

#[test]
fn the_least_limits_carry_the_largest_command() {
    let machines = (1..=5).map(|n| (MachineId(u64::from(n)), socket(n)));
    let plan = Plan::new(IDS, machines, WriteLimits::LEAST).expect("a plan");
    let cell = formed(&plan);
    let mut create = creation(&cell, &"x".repeat(64), u128::MAX);
    let Command::Create { namespace, .. } = &mut create else {
        panic!("a creation");
    };
    *namespace = NamespaceName::new(&"x".repeat(64)).expect("a name");
    let create = create.to_bytes();
    let least = usize::try_from(WriteLimits::LEAST.bytes).expect("a small limit");
    let chunk = paros_replicated_state_machine::Tunables::DEFAULT.chunk_bytes;
    // Each is one record of the state machine, with its header.
    assert!(create.len() + 64 <= least && chunk + 64 <= least);
}

#[test]
fn a_tenant_is_created_once() {
    let mut cell = Cell::formed(&plan(5));
    let (acme, id) = (tenant("acme"), TenantId(7));
    let (catalog, other) = (JournalId(0xACA), JournalId(0xACB));
    let write = cell.create_tenant(&acme, RequestId(1), (id, catalog));
    let Ok(Creation::Write(record)) = write else {
        panic!("a new name");
    };
    let done = Done::CreatedTenant(first(id));
    assert_eq!(apply(&mut cell, record.clone()), Ok(done));
    let after = cell.clone();
    // The record again, then the request again with another draw.
    assert_eq!(apply(&mut cell, record), Ok(done));
    let again = cell.create_tenant(&acme, RequestId(1), (TenantId(8), other));
    assert_eq!(again, Ok(Creation::Done(first(id))));
    let taken = cell.create_tenant(&acme, RequestId(2), (TenantId(8), other));
    assert_eq!(taken, Err(Refusal::NameTaken));
    // The controller and the fold refuse an id that is not new.
    let new = TenantId(8);
    let mut used: Vec<_> = [TenantId(0), CELL, id].map(|id| (id, other)).to_vec();
    let journals = [JournalId(0), IDS.control, IDS.catalog, catalog];
    used.extend(journals.map(|journal| (new, journal)));
    for used in used {
        let name = tenant("zeta");
        let request = RequestId(3);
        let refused = cell.create_tenant(&name, request, used);
        assert_eq!(refused, Err(Refusal::UsedId));
        let record = Command::CreateTenant {
            name,
            request,
            tenant: used.0,
            catalog: used.1,
        };
        assert_eq!(apply(&mut cell, record), Err(Refusal::UsedId));
    }
    assert_eq!(cell, after);
}

#[test]
fn two_tenants_use_one_name() {
    let mut cell = formed(&plan(5));
    let zeta = TenantId(0x2E7A);
    assert!(found(&mut cell, "zeta", zeta).is_ok());
    let mine = create(&mut cell, "orders");
    // The same request id too: a request names a journal of its namespace.
    let (zeta_name, orders) = (default_of("zeta"), name("orders"));
    let draw = |id| cell.create(&zeta_name, &orders, RequestId(1), id, |_| true);
    // An id of a journal is new in the cell, not only in the tenant.
    assert_eq!(draw(mine), Err(Refusal::UsedId));
    let asked = draw(JournalId(7));
    let Ok(Creation::Write(command)) = asked else {
        panic!("a new name in this tenant: {asked:?}");
    };
    let done = Done::Created(first(JournalId(7)));
    assert_eq!(apply(&mut cell, command), Ok(done));
    for (text, id, journal) in [("acme", ACME, mine), ("zeta", zeta, JournalId(7))] {
        let opened = cell.open(&default_of(text), &name("orders"));
        let opened = opened.expect("a tenant").expect("a journal");
        let booking = opened.booking();
        assert_eq!((booking.tenant, booking.journal), (id, journal));
        for (_, address) in opened.config().tasks() {
            assert!(address.0.contains(&format!("/{:016x}-", id.0)));
        }
    }
}

#[test]
fn two_namespaces_of_a_tenant_use_one_name() {
    let mut cell = formed(&plan(5));
    let mine = create(&mut cell, "orders");
    let (eu, orders) = (namespace("acme", "eu"), name("orders"));
    // The namespace comes first, for the controller and for the fold.
    let ask = |cell: &Cell| cell.create(&eu, &orders, RequestId(1), JournalId(7), |_| true);
    assert_eq!(ask(&cell), Err(Refusal::UnknownNamespace));
    assert_eq!(cell.open(&eu, &orders), Err(Refusal::UnknownNamespace));
    let mut early = creation(&cell, "early", 1);
    if let Command::Create { namespace, .. } = &mut early {
        *namespace = eu.namespace.clone();
    }
    let refused = apply(&mut cell, early);
    assert_eq!(refused, Err(Refusal::UnknownNamespace));

    let Ok(Creation::Write(born)) = cell.create_namespace(&eu, RequestId(1), JournalId(0xE0))
    else {
        panic!("a new namespace");
    };
    let known = first(());
    let done = Ok(Done::CreatedNamespace(known));
    assert_eq!(apply(&mut cell, born), done);
    // The same request, and the same name: it is another journal.
    let Ok(Creation::Write(command)) = ask(&cell) else {
        panic!("a new name in this namespace");
    };
    let created = Ok(Done::Created(first(JournalId(7))));
    assert_eq!(apply(&mut cell, command), created);
    for (path, journal) in [(default_of("acme"), mine), (eu, JournalId(7))] {
        let opened = cell.open(&path, &orders).expect("a namespace");
        assert_eq!(opened.expect("a journal").booking().journal, journal);
        let held = &cell.namespace(&path).expect("a namespace").journals;
        assert_eq!(held.len(), 1, "{path} lists its own journal");
    }
    let of_acme = cell.tenants()[&tenant("acme")].journals();
    let names: Vec<String> = of_acme.map(|(of, one, _)| format!("{of}/{one}")).collect();
    assert_eq!(names, ["default/orders", "eu/orders"]);
}

#[test]
fn a_namespace_is_safe_to_repeat() {
    let mut cell = formed(&plan(5));
    let eu = namespace("acme", "eu");
    let asked = |cell: &Cell, path: &NamespacePath, request| {
        cell.create_namespace(path, RequestId(request), JournalId(0xE0))
    };
    let nobody = asked(&cell, &namespace("nobody", "eu"), 1);
    assert_eq!(nobody, Err(Refusal::UnknownTenant));
    let record = |request, tenant| Command::CreateNamespace {
        name: eu.namespace.clone(),
        request: RequestId(request),
        tenant,
        catalog: JournalId(0xE0),
    };
    assert_eq!(asked(&cell, &eu, 1), Ok(Creation::Write(record(1, ACME))));
    let known = first(());
    let done = Ok(Done::CreatedNamespace(known));
    assert_eq!(apply(&mut cell, record(1, ACME)), done);
    let after = cell.clone();
    assert_eq!(apply(&mut cell, record(1, ACME)), done);
    assert_eq!(asked(&cell, &eu, 1), Ok(Creation::Done(known)));
    assert_eq!(asked(&cell, &eu, 2), Err(Refusal::NameTaken));
    assert_eq!(apply(&mut cell, record(2, ACME)), Err(Refusal::NameTaken));
    // The tenant is born with `default`, and nobody makes it again.
    let taken = asked(&cell, &default_of("acme"), 2);
    assert_eq!(taken, Err(Refusal::NameTaken));
    let refused = apply(&mut cell, record(1, TenantId(99)));
    assert_eq!(refused, Err(Refusal::UnknownTenant));
    assert_eq!(cell, after);
}

#[test]
fn a_journal_needs_a_known_tenant() {
    let mut cell = formed(&plan(5));
    let (nobody, orders) = (default_of("nobody"), name("orders"));
    let asked = cell.create(&nobody, &orders, RequestId(1), JournalId(7), |_| true);
    assert_eq!(asked, Err(Refusal::UnknownTenant));
    assert_eq!(cell.open(&nobody, &orders), Err(Refusal::UnknownTenant));
    let mut record = creation(&cell, "orders", 1);
    if let Command::Create { booking, .. } = &mut record {
        booking.tenant = TenantId(99);
    }
    assert_eq!(apply(&mut cell, record), Err(Refusal::UnknownTenant));
}

/// The journals of the cell itself are entries of the state as any other, and
/// two fields of the state say the difference.
#[test]
fn the_cell_has_its_own_journals_in_the_tenant_paros() {
    let cell = formed(&plan(5));
    let own = NamespacePath::of_cell(IDS.cell);
    assert_eq!(own.to_string(), format!("paros/cell-{}", IDS.cell));
    let names: Vec<&str> = cell.tenants().keys().map(TenantName::as_str).collect();
    assert_eq!(names, ["acme", "paros"]);
    let of = |owner| cell.tenants_of(owner).map(|(name, _)| name.as_str());
    assert!(of(Owner::Paros).eq(["paros"]) && of(Owner::Person).eq(["acme"]));
    let (paros, acme) = (
        &cell.tenants()[&own.tenant],
        &cell.tenants()[&tenant("acme")],
    );
    assert_eq!((paros.id, paros.born), (CELL, None));
    let namespaces: Vec<_> = paros.namespaces.iter().collect();
    let [(of_cell, namespace)] = namespaces[..] else {
        panic!("one namespace: {namespaces:?}");
    };
    assert_eq!(*of_cell, own.namespace);
    assert!(namespace.pinned && !acme.namespaces[&NamespaceName::default()].pinned);
    let journals: Vec<&str> = namespace.journals.keys().map(JournalName::as_str).collect();
    assert_eq!(journals, ["control", "election"]);
    // They open by name as any other journal.
    for (text, booking) in [("control", cell.control()), ("election", cell.election())] {
        let opened = cell.open(&own, &name(text)).expect("a namespace");
        assert_eq!(opened, Some(cell.describe(booking)));
    }
    let first: Vec<&Booking> = cell.bookings().take(2).collect();
    assert_eq!(first, [cell.control(), cell.election()]);
}

#[test]
fn a_person_gets_no_name_of_paros() {
    let mut cell = Cell::formed(&plan(5));
    let before = cell.clone();
    for text in ["paros", "paros-", "paros-tools"] {
        let (name, request) = (tenant(text), RequestId(1));
        let refused = cell.create_tenant(&name, request, (TenantId(7), JournalId(8)));
        assert_eq!(refused, Err(Refusal::ReservedName));
        let record = Command::CreateTenant {
            name,
            request,
            tenant: TenantId(7),
            catalog: JournalId(8),
        };
        assert_eq!(apply(&mut cell, record), Err(Refusal::ReservedName));
    }
    assert_eq!(cell, before);
    for (id, text) in (7..).zip(["parosd", "my-paros", "Paros"]) {
        assert!(found(&mut cell, text, TenantId(id)).is_ok(), "{text}");
    }
}

/// The cell with its universe begun, and then with its directory journal.
fn with_universe(cell: &mut Cell) -> Command {
    let begun = cell.begin_universe(RequestId(1), JournalId(0x0C));
    let record = begun.expect("a new id").expect("a universe to make");
    assert!(apply(cell, record.clone()).is_ok());
    let created = cell.create_directory(RequestId(2), JournalId(0xD1), |_| true);
    let create = created.expect("a new id").expect("a new journal");
    assert!(apply(cell, create).is_ok());
    record
}

/// The two records come one after the other, and each one comes one time. The two
/// journals of the cell stay the first ones, so their lost seats are given first.
#[test]
fn the_cell_makes_its_universe_once() {
    let mut cell = formed(&plan(5));
    let ask = |cell: &Cell, id| cell.begin_universe(RequestId(1), JournalId(id));
    for used in [0, IDS.control.0, IDS.catalog.0] {
        assert_eq!(ask(&cell, used), Err(Refusal::UsedId));
    }
    let directory = |cell: &Cell, id| cell.create_directory(RequestId(2), JournalId(id), |_| true);
    assert_eq!(directory(&cell, 7), Ok(None), "no namespace yet");
    assert_eq!((cell.directory(), Origin::of(&cell)), (None, None));

    let begin = with_universe(&mut cell);
    let after = cell.clone();
    assert_eq!(ask(&cell, 7), Ok(None));
    assert_eq!(directory(&cell, 7), Ok(None));
    assert_eq!(apply(&mut cell, begin), Err(Refusal::NoUniverse));
    assert_eq!(cell, after);
    assert_eq!(Cell::restore(&cell.checkpoint()), Some(cell.clone()));

    let path = NamespacePath::of_universe();
    let opened = cell.open(&path, &name("directory")).expect("a namespace");
    let booking = cell.directory().expect("the directory");
    assert_eq!(opened, Some(cell.describe(booking)));
    assert!(!cell.namespace(&path).expect("a namespace").pinned);
    let origin = Origin::of(&cell).expect("a universe");
    let expected = Origin {
        universe: IDS.universe,
        cell: IDS.cell,
        addresses: (1..=5).map(socket).collect(),
        paros: CELL,
        of_cell: IDS.catalog,
        of_universe: JournalId(0x0C),
    };
    assert_eq!(origin, expected);
    let mut first = Directory::new();
    let first_record = first.follow(&origin).expect("the first record");
    assert_eq!(first_record, universe::Command::Begin(origin.clone()));
    assert!(first.apply(Seq(0), first_record).is_ok());
    assert_eq!(first.follow(&origin), None);

    let journals = [cell.control(), cell.election()].map(|one| one.journal);
    assert!(register(&mut cell, 50, 5).is_ok());
    let missing: Vec<JournalId> = cell.missing().iter().map(|one| one.journal).collect();
    assert_eq!(missing[..2], journals);
    assert_eq!(cell.bookings().count(), 3);
    let origin = Origin::of(&cell).expect("a universe");
    assert_eq!(origin.addresses.len(), 5, "a lost machine has no address");
}

#[test]
fn the_directory_waits_for_machines() {
    let mut cell = formed(&plan(5));
    let begun = cell.begin_universe(RequestId(1), JournalId(0x0C));
    let record = begun.expect("a new id").expect("a universe to make");
    assert!(apply(&mut cell, record).is_ok());
    let few = cell.create_directory(RequestId(2), JournalId(7), |one| one.0 < 3);
    assert_eq!(few, Err(Refusal::TooFewMachines));
    let used = cell.create_directory(RequestId(2), JournalId(0x0C), |_| true);
    assert_eq!(used, Err(Refusal::UsedId));
}

/// The plan of a cell that joins has the same ids, and one field that differs.
#[test]
fn a_cell_that_joins_makes_no_universe() {
    let first = plan(5);
    let joins = first.clone().joining();
    assert!(first.makes_universe() && !joins.makes_universe());
    assert_ne!(first.to_bytes(), joins.to_bytes());
    assert_eq!(Plan::from_bytes(&joins.to_bytes()), Some(joins.clone()));
    let mut cell = Cell::formed(&joins);
    let before = cell.clone();
    assert_eq!(cell.begin_universe(RequestId(1), JournalId(7)), Ok(None));
    let begin = Command::BeginUniverse {
        request: RequestId(1),
        catalog: JournalId(7),
    };
    assert_eq!(apply(&mut cell, begin), Err(Refusal::NoUniverse));
    assert_eq!(cell, before);
    assert_eq!(Cell::restore(&cell.checkpoint()), Some(cell));
}

/// The controller refuses before it writes, for a name that is there too.
#[test]
fn a_person_creates_nothing_in_the_tenant_paros() {
    let cell = formed(&plan(5));
    let own = NamespacePath::of_cell(IDS.cell);
    for path in [own, namespace("paros", "eu"), default_of("paros")] {
        for text in ["control", "orders"] {
            let journal = JournalId(7);
            let asked = cell.create(&path, &name(text), RequestId(1), journal, |_| true);
            assert_eq!(asked, Err(Refusal::OfParos), "{path}/{text}");
        }
        let asked = cell.create_namespace(&path, RequestId(1), JournalId(8));
        assert_eq!(asked, Err(Refusal::OfParos), "{path}");
    }
}

#[test]
fn a_task_name_fits_an_address() {
    let longest = Task {
        tenant: TenantId(u64::MAX),
        journal: JournalId(u64::MAX),
        role: Role::Matchmaker(MatchmakerId(u64::MAX)),
    };
    assert_eq!(longest.name().len(), 61);
}

#[test]
fn a_creation_is_safe_to_repeat() {
    let mut cell = formed(&plan(5));
    let record = creation(&cell, "orders", 1);
    let known = first(drawn("orders"));
    let done = Done::Created(known);
    assert_eq!(apply(&mut cell, record.clone()), Ok(done));
    let after = cell.clone();
    // The same record two times in the journal, then the same request at
    // the controller.
    assert_eq!(apply(&mut cell, record), Ok(done));
    assert_eq!(ask(&cell, "orders", 1), Ok(Creation::Done(known)));
    assert_eq!(cell, after);
}

#[test]
fn another_request_never_gets_the_name() {
    let mut cell = formed(&plan(5));
    let (mine, theirs) = (creation(&cell, "orders", 1), creation(&cell, "orders", 2));
    assert!(apply(&mut cell, mine).is_ok());
    // The controller refuses it, and so does the fold for a record that
    // was placed before.
    assert_eq!(ask(&cell, "orders", 2), Err(Refusal::NameTaken));
    assert_eq!(apply(&mut cell, theirs), Err(Refusal::NameTaken));
}

#[test]
fn an_id_is_used_once_in_the_life_of_the_cell() {
    let mut cell = formed(&plan(5));
    // Two creations placed from the same state name the same tasks: only
    // one of them lands.
    let late = creation(&cell, "late", 1);
    create(&mut cell, "orders");
    let refused = apply(&mut cell, late);
    assert_eq!(refused, Err(Refusal::BadBooking(Fault::UsedId)));

    for n in 0..20 {
        create(&mut cell, &format!("journal-{n}"));
    }
    let mut journals = BTreeSet::new();
    let mut seen = BTreeSet::new();
    for booking in cell.bookings() {
        assert!(journals.insert(booking.journal), "a journal id is new");
        for (role, _) in booking.tasks() {
            let id = match role {
                Role::Node(id) | Role::Controller(id) => id.0,
                Role::Matchmaker(id) => id.0,
                // An index is no id: it names the task of one journal.
                Role::Replica(_) | Role::ProxyLeader(_) | Role::Batcher(_) | Role::Unbatcher(_) => {
                    continue;
                }
            };
            assert!(seen.insert(id), "a task id is new");
        }
    }
    assert!(!seen.contains(&0), "zero is no id");
}

#[test]
fn a_journal_id_is_drawn_once() {
    let mut cell = formed(&plan(5));
    let used = create(&mut cell, "orders");
    let (acme, bills) = (default_of("acme"), name("bills"));
    let before = cell.clone();
    for id in [JournalId(0), IDS.control, IDS.election, used] {
        let asked = cell.create(&acme, &bills, RequestId(1), id, |_| true);
        assert_eq!(asked, Err(Refusal::UsedId));
        // The fold refuses the record too.
        let mut record = creation(&cell, "bills", 1);
        if let Command::Create { booking, .. } = &mut record {
            booking.journal = id;
        }
        assert_eq!(apply(&mut cell, record), Err(Refusal::UsedId));
    }
    assert_eq!(cell, before);
}

#[test]
fn a_copy_knows_the_records_that_it_read() {
    let mut cell = formed(&plan(5));
    assert!(cell.read(Seq(0)) && !cell.read(Seq(1)));
    assert!(!Cell::formed(&plan(5)).read(Seq(0)));
    let record = creation(&cell, "orders", 1);
    let known = Created {
        id: drawn("orders"),
        at: Seq(9),
    };
    assert_eq!(cell.apply(Seq(9), record.clone()), Ok(Done::Created(known)));
    // A repeat gives the position of the record that created the journal.
    assert_eq!(cell.apply(Seq(12), record), Ok(Done::Created(known)));
    assert_eq!(ask(&cell, "orders", 1), Ok(Creation::Done(known)));
    assert!(cell.read(known.at) && !cell.read(Seq(13)));
    let copy = Cell::restore(&cell.checkpoint()).expect("a state");
    assert!(copy.read(known.at) && !copy.read(Seq(13)));
}

#[test]
fn only_machines_that_answer_get_a_journal() {
    let mut cell = formed(&plan(6));
    create(&mut cell, "before");
    let (acme, orders) = (default_of("acme"), name("orders"));
    let with = |answers: &[u64]| {
        let answers = |id: MachineId| answers.contains(&id.0);
        cell.create(&acme, &orders, RequestId(1), JournalId(7), answers)
    };
    for few in [&[][..], &[1], &[2, 5], &[1, 2, 5], &[1, 2, 3, 99]] {
        assert_eq!(with(few), Err(Refusal::TooFewMachines));
    }
    let Ok(Creation::Write(Command::Create { booking, .. })) = with(&[1, 3, 4, 6]) else {
        panic!("four machines carry a journal");
    };
    let on = |seats: Vec<&MachineId>| seats.into_iter().map(|on| on.0).collect::<BTreeSet<u64>>();
    let answering = BTreeSet::from([1, 3, 4, 6]);
    assert_eq!(on(booking.nodes.members.values().collect()), answering);
    assert!(on(booking.controllers.values().collect()).is_subset(&answering));
    // A booking is for ever, so the journal gets its two spares all the same.
    let silent = BTreeSet::from([2, 5]);
    assert_eq!(on(booking.nodes.spares.values().collect()), silent);
    assert!(on(booking.matchmakers.members.values().collect()).is_subset(&answering));
    // With one more machine that answers, it is the first spare.
    let Ok(Creation::Write(Command::Create { booking, .. })) = with(&[1, 2, 3, 4, 6]) else {
        panic!("five machines carry a journal");
    };
    let spares: Vec<u64> = booking.nodes.spares.values().map(|on| on.0).collect();
    assert_eq!((spares.len(), spares[1]), (2, 5));
    // A name that exists needs no machine.
    let known = cell.create(&acme, &name("before"), RequestId(1), JournalId(7), |_| {
        false
    });
    assert_eq!(known, Ok(Creation::Done(first(drawn("before")))));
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
    // A node and a controller are of one kind of id.
    let twice = refused_booking(|booking| {
        let (_, on) = booking.controllers.pop_first().expect("a controller");
        let node = *booking.nodes.members.keys().next().expect("a node");
        booking.controllers.insert(node, on);
    });
    assert_eq!(twice, Fault::UsedId);
    let matchmaker = refused_booking(|booking| {
        let (_, on) = booking.matchmakers.members.pop_first().expect("one");
        let node = *booking.nodes.members.keys().next().expect("a node");
        booking.matchmakers.members.insert(MatchmakerId(node.0), on);
    });
    assert_eq!(matchmaker, Fault::UsedId);
}

#[test]
fn a_journal_gets_a_grid_and_the_spares_that_exist() {
    for (machines, nodes, matchmakers) in [(4, 0, 1), (5, 1, 2), (6, 2, 2), (9, 2, 2)] {
        let mut cell = formed(&plan(machines));
        create(&mut cell, "orders");
        for booking in cell.bookings() {
            assert_eq!(booking.nodes.members.len(), 4);
            assert_eq!(booking.nodes.spares.len(), nodes);
            assert_eq!(booking.matchmakers.members.len(), 3);
            assert_eq!(booking.matchmakers.spares.len(), matchmakers);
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

/// The description of the journal `text` of `acme`.
fn opened(cell: &Cell, text: &str) -> Description {
    let opened = cell.open(&default_of("acme"), &name(text));
    opened.expect("a known tenant").expect("a known journal")
}

/// Creates `count` journals whose names start with `prefix`.
fn create_many(cell: &mut Cell, prefix: &str, count: usize) {
    for n in 0..count {
        create(cell, &format!("{prefix}-{n}"));
    }
}

#[test]
fn a_journal_has_one_copyset() {
    let mut cell = formed(&plan(12));
    create_many(&mut cell, "journal", 40);
    for booking in cell.bookings() {
        let (nodes, matchmakers) = (&booking.nodes, &booking.matchmakers);
        let grid: BTreeSet<&MachineId> = nodes.members.values().collect();
        assert!(matchmakers.members.values().all(|on| grid.contains(on)));
        let team: BTreeSet<MachineId> = nodes.all().map(|(_, on)| on).collect();
        assert!(matchmakers.all().all(|(_, on)| team.contains(&on)));
        assert!(booking.controllers.values().all(|on| team.contains(on)));
    }
}

#[test]
fn many_journals_share_few_teams() {
    for machines in [6, 9, 20, 30] {
        let mut cell = formed(&plan(machines));
        create_many(&mut cell, "journal", 200);
        let all = teams(&cell);
        let distinct: BTreeSet<&Machines> = all.iter().collect();
        let wanted = (TEAMS_PER_MACHINE * usize::from(machines)).div_ceil(4);
        assert_eq!(distinct.len(), wanted, "{machines} machines");
        // The journals of a team have the same spares too.
        let members: BTreeSet<&BTreeSet<MachineId>> = all.iter().map(|(on, _)| on).collect();
        assert_eq!(members.len(), wanted);
        // The scatter width of the paper.
        for id in cell.machines().keys() {
            let with = members.iter().filter(|team| team.contains(id));
            let near: BTreeSet<&MachineId> = with.copied().flatten().collect();
            assert!(near.len() - 1 <= (TEAMS_PER_MACHINE + 1) * 3);
        }
    }
}

#[test]
fn teams_spread_the_journals_over_the_machines() {
    for machines in [4, 5, 6, 12, 20] {
        let mut cell = formed(&plan(machines));
        create_many(&mut cell, "journal", 199);
        let all = teams(&cell);
        let carried = |id| all.iter().filter(|(on, _)| on.contains(id)).count();
        let counts: Vec<usize> = cell.machines().keys().map(carried).collect();
        let mean = all.len() * 4 / usize::from(machines);
        for count in &counts {
            assert!(count.abs_diff(mean) <= mean / 4 + 1, "{counts:?}");
        }
    }
}

#[test]
fn a_new_machine_gets_journals() {
    let mut cell = formed(&plan(4));
    create_many(&mut cell, "before", 20);
    for n in 5..=9 {
        assert!(register(&mut cell, u64::from(n), n).is_ok());
    }
    create_many(&mut cell, "after", 40);
    // A team of the small cell has no spare: it gets no new journal.
    let all = teams(&cell);
    assert_eq!(all.iter().filter(|team| team.1.len() == 2).count(), 40);
    let healing: BTreeSet<&Machines> = all.iter().filter(|team| team.1.len() == 2).collect();
    assert_eq!(healing.len(), (TEAMS_PER_MACHINE * 9).div_ceil(4));
    for n in 5..=9 {
        assert!(all.iter().any(|(on, _)| on.contains(&MachineId(n))));
    }

    // The cell has all its teams. One more machine is in none of them, so
    // the next journal builds a team with it.
    create_many(&mut cell, "full", 60);
    assert!(register(&mut cell, 10, 10).is_ok());
    create(&mut cell, "next");
    assert!(
        entry(&cell, "next")
            .booking
            .nodes
            .members
            .values()
            .any(|on| *on == MachineId(10))
    );
}

#[test]
fn a_new_machine_gets_journals_after_a_silent_one() {
    for machines in [9, 12, 30] {
        let mut cell = formed(&plan(machines));
        create_many(&mut cell, "before", 100);
        for n in 0..10 {
            let text = format!("silent-{n}");
            let (acme, one) = (default_of("acme"), name(&text));
            let answers = |id| id != MachineId(1);
            let asked = cell.create(&acme, &one, RequestId(1), drawn(&text), answers);
            let Ok(Creation::Write(record)) = asked else {
                panic!("the other machines answer");
            };
            assert!(apply(&mut cell, record).is_ok());
        }
        let new = machines + 1;
        assert!(register(&mut cell, u64::from(new), new).is_ok());
        let before = teams(&cell).len();
        create_many(&mut cell, "after", 300);
        // The two journals of the cell come first, then the names in order:
        // "after" sorts before the others.
        let all = teams(&cell);
        let after = &all[2..2 + all.len() - before];
        let on = MachineId(u64::from(new));
        let carried = after.iter().filter(|team| team.0.contains(&on)).count();
        let mean = after.len() * 3 / usize::from(new);
        assert!(carried >= mean / 2, "{machines}: {carried} of {mean}");
    }
}

#[test]
fn spares_and_controllers_go_to_quiet_machines() {
    let mut cell = formed(&plan(9));
    create_many(&mut cell, "journal", 200);
    let mut tasks: BTreeMap<MachineId, usize> = BTreeMap::new();
    for booking in cell.bookings() {
        for (_, on) in booking.tasks() {
            *tasks.entry(on).or_default() += 1;
        }
    }
    let (least, most) = (tasks.values().min(), tasks.values().max());
    let (least, most) = (least.expect("a machine"), most.expect("a machine"));
    assert!(most - least <= most / 4, "{tasks:?}");
}

#[test]
fn a_new_journal_goes_to_the_replacement_of_a_lost_machine() {
    let mut cell = formed(&plan(9));
    create_many(&mut cell, "before", 50);
    let before = teams(&cell).len();
    assert_eq!(register(&mut cell, 90, 9), Ok(Done::Registered));
    create_many(&mut cell, "after", 50);
    let lost = MachineId(9);
    let carries = |(on, spares): &Machines| on.contains(&lost) || spares.contains(&lost);
    let after = cell.tenants()[&tenant("acme")].journals();
    let after = after.filter(|(_, name, _)| name.as_str().starts_with("after"));
    let mut teams_after = BTreeSet::new();
    for (_, _, entry) in after {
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
fn a_state_that_no_record_builds_is_refused() {
    let cell = full();
    let bytes = cell.checkpoint();
    let with = |at: usize, value: u64| {
        let mut bytes = bytes.clone();
        bytes[at..at + 8].copy_from_slice(&value.to_le_bytes());
        Cell::restore(&bytes)
    };
    // The version, the two ids, whether the cell owes a universe, and the limits, then
    // the next id, then the last position.
    assert_eq!(with(26, u64::MAX), None);
    let mut unread = bytes.clone();
    assert_eq!(unread[34], 1);
    unread[34] = 0;
    assert_eq!(Cell::restore(&unread), None);
    // Machine 5 lost its disk, and machine 50 is at its address: only one of
    // them is in service. Its flag is the byte before the next machine.
    let next = 50_u64.to_le_bytes();
    let next = bytes.windows(8).position(|window| window == next);
    let flag = next.expect("machine 50") - 1;
    let mut both = bytes.clone();
    assert_eq!(both[flag], 0);
    both[flag] = 1;
    assert_eq!(Cell::restore(&both), None);
    // The two journals of the cell have the id of their tenant, and it is not
    // zero.
    let tenant = CELL.0.to_le_bytes();
    let is_tenant = |at: &usize| bytes[*at..*at + 8] == tenant;
    let at: Vec<usize> = (0..bytes.len() - 8).filter(is_tenant).collect();
    assert_eq!(at.len(), 3);
    assert_eq!(with(at[1], CELL.0 + 1), None);
    let mut zero = bytes.clone();
    for at in at {
        zero[at..at + 8].fill(0);
    }
    assert_eq!(Cell::restore(&zero), None);
    // One task id in two journals: the last controller of one becomes the
    // one of another.
    let id = |booking: &Booking| *booking.controllers.keys().next_back().expect("one");
    let (used, other) = (id(cell.control()), id(cell.election()));
    let find = |id: NodeId| {
        let id = id.0.to_le_bytes();
        bytes
            .windows(8)
            .rposition(|window| window == id)
            .expect("the id")
    };
    let mut twice = bytes.clone();
    let at = find(other);
    twice[at..at + 8].copy_from_slice(&used.0.to_le_bytes());
    assert_eq!(Cell::restore(&twice), None);
}

/// The record that creates a tenant creates its `default` too.
#[test]
fn a_state_with_a_tenant_without_default_is_refused() {
    let bytes = formed(&plan(5)).checkpoint();
    let default = b"default";
    let at: Vec<usize> = (0..=bytes.len() - default.len())
        .filter(|at| bytes[*at..].starts_with(default))
        .collect();
    let [at] = at[..] else {
        panic!("one tenant has one namespace");
    };
    let mut other = bytes.clone();
    other[at..at + default.len()].copy_from_slice(b"another");
    assert!(Cell::restore(&bytes).is_some());
    assert_eq!(Cell::restore(&other), None);
}

/// Each entry of the state is of a record that this copy read, and `default` is
/// of the record of its tenant.
#[test]
fn a_state_with_an_entry_of_no_record_is_refused() {
    // No other bytes of the state look like these positions.
    let at = [0xA1, 0xB1, 0xC1, 0xD1].map(|n: u64| Seq(n * 0x0101_0101_0101));
    let mut cell = Cell::formed(&plan(5));
    let mut write = |at, asked: &dyn Fn(&Cell) -> Command| {
        let command = asked(&cell);
        assert!(cell.apply(at, command).is_ok());
    };
    write(at[0], &|cell| {
        let created = cell.create_tenant(&tenant("acme"), RequestId(1), (ACME, JournalId(0xACA)));
        let Ok(Creation::Write(command)) = created else {
            panic!("a new tenant");
        };
        command
    });
    write(at[1], &|cell| {
        let created =
            cell.create_namespace(&namespace("acme", "eu"), RequestId(2), JournalId(0xE0));
        let Ok(Creation::Write(command)) = created else {
            panic!("a new namespace");
        };
        command
    });
    write(at[2], &|cell| creation(cell, "orders", 3));
    write(at[3], &|cell| creation(cell, "bills", 4));
    let bytes = cell.checkpoint();
    assert!(Cell::restore(&bytes).is_some());
    // The tenant and its `default` have one position.
    for (at, count) in [(at[0], 2), (at[1], 1), (at[2], 1)] {
        let old = at.0.to_le_bytes();
        let places: Vec<usize> = (0..=bytes.len() - 8)
            .filter(|from| bytes[*from..].starts_with(&old))
            .collect();
        assert_eq!(places.len(), count);
        let later = |places: &[usize]| {
            let mut other = bytes.clone();
            for from in places {
                other[*from..from + 8].copy_from_slice(&(u64::MAX - 1).to_le_bytes());
            }
            Cell::restore(&other)
        };
        assert_eq!(later(&places), None);
    }
    // `default` at the position of another record that the copy read.
    let (tenant, other) = (at[0].0.to_le_bytes(), at[1].0.to_le_bytes());
    let from = bytes.windows(8).rposition(|eight| eight == tenant);
    let from = from.expect("the position of `default`");
    let mut moved = bytes.clone();
    moved[from..from + 8].copy_from_slice(&other);
    assert_eq!(Cell::restore(&moved), None);
}

/// The cell finds a tenant and a journal by id, so each id is there once.
#[test]
fn a_state_with_an_id_of_two_tenants_or_journals_is_refused() {
    // No other bytes of the state look like these ids.
    let tenants = [
        TenantId(0xA1A2_A3A4_A5A6_A7A8),
        TenantId(0xB1B2_B3B4_B5B6_B7B8),
    ];
    let journals = [
        JournalId(0xC1C2_C3C4_C5C6_C7C8),
        JournalId(0xD1D2_D3D4_D5D6_D7D8),
    ];
    let mut cell = formed(&plan(5));
    let mut at = cell.position().0..;
    let mut write = |cell: &mut Cell, command| {
        let at = Seq(at.next().expect("a position"));
        assert!(cell.apply(at, command).is_ok());
    };
    for (index, text) in ["one", "two"].into_iter().enumerate() {
        let (owner, orders) = (tenant(text), name("orders"));
        let ids = (tenants[index], JournalId(tenants[index].0 | 1 << 40));
        let created = cell.create_tenant(&owner, RequestId(1), ids);
        let Ok(Creation::Write(command)) = created else {
            panic!("a new tenant");
        };
        write(&mut cell, command);
        let created = cell.create(
            &NamespacePath::default_of(owner),
            &orders,
            RequestId(2),
            journals[index],
            |_| true,
        );
        let Ok(Creation::Write(command)) = created else {
            panic!("a new journal");
        };
        write(&mut cell, command);
    }
    let bytes = cell.checkpoint();
    assert_eq!(Cell::restore(&bytes), Some(cell));
    for [id, other] in [tenants.map(|id| id.0), journals.map(|id| id.0)] {
        let mut twice = bytes.clone();
        let mut changed = 0;
        for at in 0..=twice.len() - 8 {
            if twice[at..at + 8] == other.to_le_bytes() {
                twice[at..at + 8].copy_from_slice(&id.to_le_bytes());
                changed += 1;
            }
        }
        assert!(changed > 0);
        assert_eq!(Cell::restore(&twice), None, "{id:x} for {other:x}");
    }
}

#[test]
fn a_machine_registers_once_at_one_address() {
    let mut cell = formed(&plan(4));
    assert_eq!(register(&mut cell, 5, 5), Ok(Done::Registered));
    let after = cell.clone();
    assert_eq!(register(&mut cell, 5, 5), Ok(Done::Registered));
    assert_eq!(register(&mut cell, 5, 6), Err(Refusal::Moved));
    assert_eq!(cell, after);
}

#[test]
fn a_machine_that_lost_its_disk_gets_no_new_booking() {
    let mut cell = formed(&plan(5));
    let old = create(&mut cell, "old");
    assert_eq!(register(&mut cell, 50, 5), Ok(Done::Registered));
    assert_eq!(register(&mut cell, 5, 5), Err(Refusal::Replaced));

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
fn a_record_placed_before_the_loss_of_a_machine_is_refused() {
    let mut cell = formed(&plan(5));
    // With five machines, a journal is on each of them.
    let late = creation(&cell, "late", 1);
    assert_eq!(register(&mut cell, 50, 5), Ok(Done::Registered));
    let fault = Fault::NotInService(MachineId(5));
    assert_eq!(apply(&mut cell, late), Err(Refusal::BadBooking(fault)));
}

#[test]
fn a_cell_never_has_too_few_machines_for_a_journal() {
    // A machine leaves the service only for its replacement.
    let mut cell = formed(&plan(4));
    assert_eq!(register(&mut cell, 30, 3), Ok(Done::Registered));
    assert!(ask(&cell, "orders", 1).is_ok());
}

#[test]
fn a_configuration_names_each_task_at_its_machine() {
    let mut cell = formed(&plan(5));
    create(&mut cell, "orders");
    let entry = entry(&cell, "orders");
    let opened = opened(&cell, "orders");
    let config = opened.config();
    config.tunables.assert_valid();
    assert_eq!(config.journal, entry.booking.journal);
    assert_eq!((config.members.len(), config.spares().len()), (4, 1));
    assert_eq!(config.matchmaker_members.len(), 3);
    assert_eq!(config.spare_matchmakers().len(), 2);
    let booked: BTreeSet<(Role, MachineId)> = entry.booking.tasks().collect();
    assert_eq!(config.tasks().len(), booked.len());
    for (role, machine) in booked {
        let address = config.address(role).expect("a booked task");
        let at = cell.machines()[&machine].socket.to_string();
        let task = Task {
            tenant: ACME,
            journal: config.journal,
            role,
        };
        assert_eq!(address.0, format!("{at}/{}", task.name()));
    }
    let acme = default_of("acme");
    assert_eq!(cell.open(&acme, &name("unknown")), Ok(None));
}

/// A machine of the plan of `cell`, after it started everything.
fn running(plan: &Plan, n: u8, cell: Option<&Cell>) -> Manifest {
    let mut manifest = Manifest::new(MachineId(u64::from(n)), socket(n));
    manifest.take(plan.clone()).expect("no plan before");
    for (task, work) in work(&manifest, cell) {
        assert_eq!(work.start, Start::First);
        manifest.formatted(task.role, work.journal);
    }
    manifest
}

#[test]
fn a_machine_runs_what_the_cell_books_on_it() {
    let plan = plan(5);
    let mut cell = formed(&plan);
    create(&mut cell, "orders");
    let mut booked = 0;
    for n in 1..=5 {
        let manifest = running(&plan, n, Some(&cell));
        for (Task { journal, role, .. }, described) in manifest.tasks() {
            let config = described.config();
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
fn a_journal_is_whole_once_each_of_its_tasks_here_is_formatted() {
    let plan = plan(5);
    let mut manifest = Manifest::new(MachineId(1), socket(1));
    manifest.take(plan.clone()).expect("no plan before");
    assert!(manifest.whole_journals().is_empty());
    let mut left = work(&manifest, None);
    while let Some((task, work)) = left.pop_first() {
        manifest.formatted(task.role, work.journal);
        let more = left.keys().any(|other| other.journal == task.journal);
        let whole = manifest.whole_journals().contains(&task.journal);
        assert_eq!(whole, !more, "after {}", task.name());
    }
    assert_eq!(manifest.whole_journals().len(), 2);
}

#[test]
fn a_state_that_is_not_known_changes_nothing() {
    let plan = plan(5);
    let mut cell = formed(&plan);
    create(&mut cell, "orders");
    let manifest = running(&plan, 1, Some(&cell));
    // It read nothing yet, or it reads an old state: what ran still runs,
    // from its own disk.
    let old = formed(&plan);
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
    // It formats no store, and runs only what keeps nothing on disk.
    for known in [None, Some(&cell)] {
        for (task, work) in work(&blank, known) {
            assert_eq!(work.start, Start::Inherited);
            let index = [Role::ProxyLeader(0), Role::Batcher(0), Role::Unbatcher(0)];
            assert!(index.iter().any(|one| one.name() == task.role.name()));
        }
    }
}

#[test]
fn a_machine_takes_one_plan() {
    let mut manifest = Manifest::new(MachineId(1), socket(1));
    assert!(manifest.take(plan(5)).is_ok());
    assert!(manifest.take(plan(5)).is_ok());
    assert!(manifest.take(plan(4)).is_err());
    assert_eq!(manifest.plan(), Some(&plan(5)));
}

#[test]
fn the_first_description_of_a_task_stays() {
    let small = plan(5);
    let mut manifest = running(&small, 1, None);
    let (task, first) = manifest.tasks().iter().next().expect("a task");
    let (task, first) = (*task, first.clone());
    // The same journal and the same ids, on fewer machines.
    let fewer = Cell::formed(&plan(4));
    let mut others = fewer
        .bookings()
        .map(|booking| fewer.describe(booking))
        .filter(|other| other.booking().journal == task.journal);
    let other = others.next().expect("the same journal");
    assert_ne!(other.machines(), first.machines());
    manifest.formatted(task.role, other);
    assert_eq!(manifest.tasks()[&task], first);
}

/// The entries that the disk of the machine of `manifest` holds.
fn entries(manifest: &Manifest) -> Vec<Entry> {
    let new = Entry::New {
        machine: manifest.machine(),
        socket: manifest.socket(),
    };
    let plan = manifest.plan().cloned().map(Entry::Plan);
    let formatted = manifest.tasks().iter().map(|(task, journal)| {
        let (role, journal) = (task.role, journal.clone());
        Entry::Formatted { role, journal }
    });
    [new].into_iter().chain(plan).chain(formatted).collect()
}

#[test]
fn a_manifest_comes_back_from_its_entries() {
    let manifest = running(&plan(5), 1, None);
    let entries = entries(&manifest);
    assert_eq!(entries.len(), 2 + manifest.tasks().len());
    let read = entries.iter().map(|entry| {
        let bytes = entry.to_bytes();
        for short in 0..bytes.len() {
            assert_eq!(Entry::from_bytes(&bytes[..short]), None);
        }
        Entry::from_bytes(&bytes).expect("an entry")
    });
    assert_eq!(Manifest::replay(read), Some(manifest));
}

#[test]
fn entries_of_no_machine_give_no_manifest() {
    let good = entries(&running(&plan(5), 1, None));
    let theirs = entries(&running(&plan(5), 2, None));
    let twice = [good[0].clone(), good[0].clone()];
    let other_plan = [good[0].clone(), good[1].clone(), Entry::Plan(plan(4))];
    let other_machine = [good[0].clone(), theirs[2].clone()];
    for bad in [&[][..], &good[1..], &twice, &other_plan, &other_machine] {
        assert_eq!(Manifest::replay(bad.iter().cloned()), None);
    }
}

#[test]
fn a_new_machine_knows_the_tasks_that_the_one_before_lost() {
    let plan = plan(5);
    let gone = running(&plan, 1, None);
    assert!(lost(&gone, None).is_empty(), "it lost nothing");
    let mut new = Manifest::new(MachineId(10), socket(1));
    assert!(lost(&new, None).is_empty(), "it knows no cell yet");
    new.take(plan).expect("no plan before");
    let ids = gone.tasks().iter().filter(|(task, _)| {
        matches!(
            task.role,
            Role::Node(_) | Role::Matchmaker(_) | Role::Controller(_)
        )
    });
    assert!(lost(&new, None).iter().eq(ids));
}

/// A cell with one of everything.
fn full() -> Cell {
    let mut cell = formed(&plan(5));
    create(&mut cell, "orders");
    assert!(register(&mut cell, 50, 5).is_ok());
    let missing = cell.missing();
    let seat = cell.seat(missing.first().expect("the control journal"));
    assert_eq!(apply(&mut cell, seat), Ok(Done::Seated));
    create(&mut cell, "bills");
    let eu = namespace("acme", "eu");
    let Ok(Creation::Write(command)) = cell.create_namespace(&eu, RequestId(1), JournalId(0xE0))
    else {
        panic!("a new namespace");
    };
    assert!(apply(&mut cell, command).is_ok());
    let asked = cell.create(&eu, &name("bills"), RequestId(1), drawn("eu"), |_| true);
    let Ok(Creation::Write(command)) = asked else {
        panic!("a new journal: {asked:?}");
    };
    assert!(apply(&mut cell, command).is_ok());
    cell
}

#[test]
fn a_command_reads_back_from_its_bytes() {
    let cell = full();
    let commands = [
        creation(&cell, "new", 9),
        Command::Register {
            machine: MachineId(7),
            socket: SocketAddrV6::new(Ipv6Addr::LOCALHOST, 4500, 3, 4).into(),
            replaces: Some(MachineId(5)),
        },
        Command::Register {
            machine: MachineId(8),
            socket: socket(8),
            replaces: None,
        },
        Command::Seat {
            tenant: ACME,
            journal: JournalId(5),
            on: MachineId(50),
            node: Some(NodeId(90)),
            matchmaker: None,
            controller: Some(NodeId(91)),
            places: BTreeSet::from(
                [IndexRole::Batcher, IndexRole::Unbatcher].map(|role| IndexSeat { role, index: 1 }),
            ),
        },
        Command::CreateTenant {
            name: tenant("zeta"),
            request: RequestId(3),
            tenant: TenantId(4),
            catalog: JournalId(5),
        },
        Command::BeginUniverse {
            request: RequestId(3),
            catalog: JournalId(5),
        },
        Command::CreateNamespace {
            name: NamespaceName::default(),
            request: RequestId(3),
            tenant: TenantId(4),
            catalog: JournalId(5),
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
    // The next id is after the version, the two ids, a flag and the two limits. A state that
    // would give a used id again is no state.
    let mut low = bytes.clone();
    low[26..34].copy_from_slice(&2_u64.to_le_bytes());
    assert_eq!(Cell::restore(&low), None);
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
                for (tenant, one) in cell.tenants() {
                    for namespace in one.namespaces.keys() {
                        let path = NamespacePath {
                            tenant: tenant.clone(),
                            namespace: namespace.clone(),
                        };
                        let id = JournalId(3);
                        let asked = cell.create(&path, &name("new"), RequestId(3), id, |_| true);
                        assert_ne!(asked, Err(Refusal::UnknownNamespace));
                    }
                }
            }
        }
    }
}

#[test]
fn a_plan_and_a_description_read_back_from_their_bytes() {
    let cell = full();
    let opened = opened(&cell, "bills");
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

#[test]
fn the_text_of_a_cell_id_reads_back() {
    for id in [CellId(1), CellId(0xCE), CellId(u64::MAX)] {
        assert_eq!(id.to_string().len(), 16);
        assert_eq!(id.to_string().parse(), Ok(id));
        assert_eq!(id.to_string().to_uppercase().parse(), Ok(id));
    }
    for bad in [
        "",
        "ce",
        "0000000000000000",
        "+0000000000000ce",
        "00000000000000ce0",
    ] {
        assert_eq!(bad.parse::<CellId>(), Err(BadId), "{bad}");
    }
}
