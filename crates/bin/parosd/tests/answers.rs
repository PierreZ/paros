//! The answers of a machine. The calls themselves run in `tests/client/`.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::time::Duration;

use moonpool_rpc::{AccessClass, Endpoint, EndpointToken, Incarnation};
use paros_client::decided::to_wire;
use paros_consensus::Slot;
use paros_consensus::journal::{JournalId, Seq};
use paros_control::cell::health::{Heard, TaskHealth};
use paros_control::cell::{
    Cell, CellId, CellIds, Created, Creation, Decided, Description, Done, JournalName, Load,
    MachineId, Manifest, NamespacePath, Plan, Refusal, Report, RequestId, Task, TenantId,
    TenantName, UniverseId, View, WriteLimits,
};
use paros_journal::task::Kind;
use paros_protocol::{
    CatalogRef, CellControllerRef, CreateRequest, FormationRef, Health, ListNamespacesRequest,
    ListRequest, ListTenantsRequest, OpenPart, OpenRequest, PartState, RegisterRequest,
    StateReport, Status,
};
use paros_replicated_state_machine::StateMachine;
use parosd::answer;

fn socket(n: u8) -> SocketAddr {
    SocketAddr::from(([10, 0, 1, n], 4500))
}

fn plan(limits: WriteLimits) -> Plan {
    let machines = (1..=5).map(|n| (MachineId(u64::from(n)), socket(n)));
    let ids = CellIds {
        universe: UniverseId(0x0A11),
        cell: CellId(0xCE),
        tenant: TenantId(1),
        control: JournalId(2),
        election: JournalId(3),
    };
    Plan::new(ids, machines, limits).expect("a plan")
}

fn name(text: &str) -> JournalName {
    JournalName::new(text).expect("a name")
}

fn tenant(text: &str) -> TenantName {
    TenantName::new(text).expect("a name")
}

/// Creates the tenant `text`, with this id.
fn found(cell: &mut Cell, text: &str, id: u64) {
    let written = cell.create_tenant(&tenant(text), RequestId(1), TenantId(id));
    let Ok(Creation::Write(create)) = written else {
        panic!("a new name");
    };
    assert!(cell.apply(Seq(0), create).is_ok());
}

/// A cell with the tenant `acme`, and `journals` in it.
fn cell(limits: WriteLimits, journals: impl IntoIterator<Item = String>) -> Cell {
    let mut cell = Cell::formed(&plan(limits));
    found(&mut cell, "acme", 2);
    for (id, journal) in (10..).zip(journals) {
        let (acme, journal) = (NamespacePath::default_of(tenant("acme")), name(&journal));
        let written = cell.create(&acme, &journal, RequestId(1), JournalId(id), |_| true);
        let Ok(Creation::Write(create)) = written else {
            panic!("a new name");
        };
        assert!(cell.apply(Seq(0), create).is_ok());
    }
    cell
}

/// Asks for the journals of `acme` after a name.
fn page_after(after: &str) -> ListRequest {
    ListRequest {
        after: after.to_owned(),
        tenant: "acme".to_owned(),
        namespace: "default".to_owned(),
        position: None,
        ..ListRequest::default()
    }
}

fn endpoint(token: u64) -> Endpoint {
    let token = EndpointToken::from_parts(token, 0);
    Endpoint::new(socket(1), Incarnation::from_raw(7), token)
}

#[test]
fn a_machine_that_read_nothing_never_says_not_found() {
    let open = OpenRequest {
        tenant: "acme".to_owned(),
        namespace: "default".to_owned(),
        name: "orders".to_owned(),
        position: None,
        ..OpenRequest::default()
    };
    assert_eq!(answer::open(None, &open).status(), Status::NotReady);
    let list = answer::list(None, &page_after(""));
    assert_eq!(list.status(), Status::NotReady);
    let tenants = answer::list_tenants(None, &ListTenantsRequest::default());
    assert_eq!(tenants.status(), Status::NotReady);

    let empty = cell(WriteLimits::DEFAULT, []);
    let missing = answer::open(Some(&empty), &open);
    assert_eq!(missing.status(), Status::NotFound);
}

#[test]
fn open_answers_the_journal() {
    let cell = cell(WriteLimits::DEFAULT, ["orders".to_owned()]);
    let ask = |name: &str| OpenRequest {
        tenant: "acme".to_owned(),
        namespace: "default".to_owned(),
        name: name.to_owned(),
        position: None,
        ..OpenRequest::default()
    };
    let reply = answer::open(Some(&cell), &ask("orders"));
    assert_eq!(reply.status(), Status::Done);
    let described = Description::from_bytes(&reply.description);
    let known = cell.open(&NamespacePath::default_of(tenant("acme")), &name("orders"));
    assert_eq!(described, known.expect("a known tenant"));
    let bad = answer::open(Some(&cell), &ask("no name"));
    assert_eq!(bad.status(), Status::BadRequest);
}

#[test]
fn a_long_list_comes_in_pages() {
    let journals = answer::PAGE + 1;
    let cell = cell(
        WriteLimits::DEFAULT,
        (0..journals).map(|n| format!("j-{n}")),
    );
    let first = answer::list(Some(&cell), &page_after(""));
    assert_eq!((first.page.len(), first.more), (answer::PAGE, true));
    let after = first.page.last().expect("a full page").name.clone();
    let second = answer::list(Some(&cell), &page_after(&after));
    assert_eq!((second.page.len(), second.more), (1, false));
    let mut names: Vec<&str> = first.page.iter().map(|one| one.name.as_str()).collect();
    names.extend(second.page.iter().map(|one| one.name.as_str()));
    let known: Vec<&str> = cell.tenants()[&tenant("acme")]
        .journals()
        .map(|(_, name, _)| name.as_str())
        .collect();
    assert_eq!(names, known);
}

#[test]
fn a_tenant_sees_only_its_journals() {
    let mut cell = cell(WriteLimits::DEFAULT, ["orders".to_owned()]);
    found(&mut cell, "zeta", 3);
    let of = |tenant: &str| {
        let request = ListRequest {
            tenant: tenant.to_owned(),
            namespace: "default".to_owned(),
            ..ListRequest::default()
        };
        let reply = answer::list(Some(&cell), &request);
        (reply.status(), reply.page.len())
    };
    assert_eq!(of("acme"), (Status::Done, 1));
    assert_eq!(of("zeta"), (Status::Done, 0));
    assert_eq!(of("nobody"), (Status::UnknownTenant, 0));
    assert_eq!(of("a/b"), (Status::BadRequest, 0));
    for (tenant, status) in [
        ("zeta", Status::NotFound),
        ("nobody", Status::UnknownTenant),
        ("paros", Status::UnknownNamespace),
    ] {
        let request = OpenRequest {
            tenant: tenant.to_owned(),
            namespace: "default".to_owned(),
            name: "orders".to_owned(),
            position: None,
            ..OpenRequest::default()
        };
        assert_eq!(answer::open(Some(&cell), &request).status(), status);
    }
    let tenants = answer::list_tenants(Some(&cell), &ListTenantsRequest::default());
    let names: Vec<&str> = tenants.page.iter().map(|one| one.name.as_str()).collect();
    assert_eq!(names, ["acme", "paros", "zeta"]);
}

#[test]
fn the_journals_of_paros_have_their_owner() {
    let cell = cell(WriteLimits::DEFAULT, ["orders".to_owned()]);
    let tenants = answer::list_tenants(Some(&cell), &ListTenantsRequest::default());
    let owners: Vec<bool> = tenants.page.iter().map(|one| one.of_paros).collect();
    assert_eq!(owners, [false, true]);
    let namespaces = |tenant: &str| {
        let request = ListNamespacesRequest {
            tenant: tenant.to_owned(),
            ..ListNamespacesRequest::default()
        };
        answer::list_namespaces(Some(&cell), &request)
    };
    let of = |tenant: &str| match namespaces(tenant).page.as_slice() {
        [one] => (one.name.clone(), one.pinned),
        page => panic!("one namespace: {page:?}"),
    };
    assert_eq!(of("acme"), ("default".to_owned(), false));
    let (own, pinned) = of("paros");
    assert!(own.starts_with("cell-") && pinned);
    assert_eq!(namespaces("nobody").status(), Status::UnknownTenant);
    assert_eq!(namespaces("a/b").status(), Status::BadRequest);
    for (tenant, namespace, name, of_paros) in [
        ("acme", "default", "orders", false),
        ("paros", own.as_str(), "control", true),
        ("paros", own.as_str(), "election", true),
    ] {
        let request = OpenRequest {
            tenant: tenant.to_owned(),
            namespace: namespace.to_owned(),
            name: name.to_owned(),
            ..OpenRequest::default()
        };
        let reply = answer::open(Some(&cell), &request);
        assert_eq!((reply.status(), reply.of_paros), (Status::Done, of_paros));
    }
}

#[test]
fn a_bad_request_is_refused() {
    let create = |name: &str, bytes: usize| CreateRequest {
        tenant: "acme".to_owned(),
        namespace: "default".to_owned(),
        name: name.to_owned(),
        request: vec![1; bytes],
        position: None,
        ..CreateRequest::default()
    };
    let id = RequestId(u128::from_le_bytes([1; 16]));
    let good = answer::creation(&create("orders", 16));
    assert_eq!(
        good,
        Some((
            NamespacePath::default_of(tenant("acme")),
            name("orders"),
            id
        ))
    );
    assert_eq!(answer::creation(&create("orders", 15)), None);
    assert_eq!(answer::creation(&create("", 16)), None);
    // A call with no namespace never means `default`.
    let nowhere = CreateRequest {
        namespace: String::new(),
        ..create("orders", 16)
    };
    assert_eq!(answer::creation(&nowhere), None);
    let cell = cell(WriteLimits::DEFAULT, ["orders".to_owned()]);
    let open = OpenRequest {
        tenant: "acme".to_owned(),
        name: "orders".to_owned(),
        ..OpenRequest::default()
    };
    let opened = answer::open(Some(&cell), &open);
    assert_eq!(opened.status(), Status::BadRequest);
    let list = ListRequest {
        namespace: String::new(),
        ..page_after("")
    };
    let listed = answer::list(Some(&cell), &list);
    assert_eq!(listed.status(), Status::BadRequest);
    let register = |socket: &str| RegisterRequest {
        machine: 9,
        socket: socket.to_owned(),
        ..RegisterRequest::default()
    };
    let good = answer::registration(&register("10.0.1.9:4500"));
    assert_eq!(good, Some((MachineId(9), socket(9))));
    assert_eq!(answer::registration(&register("machine-9")), None);
}

#[test]
fn an_outcome_becomes_an_answer() {
    let taken = answer::created(Err(Refusal::NameTaken));
    assert_eq!((taken.status(), taken.id), (Status::NameTaken, 0));
    let (id, at) = (JournalId(15), Seq(40));
    let created = answer::created(Ok(Done::Created(Created { id, at })));
    assert_eq!((created.status(), created.id), (Status::Done, 15));
    assert_eq!(created.position, 40);

    let (id, at) = (TenantId(9), Seq(41));
    let created = answer::created(Ok(Done::CreatedTenant(Created { id, at })));
    assert_eq!((created.status(), created.id), (Status::Done, 9));
    assert_eq!(created.position, 41);
    let at = Seq(42);
    let created = answer::created(Ok(Done::CreatedNamespace(Created { id: (), at })));
    assert_eq!((created.status(), created.position), (Status::Done, 42));
    let few = answer::created(Err(Refusal::TooFewMachines));
    assert_eq!(few.status(), Status::NotReady);
    let unknown = answer::created(Err(Refusal::UnknownTenant));
    assert_eq!(unknown.status(), Status::UnknownTenant);
    let reserved = answer::created(Err(Refusal::ReservedName));
    assert_eq!(reserved.status(), Status::ReservedName);
    let of_paros = answer::created(Err(Refusal::OfParos));
    assert_eq!(of_paros.status(), Status::OfParos);

    let joined = answer::registered(Ok(Done::Registered));
    assert_eq!(joined.status(), Status::Done);
    for (refusal, status) in [
        (Refusal::Moved, Status::Moved),
        (Refusal::Replaced, Status::Replaced),
        (Refusal::Stale, Status::NotReady),
        (Refusal::UnknownJournal, Status::NotReady),
        (Refusal::Seated, Status::NotReady),
    ] {
        let refused = answer::registered(Err(refusal));
        assert_eq!(refused.status(), status);
    }
}

#[test]
fn a_machine_behind_the_client_is_not_ready() {
    // Every record of this cell is at the position 0.
    let cell = cell(WriteLimits::DEFAULT, ["orders".to_owned()]);
    for (position, status) in [
        (None, Status::Done),
        (Some(0), Status::Done),
        (Some(1), Status::NotReady),
    ] {
        let open = OpenRequest {
            tenant: "acme".to_owned(),
            namespace: "default".to_owned(),
            name: "orders".to_owned(),
            position,
            ..OpenRequest::default()
        };
        assert_eq!(answer::open(Some(&cell), &open).status(), status);
        // The controller asks the same before it places a journal.
        let ready = answer::current(Some(&cell), position).is_some();
        assert_eq!(ready, status == Status::Done);
        let mut list = page_after("");
        list.position = position;
        assert_eq!(answer::list(Some(&cell), &list).status(), status);
        let tenants = ListTenantsRequest {
            position,
            ..ListTenantsRequest::default()
        };
        assert_eq!(answer::list_tenants(Some(&cell), &tenants).status(), status);
        let namespaces = ListNamespacesRequest {
            tenant: "acme".to_owned(),
            position,
            ..ListNamespacesRequest::default()
        };
        let listed = answer::list_namespaces(Some(&cell), &namespaces);
        assert_eq!(listed.status(), status);
    }
}

#[test]
fn a_machine_serves_the_plan_that_it_holds() {
    let plan = plan(WriteLimits::DEFAULT);
    let mut manifest = Manifest::new(MachineId(1), socket(1));
    assert_eq!(answer::plan(Some(&manifest)).status(), Status::NotReady);
    manifest.take(plan.clone()).expect("no plan before");
    let served = answer::plan(Some(&manifest));
    assert_eq!(served.status(), Status::Done);
    let cell = Cell::formed(&plan);
    let [control, election] = [cell.control(), cell.election()].map(|one| cell.describe(one));
    assert_eq!(Description::from_bytes(&served.control), Some(control));
    assert_eq!(Description::from_bytes(&served.election), Some(election));
    assert_eq!(Plan::from_bytes(&served.plan), Some(plan));
    let none = answer::plan(None);
    assert_eq!((none.status(), none.plan.len()), (Status::NotReady, 0));
}

#[test]
fn a_report_names_each_task_and_the_position_of_the_cell() {
    let mut cell = Cell::formed(&plan(WriteLimits::DEFAULT));
    let control = cell.control().clone();
    let task = |role| Task {
        tenant: control.tenant,
        journal: control.journal,
        role,
    };
    let mut roles = control.tasks().map(|(role, _)| role);
    let (one, other) = (roles.next(), roles.next());
    let one = task(one.expect("a task"));
    let other = task(other.expect("two tasks"));
    let tasks = BTreeMap::from([(one, TaskHealth::Runs), (other, TaskHealth::Lost)]);

    let steady = Decided {
        kind: Kind::Steady,
        nodes: Vec::new(),
        matchmakers: Vec::new(),
        silent: BTreeMap::new(),
        lasts: Duration::from_secs(3),
    };
    let decided = BTreeMap::from([(one, steady.clone())]);
    let copied = BTreeMap::from([(other, Slot(9))]);
    let load = Load {
        disk_busy: Some(5),
        ..Load::default()
    };
    let tasks = answer::Tasks {
        health: &tasks,
        decided: &decided,
        copied: &copied,
    };
    let health = moonpool_health::Health::new("machine");
    health.settled();
    let replica = health.child("replica");
    replica.working("replica behind", "1200 of 1500");
    let state = health.report();
    let report = answer::report(MachineId(7), Duration::ZERO, None, tasks, &load, &state);
    assert_eq!((report.machine, report.position), (7, None));
    assert_eq!(paros_client::load::from_wire(report.load.as_ref()), load);
    let open = OpenPart {
        path: "machine/replica".to_owned(),
        state: PartState::Working.into(),
        what: "replica behind".to_owned(),
        detail: "1200 of 1500".to_owned(),
    };
    let told = StateReport {
        state: PartState::Working.into(),
        open: vec![open],
        version: state.version,
    };
    assert_eq!(report.state, Some(told));
    let mut told = vec![
        (one.name(), false, Some(to_wire(&steady)), None),
        (other.name(), true, None, Some(9)),
    ];
    told.sort_by(|one, other| one.0.cmp(&other.0));
    let named = report.tasks.into_iter();
    let named = named.map(|task| (task.name, task.lost, task.decision, task.holds));
    assert_eq!(named.collect::<Vec<_>>(), told);

    let read = cell.position();
    found(&mut cell, "acme", 2);
    let report = answer::report(
        MachineId(7),
        Duration::from_millis(1_500),
        Some(cell.position()),
        tasks,
        &load,
        &state,
    );
    assert_eq!(report.position, Some(cell.position().0));
    assert_eq!(report.runs_ms, 1_500);
    assert_ne!(cell.position(), read);
}

#[test]
fn a_machine_names_the_machines_that_it_knows() {
    assert_eq!(answer::machines(None).status(), Status::NotReady);
    let mut cell = Cell::formed(&plan(WriteLimits::DEFAULT));
    let joins = cell.join(MachineId(9), socket(2));
    let joins = joins.expect("a free address").expect("a new machine");
    assert!(cell.apply(Seq(0), joins).is_ok());

    let reply = answer::machines(Some(&cell));
    assert_eq!(reply.status(), Status::Done);
    let told = (reply.machines.into_iter()).map(|one| (one.machine, one.socket, one.in_service));
    let mut expected: Vec<_> = (1..=5)
        .map(|n| (u64::from(n), socket(n).to_string(), n != 2))
        .collect();
    expected.push((9, socket(2).to_string(), true));
    assert_eq!(told.collect::<Vec<_>>(), expected);
}

#[test]
fn the_health_of_the_machines_is_told_when_each_one_was_asked() {
    let cell = Cell::formed(&plan(WriteLimits::DEFAULT));
    let machines = cell.machines().iter();
    let sockets = machines.map(|(id, one)| (*id, one.socket)).collect();
    let mut view = View::new(&cell);
    let told = |view: &View| answer::health(Some((view, &sockets)));
    assert_eq!(answer::health(None).status(), Status::NotReady);
    assert_eq!(told(&view).status(), Status::NotReady);

    let report = |id: MachineId| Report {
        machine: id,
        runs: Duration::ZERO,
        position: Some(Seq(id.0)),
        tasks: BTreeMap::from([("node-1".to_owned(), TaskHealth::Lost)]),
        decided: BTreeMap::new(),
        holds: BTreeMap::new(),
        load: Load {
            process_cpu: Some(u32::from(id.0 == 2)),
            ..Load::default()
        },
    };
    for id in sockets.keys() {
        assert_eq!(told(&view).status(), Status::NotReady);
        let heard = match id.0 {
            4 => Heard::Dead,
            _ => Heard::Report(Box::new(report(*id))),
        };
        view.hears(*id, heard, Duration::ZERO);
    }
    let reply = told(&view);
    assert_eq!(reply.status(), Status::Done);
    assert_eq!(reply.machines.len(), 5);
    for (one, n) in reply.machines.iter().zip(1..) {
        assert_eq!(
            (one.machine, &one.socket),
            (u64::from(n), &socket(n).to_string())
        );
        if n == 4 {
            assert_eq!((one.health(), one.position), (Health::Silent, None));
            assert_eq!(one.tasks, []);
        } else {
            assert_eq!(one.health(), Health::Answers);
            assert_eq!(one.position, Some(u64::from(n)));
            assert!(one.tasks[0].name == "node-1" && one.tasks[0].lost);
            let load = one.load.as_ref().expect("the load of a report");
            assert_eq!(load.process_cpu, Some(u32::from(n == 2)));
        }
    }
    // The last load stays when the machine is silent, for a person to see.
    view.hears(MachineId(2), Heard::Dead, Duration::ZERO);
    let second = &told(&view).machines[1];
    assert_eq!(second.health(), Health::Silent);
    let last = second.load.as_ref().and_then(|load| load.process_cpu);
    assert_eq!(last, Some(1));
}

#[test]
fn where_is_names_the_controller_of_the_election() {
    let catalog = CatalogRef::new(endpoint(1), AccessClass::Public);
    let controller = CellControllerRef::new(endpoint(2), AccessClass::Public);
    let formation = FormationRef::new(endpoint(3), AccessClass::Public);
    let nobody = answer::where_is(&catalog, &formation, None, None);
    assert_eq!(
        (nobody.catalog, nobody.controller),
        (Some(catalog.clone()), None)
    );
    let elected = answer::where_is(&catalog, &formation, Some(&controller), Some(CellId(0xCE)));
    assert_eq!(elected.controller, Some(controller));
    assert_eq!((nobody.cell, elected.cell), (None, Some(0xCE)));
}
