//! The answers of a machine: pure functions of the cell that it folds.
//!
//! `cell` is `None` while the machine did not read the control journal: it
//! then answers [`Status::NotReady`], never "no such journal". A copy of the
//! cell below the position of the request answers the same.
//!
//! A machine that has a plan serves only the requests for its own cell
//! ([`is_for`]). Every other one gets [`Status::OtherCell`]. A call on a namespace that
//! the map gives to another cell gets [`Status::NotHere`].
//!
//! An answer that says what the cell does not hold (no such journal, no such
//! tenant, a list of names) comes from a read that began after the request: any client
//! may have created the journal since the last read.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::time::Duration;

use moonpool_core::LocalTimeProvider;
use moonpool_rpc::IncomingRequest;
use paros_client::{decided, load};
use paros_consensus::Slot;
use paros_consensus::journal::Seq;
use paros_control::cell::health::TaskHealth;
use paros_control::cell::{
    self, Cell, CellId, Decided, Done, JournalName, Load, MachineId, Manifest, NamespaceName,
    NamespacePath, Owner, Refusal, RequestId, Task, TenantName, View,
};
use paros_control::universe::Map;
use paros_metrics::Metrics;
use paros_protocol::{
    CatalogRef, CatalogRequest, CellControllerRef, CellControllerRequest, CreateNamespaceRequest,
    CreateReply, CreateRequest, CreateTenantRequest, FormationRef, Health, HealthReply,
    ListNamespacesRequest, ListReply, ListRequest, ListTenantsRequest, Listed, MachineHealth,
    MachineOf, MachinesReply, MapReply, OpenPart, OpenReply, OpenRequest, PartState, PlanReply,
    RegisterReply, RegisterRequest, ReportReply, StateReport, Status, TaskReport, ToCell,
    WhereReply,
};

use crate::metrics::Caller;
use crate::place;

/// The most names of one page of [`list`], [`list_namespaces`] and [`list_tenants`].
pub const PAGE: usize = 1000;

/// The answer to `WhereIs` of the machine that serves `catalog` and
/// `formation`, in `cell`. `controller` is what the election says.
#[must_use]
pub fn where_is(
    catalog: &CatalogRef,
    formation: &FormationRef,
    controller: Option<&CellControllerRef>,
    cell: Option<CellId>,
) -> WhereReply {
    WhereReply {
        catalog: Some(catalog.clone()),
        controller: controller.cloned(),
        formation: Some(formation.clone()),
        cell: cell.map(|cell| cell.0),
    }
}

/// Whether a machine in `cell` serves `request`. A machine in no cell has no id
/// to check.
#[must_use]
pub fn is_for(cell: Option<CellId>, request: &impl ToCell) -> bool {
    cell.is_none_or(|cell| cell.0 == request.cell())
}

/// Why a machine of `cell` with the `newest` map does not serve `request`, a call on
/// the namespace `path`: the status, and the version of the map.
fn gate(
    cell: Option<CellId>,
    newest: Option<&Map>,
    request: &impl ToCell,
    path: Option<NamespacePath>,
) -> Option<(Status, u64)> {
    if !is_for(cell, request) {
        return Some((Status::OtherCell, 0));
    }
    let ((cell, map), path) = cell.zip(newest).zip(path)?;
    let refusal = place::refusal(map, cell, &path)?;
    Some((refusal, map.version()))
}

/// Answers a call that the [`gate`] refuses.
macro_rules! refused {
    ($caller:ident, $reply:expr, $why:expr, $type:ident { $($map:ident)? }) => {{
        let answer = $type {
            status: $why.0.into(),
            $($map: $why.1,)?
            ..$type::default()
        };
        $caller.gets($reply, &answer);
        None
    }};
}

/// `request`, when a machine in `cell` with the `newest` map serves it. Any other one
/// gets its answer here.
pub(crate) fn catalog_of<'a, T: LocalTimeProvider, M: Metrics>(
    cell: Option<CellId>,
    newest: Option<&Map>,
    request: CatalogRequest,
    caller: Caller<'a, T, M>,
) -> Option<(Caller<'a, T, M>, CatalogRequest)> {
    let why = match &request {
        CatalogRequest::Open(IncomingRequest { request, .. }) => {
            let path = namespace(&request.tenant, &request.namespace);
            gate(cell, newest, request, path)
        }
        CatalogRequest::List(IncomingRequest { request, .. }) => {
            let path = namespace(&request.tenant, &request.namespace);
            gate(cell, newest, request, path)
        }
        CatalogRequest::ListNamespaces(IncomingRequest { request, .. }) => {
            let path = default_of(&request.tenant);
            gate(cell, newest, request, path)
        }
        CatalogRequest::ListTenants(asked) => gate(cell, newest, &asked.request, None),
        CatalogRequest::Plan(asked) => gate(cell, newest, &asked.request, None),
        CatalogRequest::Machines(asked) => gate(cell, newest, &asked.request, None),
        CatalogRequest::Report(_) | CatalogRequest::Map(_) => None,
    };
    let Some(why) = why else {
        return Some((caller, request));
    };
    match request {
        CatalogRequest::Open(asked) => refused!(caller, asked.reply, why, OpenReply { map }),
        CatalogRequest::List(asked) => refused!(caller, asked.reply, why, ListReply { map }),
        CatalogRequest::ListNamespaces(asked) => {
            refused!(caller, asked.reply, why, ListReply { map })
        }
        CatalogRequest::ListTenants(asked) => refused!(caller, asked.reply, why, ListReply { map }),
        CatalogRequest::Plan(asked) => refused!(caller, asked.reply, why, PlanReply {}),
        CatalogRequest::Machines(asked) => refused!(caller, asked.reply, why, MachinesReply {}),
        CatalogRequest::Report(_) | CatalogRequest::Map(_) => Some((caller, request)),
    }
}

/// As [`catalog_of`], for the requests to the controller of `cell`.
pub(crate) fn controller_of<'a, T: LocalTimeProvider, M: Metrics>(
    cell: CellId,
    newest: Option<&Map>,
    request: CellControllerRequest,
    caller: Caller<'a, T, M>,
) -> Option<(Caller<'a, T, M>, CellControllerRequest)> {
    let cell = Some(cell);
    let why = match &request {
        CellControllerRequest::Create(IncomingRequest { request, .. }) => {
            let path = namespace(&request.tenant, &request.namespace);
            gate(cell, newest, request, path)
        }
        CellControllerRequest::CreateNamespace(IncomingRequest { request, .. }) => {
            let path = namespace(&request.tenant, &request.name);
            gate(cell, newest, request, path)
        }
        CellControllerRequest::CreateTenant(IncomingRequest { request, .. }) => {
            gate(cell, newest, request, default_of(&request.name))
        }
        CellControllerRequest::Register(asked) => gate(cell, newest, &asked.request, None),
        CellControllerRequest::Health(asked) => gate(cell, newest, &asked.request, None),
    };
    let Some(why) = why else {
        return Some((caller, request));
    };
    match request {
        CellControllerRequest::Create(asked) => {
            refused!(caller, asked.reply, why, CreateReply { map })
        }
        CellControllerRequest::CreateNamespace(asked) => {
            refused!(caller, asked.reply, why, CreateReply { map })
        }
        CellControllerRequest::CreateTenant(asked) => {
            refused!(caller, asked.reply, why, CreateReply { map })
        }
        CellControllerRequest::Register(asked) => {
            let status = why.0.into();
            caller.gets(asked.reply, &RegisterReply { status });
            None
        }
        CellControllerRequest::Health(asked) => refused!(caller, asked.reply, why, HealthReply {}),
    }
}

/// The answer to `map`, from the newest map of the machine.
#[must_use]
pub fn map(newest: Option<&Map>) -> MapReply {
    newest.map_or_else(MapReply::default, |map| MapReply {
        status: Status::Done.into(),
        map: map.to_bytes(),
    })
}

/// The tasks of a machine, as its report names them.
#[derive(Clone, Copy, Debug)]
pub struct Tasks<'a> {
    /// The health of each task.
    pub health: &'a BTreeMap<Task, TaskHealth>,
    /// What the controllers of journals among them decided.
    pub decided: &'a BTreeMap<Task, Decided>,
    /// What its replicas copied.
    pub copied: &'a BTreeMap<Task, Slot>,
}

/// The answer to `report` of `machine`, whose process `runs` for this long. Its copy of the
/// control journal reads `position` next, and it has these `tasks`, this `load`, and this
/// `state` of its health.
#[must_use]
pub fn report(
    machine: MachineId,
    runs: Duration,
    position: Option<Seq>,
    tasks: Tasks<'_>,
    load: &Load,
    state: &moonpool_health::Report,
) -> ReportReply {
    let Tasks {
        health,
        decided,
        copied,
    } = tasks;
    let tasks = health.iter().map(|(task, health)| TaskReport {
        decision: decided.get(task).map(decided::to_wire),
        holds: copied.get(task).map(|slot| slot.0),
        ..of_task(task.name(), *health)
    });
    let mut tasks: Vec<TaskReport> = tasks.collect();
    tasks.sort_by(|one, other| one.name.cmp(&other.name));
    ReportReply {
        machine: machine.0,
        position: position.map(|position| position.0),
        tasks,
        status: Status::Done.into(),
        load: Some(load::to_wire(load)),
        state: Some(state_of(state)),
        runs_ms: u64::try_from(runs.as_millis()).unwrap_or(u64::MAX),
    }
}

/// The wire form of the report of a [`moonpool_health::Health`].
#[must_use]
pub fn state_of(report: &moonpool_health::Report) -> StateReport {
    let state = |state: moonpool_health::State| match state {
        moonpool_health::State::Settled => PartState::Settled,
        moonpool_health::State::Working => PartState::Working,
        moonpool_health::State::Stuck => PartState::Stuck,
    };
    let open = report.open.iter().map(|open| OpenPart {
        path: open.path.clone(),
        state: state(open.state).into(),
        what: open.what.to_owned(),
        detail: open.detail.clone(),
    });
    StateReport {
        state: state(report.state).into(),
        open: open.collect(),
        version: report.version,
    }
}

/// The report of the task `name`, with nothing on what it does.
fn of_task(name: String, health: TaskHealth) -> TaskReport {
    TaskReport {
        name,
        lost: health == TaskHealth::Lost,
        retired: health == TaskHealth::Retired,
        decision: None,
        holds: None,
    }
}

/// The answer to `health`, from the view of the controller and the addresses
/// of its machines. A view that did not ask every machine yet says nothing.
#[must_use]
pub fn health(seen: Option<(&View, &BTreeMap<MachineId, SocketAddr>)>) -> HealthReply {
    let Some((view, sockets)) = seen.filter(|(view, _)| view.whole()) else {
        return HealthReply::default();
    };
    let machine = |(id, socket): (&MachineId, &SocketAddr)| {
        let seen = view.machines().get(id)?;
        let health = match seen.health() {
            cell::Health::Unknown => Health::Unknown,
            cell::Health::Answers => Health::Answers,
            cell::Health::Silent => Health::Silent,
        };
        let last = seen.last();
        let of_report = |report: &cell::Report| -> Vec<TaskReport> {
            let tasks = report.tasks.iter();
            tasks
                .map(|(name, health)| of_task(name.clone(), *health))
                .collect()
        };
        Some(MachineHealth {
            machine: id.0,
            socket: socket.to_string(),
            health: health.into(),
            position: last.and_then(|report| report.position).map(|at| at.0),
            tasks: last.map_or_default(of_report),
            load: last.map(|report| load::to_wire(&report.load)),
        })
    };
    HealthReply {
        status: Status::Done.into(),
        machines: sockets.iter().filter_map(machine).collect(),
    }
}

/// The answer to `plan`, from the manifest of the machine.
#[must_use]
pub fn plan(manifest: Option<&Manifest>) -> PlanReply {
    let held = manifest.and_then(|held| held.plan().zip(held.cell_journals()));
    let Some((plan, [control, election])) = held else {
        return PlanReply {
            status: Status::NotReady.into(),
            ..PlanReply::default()
        };
    };
    PlanReply {
        status: Status::Done.into(),
        plan: plan.to_bytes(),
        control: control.to_bytes(),
        election: election.to_bytes(),
    }
}

/// The cell, when this copy read the record at `position` of a request. With
/// `None` the answer is [`Status::NotReady`].
#[must_use]
pub fn current(cell: Option<&Cell>, position: Option<u64>) -> Option<&Cell> {
    cell.filter(|cell| position.is_none_or(|position| cell.read(Seq(position))))
}

/// The namespace that two names of a request give, or `None` when one of them is
/// no name.
fn namespace(tenant: &str, namespace: &str) -> Option<NamespacePath> {
    Some(NamespacePath {
        tenant: TenantName::new(tenant)?,
        namespace: NamespaceName::new(namespace)?,
    })
}

/// The namespace that knows the ones of `tenant`, or `None` when that is no name.
fn default_of(tenant: &str) -> Option<NamespacePath> {
    TenantName::new(tenant).map(NamespacePath::default_of)
}

/// The answer to `open`.
#[must_use]
pub fn open(cell: Option<&Cell>, request: &OpenRequest) -> OpenReply {
    let refused = |status: Status| OpenReply {
        status: status.into(),
        ..OpenReply::default()
    };
    let path = namespace(&request.tenant, &request.namespace);
    let Some((path, name)) = path.zip(JournalName::new(&request.name)) else {
        return refused(Status::BadRequest);
    };
    let Some(cell) = current(cell, request.position) else {
        return refused(Status::NotReady);
    };
    match cell.open(&path, &name) {
        Err(refusal) => refused(status(refusal)),
        Ok(None) => refused(Status::NotFound),
        Ok(Some(description)) => OpenReply {
            status: Status::Done.into(),
            description: description.to_bytes(),
            of_paros: cell.tenants()[&path.tenant].owner == Owner::Paros,
            ..OpenReply::default()
        },
    }
}

/// The answer to a list that `refusal` ends.
fn no_list(refusal: Status) -> ListReply {
    ListReply {
        status: refusal.into(),
        ..ListReply::default()
    }
}

/// The answer to `list`.
#[must_use]
pub fn list(cell: Option<&Cell>, request: &ListRequest) -> ListReply {
    let Some(path) = namespace(&request.tenant, &request.namespace) else {
        return no_list(Status::BadRequest);
    };
    let Some(cell) = current(cell, request.position) else {
        return no_list(Status::NotReady);
    };
    let namespace = match cell.namespace(&path) {
        Ok(namespace) => namespace,
        Err(refusal) => return no_list(status(refusal)),
    };
    let journals = namespace.journals.iter().map(|(name, entry)| Listed {
        name: name.to_string(),
        id: entry.booking.journal.0,
        ..Listed::default()
    });
    page(journals, &request.after)
}

/// The answer to `list_namespaces`.
#[must_use]
pub fn list_namespaces(cell: Option<&Cell>, request: &ListNamespacesRequest) -> ListReply {
    let Some(tenant) = TenantName::new(&request.tenant) else {
        return no_list(Status::BadRequest);
    };
    let Some(cell) = current(cell, request.position) else {
        return no_list(Status::NotReady);
    };
    let Some(tenant) = cell.tenants().get(&tenant) else {
        return no_list(Status::UnknownTenant);
    };
    let namespaces = tenant.namespaces.iter().map(|(name, one)| Listed {
        name: name.to_string(),
        pinned: one.pinned,
        ..Listed::default()
    });
    page(namespaces, &request.after)
}

/// The answer to `list_tenants`.
#[must_use]
pub fn list_tenants(cell: Option<&Cell>, request: &ListTenantsRequest) -> ListReply {
    let Some(cell) = current(cell, request.position) else {
        return ListReply::default();
    };
    let tenants = cell.tenants().iter().map(|(name, tenant)| Listed {
        name: name.to_string(),
        id: tenant.id.0,
        of_paros: tenant.owner == Owner::Paros,
        ..Listed::default()
    });
    page(tenants, &request.after)
}

/// The answer to `machines`.
#[must_use]
pub fn machines(cell: Option<&Cell>) -> MachinesReply {
    let Some(cell) = cell else {
        return MachinesReply::default();
    };
    let machines = cell.machines().iter().map(|(id, machine)| MachineOf {
        machine: id.0,
        socket: machine.socket.to_string(),
        in_service: machine.in_service,
    });
    MachinesReply {
        status: Status::Done.into(),
        machines: machines.collect(),
    }
}

/// Gives `caller` the answer to `request` from `cell`.
pub(crate) fn catalog<T: LocalTimeProvider, M: Metrics>(
    cell: Option<&Cell>,
    held: Option<&Manifest>,
    request: CatalogRequest,
    caller: Caller<'_, T, M>,
) {
    match request {
        CatalogRequest::Plan(asked) => caller.gets(asked.reply, &plan(held)),
        CatalogRequest::Open(asked) => caller.gets(asked.reply, &open(cell, &asked.request)),
        CatalogRequest::List(asked) => caller.gets(asked.reply, &list(cell, &asked.request)),
        CatalogRequest::ListTenants(asked) => {
            caller.gets(asked.reply, &list_tenants(cell, &asked.request));
        }
        CatalogRequest::ListNamespaces(asked) => {
            caller.gets(asked.reply, &list_namespaces(cell, &asked.request));
        }
        CatalogRequest::Machines(asked) => caller.gets(asked.reply, &machines(cell)),
        // `shown.rs` answers the first one, and the machine the other one, with `map`.
        CatalogRequest::Report(_) | CatalogRequest::Map(_) => {}
    }
}

/// Whether `request` waits for a newer description of its journal than the one that
/// its caller has, and `cell` has none yet ([`OpenRequest::known`]).
pub(crate) fn waits_for_news(cell: Option<&Cell>, request: &CatalogRequest) -> bool {
    let (Some(cell), CatalogRequest::Open(IncomingRequest { request, .. })) = (cell, request)
    else {
        return false;
    };
    let path = namespace(&request.tenant, &request.namespace);
    let journal = path.zip(JournalName::new(&request.name));
    let entry = journal.and_then(|(path, name)| cell.namespace(&path).ok()?.journals.get(&name));
    let known = request.known.zip(entry);
    is_for(Some(cell.id()), request)
        && known.is_some_and(|(known, entry)| entry.booking.version() <= known)
}

/// Whether `cell`, an old state, is enough to answer `request`: it holds the
/// journal to open, or the answer can come from an old state. A journal
/// never goes away, but one that `cell` does not hold may be there now.
pub(crate) fn is_enough(cell: &Cell, request: &CatalogRequest) -> bool {
    match request {
        CatalogRequest::Plan(_)
        | CatalogRequest::Report(_)
        | CatalogRequest::Machines(_)
        | CatalogRequest::Map(_) => true,
        CatalogRequest::Open(IncomingRequest { request, .. }) => {
            let absent = [
                Status::NotFound,
                Status::UnknownNamespace,
                Status::UnknownTenant,
                Status::NotReady,
            ];
            let status = open(Some(cell), request).status;
            absent.iter().all(|absent| status != i32::from(*absent))
        }
        CatalogRequest::List(IncomingRequest { request, .. }) => {
            namespace(&request.tenant, &request.namespace).is_none()
        }
        CatalogRequest::ListNamespaces(IncomingRequest { request, .. }) => {
            TenantName::new(&request.tenant).is_none()
        }
        CatalogRequest::ListTenants(_) => false,
    }
}

/// The page of `named`, in the order of the names, that starts after `after`.
fn page(named: impl Iterator<Item = Listed>, after: &str) -> ListReply {
    let mut rest = named.skip_while(|one| one.name.as_str() <= after);
    ListReply {
        status: Status::Done.into(),
        page: rest.by_ref().take(PAGE).collect(),
        more: rest.next().is_some(),
        ..ListReply::default()
    }
}

/// The request id in the bytes of a request.
fn request_id(bytes: &[u8]) -> Option<RequestId> {
    let bytes = <[u8; 16]>::try_from(bytes).ok()?;
    Some(RequestId(u128::from_le_bytes(bytes)))
}

/// The tenant that `request` asks the controller to create, or `None` for a
/// bad request ([`Status::BadRequest`]).
#[must_use]
pub fn tenant_creation(request: &CreateTenantRequest) -> Option<(TenantName, RequestId)> {
    Some((
        TenantName::new(&request.name)?,
        request_id(&request.request)?,
    ))
}

/// The namespace that `request` asks the controller to create, or `None` for a
/// bad request ([`Status::BadRequest`]).
#[must_use]
pub fn namespace_creation(request: &CreateNamespaceRequest) -> Option<(NamespacePath, RequestId)> {
    Some((
        namespace(&request.tenant, &request.name)?,
        request_id(&request.request)?,
    ))
}

/// The journal that `request` asks the controller to create, or `None` for a
/// bad request ([`Status::BadRequest`]). The controller places it in the cell
/// that [`current`] gives for the position of the request.
#[must_use]
pub fn creation(request: &CreateRequest) -> Option<(NamespacePath, JournalName, RequestId)> {
    Some((
        namespace(&request.tenant, &request.namespace)?,
        JournalName::new(&request.name)?,
        request_id(&request.request)?,
    ))
}

/// The machine that `request` brings, or `None` for a bad request
/// ([`Status::BadRequest`]).
#[must_use]
pub fn registration(request: &RegisterRequest) -> Option<(MachineId, std::net::SocketAddr)> {
    Some((MachineId(request.machine), request.socket.parse().ok()?))
}

/// The status of a refusal of the fold.
fn status(refusal: Refusal) -> Status {
    match refusal {
        Refusal::NameTaken => Status::NameTaken,
        Refusal::ReservedName => Status::ReservedName,
        Refusal::OfParos => Status::OfParos,
        Refusal::UnknownTenant => Status::UnknownTenant,
        Refusal::UnknownNamespace => Status::UnknownNamespace,
        Refusal::Moved => Status::Moved,
        Refusal::Replaced => Status::Replaced,
        // Another record landed before the one of the controller, or too few
        // machines answer now. The caller asks again.
        Refusal::BadBooking(_)
        | Refusal::UnknownMachine(_)
        | Refusal::Stale
        | Refusal::HasAStore
        | Refusal::UnknownJournal
        | Refusal::Seated
        | Refusal::UsedId
        | Refusal::TooFewMachines => Status::NotReady,
    }
}

/// The answer to `create`, to `create_namespace` and to `create_tenant`, from the outcome of the
/// command.
#[must_use]
pub fn created(outcome: Result<Done, Refusal>) -> CreateReply {
    let (status, id, position) = match outcome {
        Ok(Done::Created(new)) => (Status::Done, new.id.0, new.at.0),
        Ok(Done::CreatedNamespace(new)) => (Status::Done, 0, new.at.0),
        Ok(Done::CreatedTenant(new)) => (Status::Done, new.id.0, new.at.0),
        // The outcome of another command: a programmer error that promises
        // nothing to the caller.
        Ok(Done::Registered | Done::Seated | Done::Moved | Done::Withdrawn) => {
            (Status::NotReady, 0, 0)
        }
        Err(refusal) => (status(refusal), 0, 0),
    };
    CreateReply {
        status: status.into(),
        id,
        position,
        ..CreateReply::default()
    }
}

/// The answer to `register`, from the outcome of its command.
#[must_use]
pub fn registered(outcome: Result<Done, Refusal>) -> RegisterReply {
    RegisterReply {
        status: outcome.map_or_else(status, |_| Status::Done).into(),
    }
}
