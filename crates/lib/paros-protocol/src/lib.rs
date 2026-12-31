//! **paros-protocol**: the calls of a parosd cell, and nothing else.
//!
//! ```text
//! WhereIs         fixed endpoint, on every machine   -> three references
//! Beat            fixed endpoint, on every machine   the register of the election
//! Catalog         on every machine                   open, list, list_namespaces, list_tenants,
//!                                                    plan, report, machines, map
//! Formation       on every machine                   identify, form
//! CellController  on the machine of the controller   create, create_namespace, create_tenant,
//!                                                    register, health
//! ```
//!
//! [`WhereIs`] and [`Beat`] are the well-known endpoints. A candidate of the
//! election sends beats to machines that it knows by their addresses alone, and a
//! register that started again answers it at once. The others are dynamic:
//! moonpool-rpc draws a new token for each registration and a new identity
//! for each start of a process, and a reference carries both. So a
//! reference dies with what it names:
//!
//! - A machine registers [`Catalog`] and [`Formation`] once in the life of
//!   its process. A call through a reference of an earlier life is refused
//!   as stale.
//! - A machine registers [`CellController`] once in the life of its process
//!   too, when it has a plan. It answers `NotReady` while it is not the
//!   controller.
//!
//! A caller that gets such a refusal asks [`WhereIs`] again. moonpool-rpc
//! delivers a call at most once and never repeats it. Each call here is
//! safe to repeat, so the caller repeats it.
//!
//! Each call to a machine of a cell carries the id of that cell ([`ToCell`]).
//! [`WhereIs`] and [`Formation`] do not: a new machine is in no cell. `map` does
//! not either: a caller reads there which cell it needs.
//!
//! A caller sends the names of a tenant, a namespace and a journal. An id in an answer
//! is an address, never a right.
//!
//! The crate depends on no other crate of paros. The client is in
//! paros-client, and the answers are in parosd. The packets of one journal
//! are not here: they belong to paros-journal.

use moonpool_rpc::{MethodId, RpcMethod, SchemaVersion, WellKnownId};

/// The fixed id of [`WhereIs`]: "pc" and a zero. The ids of the journal on
/// the same runtime start with "pj".
const BASE: u32 = 0x7063_0000;

/// The endpoint of [`WhereIs`], the same on every machine.
pub const WHERE_IS: WellKnownId = WellKnownId::new(BASE);

/// The endpoint of [`Beat`], the same on every machine. The numbers between
/// this one and [`WHERE_IS`] are the ids of the services.
pub const REGISTER: WellKnownId = WellKnownId::new(BASE + 4);

/// How a call ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum Status {
    /// The machine cannot answer now: it did not read the control journal,
    /// or it stopped being the controller. The call may have an effect.
    /// Ask again.
    NotReady = 0,
    /// The call did what it says.
    Done = 1,
    /// The request holds no value of its type.
    BadRequest = 2,
    /// Another request took this name.
    NameTaken = 3,
    /// The tenant has no journal with this name.
    NotFound = 4,
    /// The machine registered at another address before.
    Moved = 5,
    /// Another machine took the address of this one.
    Replaced = 6,
    /// The cell has no tenant with this name.
    UnknownTenant = 7,
    /// The machine belongs to another cell than the one of the request, or it
    /// waits for another one.
    OtherCell = 8,
    /// The name is for Paros alone: `paros`, or one that starts with `paros-`.
    ReservedName = 9,
    /// The tenant belongs to Paros: a person creates nothing in it.
    OfParos = 10,
    /// The tenant has no namespace with this name.
    UnknownNamespace = 11,
    /// The namespace is in another cell, says the map of the machine. The answer has
    /// the version of that map. The machine did nothing.
    NotHere = 12,
}

/// Asks a machine where the calls of the cell are.
#[derive(Clone, PartialEq, prost::Message)]
pub struct WhereRequest {}

/// Where the calls of the cell are, as one machine knows it.
#[derive(Clone, PartialEq, prost::Message)]
pub struct WhereReply {
    /// The catalog of the machine that answers.
    #[prost(message, optional, tag = "1")]
    pub catalog: Option<CatalogRef>,
    /// The controller, as the machine knows it. It may be gone: the call
    /// then fails, and the caller asks again.
    #[prost(message, optional, tag = "2")]
    pub controller: Option<CellControllerRef>,
    /// The calls of `cell init` of the machine that answers.
    #[prost(message, optional, tag = "3")]
    pub formation: Option<FormationRef>,
    /// The id of the cell of the machine that answers, or `None` when it has no
    /// plan. A caller learns the id here, and puts it in each call.
    #[prost(uint64, optional, tag = "4")]
    pub cell: Option<u64>,
}

/// Where the other calls of a machine are.
pub struct WhereIs;

impl RpcMethod for WhereIs {
    type Request = WhereRequest;
    type Reply = WhereReply;
    const METHOD: MethodId = MethodId::new(BASE);
    const SCHEMA: SchemaVersion = SchemaVersion::new(1);
    const NAME: &'static str = "cell.where_is";
}

/// A candidate of the election says to one register that it is alive, and asks
/// which other ones are.
#[derive(Clone, PartialEq, prost::Message)]
pub struct BeatRequest {
    /// The id of the cell that the call is for ([`ToCell`]).
    #[prost(uint64, tag = "15")]
    pub cell: u64,
    /// The session of the candidate and the number of this beat. `None` from a
    /// candidate that has no session to keep.
    #[prost(message, optional, tag = "1")]
    pub beat: Option<SessionBeat>,
    /// What the candidate read in the journal of the election. `None` when it has
    /// no whole state.
    #[prost(message, optional, tag = "2")]
    pub open: Option<OpenSessions>,
    /// The id of the journal of the election. A session is a position of that journal,
    /// so two elections can use one number.
    #[prost(uint64, tag = "3")]
    pub election: u64,
}

/// The highest beat of one session.
#[derive(Clone, Copy, PartialEq, Eq, prost::Message)]
pub struct SessionBeat {
    /// The position of the join of the session.
    #[prost(uint64, tag = "1")]
    pub session: u64,
    /// The number of the beat. It grows with each one.
    #[prost(uint64, tag = "2")]
    pub number: u64,
}

/// The sessions that are open at one position of the journal of the election.
#[derive(Clone, PartialEq, prost::Message)]
pub struct OpenSessions {
    /// The position after the last record that the candidate read.
    #[prost(uint64, tag = "1")]
    pub position: u64,
    /// The position of the join of each open session.
    #[prost(uint64, repeated, tag = "2")]
    pub sessions: Vec<u64>,
}

/// The answer to [`BeatRequest`]: what the register holds, with this beat.
#[derive(Clone, PartialEq, prost::Message)]
pub struct BeatReply {
    /// `Done`, `OtherCell`, or `NotReady` from a machine that has no plan. Only
    /// `Done` says that the register took the beat.
    #[prost(enumeration = "Status", tag = "1")]
    pub status: i32,
    /// With `Done`: a number that the register drew when its process started. A
    /// register that started again holds nothing of before.
    #[prost(uint64, tag = "2")]
    pub birth: u64,
    /// With `Done`: the highest beat of each session, in the order of the
    /// sessions.
    #[prost(message, repeated, tag = "3")]
    pub beats: Vec<SessionBeat>,
}

/// The call of a register of the election.
pub struct Beat;

impl RpcMethod for Beat {
    type Request = BeatRequest;
    type Reply = BeatReply;
    const METHOD: MethodId = MethodId::new(BASE + 4);
    const SCHEMA: SchemaVersion = SchemaVersion::new(1);
    const NAME: &'static str = "election.beat";
}

/// Asks to open a journal.
#[derive(Clone, PartialEq, prost::Message)]
pub struct OpenRequest {
    /// The id of the cell that the call is for ([`ToCell`]).
    #[prost(uint64, tag = "15")]
    pub cell: u64,
    /// The name of the journal in its namespace.
    #[prost(string, tag = "1")]
    pub name: String,
    /// The name of the tenant.
    #[prost(string, tag = "2")]
    pub tenant: String,
    /// The machine must have read the record at this position: the highest
    /// one of a [`CreateReply`] that the caller got. A machine that did not
    /// answers `NotReady`.
    #[prost(uint64, optional, tag = "3")]
    pub position: Option<u64>,
    /// The name of the namespace in its tenant.
    #[prost(string, tag = "4")]
    pub namespace: String,
    /// The version of the description that the caller has
    /// (`paros_control::cell::Booking::version`). The machine then answers when it
    /// knows a newer one. When none comes for some time, it answers with the one that it
    /// knows, and the caller asks again. None in the first call.
    #[prost(uint64, optional, tag = "5")]
    pub known: Option<u64>,
}

/// A request that only the machines of one cell serve.
///
/// A machine that holds a plan answers [`Status::OtherCell`] to a request for
/// another cell, and does nothing else. A machine with no plan is in no cell: it
/// does not check the id, and it has no answer but [`Status::NotReady`] and its
/// own report. [`WhereIs`] and [`Formation`] carry no id, because a new machine
/// serves them.
pub trait ToCell {
    /// The id of the cell that the request is for. Zero is no cell.
    fn cell(&self) -> u64;

    /// The same request, for `cell`.
    #[must_use]
    fn to_cell(self, cell: u64) -> Self;

    /// Whether a machine keeps the request until it has news. Such a request goes to one
    /// machine at a time: a machine with no answer yet is not slow.
    fn waits_for_news(&self) -> bool {
        false
    }
}

impl ToCell for OpenRequest {
    fn cell(&self) -> u64 {
        self.cell
    }

    fn to_cell(mut self, cell: u64) -> Self {
        self.cell = cell;
        self
    }

    fn waits_for_news(&self) -> bool {
        self.known.is_some()
    }
}

macro_rules! to_cell {
    ($($request:ty),* $(,)?) => {
        $(impl ToCell for $request {
            fn cell(&self) -> u64 {
                self.cell
            }

            fn to_cell(mut self, cell: u64) -> Self {
                self.cell = cell;
                self
            }
        })*
    };
}

to_cell!(
    BeatRequest,
    ListRequest,
    ListNamespacesRequest,
    ListTenantsRequest,
    CreateTenantRequest,
    CreateNamespaceRequest,
    CreateRequest,
    RegisterRequest,
    PlanRequest,
    HealthRequest,
    ReportRequest,
    MachinesRequest,
);

/// The answer to [`OpenRequest`].
#[derive(Clone, PartialEq, prost::Message)]
pub struct OpenReply {
    /// `Done`, `UnknownTenant`, `UnknownNamespace`, `NotFound`, `BadRequest` or
    /// `NotReady`.
    #[prost(enumeration = "Status", tag = "1")]
    pub status: i32,
    /// With `Done`: the bytes of a `paros_control::cell::Description`.
    #[prost(bytes = "vec", tag = "2")]
    pub description: Vec<u8>,
    /// With `Done`: whether the journal belongs to Paros. A person only reads it.
    #[prost(bool, tag = "3")]
    pub of_paros: bool,
    /// With `NotHere`: the version of the map of the machine.
    #[prost(uint64, tag = "4")]
    pub map: u64,
}

/// Asks for a page of the journals of a namespace, in the order of their names.
#[derive(Clone, PartialEq, prost::Message)]
pub struct ListRequest {
    /// The id of the cell that the call is for ([`ToCell`]).
    #[prost(uint64, tag = "15")]
    pub cell: u64,
    /// The page starts after this name. The first page starts after the
    /// empty text.
    #[prost(string, tag = "1")]
    pub after: String,
    /// The name of the tenant.
    #[prost(string, tag = "2")]
    pub tenant: String,
    /// The machine must have read the record at this position: the highest
    /// one of a [`CreateReply`] that the caller got. A machine that did not
    /// answers `NotReady`.
    #[prost(uint64, optional, tag = "3")]
    pub position: Option<u64>,
    /// The name of the namespace in its tenant.
    #[prost(string, tag = "4")]
    pub namespace: String,
}

/// Asks for a page of the namespaces of a tenant, in the order of their names.
#[derive(Clone, PartialEq, prost::Message)]
pub struct ListNamespacesRequest {
    /// The id of the cell that the call is for ([`ToCell`]).
    #[prost(uint64, tag = "15")]
    pub cell: u64,
    /// The page starts after this name. The first page starts after the
    /// empty text.
    #[prost(string, tag = "1")]
    pub after: String,
    /// The name of the tenant.
    #[prost(string, tag = "2")]
    pub tenant: String,
    /// As in [`ListRequest`].
    #[prost(uint64, optional, tag = "3")]
    pub position: Option<u64>,
}

/// Asks for a page of the tenants, in the order of their names.
#[derive(Clone, PartialEq, prost::Message)]
pub struct ListTenantsRequest {
    /// The id of the cell that the call is for ([`ToCell`]).
    #[prost(uint64, tag = "15")]
    pub cell: u64,
    /// The page starts after this name. The first page starts after the
    /// empty text.
    #[prost(string, tag = "1")]
    pub after: String,
    /// The machine must have read the record at this position: the highest
    /// one of a [`CreateReply`] that the caller got. A machine that did not
    /// answers `NotReady`.
    #[prost(uint64, optional, tag = "3")]
    pub position: Option<u64>,
}

/// One tenant, one namespace or one journal of a page.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Listed {
    /// Its name.
    #[prost(string, tag = "1")]
    pub name: String,
    /// Its id. A namespace has none: it is zero.
    #[prost(uint64, tag = "2")]
    pub id: u64,
    /// Of a tenant: whether it belongs to Paros.
    #[prost(bool, tag = "3")]
    pub of_paros: bool,
    /// Of a namespace: whether it stays in its cell for ever.
    #[prost(bool, tag = "4")]
    pub pinned: bool,
}

/// The answer to [`ListRequest`], to [`ListNamespacesRequest`] and to
/// [`ListTenantsRequest`].
#[derive(Clone, PartialEq, prost::Message)]
pub struct ListReply {
    /// `Done`, `UnknownTenant`, `UnknownNamespace`, `BadRequest` or `NotReady`.
    #[prost(enumeration = "Status", tag = "1")]
    pub status: i32,
    /// The page.
    #[prost(message, repeated, tag = "2")]
    pub page: Vec<Listed>,
    /// Whether names come after this page.
    #[prost(bool, tag = "3")]
    pub more: bool,
    /// As in [`OpenReply`].
    #[prost(uint64, tag = "4")]
    pub map: u64,
}

/// Asks to create a tenant.
#[derive(Clone, PartialEq, prost::Message)]
pub struct CreateTenantRequest {
    /// The id of the cell that the call is for ([`ToCell`]).
    #[prost(uint64, tag = "15")]
    pub cell: u64,
    /// The name of the tenant.
    #[prost(string, tag = "1")]
    pub name: String,
    /// The 16 bytes of the request id. A repeat carries the same ones.
    #[prost(bytes = "vec", tag = "2")]
    pub request: Vec<u8>,
}

/// Asks to create a namespace.
#[derive(Clone, PartialEq, prost::Message)]
pub struct CreateNamespaceRequest {
    /// The id of the cell that the call is for ([`ToCell`]).
    #[prost(uint64, tag = "15")]
    pub cell: u64,
    /// The name of the namespace in its tenant.
    #[prost(string, tag = "1")]
    pub name: String,
    /// The 16 bytes of the request id. A repeat carries the same ones.
    #[prost(bytes = "vec", tag = "2")]
    pub request: Vec<u8>,
    /// The name of the tenant.
    #[prost(string, tag = "3")]
    pub tenant: String,
    /// As in [`CreateRequest`].
    #[prost(uint64, optional, tag = "4")]
    pub position: Option<u64>,
}

/// Asks to create a journal.
#[derive(Clone, PartialEq, prost::Message)]
pub struct CreateRequest {
    /// The id of the cell that the call is for ([`ToCell`]).
    #[prost(uint64, tag = "15")]
    pub cell: u64,
    /// The name of the journal in its namespace.
    #[prost(string, tag = "1")]
    pub name: String,
    /// The 16 bytes of the request id. A repeat carries the same ones.
    #[prost(bytes = "vec", tag = "2")]
    pub request: Vec<u8>,
    /// The name of the tenant.
    #[prost(string, tag = "3")]
    pub tenant: String,
    /// As in [`OpenRequest`]. A controller that lost its place, and does not
    /// know it yet, never says that a new tenant is unknown.
    #[prost(uint64, optional, tag = "4")]
    pub position: Option<u64>,
    /// The name of the namespace in its tenant.
    #[prost(string, tag = "5")]
    pub namespace: String,
}

/// The answer to [`CreateRequest`], to [`CreateNamespaceRequest`] and to
/// [`CreateTenantRequest`].
#[derive(Clone, PartialEq, prost::Message)]
pub struct CreateReply {
    /// `Done`, `NameTaken`, `UnknownTenant`, `UnknownNamespace`, `ReservedName`,
    /// `OfParos`, `BadRequest` or `NotReady`.
    #[prost(enumeration = "Status", tag = "1")]
    pub status: i32,
    /// With `Done`: the id of the tenant or of the journal. A namespace has none:
    /// it is zero.
    #[prost(uint64, tag = "2")]
    pub id: u64,
    /// With `Done`: the position of its record in the control journal.
    #[prost(uint64, tag = "3")]
    pub position: u64,
    /// As in [`OpenReply`].
    #[prost(uint64, tag = "4")]
    pub map: u64,
}

/// Asks to bring a machine in the cell.
#[derive(Clone, PartialEq, prost::Message)]
pub struct RegisterRequest {
    /// The id of the cell that the call is for ([`ToCell`]).
    #[prost(uint64, tag = "15")]
    pub cell: u64,
    /// The id that the machine drew.
    #[prost(uint64, tag = "1")]
    pub machine: u64,
    /// The address of its runtime, `ip:port`.
    #[prost(string, tag = "2")]
    pub socket: String,
}

/// The answer to [`RegisterRequest`].
#[derive(Clone, PartialEq, prost::Message)]
pub struct RegisterReply {
    /// `Done`, `Moved`, `Replaced`, `BadRequest` or `NotReady`.
    #[prost(enumeration = "Status", tag = "1")]
    pub status: i32,
}

/// Asks for the plan of the cell.
#[derive(Clone, PartialEq, prost::Message)]
pub struct PlanRequest {
    /// The id of the cell that the call is for ([`ToCell`]).
    #[prost(uint64, tag = "15")]
    pub cell: u64,
}

/// The answer to [`PlanRequest`].
#[derive(Clone, PartialEq, prost::Message)]
pub struct PlanReply {
    /// `Done`, or `NotReady` from a machine that has no plan.
    #[prost(enumeration = "Status", tag = "1")]
    pub status: i32,
    /// With `Done`: the bytes of the `paros_control::cell::Plan`, from which
    /// a new machine finds the control journal.
    #[prost(bytes = "vec", tag = "2")]
    pub plan: Vec<u8>,
    /// With `Done`: the bytes of the newest `paros_control::cell::Description`
    /// of the control journal that the machine holds. The tasks of the plan can
    /// all be lost by now.
    #[prost(bytes = "vec", tag = "3")]
    pub control: Vec<u8>,
    /// With `Done`: the same for the journal of the election.
    #[prost(bytes = "vec", tag = "4")]
    pub election: Vec<u8>,
}

/// Asks a machine who it is, before `cell init` gives it a plan.
#[derive(Clone, PartialEq, prost::Message)]
pub struct IdentifyRequest {}

/// The answer to [`IdentifyRequest`].
#[derive(Clone, PartialEq, prost::Message)]
pub struct IdentifyReply {
    /// The id that the machine drew. A machine that lost its disk has a new
    /// one.
    #[prost(uint64, tag = "1")]
    pub machine: u64,
    /// What a [`FormRequest`] must carry. It ends at the next
    /// [`IdentifyRequest`], and when the process of the machine ends.
    #[prost(uint64, tag = "2")]
    pub ticket: u64,
    /// The bytes of the `paros_control::cell::Plan` that the machine holds,
    /// if it belongs to a cell.
    #[prost(bytes = "vec", optional, tag = "3")]
    pub plan: Option<Vec<u8>>,
    /// The id of the one cell that the machine enters, if it was started with
    /// one. It takes no other plan.
    #[prost(uint64, optional, tag = "4")]
    pub waits_for: Option<u64>,
}

/// Gives a machine the plan of its cell.
#[derive(Clone, PartialEq, prost::Message)]
pub struct FormRequest {
    /// The ticket of the last [`IdentifyReply`].
    #[prost(uint64, tag = "1")]
    pub ticket: u64,
    /// The bytes of the `paros_control::cell::Plan`. It names the machine by
    /// its id.
    #[prost(bytes = "vec", tag = "2")]
    pub plan: Vec<u8>,
}

/// The answer to [`FormRequest`].
#[derive(Clone, PartialEq, prost::Message)]
pub struct FormReply {
    /// `Done` once the plan is on the disk of the machine and each store
    /// that the plan gives to it is formatted, `OtherCell`,
    /// `NotReady` when the ticket ended or the plan does not name the
    /// machine, or `BadRequest`: the bytes hold no plan, or its write limits
    /// are not those of the machine.
    #[prost(enumeration = "Status", tag = "1")]
    pub status: i32,
}

/// What the controller knows of a machine.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum Health {
    /// It never answered this controller, and is not silent. A new controller knows nothing.
    Unknown = 0,
    /// It answers.
    Answers = 1,
    /// The failure detector of the controller says that it is dead, or another machine
    /// has its address.
    Silent = 2,
}

/// Asks for the health of the cell.
#[derive(Clone, PartialEq, prost::Message)]
pub struct HealthRequest {
    /// The id of the cell that the call is for ([`ToCell`]).
    #[prost(uint64, tag = "15")]
    pub cell: u64,
}

/// One machine of a [`HealthReply`].
#[derive(Clone, PartialEq, prost::Message)]
pub struct MachineHealth {
    /// The id of the machine.
    #[prost(uint64, tag = "1")]
    pub machine: u64,
    /// The address of its runtime, `ip:port`.
    #[prost(string, tag = "2")]
    pub socket: String,
    /// What the controller knows of it.
    #[prost(enumeration = "Health", tag = "3")]
    pub health: i32,
    /// The position of its last report ([`ReportReply::position`]). It stays
    /// when the machine is silent.
    #[prost(uint64, optional, tag = "4")]
    pub position: Option<u64>,
    /// The tasks of its last report.
    #[prost(message, repeated, tag = "5")]
    pub tasks: Vec<TaskReport>,
    /// The load of its last report. It stays when the machine is silent, and is
    /// old then.
    #[prost(message, optional, tag = "6")]
    pub load: Option<LoadReport>,
}

/// The answer to [`HealthRequest`].
#[derive(Clone, PartialEq, prost::Message)]
pub struct HealthReply {
    /// `Done` or `NotReady`.
    #[prost(enumeration = "Status", tag = "1")]
    pub status: i32,
    /// With `Done`: every machine in service, in the order of the ids.
    #[prost(message, repeated, tag = "2")]
    pub machines: Vec<MachineHealth>,
}

/// Asks a machine what it does now.
#[derive(Clone, PartialEq, prost::Message)]
pub struct ReportRequest {
    /// The id of the cell that the call is for ([`ToCell`]).
    #[prost(uint64, tag = "15")]
    pub cell: u64,
}

/// One task of a [`ReportReply`].
#[derive(Clone, PartialEq, prost::Message)]
pub struct TaskReport {
    /// The name of the task, as its address in its journal ends.
    #[prost(string, tag = "1")]
    pub name: String,
    /// Whether the store of the task is gone. A machine that lost its disk
    /// answers so for the nodes of its earlier life.
    #[prost(bool, tag = "2")]
    pub lost: bool,
    /// The last decision of a controller of a journal. Another task has none,
    /// and neither does a controller that did not decide yet. Only [`ReportReply`]
    /// has it: in a [`HealthReply`] its age would be an old one.
    #[prost(message, optional, tag = "3")]
    pub decision: Option<DecisionReport>,
    /// The first slot of the log that a replica does not hold on its disk. Another
    /// task has none, and neither does a replica that did not say it since it
    /// started. Only [`ReportReply`] has it.
    #[prost(uint64, optional, tag = "4")]
    pub holds: Option<u64>,
    /// Whether the task is a node that retired: no leader needs its votes any more.
    #[prost(bool, tag = "5")]
    pub retired: bool,
}

/// What a controller of a journal does now, or what it waits for.
#[derive(Clone, PartialEq, prost::Message)]
pub struct DecisionReport {
    /// The name of the kind of the decision, such as `no_spare`. A reader that
    /// does not know the name treats the decision as unknown.
    #[prost(string, tag = "1")]
    pub kind: String,
    /// The ids of the nodes of the journal that the decision names.
    #[prost(uint64, repeated, tag = "2")]
    pub nodes: Vec<u64>,
    /// The ids of the matchmakers of the journal that the decision names.
    #[prost(uint64, repeated, tag = "3")]
    pub matchmakers: Vec<u64>,
    /// How long the controller has decided this, about one of these members, in
    /// milliseconds.
    #[prost(uint64, tag = "4")]
    pub lasts_ms: u64,
    /// The tasks that do not answer the controller.
    #[prost(message, repeated, tag = "5")]
    pub silent: Vec<SilentTask>,
}

/// A task that does not answer the controllers of its journal.
#[derive(Clone, PartialEq, prost::Message)]
pub struct SilentTask {
    /// The name of its role, such as `batcher`. A reader that does not know the name
    /// leaves the task out.
    #[prost(string, tag = "1")]
    pub role: String,
    /// Its index in the role, or the id of a node and of a matchmaker.
    #[prost(uint64, tag = "2")]
    pub id: u64,
    /// How many machines had its place when the controller asked it.
    #[prost(uint64, tag = "3")]
    pub generation: u64,
}

/// The answer to [`ReportRequest`].
#[derive(Clone, PartialEq, prost::Message)]
pub struct ReportReply {
    /// The id of the machine. A machine that lost its disk has a new one.
    #[prost(uint64, tag = "1")]
    pub machine: u64,
    /// The next position of the control journal that the machine reads, once
    /// it read the journal to its end.
    #[prost(uint64, optional, tag = "2")]
    pub position: Option<u64>,
    /// The tasks of the machine, in the order of their names.
    #[prost(message, repeated, tag = "3")]
    pub tasks: Vec<TaskReport>,
    /// `Done` or `OtherCell`.
    #[prost(enumeration = "Status", tag = "4")]
    pub status: i32,
    /// How busy the machine is.
    #[prost(message, optional, tag = "5")]
    pub load: Option<LoadReport>,
    /// How long the process has run with this id, in milliseconds.
    #[prost(uint64, tag = "6")]
    pub runs_ms: u64,
    /// Whether the machine has open work: its `Health` of moonpool. A machine that
    /// does not say it is not settled.
    #[prost(message, optional, tag = "7")]
    pub state: Option<StateReport>,
}

/// The state of one part of a machine, as its `Health` gives it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum PartState {
    /// A value that the reader does not know. It is not settled.
    Unknown = 0,
    /// Nothing to repair, nothing in flight, nothing planned.
    Settled = 1,
    /// Open work that the part does alone, now or later.
    Working = 2,
    /// Open work that the part cannot close alone.
    Stuck = 3,
}

/// What a machine says of its open work, in a [`ReportReply`].
#[derive(Clone, PartialEq, prost::Message)]
pub struct StateReport {
    /// The worst state of all the parts of the machine.
    #[prost(enumeration = "PartState", tag = "1")]
    pub state: i32,
    /// One item for each part that is not settled, in the order of the paths.
    #[prost(message, repeated, tag = "2")]
    pub open: Vec<OpenPart>,
    /// Goes up at each change. Two reports of one process with the same version
    /// say the same, with no change between them.
    #[prost(uint64, tag = "3")]
    pub version: u64,
}

/// One part of a machine that is not settled.
#[derive(Clone, PartialEq, prost::Message)]
pub struct OpenPart {
    /// The names from the machine to the part, joined with `/`.
    #[prost(string, tag = "1")]
    pub path: String,
    /// `Working` or `Stuck`.
    #[prost(enumeration = "PartState", tag = "2")]
    pub state: i32,
    /// The kind of the open work, a name that does not change.
    #[prost(string, tag = "3")]
    pub what: String,
    /// The details for a person.
    #[prost(string, tag = "4")]
    pub detail: String,
}

/// How busy a machine is, over its last seconds. A number that the machine does
/// not know is absent, and never zero.
#[derive(Clone, PartialEq, prost::Message)]
pub struct LoadReport {
    /// The CPU time of the process, in thousandths of one core.
    #[prost(uint32, optional, tag = "1")]
    pub process_cpu: Option<u32>,
    /// The busy time of the run loop, in thousandths.
    #[prost(uint32, optional, tag = "2")]
    pub run_loop: Option<u32>,
    /// The busy time of all the cores of the host, in thousandths of them all.
    #[prost(uint32, optional, tag = "3")]
    pub machine_cpu: Option<u32>,
    /// The time when the disk had something to do, in thousandths.
    #[prost(uint32, optional, tag = "4")]
    pub disk_busy: Option<u32>,
    /// The operations that the disk has to do now.
    #[prost(uint64, optional, tag = "5")]
    pub disk_active: Option<u64>,
    /// The filesystem of the machine.
    #[prost(message, optional, tag = "6")]
    pub disk: Option<RoomReport>,
    /// The memory of the process, in bytes.
    #[prost(uint64, optional, tag = "7")]
    pub process_memory: Option<u64>,
    /// The memory of the host.
    #[prost(message, optional, tag = "8")]
    pub memory: Option<RoomReport>,
}

/// How full a disk or a memory is.
#[derive(Clone, Copy, PartialEq, Eq, prost::Message)]
pub struct RoomReport {
    /// The bytes that are left.
    #[prost(uint64, tag = "1")]
    pub free: u64,
    /// All its bytes.
    #[prost(uint64, tag = "2")]
    pub total: u64,
}

/// Asks for the machines of the cell.
#[derive(Clone, PartialEq, prost::Message)]
pub struct MachinesRequest {
    /// The id of the cell that the call is for ([`ToCell`]).
    #[prost(uint64, tag = "15")]
    pub cell: u64,
}

/// One machine of a [`MachinesReply`].
#[derive(Clone, PartialEq, prost::Message)]
pub struct MachineOf {
    /// The id of the machine.
    #[prost(uint64, tag = "1")]
    pub machine: u64,
    /// The address of its runtime, `ip:port`.
    #[prost(string, tag = "2")]
    pub socket: String,
    /// `false` once it lost its disk and another machine took its address.
    #[prost(bool, tag = "3")]
    pub in_service: bool,
}

/// The answer to [`MachinesRequest`].
#[derive(Clone, PartialEq, prost::Message)]
pub struct MachinesReply {
    /// `Done` or `NotReady`.
    #[prost(enumeration = "Status", tag = "1")]
    pub status: i32,
    /// With `Done`: every machine that was in the cell, in the order of the
    /// ids.
    #[prost(message, repeated, tag = "2")]
    pub machines: Vec<MachineOf>,
}

/// Asks for the map of the universe. It names no cell, so a machine of any cell
/// answers.
#[derive(Clone, PartialEq, prost::Message)]
pub struct MapRequest {}

/// The answer to [`MapRequest`].
#[derive(Clone, PartialEq, prost::Message)]
pub struct MapReply {
    /// `Done`, or `NotReady` from a machine that has no plan.
    #[prost(enumeration = "Status", tag = "1")]
    pub status: i32,
    /// With `Done`: the bytes of the newest `paros_control::universe::Map` that the
    /// machine knows.
    #[prost(bytes = "vec", tag = "2")]
    pub map: Vec<u8>,
}

/// What every machine answers from its own copy of the cell.
#[moonpool_rpc::service(id = 0x7063_0001, version = 1)]
pub trait Catalog {
    /// How to reach the journal of a name.
    #[method(id = 1, schema = 1)]
    async fn open(&self, request: OpenRequest) -> OpenReply;
    /// The journals of a namespace, one page at a time.
    #[method(id = 2, schema = 1)]
    async fn list(&self, request: ListRequest) -> ListReply;
    /// The tenants of the cell, one page at a time.
    #[method(id = 3, schema = 1)]
    async fn list_tenants(&self, request: ListTenantsRequest) -> ListReply;
    /// The plan of the cell. It never changes, so any machine that has it
    /// answers, with no controller.
    #[method(id = 4, schema = 1)]
    async fn plan(&self, request: PlanRequest) -> PlanReply;
    /// What the machine does now. The controller asks every machine again
    /// and again. Unlike `identify`, it changes nothing on the machine.
    #[method(id = 5, schema = 1)]
    async fn report(&self, request: ReportRequest) -> ReportReply;
    /// The machines of the cell, with those that lost their disks. The
    /// machine answers from the copy that it has. So once it read the control
    /// journal after its start, it answers also when that journal does not:
    /// the newest machine can be missing.
    #[method(id = 6, schema = 1)]
    async fn machines(&self, request: MachinesRequest) -> MachinesReply;
    /// The namespaces of a tenant, one page at a time.
    #[method(id = 7, schema = 1)]
    async fn list_namespaces(&self, request: ListNamespacesRequest) -> ListReply;
    /// Which cell has each namespace of the universe.
    #[method(id = 8, schema = 1)]
    async fn map(&self, request: MapRequest) -> MapReply;
}

/// What every machine answers to `cell init`, which forms a cell.
#[moonpool_rpc::service(id = 0x7063_0003, version = 1)]
pub trait Formation {
    /// Who the machine is, and the plan that it holds.
    #[method(id = 1, schema = 1)]
    async fn identify(&self, request: IdentifyRequest) -> IdentifyReply;
    /// Takes the plan of a cell, for ever. The same plan again gets the same
    /// answer.
    #[method(id = 2, schema = 1)]
    async fn form(&self, request: FormRequest) -> FormReply;
}

/// What only the controller answers. It answers `create`, `create_namespace`,
/// `create_tenant` and `register` once the control journal holds the record.
#[moonpool_rpc::service(id = 0x7063_0002, version = 1)]
pub trait CellController {
    /// Creates a journal, or answers the one that the same request created.
    #[method(id = 1, schema = 1)]
    async fn create(&self, request: CreateRequest) -> CreateReply;
    /// Brings a machine in the cell. The same machine at the same address
    /// gets the same answer.
    #[method(id = 2, schema = 1)]
    async fn register(&self, request: RegisterRequest) -> RegisterReply;
    /// Which machines answer the controller.
    #[method(id = 3, schema = 1)]
    async fn health(&self, request: HealthRequest) -> HealthReply;
    /// Creates a tenant, or answers the one that the same request created.
    #[method(id = 4, schema = 1)]
    async fn create_tenant(&self, request: CreateTenantRequest) -> CreateReply;
    /// Creates a namespace, or answers the one that the same request created.
    #[method(id = 5, schema = 1)]
    async fn create_namespace(&self, request: CreateNamespaceRequest) -> CreateReply;
}
