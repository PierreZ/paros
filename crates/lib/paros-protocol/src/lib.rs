//! **paros-protocol**: the calls of a parosd cell, and nothing else.
//!
//! ```text
//! WhereIs         fixed endpoint, on every machine   -> two references
//! Catalog         on every machine                   open, list
//! CellController  on the machine of the controller   create, register, health
//! ```
//!
//! [`WhereIs`] is the one well-known endpoint. The two others are dynamic:
//! moonpool-rpc draws a new token for each registration and a new identity
//! for each start of a process, and a reference carries both. So a
//! reference dies with what it names:
//!
//! - A machine registers [`Catalog`] once in the life of its process. A
//!   call through a reference of an earlier life is refused as stale.
//! - A machine registers [`CellController`] when it becomes the controller, and
//!   drops it when another one takes its place. A call never reaches a
//!   machine that knows that it stopped being the controller.
//!
//! A caller that gets such a refusal asks [`WhereIs`] again. moonpool-rpc
//! delivers a call at most once and never repeats it. Each call here is
//! safe to repeat, so the caller repeats it.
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
    /// Another request created a journal with this name.
    NameTaken = 3,
    /// No journal has this name.
    NotFound = 4,
    /// The machine registered at another address before.
    Moved = 5,
    /// Another machine took the address of this one.
    Replaced = 6,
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
    /// The controller of the last renewal that the machine read. It may
    /// be gone: the call then fails, and the caller asks again.
    #[prost(message, optional, tag = "2")]
    pub controller: Option<CellControllerRef>,
}

/// The one call at a fixed endpoint.
pub struct WhereIs;

impl RpcMethod for WhereIs {
    type Request = WhereRequest;
    type Reply = WhereReply;
    const METHOD: MethodId = MethodId::new(BASE);
    const SCHEMA: SchemaVersion = SchemaVersion::new(1);
    const NAME: &'static str = "cell.where_is";
}

/// Asks to open a journal.
#[derive(Clone, PartialEq, prost::Message)]
pub struct OpenRequest {
    /// The name of the journal.
    #[prost(string, tag = "1")]
    pub name: String,
}

/// The answer to [`OpenRequest`].
#[derive(Clone, PartialEq, prost::Message)]
pub struct OpenReply {
    /// `Done`, `NotFound`, `BadRequest` or `NotReady`.
    #[prost(enumeration = "Status", tag = "1")]
    pub status: i32,
    /// With `Done`: the bytes of a `paros_control::cell::Description`.
    #[prost(bytes = "vec", tag = "2")]
    pub description: Vec<u8>,
}

/// Asks for a page of the journals, in the order of their names.
#[derive(Clone, PartialEq, prost::Message)]
pub struct ListRequest {
    /// The page starts after this name. The first page starts after the
    /// empty text.
    #[prost(string, tag = "1")]
    pub after: String,
}

/// One journal of a page.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Listed {
    /// The name of the journal.
    #[prost(string, tag = "1")]
    pub name: String,
    /// The id of the journal.
    #[prost(uint64, tag = "2")]
    pub journal: u64,
}

/// The answer to [`ListRequest`].
#[derive(Clone, PartialEq, prost::Message)]
pub struct ListReply {
    /// `Done` or `NotReady`.
    #[prost(enumeration = "Status", tag = "1")]
    pub status: i32,
    /// The page.
    #[prost(message, repeated, tag = "2")]
    pub journals: Vec<Listed>,
    /// Whether journals come after this page.
    #[prost(bool, tag = "3")]
    pub more: bool,
}

/// Asks to create a journal.
#[derive(Clone, PartialEq, prost::Message)]
pub struct CreateRequest {
    /// The name of the journal.
    #[prost(string, tag = "1")]
    pub name: String,
    /// The 16 bytes of the request id. A repeat carries the same ones.
    #[prost(bytes = "vec", tag = "2")]
    pub request: Vec<u8>,
}

/// The answer to [`CreateRequest`].
#[derive(Clone, PartialEq, prost::Message)]
pub struct CreateReply {
    /// `Done`, `NameTaken`, `BadRequest` or `NotReady`.
    #[prost(enumeration = "Status", tag = "1")]
    pub status: i32,
    /// With `Done`: the id of the journal.
    #[prost(uint64, tag = "2")]
    pub journal: u64,
}

/// Asks to bring a machine in the cell.
#[derive(Clone, PartialEq, prost::Message)]
pub struct RegisterRequest {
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
    /// With `Done`: the bytes of the `paros_control::cell::Plan`, from which
    /// the machine finds the control journal.
    #[prost(bytes = "vec", tag = "2")]
    pub plan: Vec<u8>,
}

/// What the controller knows of a machine.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum Health {
    /// The controller did not check it yet. A new controller knows nothing.
    Unknown = 0,
    /// It answers.
    Answers = 1,
    /// It does not answer.
    Silent = 2,
}

/// Asks for the health of the cell.
#[derive(Clone, PartialEq, prost::Message)]
pub struct HealthRequest {}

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

/// What every machine answers from its own copy of the cell.
#[moonpool_rpc::service(id = 0x7063_0001, version = 1)]
pub trait Catalog {
    /// How to reach the journal of a name.
    #[method(id = 1, schema = 1)]
    async fn open(&self, request: OpenRequest) -> OpenReply;
    /// The journals of the cell, one page at a time.
    #[method(id = 2, schema = 1)]
    async fn list(&self, request: ListRequest) -> ListReply;
}

/// What only the controller answers. It answers `create` and `register` once
/// the control journal holds their record.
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
}
