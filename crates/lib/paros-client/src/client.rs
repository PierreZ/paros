//! The client of a cell.
//!
//! ```text
//! let client = Client::new(providers, rpc, journals, me, machines, Patience::DEFAULT);
//! client.create_tenant(&acme).await?;
//! let tenant = client.tenant(acme);
//! tenant.create(&orders).await?;
//! let (journal, receiving) = tenant.journal(&orders).await?;
//! // run `receiving.run()` beside the calls of `journal`
//! ```
//!
//! After `journal`, the reads and the writes go from the program to the tasks
//! of the journal. They never pass through the cell.

use std::fmt;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};

use moonpool_core::{LocalProviders, RandomProvider};
use moonpool_rpc::{RpcConfig, RpcHandle, RpcProviders};
use paros_consensus::NodeId;
use paros_consensus::journal::JournalId;
use paros_consensus::membership::MatchmakerId;
use paros_control::cell::{
    CellId, Description, JournalName, RequestId, Shape, TenantId, TenantName, WriteLimits,
};
use paros_journal::config::JournalConfig;
use paros_journal::handle::{Handle, Receiver, Ticket};
use paros_journal_moonpool::{JournalRpc, MoonpoolClock, MoonpoolRandom, RpcNetwork, address};
use paros_protocol::{
    CreateReply, CreateRequest, CreateTenantRequest, ListReply, ListRequest, ListTenantsRequest,
    OpenRequest, Status,
};

use crate::calls::{CallError, Calls, NOT_READY, OTHER_CELL, Patience};
use crate::init::{Formed, InitError, init};
use crate::journal::{Journal, Receiving};

/// The handle of a journal on the network of the client.
pub type JournalHandle<P> = Handle<RpcNetwork<P>, MoonpoolClock<<P as LocalProviders>::Time>>;

/// What the program runs beside the calls of a [`JournalHandle`].
pub type JournalReceiver<P> = Receiver<RpcNetwork<P>, MoonpoolClock<<P as LocalProviders>::Time>>;

/// One append of a [`JournalHandle`], which the program can wait for again.
pub(crate) type JournalTicket<P> =
    Ticket<RpcNetwork<P>, MoonpoolClock<<P as LocalProviders>::Time>>;

/// `base`, made able to carry every journal of a cell with `limits`. Each
/// runtime of the cell and of its clients runs with it.
///
/// # Panics
///
/// When `limits` are not valid ([`WriteLimits::valid`]).
#[must_use]
pub fn rpc_config(limits: WriteLimits, base: RpcConfig) -> RpcConfig {
    assert!(limits.valid(), "a cell has valid write limits");
    // The largest journal of a cell. The size of a frame depends on the
    // number of its tasks, never on their addresses.
    let any = SocketAddr::from(([0, 0, 0, 0], 0));
    let nodes = 1..=Shape::CELL.most_nodes() as u64;
    let matchmakers = 1..=Shape::MOST_MATCHMAKERS as u64;
    let mut largest = JournalConfig::new(
        JournalId(1),
        nodes.map(|n| (NodeId(n), address(any, "node"))),
        matchmakers.map(|n| (MatchmakerId(n), address(any, "matchmaker"))),
    );
    largest.tunables = limits.tunables();
    paros_journal_moonpool::rpc_config(&largest, base)
}

/// Why a call of the client failed.
#[derive(Debug)]
pub enum ClientError {
    /// No machine answered in time.
    NoAnswer,
    /// The machines answer, and none can serve the call yet: the cell may
    /// have no controller now. As [`ClientError::NoAnswer`], a `create` may
    /// have an effect.
    NotReady,
    /// Every machine that the client asks is in another cell than the client. This
    /// is the cell of one of them. The call has no effect.
    OtherCell(CellId),
    /// Another request took this name.
    NameTaken,
    /// The name is for Paros alone: `paros`, or one that starts with `paros-`.
    ReservedName,
    /// The tenant belongs to Paros: a person creates nothing in it, and no call
    /// reads it by name yet.
    OfParos,
    /// The cell has no tenant with this name.
    UnknownTenant,
    /// The tenant has no journal with this name.
    NotFound,
    /// The cell is not formed ([`Client::init`]).
    Init(InitError),
    /// The runtime of the client cannot carry the journal: its frame is too
    /// small ([`rpc_config`]).
    Runtime(std::io::Error),
    /// A machine called the request bad, or its answer has no meaning: the
    /// client and the cell have different versions.
    Version,
}

impl fmt::Display for ClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoAnswer => f.write_str("no machine of the cell answered in time"),
            Self::NotReady => f.write_str(NOT_READY),
            Self::OtherCell(cell) => write!(f, "{OTHER_CELL} {cell}"),
            Self::NameTaken => f.write_str("another request took this name"),
            Self::ReservedName => f.write_str(
                "the name `paros' and the names that start with `paros-' are for paros itself",
            ),
            Self::OfParos => f.write_str("this tenant belongs to paros itself"),
            Self::UnknownTenant => f.write_str("no tenant has this name"),
            Self::NotFound => f.write_str("no journal has this name"),
            Self::Init(error) => error.fmt(f),
            Self::Runtime(error) => write!(f, "the runtime cannot carry the journal: {error}"),
            Self::Version => f.write_str("the client and the cell have different versions"),
        }
    }
}

impl std::error::Error for ClientError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Runtime(error) => Some(error),
            Self::Init(error) => Some(error),
            _ => None,
        }
    }
}

impl From<InitError> for ClientError {
    fn from(error: InitError) -> Self {
        Self::Init(error)
    }
}

impl From<CallError> for ClientError {
    fn from(error: CallError) -> Self {
        match error {
            CallError::NoAnswer => Self::NoAnswer,
            CallError::NotReady => Self::NotReady,
            CallError::OtherCell(cell) | CallError::NoneOfCell(cell) => Self::OtherCell(cell),
            CallError::Refused(Status::NameTaken) => Self::NameTaken,
            CallError::Refused(Status::ReservedName) => Self::ReservedName,
            CallError::Refused(Status::OfParos) => Self::OfParos,
            CallError::Refused(Status::UnknownTenant) => Self::UnknownTenant,
            CallError::Refused(Status::NotFound) => Self::NotFound,
            // No other status answers a call of a client.
            CallError::Refused(_) | CallError::Version => Self::Version,
        }
    }
}

/// A client of one cell.
///
/// The program owns the moonpool-rpc runtime and polls its driver. What the
/// client created is in every later answer, from any machine: a machine reads
/// the control journal again before it says what the cell does not hold.
pub struct Client<P: RpcProviders> {
    calls: Calls<P>,
    journals: JournalRpc<P>,
    me: SocketAddr,
    /// The position after the last record that this client created, or zero.
    read: AtomicU64,
}

impl<P: RpcProviders> Client<P> {
    /// A client that reaches the cell through any of `machines`.
    ///
    /// `rpc` is the runtime of the program and `journals` the journal on
    /// it. `me` is the address where the machines reach that runtime: the
    /// answers of a journal go there.
    #[must_use]
    pub fn new(
        providers: P,
        rpc: RpcHandle<P>,
        journals: JournalRpc<P>,
        me: SocketAddr,
        machines: Vec<SocketAddr>,
        patience: Patience,
    ) -> Self {
        Self {
            calls: Calls::new(providers, rpc, machines, patience),
            journals,
            me,
            read: AtomicU64::new(0),
        }
    }

    /// A client of the same cell that reaches it through `machines`, with
    /// another patience. What this one created is in its answers too.
    #[must_use]
    pub fn reaching(&self, machines: Vec<SocketAddr>, patience: Patience) -> Self {
        Self {
            calls: self.calls.reaching(machines, patience),
            journals: self.journals.clone(),
            me: self.me,
            read: AtomicU64::new(self.read.load(Ordering::Relaxed)),
        }
    }

    /// The calls of the cell.
    #[must_use]
    pub fn calls(&self) -> &Calls<P> {
        &self.calls
    }

    /// A handle on the journal of `config`, and the receiver that the program
    /// runs beside it. A program that has the name of a journal uses
    /// [`Tenant::open`].
    ///
    /// # Errors
    ///
    /// [`ClientError::Runtime`]
    pub fn handle(
        &self,
        config: JournalConfig,
    ) -> Result<(JournalHandle<P>, JournalReceiver<P>), ClientError> {
        // Each handle has its own address: two handles on one journal never
        // take the answers of each other.
        let draw: u64 = self.calls.providers().random().random();
        let me = address(self.me, &format!("client-{draw:016x}"));
        let network = self.journals.network(&config, &me);
        let network = network.map_err(ClientError::Runtime)?;
        let clock = MoonpoolClock(self.calls.providers().time().clone());
        let random = MoonpoolRandom(self.calls.providers().random().clone());
        Ok(Handle::new(config, me, network, clock, &random))
    }

    /// Forms the cell of the machines of this client, which are its first
    /// machines. It gives one plan to all of them, and each one then runs
    /// its part of the journals of the cell. `limits` are the write limits
    /// of every journal of the cell, and each machine must run with them.
    ///
    /// A run that finds a plan goes on with it, so a run that stopped in the
    /// middle is finished by the next one with the same machines.
    ///
    /// # Errors
    ///
    /// [`InitError`]
    pub async fn init(&self, limits: WriteLimits) -> Result<Vec<(SocketAddr, Formed)>, InitError> {
        init(self, limits).await
    }

    /// The journals of the tenant `name`. It makes no call: a tenant that
    /// does not exist fails at the first one.
    #[must_use]
    pub fn tenant(&self, name: TenantName) -> Tenant<'_, P> {
        Tenant { client: self, name }
    }

    /// Creates the tenant `name`, and answers its id.
    ///
    /// It draws one request id and repeats the call under it. A program
    /// that must go on after [`ClientError::NotReady`] keeps its own request
    /// id and uses [`Client::create_tenant_as`].
    ///
    /// # Errors
    ///
    /// [`ClientError::NameTaken`] when the tenant exists already,
    /// [`ClientError::ReservedName`] when the name is for Paros, or another error of the call.
    pub async fn create_tenant(&self, name: &TenantName) -> Result<TenantId, ClientError> {
        self.create_tenant_as(name, self.request()).await
    }

    /// Creates the tenant `name` under `request`. The same call again
    /// answers the same id.
    ///
    /// # Errors
    ///
    /// As [`Client::create_tenant`].
    pub async fn create_tenant_as(
        &self,
        name: &TenantName,
        request: RequestId,
    ) -> Result<TenantId, ClientError> {
        let request = CreateTenantRequest {
            name: name.to_string(),
            request: request.0.to_le_bytes().to_vec(),
            ..CreateTenantRequest::default()
        };
        let reply = self.calls.controller(|at| at.create_tenant(), &request);
        Ok(TenantId(self.created(&reply.await?)))
    }

    /// Every tenant of the cell, in the order of the names.
    ///
    /// A list of many tenants takes many calls: a tenant created meanwhile
    /// can be missing.
    ///
    /// # Errors
    ///
    /// An error of the call.
    pub async fn tenants(&self) -> Result<Vec<(TenantName, TenantId)>, ClientError> {
        let page = |after| async move {
            let position = self.position();
            let request = ListTenantsRequest {
                after,
                position,
                ..ListTenantsRequest::default()
            };
            self.calls.catalog(|at| at.list_tenants(), &request).await
        };
        let listed = pages(page).await?.into_iter();
        let tenant = |(name, id): (String, u64)| Some((TenantName::new(&name)?, TenantId(id)));
        listed
            .map(|one| tenant(one).ok_or(ClientError::Version))
            .collect()
    }

    /// Keeps the position of a creation, and answers its id.
    fn created(&self, reply: &CreateReply) -> u64 {
        let next = reply.position.saturating_add(1);
        self.read.fetch_max(next, Ordering::Relaxed);
        reply.id
    }

    /// The position that a machine must have read to answer this client.
    fn position(&self) -> Option<u64> {
        self.read.load(Ordering::Relaxed).checked_sub(1)
    }

    fn request(&self) -> RequestId {
        RequestId(self.calls.providers().random().random())
    }
}

/// The journals of one tenant ([`Client::tenant`]).
pub struct Tenant<'a, P: RpcProviders> {
    client: &'a Client<P>,
    name: TenantName,
}

impl<'a, P: RpcProviders> Tenant<'a, P> {
    pub(crate) fn calls(&self) -> &'a Calls<P> {
        &self.client.calls
    }

    /// Creates the journal `name`, and answers its id. It draws one request
    /// id, as [`Client::create_tenant`].
    ///
    /// # Errors
    ///
    /// [`ClientError::NameTaken`] when the journal exists already,
    /// [`ClientError::OfParos`] when the tenant belongs to Paros,
    /// [`ClientError::UnknownTenant`], or another error of the call.
    pub async fn create(&self, name: &JournalName) -> Result<JournalId, ClientError> {
        self.create_as(name, self.client.request()).await
    }

    /// Creates the journal `name` under `request`. The same call again
    /// answers the same id.
    ///
    /// # Errors
    ///
    /// As [`Tenant::create`].
    pub async fn create_as(
        &self,
        name: &JournalName,
        request: RequestId,
    ) -> Result<JournalId, ClientError> {
        let request = CreateRequest {
            tenant: self.name.to_string(),
            name: name.to_string(),
            request: request.0.to_le_bytes().to_vec(),
            position: self.client.position(),
            ..CreateRequest::default()
        };
        let reply = self.client.calls.controller(|at| at.create(), &request);
        Ok(JournalId(self.client.created(&reply.await?)))
    }

    /// Every journal of the tenant, in the order of the names.
    ///
    /// A list of many journals takes many calls: a journal created
    /// meanwhile can be missing.
    ///
    /// # Errors
    ///
    /// [`ClientError::UnknownTenant`], or another error of the call.
    pub async fn list(&self) -> Result<Vec<(JournalName, JournalId)>, ClientError> {
        let page = |after| async move {
            let tenant = self.name.to_string();
            let request = ListRequest {
                after,
                tenant,
                position: self.client.position(),
                ..ListRequest::default()
            };
            self.client.calls.catalog(|at| at.list(), &request).await
        };
        let listed = pages(page).await?.into_iter();
        let journal = |(name, id): (String, u64)| Some((JournalName::new(&name)?, JournalId(id)));
        listed
            .map(|one| journal(one).ok_or(ClientError::Version))
            .collect()
    }

    /// The machines that the cell booked for the journal `name`.
    ///
    /// # Errors
    ///
    /// [`ClientError::NotFound`] when the tenant has no such journal,
    /// [`ClientError::UnknownTenant`], or another error of the call.
    pub async fn describe(&self, name: &JournalName) -> Result<Description, ClientError> {
        let request = OpenRequest {
            tenant: self.name.to_string(),
            name: name.to_string(),
            position: self.client.position(),
            ..OpenRequest::default()
        };
        let reply = self.client.calls.catalog(|at| at.open(), &request).await?;
        Description::from_bytes(&reply.description).ok_or(ClientError::Version)
    }

    /// Opens the journal `name` to write it and to read it. The program runs
    /// [`Receiving::run`] beside the calls of the [`Journal`].
    ///
    /// # Errors
    ///
    /// As [`Tenant::open`].
    pub async fn journal(
        &self,
        name: &JournalName,
    ) -> Result<(Journal<'a, P>, Receiving<P>), ClientError> {
        Journal::open(self.client.tenant(self.name.clone()), name.clone()).await
    }

    /// Opens the journal `name`: a handle with the four calls of a journal,
    /// and the receiver that the program runs beside them.
    ///
    /// # Errors
    ///
    /// [`ClientError::NotFound`] when the tenant has no such journal,
    /// [`ClientError::UnknownTenant`], or another error of the call.
    pub async fn open(
        &self,
        name: &JournalName,
    ) -> Result<(JournalHandle<P>, JournalReceiver<P>), ClientError> {
        self.client.handle(self.describe(name).await?.config())
    }
}

/// Reads every page of a list. `page` gives the page after a name.
async fn pages<F>(page: impl Fn(String) -> F) -> Result<Vec<(String, u64)>, ClientError>
where
    F: Future<Output = Result<ListReply, CallError>>,
{
    let mut all: Vec<(String, u64)> = Vec::new();
    loop {
        let after = all.last().map_or_default(|(name, _)| name.clone());
        let reply = page(after).await?;
        let more = reply.more && !reply.page.is_empty();
        for listed in reply.page {
            // The names only go up, so the loop ends.
            if all.last().map_or("", |(name, _)| name) >= listed.name.as_str() {
                return Err(ClientError::Version);
            }
            all.push((listed.name, listed.id));
        }
        if !more {
            return Ok(all);
        }
    }
}
