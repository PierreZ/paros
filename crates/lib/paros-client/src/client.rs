//! The client of a cell.
//!
//! ```text
//! let client = Client::new(providers, rpc, journals, me, machines, Patience::DEFAULT);
//! client.create_tenant(&acme).await?;
//! let namespace = client.namespace(NamespacePath::default_of(acme));
//! namespace.create(&orders).await?;
//! let (journal, receiving) = namespace.journal(&orders).await?;
//! // run `receiving.run()` beside the calls of `journal`
//! ```
//!
//! After `journal`, the reads and the writes go from the program to the tasks
//! of the journal. They never pass through the cell.

use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::pin::pin;
use std::sync::atomic::{AtomicU64, Ordering};

use futures::future::{self, Either};
use moonpool_core::{LocalProviders, RandomProvider};
use moonpool_rpc::{RpcConfig, RpcHandle, RpcProviders};
use paros_consensus::NodeId;
use paros_consensus::journal::JournalId;
use paros_consensus::membership::MatchmakerId;
use paros_control::cell::{
    CellId, Description, JournalName, NamespaceName, NamespacePath, Owner, RequestId, Shape,
    TenantId, TenantName, WriteLimits,
};
use paros_journal::config::JournalConfig;
use paros_journal::handle::{Handle, Receiver, Ticket};
use paros_journal_moonpool::{JournalRpc, MoonpoolClock, MoonpoolRandom, RpcNetwork, address};
use paros_protocol::{
    CreateNamespaceRequest, CreateReply, CreateRequest, CreateTenantRequest, ListNamespacesRequest,
    ListReply, ListRequest, ListTenantsRequest, Listed, OpenRequest, Status,
};

use crate::calls::{CallError, Calls, NOT_HERE, NOT_READY, OTHER_CELL, Patience};
use crate::follower::Follower;
use crate::init::{Formed, InitError, init};
use crate::journal::{Journal, Receiving};

/// The handle of a journal on the network of the client.
pub type JournalHandle<P> = Handle<RpcNetwork<P>, MoonpoolClock<<P as LocalProviders>::Time>>;

/// What the program runs beside the calls of a [`JournalHandle`]: it brings each
/// answer of the journal to its call, and it learns from the cell where the helpers
/// of the journal are now.
pub struct JournalReceiver<P: RpcProviders> {
    receiver: Receiver<RpcNetwork<P>, MoonpoolClock<<P as LocalProviders>::Time>>,
    /// None for a handle that knows no name of its journal ([`Client::handle`]).
    follower: Option<Box<Follower<P>>>,
}

impl<P: RpcProviders> JournalReceiver<P> {
    /// Runs until the network of the program stops.
    pub async fn run(self) -> io::Error {
        let Some(follower) = self.follower else {
            return self.receiver.run().await;
        };
        match future::select(pin!(self.receiver.run()), Box::pin(follower.run())).await {
            Either::Left((error, _)) => error,
            Either::Right((never, _)) => match never {},
        }
    }
}

/// A handle that a program built itself: it stays on the places of its configuration.
impl<P: RpcProviders> From<Receiver<RpcNetwork<P>, MoonpoolClock<<P as LocalProviders>::Time>>>
    for JournalReceiver<P>
{
    fn from(receiver: Receiver<RpcNetwork<P>, MoonpoolClock<<P as LocalProviders>::Time>>) -> Self {
        Self {
            receiver,
            follower: None,
        }
    }
}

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
    /// The namespace is in another cell of the universe, says the map of a machine. This
    /// is the version of that map. As for [`CallError::NotHere`], the last try has no
    /// effect. [`Universe`](crate::Universe)
    /// finds the right cell.
    NotHere(u64),
    /// Another request took this name.
    NameTaken,
    /// The name is for Paros alone: `paros`, or one that starts with `paros-`.
    ReservedName,
    /// The tenant belongs to Paros: a person creates nothing in it, and writes to
    /// none of its journals.
    OfParos,
    /// The cell has no tenant with this name.
    UnknownTenant,
    /// The tenant has no namespace with this name.
    UnknownNamespace,
    /// The namespace has no journal with this name.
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
            Self::NoAnswer => f.write_str("no node of the cell answered in time"),
            Self::NotReady => f.write_str(NOT_READY),
            Self::OtherCell(cell) => write!(f, "{OTHER_CELL} {cell}"),
            Self::NotHere(_) => f.write_str(NOT_HERE),
            Self::NameTaken => f.write_str("another request took this name"),
            Self::ReservedName => f.write_str(
                "the name `paros' and the names that start with `paros-' are for paros itself",
            ),
            Self::OfParos => f.write_str("this tenant belongs to paros itself"),
            Self::UnknownTenant => f.write_str("no tenant has this name"),
            Self::UnknownNamespace => f.write_str("the tenant has no namespace with this name"),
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
            CallError::NotHere(map) => Self::NotHere(map),
            CallError::Refused(Status::NameTaken) => Self::NameTaken,
            CallError::Refused(Status::ReservedName) => Self::ReservedName,
            CallError::Refused(Status::OfParos) => Self::OfParos,
            CallError::Refused(Status::UnknownTenant) => Self::UnknownTenant,
            CallError::Refused(Status::UnknownNamespace) => Self::UnknownNamespace,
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
    /// runs beside it. It does not know whom the journal belongs to. A program
    /// that has the name of a journal uses [`Namespace::open`].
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
        let (handle, receiver) = Handle::new(config, me, network, clock, &random);
        Ok((handle, receiver.into()))
    }

    /// Forms the cell of the machines of this client, which are its first
    /// machines. It gives one plan to all of them, and each one then runs
    /// its part of the journals of the cell. `limits` are the write limits
    /// of every journal of the cell, and each machine must run with them.
    ///
    /// A run that finds a plan goes on with it, so a run that stopped in the
    /// middle is finished by the next one with the same machines.
    ///
    /// It waits for every machine, and for the cell to heal when a machine lost its disk. A
    /// person waits for its end, so give this client a [`Patience::total`]: init then stops after
    /// the try that runs at that time.
    ///
    /// # Errors
    ///
    /// [`InitError`]
    pub async fn init(&self, limits: WriteLimits) -> Result<Vec<(SocketAddr, Formed)>, InitError> {
        init(self, limits).await
    }

    /// The journals of the namespace `path`. It makes no call: a namespace that
    /// does not exist fails at the first one.
    #[must_use]
    pub fn namespace(&self, path: NamespacePath) -> Namespace<'_, P> {
        Namespace { client: self, path }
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

    /// Creates the namespace `path` in a tenant that exists. A tenant is born with
    /// the namespace `default`. It draws one request id, as
    /// [`Client::create_tenant`].
    ///
    /// # Errors
    ///
    /// [`ClientError::NameTaken`] when the namespace exists already,
    /// [`ClientError::OfParos`] when the tenant belongs to Paros,
    /// [`ClientError::UnknownTenant`], or another error of the call.
    pub async fn create_namespace(&self, path: &NamespacePath) -> Result<(), ClientError> {
        self.create_namespace_as(path, self.request()).await
    }

    /// Creates the namespace `path` under `request`. The same call again gets the
    /// same answer.
    ///
    /// # Errors
    ///
    /// As [`Client::create_namespace`].
    pub async fn create_namespace_as(
        &self,
        path: &NamespacePath,
        request: RequestId,
    ) -> Result<(), ClientError> {
        let request = CreateNamespaceRequest {
            tenant: path.tenant.to_string(),
            name: path.namespace.to_string(),
            request: request.0.to_le_bytes().to_vec(),
            position: self.position(),
            ..CreateNamespaceRequest::default()
        };
        let reply = self.calls.controller(|at| at.create_namespace(), &request);
        self.created(&reply.await?);
        Ok(())
    }

    /// Every namespace of the tenant `name`, in the order of the names.
    ///
    /// # Errors
    ///
    /// [`ClientError::UnknownTenant`], or another error of the call.
    pub async fn namespaces(&self, name: &TenantName) -> Result<Vec<ListedNamespace>, ClientError> {
        let page = |after| async move {
            let request = ListNamespacesRequest {
                after,
                tenant: name.to_string(),
                position: self.position(),
                ..ListNamespacesRequest::default()
            };
            self.calls
                .catalog(|at| at.list_namespaces(), &request)
                .await
        };
        pages(page, |one| {
            Some(ListedNamespace {
                name: NamespaceName::new(&one.name)?,
                pinned: one.pinned,
            })
        })
        .await
    }

    /// Every tenant of the cell, in the order of the names. The tenant `paros`,
    /// which holds the journals of Paros itself, is one of them.
    ///
    /// A list of many tenants takes many calls: a tenant created meanwhile
    /// can be missing.
    ///
    /// # Errors
    ///
    /// An error of the call.
    pub async fn tenants(&self) -> Result<Vec<ListedTenant>, ClientError> {
        let page = |after| async move {
            let position = self.position();
            let request = ListTenantsRequest {
                after,
                position,
                ..ListTenantsRequest::default()
            };
            self.calls.catalog(|at| at.list_tenants(), &request).await
        };
        pages(page, |one| {
            Some(ListedTenant {
                name: TenantName::new(&one.name)?,
                id: TenantId(one.id),
                owner: owner(one.of_paros),
            })
        })
        .await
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

/// A tenant of a list ([`Client::tenants`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListedTenant {
    /// Its name.
    pub name: TenantName,
    /// Its id.
    pub id: TenantId,
    /// Whom it belongs to.
    pub owner: Owner,
}

/// A namespace of a list ([`Client::namespaces`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListedNamespace {
    /// Its name.
    pub name: NamespaceName,
    /// Whether it stays in its cell for ever.
    pub pinned: bool,
}

/// The journals of one namespace ([`Client::namespace`]).
pub struct Namespace<'a, P: RpcProviders> {
    client: &'a Client<P>,
    path: NamespacePath,
}

/// What a machine answered for the name of a journal.
struct Found {
    description: Description,
    owner: Owner,
}

impl<'a, P: RpcProviders> Namespace<'a, P> {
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
    /// [`ClientError::UnknownTenant`], [`ClientError::UnknownNamespace`], or
    /// another error of the call.
    pub async fn create(&self, name: &JournalName) -> Result<JournalId, ClientError> {
        self.create_as(name, self.client.request()).await
    }

    /// Creates the journal `name` under `request`. The same call again
    /// answers the same id.
    ///
    /// # Errors
    ///
    /// As [`Namespace::create`].
    pub async fn create_as(
        &self,
        name: &JournalName,
        request: RequestId,
    ) -> Result<JournalId, ClientError> {
        let request = CreateRequest {
            tenant: self.path.tenant.to_string(),
            namespace: self.path.namespace.to_string(),
            name: name.to_string(),
            request: request.0.to_le_bytes().to_vec(),
            position: self.client.position(),
            ..CreateRequest::default()
        };
        let reply = self.client.calls.controller(|at| at.create(), &request);
        Ok(JournalId(self.client.created(&reply.await?)))
    }

    /// Every journal of the namespace, in the order of the names.
    ///
    /// A list of many journals takes many calls: a journal created
    /// meanwhile can be missing.
    ///
    /// # Errors
    ///
    /// [`ClientError::UnknownTenant`], [`ClientError::UnknownNamespace`], or
    /// another error of the call.
    pub async fn list(&self) -> Result<Vec<(JournalName, JournalId)>, ClientError> {
        let page = |after| async move {
            let request = ListRequest {
                after,
                tenant: self.path.tenant.to_string(),
                namespace: self.path.namespace.to_string(),
                position: self.client.position(),
                ..ListRequest::default()
            };
            self.client.calls.catalog(|at| at.list(), &request).await
        };
        pages(page, |one| {
            Some((JournalName::new(&one.name)?, JournalId(one.id)))
        })
        .await
    }

    /// The machines that the cell booked for the journal `name`.
    ///
    /// # Errors
    ///
    /// [`ClientError::NotFound`] when the namespace has no such journal,
    /// [`ClientError::UnknownTenant`], [`ClientError::UnknownNamespace`], or
    /// another error of the call.
    pub async fn describe(&self, name: &JournalName) -> Result<Description, ClientError> {
        Ok(self.find(name).await?.description)
    }

    /// The request of `open` for the journal `name`.
    fn asks(&self, name: &JournalName) -> OpenRequest {
        OpenRequest {
            tenant: self.path.tenant.to_string(),
            namespace: self.path.namespace.to_string(),
            name: name.to_string(),
            position: self.client.position(),
            ..OpenRequest::default()
        }
    }

    async fn find(&self, name: &JournalName) -> Result<Found, ClientError> {
        let request = self.asks(name);
        let reply = self.client.calls.catalog(|at| at.open(), &request).await?;
        Ok(Found {
            description: Description::from_bytes(&reply.description).ok_or(ClientError::Version)?,
            owner: owner(reply.of_paros),
        })
    }

    /// Opens the journal `name` to write it and to read it. The program runs
    /// [`Receiving::run`] beside the calls of the [`Journal`]. A journal of Paros
    /// is only read: each other call ends with
    /// [`JournalError::OfParos`](crate::JournalError::OfParos).
    ///
    /// # Errors
    ///
    /// As [`Namespace::describe`], or [`ClientError::Runtime`].
    pub async fn journal(
        &self,
        name: &JournalName,
    ) -> Result<(Journal<'a, P>, Receiving<P>), ClientError> {
        let namespace = self.client.namespace(self.path.clone());
        Journal::open(namespace, name.clone()).await
    }

    /// Opens the journal `name`: a handle with the calls of a journal,
    /// and the receiver that the program runs beside them.
    ///
    /// # Errors
    ///
    /// [`ClientError::OfParos`] when the journal belongs to Paros: such a handle
    /// also writes. [`Namespace::journal`] reads it. Else as
    /// [`Namespace::journal`].
    pub async fn open(
        &self,
        name: &JournalName,
    ) -> Result<(JournalHandle<P>, JournalReceiver<P>), ClientError> {
        match self.open_any(name).await? {
            (_, Owner::Paros) => Err(ClientError::OfParos),
            (opened, Owner::Person) => Ok(opened),
        }
    }

    /// As [`Namespace::open`] for any journal, with its owner.
    pub(crate) async fn open_any(
        &self,
        name: &JournalName,
    ) -> Result<((JournalHandle<P>, JournalReceiver<P>), Owner), ClientError> {
        let found = self.find(name).await?;
        // The handle and the follower share the places of this configuration.
        let config = found.description.config();
        let (handle, mut receiver) = self.client.handle(config.clone())?;
        receiver.follower = Some(Box::new(Follower {
            calls: self.client.calls.clone(),
            request: self.asks(name),
            known: found.description,
            config,
        }));
        Ok(((handle, receiver), found.owner))
    }
}

/// The owner that an answer says.
fn owner(of_paros: bool) -> Owner {
    if of_paros {
        Owner::Paros
    } else {
        Owner::Person
    }
}

/// Reads every page of a list. `page` gives the page after a name, and `one`
/// the value of an entry, or `None` when it has no meaning.
async fn pages<F, T>(
    page: impl Fn(String) -> F,
    one: impl Fn(&Listed) -> Option<T>,
) -> Result<Vec<T>, ClientError>
where
    F: Future<Output = Result<ListReply, CallError>>,
{
    let mut all = Vec::new();
    let mut last = String::new();
    loop {
        let reply = page(last.clone()).await?;
        let more = reply.more && !reply.page.is_empty();
        for listed in reply.page {
            // The names only go up, so the loop ends.
            if last >= listed.name {
                return Err(ClientError::Version);
            }
            all.push(one(&listed).ok_or(ClientError::Version)?);
            last = listed.name;
        }
        if !more {
            return Ok(all);
        }
    }
}
