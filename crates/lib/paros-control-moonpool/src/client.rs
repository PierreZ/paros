//! The client of a cell.
//!
//! ```text
//! let client = Client::new(providers, rpc, journals, me, machines, Patience::DEFAULT);
//! let id = client.create(&name).await?;
//! let (handle, receiver) = client.open(&name).await?;
//! // run `receiver.run()` beside the calls of `handle`
//! ```
//!
//! After `open`, the reads and the writes go from the handle to the tasks of
//! the journal. They never pass through the cell.

use std::fmt;
use std::net::SocketAddr;
use std::time::Duration;

use moonpool_core::{LocalProviders, LocalTimeProvider, RandomProvider};
use moonpool_rpc::{
    AccessClass, BootstrapAddress, RpcConfig, RpcHandle, RpcMethod, RpcProviders, ServiceClient,
    WellKnownRef,
};
use paros_consensus::NodeId;
use paros_consensus::journal::JournalId;
use paros_consensus::membership::MatchmakerId;
use paros_control::cell::placement::{MEMBERS, SPARES};
use paros_control::cell::{Description, JournalName, MachineId, Plan, RequestId, WriteLimits};
use paros_journal::config::JournalConfig;
use paros_journal::handle::{Handle, Receiver};
use paros_journal_moonpool::{JournalRpc, MoonpoolClock, MoonpoolRandom, RpcNetwork, address};

use crate::service::{
    CatalogClient, ControllerClient, CreateReply, CreateRequest, ListReply, ListRequest, OpenReply,
    OpenRequest, RegisterReply, RegisterRequest, Status, WHERE_IS, WhereIs, WhereReply,
    WhereRequest,
};

/// The handle of a journal on the network of the client.
pub type JournalHandle<P> = Handle<RpcNetwork<P>, MoonpoolClock<<P as LocalProviders>::Time>>;

/// What the program runs beside the calls of a [`JournalHandle`].
pub type JournalReceiver<P> = Receiver<RpcNetwork<P>, MoonpoolClock<<P as LocalProviders>::Time>>;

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
    let tasks = 1..=(MEMBERS + SPARES) as u64;
    let mut largest = JournalConfig::new(
        JournalId(1),
        tasks.clone().map(|n| (NodeId(n), address(any, "node"))),
        tasks.map(|n| (MatchmakerId(n), address(any, "matchmaker"))),
    );
    largest.tunables = limits.tunables();
    paros_journal_moonpool::rpc_config(&largest, base)
}

/// How long a client tries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Patience {
    /// The longest wait for one answer.
    pub call: Duration,
    /// The shortest pause after every machine was asked. The pause is
    /// random, up to two times this.
    pub pause: Duration,
    /// How many times every machine is asked.
    pub rounds: u32,
}

impl Patience {
    /// 3 seconds for a call, 250 ms between rounds, 20 rounds.
    pub const DEFAULT: Self = Self {
        call: Duration::from_secs(3),
        pause: Duration::from_millis(250),
        rounds: 20,
    };
}

/// Why a call of the client failed.
#[derive(Debug)]
pub enum ClientError {
    /// No machine answered in time. A `create` or a `register` may have an
    /// effect: repeat it, a `create` under the same request id.
    NoAnswer,
    /// Another request created a journal with this name.
    NameTaken,
    /// No journal has this name.
    NotFound,
    /// The machine registered at another address before.
    Moved,
    /// Another machine took the address of this one.
    Replaced,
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
            Self::NameTaken => f.write_str("another request created a journal with this name"),
            Self::NotFound => f.write_str("no journal has this name"),
            Self::Moved => f.write_str("the machine registered at another address before"),
            Self::Replaced => f.write_str("another machine took the address of this one"),
            Self::Runtime(error) => write!(f, "the runtime cannot carry the journal: {error}"),
            Self::Version => f.write_str("the client and the cell have different versions"),
        }
    }
}

impl std::error::Error for ClientError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Runtime(error) => Some(error),
            _ => None,
        }
    }
}

/// An answer that carries a [`Status`].
trait Answer {
    fn status(&self) -> i32;
}

macro_rules! answer {
    ($($reply:ty),*) => {
        $(impl Answer for $reply {
            fn status(&self) -> i32 {
                self.status
            }
        })*
    };
}

answer!(OpenReply, ListReply, CreateReply, RegisterReply);

/// A client of one cell.
///
/// The program owns the moonpool-rpc runtime and polls its driver. The
/// client keeps no reference: each call asks a machine where the service
/// is, so a machine or a controller that changed costs one more try.
pub struct Client<P: RpcProviders> {
    providers: P,
    rpc: RpcHandle<P>,
    journals: JournalRpc<P>,
    me: SocketAddr,
    machines: Vec<SocketAddr>,
    patience: Patience,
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
            providers,
            rpc,
            journals,
            me,
            machines,
            patience,
        }
    }

    /// Creates the journal `name`, and answers its id.
    ///
    /// It draws one request id and repeats the call under it. A program
    /// that must go on after [`ClientError::NoAnswer`] keeps its own request
    /// id and uses [`Client::create_as`].
    ///
    /// # Errors
    ///
    /// [`ClientError::NameTaken`] when the journal exists already, or
    /// another error of the call.
    pub async fn create(&self, name: &JournalName) -> Result<JournalId, ClientError> {
        let request = RequestId(self.providers.random().random());
        self.create_as(name, request).await
    }

    /// Creates the journal `name` under `request`. The same call again
    /// answers the same id.
    ///
    /// # Errors
    ///
    /// As [`Client::create`].
    pub async fn create_as(
        &self,
        name: &JournalName,
        request: RequestId,
    ) -> Result<JournalId, ClientError> {
        let request = CreateRequest {
            name: name.to_string(),
            request: request.0.to_le_bytes().to_vec(),
        };
        let route = |at: &WhereReply| Some(self.controller(at)?.create());
        let reply = self.ask(route, &request).await?;
        Ok(JournalId(reply.journal))
    }

    /// Opens the journal `name`: a handle with the four calls of a journal,
    /// and the receiver that the program runs beside them.
    ///
    /// # Errors
    ///
    /// [`ClientError::NotFound`] when the cell has no such journal, or
    /// another error of the call.
    pub async fn open(
        &self,
        name: &JournalName,
    ) -> Result<(JournalHandle<P>, JournalReceiver<P>), ClientError> {
        let request = OpenRequest {
            name: name.to_string(),
        };
        let route = |at: &WhereReply| Some(self.catalog(at)?.open());
        let reply = self.ask(route, &request).await?;
        let description =
            Description::from_bytes(&reply.description).ok_or(ClientError::Version)?;
        let config = description.config();
        // Each handle has its own address: two handles on one journal never
        // take the answers of each other.
        let draw: u64 = self.providers.random().random();
        let me = address(self.me, &format!("client-{draw:016x}"));
        let network = self
            .journals
            .network(&config, &me)
            .map_err(ClientError::Runtime)?;
        let clock = MoonpoolClock(self.providers.time().clone());
        let random = MoonpoolRandom(self.providers.random().clone());
        Ok(Handle::new(config, me, network, clock, &random))
    }

    /// Every journal of the cell, in the order of the names.
    ///
    /// A list of many journals takes many calls: a journal created
    /// meanwhile can be missing.
    ///
    /// # Errors
    ///
    /// An error of the call.
    pub async fn list(&self) -> Result<Vec<(JournalName, JournalId)>, ClientError> {
        let mut journals: Vec<(JournalName, JournalId)> = Vec::new();
        loop {
            let last = journals.last().map(|(name, _)| name.to_string());
            let request = ListRequest {
                after: last.unwrap_or_default(),
            };
            let route = |at: &WhereReply| Some(self.catalog(at)?.list());
            let reply = self.ask(route, &request).await?;
            for listed in &reply.journals {
                let name = JournalName::new(&listed.name).ok_or(ClientError::Version)?;
                // The names only go up, so the loop ends.
                if name.as_str() <= request.after.as_str() {
                    return Err(ClientError::Version);
                }
                journals.push((name, JournalId(listed.journal)));
            }
            if !reply.more || reply.journals.is_empty() {
                return Ok(journals);
            }
        }
    }

    /// Brings a machine in the cell, and answers the plan of the cell. A
    /// machine calls it at each start: the same machine gets the same
    /// answer.
    ///
    /// # Errors
    ///
    /// [`ClientError::Moved`] or [`ClientError::Replaced`] when the cell
    /// refuses the machine, or another error of the call.
    pub async fn register(
        &self,
        machine: MachineId,
        socket: SocketAddr,
    ) -> Result<Plan, ClientError> {
        let request = RegisterRequest {
            machine: machine.0,
            socket: socket.to_string(),
        };
        let route = |at: &WhereReply| Some(self.controller(at)?.register());
        let reply = self.ask(route, &request).await?;
        Plan::from_bytes(&reply.plan).ok_or(ClientError::Version)
    }

    fn catalog(&self, at: &WhereReply) -> Option<CatalogClient<P>> {
        CatalogClient::bind(at.catalog.as_ref()?, &self.rpc).ok()
    }

    fn controller(&self, at: &WhereReply) -> Option<ControllerClient<P>> {
        ControllerClient::bind(at.controller.as_ref()?, &self.rpc).ok()
    }

    /// Where `machine` says that the services are, or `None` without an
    /// answer.
    async fn where_is(&self, machine: SocketAddr) -> Option<WhereReply> {
        let known = BootstrapAddress::Resolved(machine);
        let target = WellKnownRef::<WhereIs>::new(known, WHERE_IS, AccessClass::Public);
        let calls = target.at(machine).bind(&self.rpc);
        let request = WhereRequest {};
        calls
            .try_get_reply_within(&request, self.patience.call)
            .await
            .ok()
    }

    /// Sends `request` to the service that `route` picks, until an answer
    /// says more than "ask again". Every machine is asked in turn, each
    /// with a new look at where the services are.
    async fn ask<M>(
        &self,
        route: impl Fn(&WhereReply) -> Option<ServiceClient<P, M>>,
        request: &M::Request,
    ) -> Result<M::Reply, ClientError>
    where
        M: RpcMethod,
        M::Reply: Answer,
    {
        for _ in 0..self.patience.rounds {
            for machine in &self.machines {
                let Some(at) = self.where_is(*machine).await else {
                    continue;
                };
                let Some(service) = route(&at) else {
                    continue;
                };
                let call = service.try_get_reply_within(request, self.patience.call);
                // Every failure of the call asks again: the reference may
                // be stale, and a call that did run is safe to repeat.
                let Ok(reply) = call.await else {
                    continue;
                };
                match Status::try_from(reply.status()) {
                    Ok(Status::NotReady) => {}
                    Ok(Status::Done) => return Ok(reply),
                    Ok(Status::NameTaken) => return Err(ClientError::NameTaken),
                    Ok(Status::NotFound) => return Err(ClientError::NotFound),
                    Ok(Status::Moved) => return Err(ClientError::Moved),
                    Ok(Status::Replaced) => return Err(ClientError::Replaced),
                    Ok(Status::BadRequest) | Err(_) => return Err(ClientError::Version),
                }
            }
            let pause = self.patience.pause;
            let more = self.providers.random().random_ratio();
            // The runtime shuts down: no answer comes any more.
            if self
                .providers
                .time()
                .sleep(pause + pause.mul_f64(more))
                .await
                .is_err()
            {
                break;
            }
        }
        Err(ClientError::NoAnswer)
    }
}
