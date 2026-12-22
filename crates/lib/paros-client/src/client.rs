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

use moonpool_core::{LocalProviders, RandomProvider};
use moonpool_rpc::{RpcConfig, RpcHandle, RpcProviders};
use paros_consensus::NodeId;
use paros_consensus::journal::JournalId;
use paros_consensus::membership::MatchmakerId;
use paros_control::cell::placement::{MEMBERS, SPARES};
use paros_control::cell::{Description, JournalName, RequestId, WriteLimits};
use paros_journal::config::JournalConfig;
use paros_journal::handle::{Handle, Receiver};
use paros_journal_moonpool::{JournalRpc, MoonpoolClock, MoonpoolRandom, RpcNetwork, address};
use paros_protocol::{CreateRequest, ListRequest, OpenRequest, Status};

use crate::calls::{CallError, Calls, Patience};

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

/// Why a call of the client failed.
#[derive(Debug)]
pub enum ClientError {
    /// No machine answered in time. A `create` may have an effect:
    /// repeat it under the same request id.
    NoAnswer,
    /// Another request created a journal with this name.
    NameTaken,
    /// No journal has this name.
    NotFound,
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

impl From<CallError> for ClientError {
    fn from(error: CallError) -> Self {
        match error {
            CallError::NoAnswer => Self::NoAnswer,
            CallError::Refused(Status::NameTaken) => Self::NameTaken,
            CallError::Refused(Status::NotFound) => Self::NotFound,
            // No other status answers a call of a client.
            CallError::Refused(_) | CallError::Version => Self::Version,
        }
    }
}

/// A client of one cell.
///
/// The program owns the moonpool-rpc runtime and polls its driver.
pub struct Client<P: RpcProviders> {
    calls: Calls<P>,
    journals: JournalRpc<P>,
    me: SocketAddr,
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
        let request = RequestId(self.calls.providers().random().random());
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
        let reply = self.calls.controller(|at| at.create(), &request).await?;
        Ok(JournalId(reply.journal))
    }

    /// The machines that the cell booked for the journal `name`.
    ///
    /// # Errors
    ///
    /// [`ClientError::NotFound`] when the cell has no such journal, or
    /// another error of the call.
    pub async fn describe(&self, name: &JournalName) -> Result<Description, ClientError> {
        let request = OpenRequest {
            name: name.to_string(),
        };
        let reply = self.calls.catalog(|at| at.open(), &request).await?;
        Description::from_bytes(&reply.description).ok_or(ClientError::Version)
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
        let config = self.describe(name).await?.config();
        // Each handle has its own address: two handles on one journal never
        // take the answers of each other.
        let draw: u64 = self.calls.providers().random().random();
        let me = address(self.me, &format!("client-{draw:016x}"));
        let network = self
            .journals
            .network(&config, &me)
            .map_err(ClientError::Runtime)?;
        let clock = MoonpoolClock(self.calls.providers().time().clone());
        let random = MoonpoolRandom(self.calls.providers().random().clone());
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
            let reply = self.calls.catalog(|at| at.list(), &request).await?;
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
}
