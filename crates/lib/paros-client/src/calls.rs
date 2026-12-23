//! The calls of a cell, repeated until a machine answers. A client and a
//! machine that joins use the same ones.

use std::fmt;
use std::net::SocketAddr;
use std::time::Duration;

use moonpool_core::{LocalTimeProvider, RandomProvider};
use moonpool_rpc::{
    AccessClass, BootstrapAddress, RpcHandle, RpcMethod, RpcProviders, ServiceClient, WellKnownRef,
};
use paros_consensus::journal::Seq;
use paros_control::cell::health::TaskHealth;
use paros_control::cell::{MachineId, Report};
use paros_protocol::{
    CatalogClient, CellControllerClient, CreateReply, FormationClient, HealthReply, HealthRequest,
    IdentifyRequest, ListReply, MachinesReply, OpenReply, PlanReply, RegisterReply, ReportRequest,
    Status, TaskReport, WHERE_IS, WhereIs, WhereReply, WhereRequest,
};

/// How long a call is tried.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Patience {
    /// The longest wait for one answer. Floor: above zero, and above the
    /// round trip to a machine: a shorter one never gets an answer.
    pub call: Duration,
    /// The shortest pause after every machine was asked. The pause is
    /// random, up to two times this. Floor: above zero.
    pub pause: Duration,
    /// How long a call goes on. Every machine is asked at least one time,
    /// also with zero, and the call that waits when the time is over still
    /// gets its [`Patience::call`]. A call to the controller needs more than
    /// the time that a cell takes to give itself a new one.
    pub total: Duration,
}

impl Patience {
    /// 3 seconds for a call, 250 ms between rounds, 30 seconds in all.
    pub const DEFAULT: Self = Self {
        call: Duration::from_secs(3),
        pause: Duration::from_millis(250),
        total: Duration::from_secs(30),
    };
}

/// The text of [`CallError::NotReady`].
pub(crate) const NOT_READY: &str =
    "the machines answer, but the cell is not ready: it may have no controller now";

/// The controller that a machine names ([`Calls::health`]).
#[derive(Clone, Debug, PartialEq)]
pub enum Named {
    /// The machine did not answer in time.
    Unknown,
    /// It names none, or one that is no controller now.
    None,
    /// The one at this address, which gave no answer in time.
    Silent(SocketAddr),
    /// The one at this address, with its answer.
    At(SocketAddr, HealthReply),
}

/// Why a call has no answer to use.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CallError {
    /// No machine answered in time. The call may have an effect.
    NoAnswer,
    /// Machines answered until the end, and none could serve the call: the
    /// cell has no controller now, or a machine did not read enough of the
    /// control journal. The call may have an effect.
    NotReady,
    /// The cell refused the call.
    Refused(Status),
    /// The answer has no meaning: the two sides have different versions.
    Version,
}

impl fmt::Display for CallError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoAnswer => f.write_str("no machine of the cell answered in time"),
            Self::NotReady => f.write_str(NOT_READY),
            Self::Refused(status) => write!(f, "the cell refused the call: {status:?}"),
            Self::Version => f.write_str("this program and the cell have different versions"),
        }
    }
}

impl std::error::Error for CallError {}

/// An answer that carries a [`Status`].
pub trait Answer {
    /// The [`Status`] on the wire.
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

answer!(
    OpenReply,
    ListReply,
    CreateReply,
    RegisterReply,
    HealthReply,
    PlanReply,
    MachinesReply
);

/// What one try of a call gave.
enum Once<T> {
    Reply(T),
    /// The machine answers, and the service does not: the machine knows no
    /// such service, or the reference that it gave is stale.
    NoService,
    /// The machine does not answer.
    Silent,
}

/// What answers at an address ([`Calls::who`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Who {
    /// Nothing.
    Silent,
    /// A machine that did not say its id.
    Answers,
    /// This machine.
    Machine(MachineId),
}

/// The calls of one cell, through any of its machines.
///
/// It keeps no reference: each call asks a machine where the service is, so
/// a machine or a controller that changed costs one more try.
pub struct Calls<P: RpcProviders> {
    providers: P,
    rpc: RpcHandle<P>,
    machines: Vec<SocketAddr>,
    patience: Patience,
}

impl<P: RpcProviders> Calls<P> {
    /// The calls of the cell that has `machines`, on the runtime `rpc`.
    ///
    /// # Panics
    ///
    /// When a field of `patience` is zero: a programmer error.
    #[must_use]
    pub fn new(
        providers: P,
        rpc: RpcHandle<P>,
        machines: Vec<SocketAddr>,
        patience: Patience,
    ) -> Self {
        assert!(
            !patience.call.is_zero() && !patience.pause.is_zero(),
            "a call waits for its answer, and pauses"
        );
        Self {
            providers,
            rpc,
            machines,
            patience,
        }
    }

    pub(crate) fn reaching(&self, machines: Vec<SocketAddr>, patience: Patience) -> Self {
        let (providers, rpc) = (self.providers.clone(), self.rpc.clone());
        Self::new(providers, rpc, machines, patience)
    }

    /// The providers of these calls.
    #[must_use]
    pub fn providers(&self) -> &P {
        &self.providers
    }

    /// The machines that these calls ask.
    #[must_use]
    pub fn machines(&self) -> &[SocketAddr] {
        &self.machines
    }

    /// The end of the patience of a call that starts now.
    pub(crate) fn end(&self) -> Duration {
        self.providers.time().now() + self.patience.total
    }

    fn over(&self, end: Duration) -> bool {
        self.providers.time().now() >= end
    }

    /// Waits between two rounds of a call that goes on until `end`. `false`
    /// when there is no other round: it is over, or the runtime shuts down.
    pub(crate) async fn pause(&self, end: Duration) -> bool {
        if self.over(end) {
            return false;
        }
        let pause = self.patience.pause;
        let more = self.providers.random().random_ratio();
        let time = self.providers.time();
        time.sleep(pause + pause.mul_f64(more)).await.is_ok()
    }

    /// Sends `request` to the formation of `machine` alone, until it
    /// answers. `None` when it did not in time.
    pub(crate) async fn formation<M: RpcMethod>(
        &self,
        machine: SocketAddr,
        call: impl Fn(FormationClient<P>) -> ServiceClient<P, M>,
        request: &M::Request,
    ) -> Option<M::Reply> {
        let bind = |at: &WhereReply| FormationClient::bind(at.formation.as_ref()?, &self.rpc).ok();
        let end = self.end();
        loop {
            let reply = self.once(machine, |at| bind(at).map(&call), request);
            if let Once::Reply(reply) = reply.await {
                return Some(reply);
            }
            if !self.pause(end).await {
                return None;
            }
        }
    }

    /// The id of the machine at `socket`, or `None` when it did not answer in
    /// time. A machine that lost its disk has a new id.
    pub async fn machine(&self, socket: SocketAddr) -> Option<MachineId> {
        let asked = self.formation(socket, |at| at.identify(), &IdentifyRequest {});
        Some(MachineId(asked.await?.machine))
    }

    /// What the machine at `socket` says about itself, or `None` when it did
    /// not answer `within` this time. It is asked one time.
    pub async fn report(&self, socket: SocketAddr, within: Duration) -> Option<Report> {
        let bind = |at: &WhereReply| CatalogClient::bind(at.catalog.as_ref()?, &self.rpc).ok();
        let request = ReportRequest {};
        let asked = self.once(socket, |at| Some(bind(at)?.report()), &request);
        let Ok(Once::Reply(reply)) = self.providers.time().timeout(within, asked).await else {
            return None;
        };
        let health = |task: &TaskReport| {
            if task.lost {
                TaskHealth::Lost
            } else {
                TaskHealth::Runs
            }
        };
        let tasks = reply.tasks.iter();
        Some(Report {
            machine: MachineId(reply.machine),
            position: reply.position.map(Seq),
            tasks: tasks
                .map(|task| (task.name.clone(), health(task)))
                .collect(),
        })
    }

    /// Who answers at `socket`, asked again and again until a machine says its
    /// id or `within` is over.
    pub async fn who(&self, socket: SocketAddr, within: Duration) -> Who {
        let end = self.providers.time().now() + within;
        let mut who = Who::Silent;
        let asks = async {
            loop {
                if let Some(at) = self.where_is(socket).await {
                    who = Who::Answers;
                    let bound = at.catalog.as_ref();
                    let bound = bound.and_then(|at| CatalogClient::bind(at, &self.rpc).ok());
                    if let Some(catalog) = bound {
                        let service = catalog.report();
                        let call = self.patience.call;
                        let asked = service.try_get_reply_within(&ReportRequest {}, call);
                        if let Ok(reply) = asked.await {
                            who = Who::Machine(MachineId(reply.machine));
                            return;
                        }
                    }
                }
                if !self.pause(end).await {
                    return;
                }
            }
        };
        let _ = self.providers.time().timeout(within, asks).await;
        who
    }

    /// The controller that the machine at `socket` names, asked for `health`
    /// again and again until it answers or `within` is over.
    pub async fn health(&self, socket: SocketAddr, within: Duration) -> Named {
        let end = self.providers.time().now() + within;
        let mut said = Named::Unknown;
        let asks = async {
            loop {
                if let Some(at) = self.where_is(socket).await {
                    said = Named::None;
                    let Some(named) = at.controller else {
                        return;
                    };
                    let at = named.endpoint().address();
                    let Ok(service) = CellControllerClient::bind(&named, &self.rpc) else {
                        return;
                    };
                    said = Named::Silent(at);
                    let service = service.health();
                    let call = self.patience.call;
                    let asked = service.try_get_reply_within(&HealthRequest {}, call);
                    if let Ok(reply) = asked.await {
                        let done = reply.status == i32::from(Status::Done);
                        said = if done {
                            Named::At(at, reply)
                        } else {
                            Named::None
                        };
                        return;
                    }
                }
                if !self.pause(end).await {
                    return;
                }
            }
        };
        let _ = self.providers.time().timeout(within, asks).await;
        said
    }

    /// Sends `request` to a call of the catalog of a machine.
    ///
    /// # Errors
    ///
    /// [`CallError`]
    pub async fn catalog<M>(
        &self,
        call: impl Fn(CatalogClient<P>) -> ServiceClient<P, M>,
        request: &M::Request,
    ) -> Result<M::Reply, CallError>
    where
        M: RpcMethod,
        M::Reply: Answer,
    {
        let bind = |at: &WhereReply| CatalogClient::bind(at.catalog.as_ref()?, &self.rpc).ok();
        self.ask(|at| bind(at).map(&call), request).await
    }

    /// Sends `request` to a call of the controller.
    ///
    /// # Errors
    ///
    /// [`CallError`]
    pub async fn controller<M>(
        &self,
        call: impl Fn(CellControllerClient<P>) -> ServiceClient<P, M>,
        request: &M::Request,
    ) -> Result<M::Reply, CallError>
    where
        M: RpcMethod,
        M::Reply: Answer,
    {
        let bind =
            |at: &WhereReply| CellControllerClient::bind(at.controller.as_ref()?, &self.rpc).ok();
        self.ask(|at| bind(at).map(&call), request).await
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

    /// Sends `request` one time to the service that `route` picks from what
    /// `machine` knows.
    async fn once<M: RpcMethod>(
        &self,
        machine: SocketAddr,
        route: impl Fn(&WhereReply) -> Option<ServiceClient<P, M>>,
        request: &M::Request,
    ) -> Once<M::Reply> {
        let Some(at) = self.where_is(machine).await else {
            return Once::Silent;
        };
        let Some(service) = route(&at) else {
            return Once::NoService;
        };
        let call = service.try_get_reply_within(request, self.patience.call);
        call.await.map_or(Once::NoService, Once::Reply)
    }

    /// Sends `request` to the service that `route` picks, until an answer
    /// says more than "ask again". Every machine is asked in turn, each
    /// with a new look at where the services are.
    async fn ask<M>(
        &self,
        route: impl Fn(&WhereReply) -> Option<ServiceClient<P, M>>,
        request: &M::Request,
    ) -> Result<M::Reply, CallError>
    where
        M: RpcMethod,
        M::Reply: Answer,
    {
        let end = self.end();
        // Whether a machine answered in the last whole round. `None` before
        // the end of the first one.
        let mut round: Option<bool> = None;
        loop {
            let mut answered = false;
            for machine in &self.machines {
                if let Some(before) = round
                    && self.over(end)
                {
                    answered |= before;
                    break;
                }
                // Every failure asks again: a call that did run is safe to
                // repeat.
                let reply = match self.once(*machine, &route, request).await {
                    Once::Reply(reply) => reply,
                    Once::NoService => {
                        answered = true;
                        continue;
                    }
                    Once::Silent => continue,
                };
                match Status::try_from(reply.status()) {
                    Ok(Status::NotReady) => answered = true,
                    Ok(Status::Done) => return Ok(reply),
                    Ok(status) => return Err(CallError::Refused(status)),
                    Err(_) => return Err(CallError::Version),
                }
            }
            round = Some(answered);
            if !self.pause(end).await {
                return Err(if answered {
                    CallError::NotReady
                } else {
                    CallError::NoAnswer
                });
            }
        }
    }
}
