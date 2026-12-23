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
    /// How many times every machine is asked. Floor: 1.
    pub rounds: u32,
    /// How many times every machine is asked for a call of the controller.
    /// Floor: 1. Keep the pauses of these rounds together above the timeout
    /// of the election and the time of a takeover: a new controller serves
    /// only after both.
    pub controller_rounds: u32,
}

impl Patience {
    /// 3 seconds for a call, 250 ms to 500 ms between rounds, 20 rounds, and
    /// 100 rounds (25 seconds or more) for a call of the controller.
    pub const DEFAULT: Self = Self {
        call: Duration::from_secs(3),
        pause: Duration::from_millis(250),
        rounds: 20,
        controller_rounds: 100,
    };
}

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
    /// No controller served the call in time: the cell elects one, or too few
    /// machines answer it. The call may have an effect.
    NoController,
    /// The cell refused the call.
    Refused(Status),
    /// The answer has no meaning: the two sides have different versions.
    Version,
}

impl fmt::Display for CallError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoAnswer => f.write_str("no machine of the cell answered in time"),
            Self::NoController => f.write_str("no controller of the cell served the call in time"),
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
            !patience.call.is_zero()
                && !patience.pause.is_zero()
                && patience.rounds > 0
                && patience.controller_rounds > 0,
            "a call is tried once, waits for its answer, and pauses"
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

    #[must_use]
    pub fn providers(&self) -> &P {
        &self.providers
    }

    /// The machines that these calls ask.
    #[must_use]
    pub fn machines(&self) -> &[SocketAddr] {
        &self.machines
    }

    pub(crate) fn patience(&self) -> Patience {
        self.patience
    }

    /// Waits between two rounds. `false` when the runtime shuts down: no
    /// answer comes any more.
    pub(crate) async fn pause(&self) -> bool {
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
        for _ in 0..self.patience.rounds {
            let reply = self.once(machine, |at| bind(at).map(&call), request);
            if let Some(reply) = reply.await {
                return Some(reply);
            }
            if !self.pause().await {
                break;
            }
        }
        None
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
        let reply = self.providers.time().timeout(within, asked).await.ok()??;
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
                if !self.pause().await {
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
                if !self.pause().await {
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
        let rounds = self.patience.rounds;
        self.ask(rounds, |at| bind(at).map(&call), request).await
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
        let rounds = self.patience.controller_rounds;
        let served = self.ask(rounds, |at| bind(at).map(&call), request).await;
        served.map_err(|error| match error {
            CallError::NoAnswer => CallError::NoController,
            error => error,
        })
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
    /// `machine` knows. `None` without an answer: the reference may be stale.
    async fn once<M: RpcMethod>(
        &self,
        machine: SocketAddr,
        route: impl Fn(&WhereReply) -> Option<ServiceClient<P, M>>,
        request: &M::Request,
    ) -> Option<M::Reply> {
        let service = route(&self.where_is(machine).await?)?;
        let call = service.try_get_reply_within(request, self.patience.call);
        call.await.ok()
    }

    /// Sends `request` to the service that `route` picks, until an answer
    /// says more than "ask again", for `rounds` rounds. Every machine is asked
    /// in turn, each with a new look at where the services are.
    async fn ask<M>(
        &self,
        rounds: u32,
        route: impl Fn(&WhereReply) -> Option<ServiceClient<P, M>>,
        request: &M::Request,
    ) -> Result<M::Reply, CallError>
    where
        M: RpcMethod,
        M::Reply: Answer,
    {
        for _ in 0..rounds {
            for machine in &self.machines {
                // Every failure asks again: a call that did run is safe to
                // repeat.
                let Some(reply) = self.once(*machine, &route, request).await else {
                    continue;
                };
                match Status::try_from(reply.status()) {
                    Ok(Status::NotReady) => {}
                    Ok(Status::Done) => return Ok(reply),
                    Ok(status) => return Err(CallError::Refused(status)),
                    Err(_) => return Err(CallError::Version),
                }
            }
            if !self.pause().await {
                break;
            }
        }
        Err(CallError::NoAnswer)
    }
}
