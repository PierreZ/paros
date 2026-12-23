//! The calls of a cell, repeated until a machine answers. A client and a
//! machine that joins use the same ones.

use std::fmt;
use std::net::SocketAddr;
use std::pin::pin;
use std::time::Duration;

use futures::StreamExt as _;
use futures::future::{Either, select};
use futures::stream::FuturesUnordered;
use moonpool_core::{LocalTimeProvider, RandomProvider};
use moonpool_rpc::{
    AccessClass, BootstrapAddress, ErrorReason, RpcHandle, RpcMethod, RpcProviders, ServiceClient,
    WellKnownRef,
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
    /// How long one machine can be silent before the call also asks the next one
    /// where the services are. So a dead machine costs this time and not
    /// [`Patience::call`]. Floor: above zero, and above the usual round trip to
    /// a machine: a shorter one asks more machines than it needs.
    pub next: Duration,
    /// The shortest pause after every machine was asked. The pause is
    /// random, up to two times this. Floor: above zero.
    pub pause: Duration,
    /// How long a call goes on. Every machine is asked at least one time,
    /// also with zero, and a question that waits when the time is over still
    /// gets its [`Patience::call`]. One answer that comes then can still start the
    /// request, with a [`Patience::call`] of its own. A call to the controller needs more than
    /// the time that a cell takes to give itself a new one.
    pub total: Duration,
}

impl Patience {
    /// 3 seconds for a call, 200 ms before the next machine, 250 ms between
    /// rounds, 30 seconds in all.
    pub const DEFAULT: Self = Self {
        call: Duration::from_secs(3),
        next: Duration::from_millis(200),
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
    /// Machines answered in the last round of the call or in its last
    /// [`Patience::call`], and none could serve the call: the cell has no
    /// controller now, a machine did not read enough of the control journal,
    /// or it has too much work. The call may have an effect.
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
    /// such service, the reference that it gave is stale, or the machine has
    /// too much work to take the call.
    NoService,
    /// The machine does not answer.
    Silent,
}

impl<T> Once<T> {
    /// What the machine is when it did not say where its services are, for
    /// this `reason`.
    fn without_answer(reason: &ErrorReason) -> Self {
        match reason {
            // The machine refused the call, so it is there. A runtime with no
            // room for its own calls says the same; a client that has one
            // question open for each machine does not come near that limit.
            ErrorReason::Overloaded => Self::NoService,
            _ => Self::Silent,
        }
    }
}

/// When the machines answered a call that has no result.
#[derive(Default)]
struct Heard {
    /// When the last whole round of the machines began.
    round: Option<Duration>,
    /// When the last try that a machine answered ended.
    last: Option<Duration>,
}

impl Heard {
    /// The error of a call that ends `now`, and that waits for `call` for one
    /// answer.
    ///
    /// The machines answer when one of them did in the last `call`, so one
    /// lost message does not make them silent. A round that waits for silent
    /// machines can take longer than that, and then the last whole round
    /// decides.
    fn at_the_end(&self, now: Duration, call: Duration) -> CallError {
        let recent = now.saturating_sub(call);
        let since = self.round.map_or(recent, |began| began.min(recent));
        if self.last.is_some_and(|last| last >= since) {
            CallError::NotReady
        } else {
            CallError::NoAnswer
        }
    }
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
            !patience.call.is_zero() && !patience.next.is_zero() && !patience.pause.is_zero(),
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

    /// How long the calls go on.
    #[must_use]
    pub fn patience(&self) -> Patience {
        self.patience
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
        self.locate(machine).await.ok()
    }

    /// As [`Calls::where_is`], with the reason that there is no answer.
    async fn locate(&self, machine: SocketAddr) -> Result<WhereReply, ErrorReason> {
        let known = BootstrapAddress::Resolved(machine);
        let target = WellKnownRef::<WhereIs>::new(known, WHERE_IS, AccessClass::Public);
        let calls = target.at(machine).bind(&self.rpc);
        let request = WhereRequest {};
        let asked = calls.try_get_reply_within(&request, self.patience.call);
        asked.await.map_err(|error| error.reason().clone())
    }

    /// Sends `request` one time to the service that `route` picks from what
    /// `machine` knows.
    async fn once<M: RpcMethod>(
        &self,
        machine: SocketAddr,
        route: impl Fn(&WhereReply) -> Option<ServiceClient<P, M>>,
        request: &M::Request,
    ) -> Once<M::Reply> {
        self.at(self.locate(machine).await, route, request).await
    }

    /// Sends `request` one time to the service that `route` picks from what a
    /// machine `said`.
    async fn at<M: RpcMethod>(
        &self,
        said: Result<WhereReply, ErrorReason>,
        route: impl Fn(&WhereReply) -> Option<ServiceClient<P, M>>,
        request: &M::Request,
    ) -> Once<M::Reply> {
        let at = match said {
            Ok(at) => at,
            Err(reason) => return Once::without_answer(&reason),
        };
        let Some(service) = route(&at) else {
            return Once::NoService;
        };
        let call = service.try_get_reply_within(request, self.patience.call);
        call.await.map_or(Once::NoService, Once::Reply)
    }

    /// Sends `request` to the service that `route` picks, until an answer
    /// says more than "ask again". A round asks every machine in turn where the
    /// services are, and sends `request` to what each one names: to one service
    /// at a time. A machine that is silent for [`Patience::next`] does not hold up
    /// the ones after it. It still holds up the next round, which starts when
    /// every machine answered or was silent for [`Patience::call`].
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
        let now = || self.providers.time().now();
        let mut heard = Heard::default();
        'rounds: loop {
            let began = now();
            let mut machines = self.machines.iter();
            let mut asked = FuturesUnordered::new();
            loop {
                // Then it asks no other machine, and waits for the open questions.
                let over = heard.round.is_some() && self.over(end);
                if over && asked.is_empty() {
                    break 'rounds;
                }
                let next = if over { None } else { machines.next() };
                asked.extend(next.map(|machine| self.locate(*machine)));
                let said = if next.is_some() {
                    let wait = pin!(self.providers.time().sleep(self.patience.next));
                    match select(asked.next(), wait).await {
                        Either::Left((said, _)) => said,
                        Either::Right(_) => continue,
                    }
                } else {
                    asked.next().await
                };
                let Some(said) = said else {
                    break;
                };
                // Every failure asks again: a call that did run is safe to
                // repeat.
                let reply = match self.at(said, &route, request).await {
                    Once::Reply(reply) => reply,
                    Once::NoService => {
                        heard.last = Some(now());
                        if over {
                            break 'rounds;
                        }
                        continue;
                    }
                    Once::Silent => continue,
                };
                match Status::try_from(reply.status()) {
                    Ok(Status::NotReady) => {
                        heard.last = Some(now());
                        if over {
                            break 'rounds;
                        }
                    }
                    Ok(Status::Done) => return Ok(reply),
                    Ok(status) => return Err(CallError::Refused(status)),
                    Err(_) => return Err(CallError::Version),
                }
            }
            heard.round = Some(began);
            if !self.pause(end).await {
                break;
            }
        }
        Err(heard.at_the_end(now(), self.patience.call))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CALL: Duration = Duration::from_secs(3);

    fn at_the_end(round: u64, last: Option<u64>) -> CallError {
        let heard = Heard {
            round: Some(Duration::from_secs(round)),
            last: last.map(Duration::from_secs),
        };
        heard.at_the_end(Duration::from_secs(20), CALL)
    }

    #[test]
    fn one_lost_message_in_the_last_round_does_not_make_a_machine_silent() {
        assert_eq!(at_the_end(19, Some(18)), CallError::NotReady);
    }

    #[test]
    fn a_machine_that_answered_in_a_long_last_round_is_not_silent() {
        assert_eq!(at_the_end(5, Some(6)), CallError::NotReady);
    }

    #[test]
    fn machines_that_stopped_answering_are_silent() {
        assert_eq!(at_the_end(19, Some(16)), CallError::NoAnswer);
        assert_eq!(at_the_end(19, None), CallError::NoAnswer);
    }

    #[test]
    fn a_machine_that_refuses_a_call_for_its_load_is_there() {
        let refused = Once::<()>::without_answer(&ErrorReason::Overloaded);
        assert!(matches!(refused, Once::NoService));
        let silent = Once::<()>::without_answer(&ErrorReason::Timeout);
        assert!(matches!(silent, Once::Silent));
    }
}
