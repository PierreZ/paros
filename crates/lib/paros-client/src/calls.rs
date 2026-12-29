//! The calls of a cell, repeated until a machine answers. A client and a
//! machine that joins use the same ones.

use std::collections::VecDeque;
use std::fmt;
use std::net::SocketAddr;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::Duration;

use futures::future::{Either, pending, select};
use futures::stream::FuturesUnordered;
use futures::{Stream, StreamExt as _};
use moonpool_core::{LocalTimeProvider, RandomProvider};
use moonpool_rpc::{
    AccessClass, AddressState, BootstrapAddress, Endpoint, ErrorReason, RpcHandle, RpcMethod,
    RpcProviders, ServiceClient, WellKnownRef,
};
use paros_consensus::Slot;
use paros_consensus::journal::Seq;
use paros_control::cell::health::{self, TaskHealth};
use paros_control::cell::{CellId, MachineId, Report};
use paros_control::universe::Map;
use paros_protocol::{
    CatalogClient, CellControllerClient, CreateReply, FormationClient, HealthReply, HealthRequest,
    IdentifyRequest, ListReply, MachinesReply, MapRequest, OpenReply, PlanReply, RegisterReply,
    ReportReply, ReportRequest, Status, TaskReport, ToCell, WHERE_IS, WhereIs, WhereReply,
    WhereRequest,
};

use crate::{decided, load};

/// How a call is tried.
///
/// A question to a machine has no time limit. It ends with an answer, or when the
/// connection to the machine is lost: moonpool-rpc closes a connection only when not one
/// byte came for a while. So a machine that works slowly is not taken for a dead one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Patience {
    /// How long one machine can take before the call also asks the next one. The first
    /// question goes on. Floor: above zero, and above the usual round trip to
    /// a machine: a shorter one asks more machines than it needs.
    pub next: Duration,
    /// The shortest pause after every machine was asked. The pause is
    /// random, up to two times this. Floor: above zero.
    pub pause: Duration,
    /// For a caller that owes an answer to a person: no round over the machines begins
    /// after this time. Every machine is asked at least one time, also with zero, and a
    /// question that is open then still goes on until it ends, or until another machine
    /// answers. `None`: the call goes on
    /// until the cell answers. A call to the controller needs more than
    /// the time that a cell takes to give itself a new one.
    pub total: Option<Duration>,
}

impl Patience {
    /// 200 ms before the next machine, 250 ms between rounds, and no end.
    pub const DEFAULT: Self = Self {
        next: Duration::from_millis(200),
        pause: Duration::from_millis(250),
        total: None,
    };
}

/// The text of [`CallError::NotReady`].
pub(crate) const NOT_READY: &str =
    "the nodes answer, but the cell is not ready: it may have no controller now";

/// The text of [`CallError::NotHere`].
pub(crate) const NOT_HERE: &str = "the namespace is in another cell of the universe";

/// The text of [`CallError::OtherCell`] and [`CallError::NoneOfCell`], before the
/// id.
pub(crate) const OTHER_CELL: &str =
    "no node of the right cell answered. One that did is in the cell";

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
    /// No machine answered before the end of [`Patience::total`]. The call may have an
    /// effect.
    NoAnswer,
    /// A machine answers at the end of [`Patience::total`], and none could serve the
    /// call: the cell has no controller now, a machine did not read enough of the control journal,
    /// or it has too much work. The call may have an effect.
    NotReady,
    /// Every machine that these calls ask is in another cell. This is the cell of
    /// one of them. The call has no effect.
    OtherCell(CellId),
    /// No machine of the cell answered in time, and one of this other cell did.
    NoneOfCell(CellId),
    /// The namespace of the call is in another cell, says the map of a machine. This is
    /// the version of that map. This try has no effect, but an earlier one of the same
    /// call, whose answer was lost, may have one.
    NotHere(u64),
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
            Self::OtherCell(cell) | Self::NoneOfCell(cell) => write!(f, "{OTHER_CELL} {cell}"),
            Self::NotHere(_) => f.write_str(NOT_HERE),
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

    /// With [`Status::NotHere`]: the version of the map of the machine.
    fn map(&self) -> u64 {
        0
    }
}

macro_rules! answer {
    ($($reply:ty $(: $map:ident)?),* $(,)?) => {
        $(impl Answer for $reply {
            fn status(&self) -> i32 {
                self.status
            }

            $(fn map(&self) -> u64 {
                self.$map
            })?
        })*
    };
}

answer!(
    OpenReply: map,
    ListReply: map,
    CreateReply: map,
    RegisterReply,
    HealthReply,
    PlanReply,
    MachinesReply,
);

/// What one try of a call gave.
enum Once<T> {
    Reply(T),
    /// The machine is in this cell, and the call is for another one.
    OtherCell(CellId),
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

/// The lost questions, one after the other, after which a machine does not answer. One
/// lost message does not make it silent.
const LOST: u32 = 2;

/// The report that `reply` carries.
fn report_of(reply: &ReportReply) -> Report {
    let health = |task: &TaskReport| {
        if task.lost {
            TaskHealth::Lost
        } else {
            TaskHealth::Runs
        }
    };
    let tasks = reply.tasks.iter();
    let decided = tasks.clone().filter_map(|task| {
        let decided = decided::from_wire(task.decision.as_ref()?)?;
        Some((task.name.clone(), decided))
    });
    let holds = tasks.clone();
    let holds = holds.filter_map(|task| Some((task.name.clone(), Slot(task.holds?))));
    Report {
        machine: MachineId(reply.machine),
        position: reply.position.map(Seq),
        tasks: tasks
            .map(|task| (task.name.clone(), health(task)))
            .collect(),
        decided: decided.collect(),
        holds: holds.collect(),
        load: load::from_wire(reply.load.as_ref()),
    }
}

/// What one machine did in a call.
#[derive(Clone, Copy, Default)]
struct Heard {
    /// A question to it is open. It gets no other one.
    is_open: bool,
    /// A question to it ended, in any way.
    ended: bool,
    /// It answered at least one time.
    answered: bool,
    /// The questions that were lost since its last answer.
    lost: u32,
    /// The other cell that it is in, by its last word about it.
    other: Option<CellId>,
}

impl Heard {
    fn answers(&mut self) {
        (self.answered, self.lost) = (true, 0);
    }

    /// A question to it ended with `once`. The answer to the call, when it is one.
    ///
    /// # Errors
    ///
    /// The error that ends the call.
    fn hears<T: Answer>(&mut self, once: Once<T>) -> Result<Option<T>, CallError> {
        (self.is_open, self.ended) = (false, true);
        match once {
            Once::Silent => self.lost += 1,
            Once::OtherCell(cell) => self.other = Some(cell),
            // Every failure asks again: a call that did run is safe to repeat.
            Once::NoService => self.answers(),
            Once::Reply(reply) => match Status::try_from(reply.status()) {
                // The machine took its plan after it said that it has none.
                Ok(Status::NotReady | Status::OtherCell) => self.answers(),
                Ok(Status::Done) => return Ok(Some(reply)),
                Ok(Status::NotHere) => return Err(CallError::NotHere(reply.map())),
                Ok(status) => return Err(CallError::Refused(status)),
                Err(_) => return Err(CallError::Version),
            },
        }
        Ok(None)
    }

    fn is_there(&self) -> bool {
        self.answered && self.lost < LOST
    }

    /// The error of a call that ends with no result, when its machines did this.
    /// `in_the_cell`: one of them is in the cell of the call.
    fn error(machines: &[Self], in_the_cell: bool) -> CallError {
        let other = machines.iter().find_map(|one| one.other);
        match other.filter(|_| !in_the_cell) {
            Some(other) => CallError::NoneOfCell(other),
            None if machines.iter().any(Self::is_there) => CallError::NotReady,
            None => CallError::NoAnswer,
        }
    }
}

/// The services that have the request of a call now.
#[derive(Default)]
struct Serving(Mutex<Vec<Endpoint>>);

impl Serving {
    fn lock(&self) -> MutexGuard<'_, Vec<Endpoint>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether the service at `endpoint` gets the request: it does not have it yet.
    fn takes(&self, endpoint: Endpoint) -> bool {
        let mut serving = self.lock();
        let is_new = !serving.contains(&endpoint);
        serving.extend(is_new.then_some(endpoint));
        is_new
    }

    fn is_busy(&self) -> bool {
        !self.lock().is_empty()
    }

    fn ends(&self, endpoint: Endpoint) {
        self.lock().retain(|one| *one != endpoint);
    }
}

/// How the question to one machine ended.
struct Ended<T> {
    /// The place of the machine in the list of the calls.
    index: usize,
    /// It said where its services are.
    is_told: bool,
    /// The cell that it said then.
    cell: Option<CellId>,
    once: Once<T>,
}

/// What came first.
enum Next<T> {
    Ended(Ended<T>),
    /// No question ended in the time.
    Quiet,
    /// The runtime shuts down.
    Stopped,
}

/// What answers at an address ([`Calls::who`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Who {
    /// Nothing.
    Silent,
    /// A machine that did not say its id.
    Answers,
    /// A machine of another cell.
    OtherCell(CellId),
    /// This machine.
    Machine(MachineId),
}

/// The calls of one cell, through any of its machines.
///
/// It keeps no reference: each call asks a machine where the service is, so
/// a machine or a controller that changed costs one more try.
///
/// **One cell.** Each call carries the id of the cell. These calls learn it from
/// the first machine that says one, when [`Calls::keep_to`] did not give it. From
/// then on a machine of another cell gets no call.
pub struct Calls<P: RpcProviders> {
    providers: P,
    rpc: RpcHandle<P>,
    machines: Vec<SocketAddr>,
    patience: Patience,
    /// The cell of these calls. The calls to other machines of the same cell
    /// ([`Calls::reaching`]) share it.
    cell: Arc<Kept>,
}

/// The same calls: a clone learns the cell with the others.
impl<P: RpcProviders> Clone for Calls<P> {
    fn clone(&self) -> Self {
        self.reaching(self.machines.clone(), self.patience)
    }
}

/// The cell that some calls keep to.
#[derive(Default)]
struct Kept {
    cell: OnceLock<CellId>,
    /// Whether a machine said this id. Else only the caller did.
    is_said: AtomicBool,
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
            !patience.next.is_zero() && !patience.pause.is_zero(),
            "a call pauses before it asks more"
        );
        Self {
            providers,
            rpc,
            machines,
            patience,
            cell: Arc::default(),
        }
    }

    pub(crate) fn reaching(&self, machines: Vec<SocketAddr>, patience: Patience) -> Self {
        let (providers, rpc) = (self.providers.clone(), self.rpc.clone());
        Self {
            cell: self.cell.clone(),
            ..Self::new(providers, rpc, machines, patience)
        }
    }

    /// The next call asks another machine first.
    pub(crate) fn turns(&mut self) {
        let count = self.machines.len();
        self.machines.rotate_left(1.min(count));
    }

    /// The cell of these calls, once it is known.
    #[must_use]
    pub fn cell(&self) -> Option<CellId> {
        self.cell.cell.get().copied()
    }

    /// Whether a machine of [`Calls::cell`] answered. Without one, the id is only the
    /// one that [`Calls::keep_to`] got.
    #[must_use]
    pub fn found_the_cell(&self) -> bool {
        self.cell.is_said.load(Ordering::Relaxed)
    }

    /// Makes `cell` the cell of these calls, for ever.
    ///
    /// # Errors
    ///
    /// The other cell that these calls are for already.
    pub fn keep_to(&self, cell: CellId) -> Result<(), CellId> {
        let kept = *self.cell.cell.get_or_init(|| cell);
        if kept == cell { Ok(()) } else { Err(kept) }
    }

    /// The id that a call carries to the machine that `said` where its services
    /// are. A machine with no plan has no cell, so it does not check the id.
    ///
    /// # Errors
    ///
    /// The cell of the machine, when it is another one.
    fn stamp(&self, said: &WhereReply) -> Result<u64, CellId> {
        let Some(cell) = said.cell.map(CellId) else {
            return Ok(self.cell().map_or(0, |cell| cell.0));
        };
        self.keep_to(cell).map_err(|_| cell)?;
        self.cell.is_said.store(true, Ordering::Relaxed);
        Ok(cell.0)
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
    /// `None` when it has none.
    pub(crate) fn end(&self) -> Option<Duration> {
        let total = self.patience.total?;
        Some(self.providers.time().now().saturating_add(total))
    }

    pub(crate) fn over(&self, end: Option<Duration>) -> bool {
        end.is_some_and(|end| self.providers.time().now() >= end)
    }

    /// The pause between two rounds.
    fn rest(&self) -> Duration {
        let pause = self.patience.pause;
        pause + pause.mul_f64(self.providers.random().random_ratio())
    }

    /// Waits between two rounds of a call that goes on until `end`. `false`
    /// when there is no other round: it is over, or the runtime shuts down.
    pub(crate) async fn pause(&self, end: Option<Duration>) -> bool {
        !self.over(end) && self.providers.time().sleep(self.rest()).await.is_ok()
    }

    /// Sends `request` to the formation of `machine` alone, until it
    /// answers. `None` when it did not before the end of [`Patience::total`].
    pub(crate) async fn formation<M: RpcMethod>(
        &self,
        machine: SocketAddr,
        call: impl Fn(FormationClient<P>) -> ServiceClient<P, M>,
        request: &M::Request,
    ) -> Option<M::Reply> {
        let bind = |at: &WhereReply| FormationClient::bind(at.formation.as_ref()?, &self.rpc).ok();
        let end = self.end();
        loop {
            if let Some(at) = self.where_is(machine).await
                && let Some(service) = bind(&at).map(&call)
                && let Ok(reply) = service.try_get_reply(request).await
            {
                return Some(reply);
            }
            if !self.pause(end).await {
                return None;
            }
        }
    }

    /// The id of the machine at `socket`, or `None` when it did not answer
    /// before the end of [`Patience::total`]. A machine that lost its disk has a new id.
    pub async fn machine(&self, socket: SocketAddr) -> Option<MachineId> {
        let asked = self.formation(socket, |at| at.identify(), &IdentifyRequest {});
        Some(MachineId(asked.await?.machine))
    }

    /// What the machine at `socket` says about itself, or `None` when it did
    /// not answer, or is in another cell. It is asked one time, with no time limit.
    pub async fn report(&self, socket: SocketAddr) -> Option<Report> {
        match self.reports(socket).await {
            Once::Reply(reply) if reply.status == i32::from(Status::Done) => {
                Some(report_of(&reply))
            }
            _ => None,
        }
    }

    /// What one ask of the machine at `socket` for its report hears. It has no time limit:
    /// it ends with an answer, or when the connection does.
    pub async fn hears(&self, socket: SocketAddr) -> health::Heard {
        match self.reports(socket).await {
            Once::Reply(reply) if reply.status == i32::from(Status::Done) => {
                health::Heard::Report(Box::new(report_of(&reply)))
            }
            Once::Reply(_) | Once::OtherCell(_) => health::Heard::OtherCell,
            Once::NoService | Once::Silent => {
                let monitor = self.rpc.failure_monitor();
                match monitor.map(|monitor| monitor.address_state(socket)) {
                    Some(AddressState::Failed) => health::Heard::Dead,
                    _ => health::Heard::Nothing,
                }
            }
        }
    }

    /// Asks the machine at `socket` one time for its report.
    async fn reports(&self, socket: SocketAddr) -> Once<ReportReply> {
        let said = self.locate(socket).await;
        self.reports_at(said).await
    }

    /// Asks a machine that `said` where its services are one time for its report.
    async fn reports_at(&self, said: Result<WhereReply, ErrorReason>) -> Once<ReportReply> {
        let bind = |at: &WhereReply| CatalogClient::bind(at.catalog.as_ref()?, &self.rpc).ok();
        let request = ReportRequest::default();
        self.at(said, |at| Some(bind(at)?.report()), &request).await
    }

    /// Who answers at `socket`, asked again and again until a machine says its
    /// id or its other cell, or `within` is over.
    pub async fn who(&self, socket: SocketAddr, within: Duration) -> Who {
        let end = Some(self.providers.time().now() + within);
        let mut who = Who::Silent;
        let asks = async {
            loop {
                if let Some(at) = self.where_is(socket).await {
                    who = Who::Answers;
                    match self.reports_at(Ok(at)).await {
                        Once::Reply(reply) if reply.status == i32::from(Status::Done) => {
                            who = Who::Machine(MachineId(reply.machine));
                            return;
                        }
                        Once::OtherCell(cell) => {
                            who = Who::OtherCell(cell);
                            return;
                        }
                        Once::Reply(_) | Once::NoService | Once::Silent => {}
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
    /// again and again until it answers or `within` is over. A machine of another
    /// cell names none that these calls can ask: it is [`Named::Unknown`].
    pub async fn health(&self, socket: SocketAddr, within: Duration) -> Named {
        let end = Some(self.providers.time().now() + within);
        let mut said = Named::Unknown;
        let asks = async {
            loop {
                if let Some(at) = self.where_is(socket).await {
                    let Ok(stamp) = self.stamp(&at) else {
                        return;
                    };
                    let request = HealthRequest { cell: stamp };
                    said = Named::None;
                    let Some(named) = at.controller else {
                        return;
                    };
                    let at = named.endpoint().address();
                    let Ok(service) = CellControllerClient::bind(&named, &self.rpc) else {
                        return;
                    };
                    said = Named::Silent(at);
                    if let Ok(reply) = service.health().try_get_reply(&request).await {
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

    /// The map of the universe, from any machine. When these calls have a cell, only a map
    /// with that cell is an answer, so a machine of another universe gives none.
    ///
    /// With `above`, the map that the caller has, a map of another universe is no answer
    /// either, and a round goes on until a machine gives a newer one. When every machine of a
    /// round has an older map or the same one, the answer is the newest of them.
    ///
    /// # Errors
    ///
    /// [`CallError::NoAnswer`], or [`CallError::NotReady`] when machines answer and none
    /// is in a cell.
    pub async fn map(&self, above: Option<&Map>) -> Result<Map, CallError> {
        let end = self.end();
        loop {
            let mut newest: Option<Map> = None;
            let mut answers = false;
            let mut asked: FuturesUnordered<_> =
                self.machines.iter().map(|at| self.map_of(*at)).collect();
            while let Some(said) = asked.next().await {
                answers |= said.is_some();
                let is_ours = |map: &Map| above.is_none_or(|one| one.universe() == map.universe());
                let Some(map) = said.flatten().filter(is_ours) else {
                    continue;
                };
                if above.is_none_or(|above| map.version() > above.version()) {
                    return Ok(map);
                }
                if newest
                    .as_ref()
                    .is_none_or(|held| held.version() < map.version())
                {
                    newest = Some(map);
                }
            }
            if let Some(map) = newest {
                return Ok(map);
            }
            if !self.pause(end).await {
                return Err(if answers {
                    CallError::NotReady
                } else {
                    CallError::NoAnswer
                });
            }
        }
    }

    /// The map of the machine at `socket`, asked one time. `None` without an answer, and
    /// `Some(None)` from a machine that has no map for these calls.
    async fn map_of(&self, socket: SocketAddr) -> Option<Option<Map>> {
        let at = self.where_is(socket).await?;
        let Some(catalog) = at.catalog.as_ref() else {
            return Some(None);
        };
        let Ok(service) = CatalogClient::bind(catalog, &self.rpc) else {
            return Some(None);
        };
        let service = service.map();
        let asked = service.try_get_reply(&MapRequest {});
        let map = asked
            .await
            .ok()
            .and_then(|reply| Map::from_bytes(&reply.map));
        let is_ours = |map: &Map| {
            self.cell()
                .is_none_or(|cell| map.cells().contains_key(&cell))
        };
        Some(map.filter(is_ours))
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
        M: RpcMethod<Request: ToCell + Clone>,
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
        M: RpcMethod<Request: ToCell + Clone>,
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
        let asked = calls.try_get_reply(&request).await;
        asked.map_err(|error| error.reason().clone())
    }

    /// Sends `request` one time, for the cell of these calls, to the service that
    /// `route` picks from what a machine `said`.
    async fn at<M: RpcMethod<Request: ToCell + Clone>>(
        &self,
        said: Result<WhereReply, ErrorReason>,
        route: impl Fn(&WhereReply) -> Option<ServiceClient<P, M>>,
        request: &M::Request,
    ) -> Once<M::Reply> {
        let at = match said {
            Ok(at) => at,
            Err(reason) => return Once::without_answer(&reason),
        };
        let stamp = match self.stamp(&at) {
            Ok(stamp) => stamp,
            Err(other) => return Once::OtherCell(other),
        };
        let Some(service) = route(&at) else {
            return Once::NoService;
        };
        let request = request.clone().to_cell(stamp);
        let reply = service.try_get_reply(&request).await;
        reply.map_or(Once::NoService, Once::Reply)
    }

    /// Asks the machine at `index` where the services are, and sends `request` to the one
    /// that `route` picks. When it is in `serving`, another machine named it too, and it
    /// has the request already. So has another one when the request waits for news.
    async fn question<M: RpcMethod<Request: ToCell + Clone>>(
        &self,
        index: usize,
        route: impl Fn(&WhereReply) -> Option<ServiceClient<P, M>>,
        request: &M::Request,
        serving: &Serving,
    ) -> Ended<M::Reply> {
        let said = self.locate(self.machines[index]).await;
        let is_told = said.is_ok();
        let cell = said.as_ref().ok().and_then(|at| at.cell).map(CellId);
        let named = said.as_ref().ok().and_then(&route);
        let named = named.map(|service| service.target().endpoint());
        let is_kept = request.waits_for_news() && serving.is_busy();
        let once = if is_kept || named.is_some_and(|at| !serving.takes(at)) {
            Once::NoService
        } else {
            let once = self.at(said, route, request).await;
            if let Some(at) = named {
                serving.ends(at);
            }
            once
        };
        Ended {
            index,
            is_told,
            cell,
            once,
        }
    }

    /// Sends `request` to the service that `route` picks, until an answer
    /// says more than "ask again".
    ///
    /// A round asks every machine in turn where the services are, and sends `request` to
    /// what each one names. A machine that takes longer than [`Patience::next`] holds up
    /// nothing: the machines after it are asked, and the next round goes past it, while its
    /// question goes on. A service gets one request at a time, also when many
    /// machines name it. A request that [waits for news](ToCell::waits_for_news) goes to
    /// one machine at a time.
    ///
    /// When every machine is in another cell, the call ends.
    async fn ask<M>(
        &self,
        route: impl Fn(&WhereReply) -> Option<ServiceClient<P, M>>,
        request: &M::Request,
    ) -> Result<M::Reply, CallError>
    where
        M: RpcMethod<Request: ToCell + Clone>,
        M::Reply: Answer,
    {
        let time = self.providers.time();
        let end = self.end();
        let mut heard = vec![Heard::default(); self.machines.len()];
        let mut in_the_cell = false;
        let serving = Serving::default();
        let mut open = FuturesUnordered::new();
        let mut round: VecDeque<usize> = (0..self.machines.len()).collect();
        // The end of the pause after the round.
        let mut rest: Option<Duration> = None;
        loop {
            // Every machine was asked, and the time is over: only the open questions count.
            let last = round.is_empty() && self.over(end);
            // The machine that has the request keeps it on purpose.
            let is_kept = request.waits_for_news() && serving.is_busy();
            if !is_kept && let Some(index) = round.pop_front() {
                heard[index].is_open = true;
                open.push(self.question(index, &route, request, &serving));
            }
            let next = if last || is_kept {
                match open.next().await {
                    Some(ended) => Next::Ended(ended),
                    None => break,
                }
            } else if let Some(rest) = rest {
                self.next(&mut open, rest.saturating_sub(time.now())).await
            } else if open.is_empty() {
                Next::Quiet
            } else {
                self.next(&mut open, self.patience.next).await
            };
            let Ended {
                index,
                is_told,
                cell,
                once,
            } = match next {
                Next::Ended(ended) => ended,
                Next::Stopped => break,
                Next::Quiet if rest.take().is_some() => {
                    let free = (0..heard.len()).filter(|index| !heard[*index].is_open);
                    round.extend(free);
                    continue;
                }
                Next::Quiet => {
                    if round.is_empty() {
                        rest = Some(time.now() + self.rest());
                    }
                    continue;
                }
            };
            in_the_cell |= cell.is_some() && cell == self.cell();
            if is_told {
                heard[index].other = None;
            }
            let is_silent = matches!(once, Once::Silent);
            if let Some(reply) = heard[index].hears(once)? {
                return Ok(reply);
            }
            let others: Option<Vec<CellId>> = heard.iter().map(|one| one.other).collect();
            if let Some(cell) = others.and_then(|others| others.first().copied()) {
                return Err(CallError::OtherCell(cell));
            }
            if last && !is_silent && heard.iter().all(|one| one.ended) {
                break;
            }
        }
        Err(Heard::error(&heard, in_the_cell))
    }

    /// The next of the questions `open` that ends, in the time `wait`.
    async fn next<T>(
        &self,
        open: &mut (impl Stream<Item = Ended<T>> + Unpin),
        wait: Duration,
    ) -> Next<T> {
        let ended = async {
            match open.next().await {
                Some(ended) => ended,
                None => pending().await,
            }
        };
        let quiet = self.providers.time().sleep(wait);
        match select(pin!(ended), pin!(quiet)).await {
            Either::Left((ended, _)) => Next::Ended(ended),
            Either::Right((Ok(()), _)) => Next::Quiet,
            Either::Right((Err(_), _)) => Next::Stopped,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn after(did: &[bool]) -> CallError {
        let mut machine = Heard::default();
        for answered in did {
            if *answered {
                machine.answers();
            } else {
                machine.lost += 1;
            }
        }
        Heard::error(&[Heard::default(), machine], false)
    }

    #[test]
    fn one_lost_message_does_not_make_a_machine_silent() {
        assert_eq!(after(&[true]), CallError::NotReady);
        assert_eq!(after(&[true, false]), CallError::NotReady);
        assert_eq!(after(&[true, false, false, true]), CallError::NotReady);
    }

    #[test]
    fn machines_that_stopped_answering_are_silent() {
        assert_eq!(after(&[true, false, false]), CallError::NoAnswer);
        assert_eq!(after(&[false]), CallError::NoAnswer);
        assert_eq!(after(&[]), CallError::NoAnswer);
    }

    #[test]
    fn a_machine_of_another_cell_is_named_when_none_is_in_the_right_one() {
        let other = Heard {
            other: Some(CellId(7)),
            ..Heard::default()
        };
        let machines = [Heard::default(), other];
        assert_eq!(
            Heard::error(&machines, false),
            CallError::NoneOfCell(CellId(7))
        );
        assert_eq!(Heard::error(&machines, true), CallError::NoAnswer);
    }

    #[test]
    fn a_machine_that_refuses_a_call_for_its_load_is_there() {
        let refused = Once::<()>::without_answer(&ErrorReason::Overloaded);
        assert!(matches!(refused, Once::NoService));
        let silent = Once::<()>::without_answer(&ErrorReason::Timeout);
        assert!(matches!(silent, Once::Silent));
    }
}
