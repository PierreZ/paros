//! The controller of the cell: the one writer of the control journal.
//!
//! Every machine that holds a plan is a **candidate** of the election. The
//! one that has the turn runs a **reign**:
//!
//! ```text
//! wait for the turn --> take the control journal --> read it --> serve
//!        ^                                                         |
//!        +------------- the term ended, or the machine resigns <---+
//! ```
//!
//! The rules of a reign are pure, in [`paros_control::cell::reign`]. This file
//! carries each step to the journal, and does one thing at a time:
//!
//! - It asks the rules for each step, and sends no call that changes the
//!   control journal without the turn (`controller/held.rs`).
//! - It keeps the turn beside the work ([`Term::lost`]). When another machine
//!   ended the turn, it drops the reign, with the calls that have no answer
//!   yet. The next controller reads what they did.
//! - When only the lease ran out, the reign waits. It goes on when the election
//!   gives the same term again: nobody else had the turn.
//! - It takes one request at a time (`carry_out`), and the next ones wait for
//!   it. Only the question who is at the address of a registration runs beside it. While it does not serve (it waits, takes the journal, reads it or
//!   settles a write), each request gets `NotReady`, and the caller asks again.
//! - The asks of the health check run beside the reign (`health`).
//!
//! It sends no order to a machine or to a journal. Its only output is a record
//! of the control journal, and the machines read it.
//!
//! [`Term::lost`]: paros_client::Term::lost

mod compact;
mod create;
mod health;
mod held;
mod moves;
mod register;
mod seats;

use std::collections::BTreeSet;
use std::io;
use std::pin::pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use futures::FutureExt;
use futures::channel::mpsc::{UnboundedReceiver, UnboundedSender, unbounded};
use futures::future::{self, Either};
use futures::stream::StreamExt;
use moonpool_buggify::hint;
use moonpool_core::{LocalProviders, LocalTimeProvider, RandomProvider, TimeError};
use moonpool_health::Health;
use moonpool_rpc::{AccessClass, RpcHandle, RpcProviders};
use paros_client::election::{Error as ElectionError, Leader, Lost, Registers, RpcRegisters};
use paros_client::{Calls, Election, forming};
use paros_consensus::journal::{JournalId, LeaderUuid, Seq};
use paros_control::cell::{Answer, Cell, CellId, Description, Plan, Reign, Step};
use paros_journal_moonpool::JournalRpc;
use paros_protocol::{
    CellControllerRequest, CellControllerServer, CreateReply, HealthReply, RegisterReply,
};
use paros_replicated_state_machine::journal::Journal;
use paros_replicated_state_machine::{Error, Member, Tunables, WriterMode};
use prost::Message;

use crate::events::Office;
use crate::helpers::Helpers;
use crate::machine::{MachineError, Settings};
use crate::metrics::{CONTROLLER, Called, Caller};
use crate::place::Maps;
use crate::watch::{CellHandle, Watch};
use crate::{answer, journal};
use create::{Asked, Declared, What};
use health::Checks;
use held::{Held, Holding};

/// What the controller runs on: the parts of its machine.
pub struct Machinery<'a, P: RpcProviders, W> {
    /// The clock and the random numbers.
    pub providers: &'a P,
    /// The runtime that serves the calls of the controller.
    pub rpc: &'a RpcHandle<P>,
    /// The journals on that runtime.
    pub journals: &'a JournalRpc<P>,
    /// How the controller asks the other machines. They know their cell
    /// ([`Calls::cell`]).
    pub calls: &'a Calls<P>,
    /// The newest map of the universe that the machine has.
    pub maps: &'a Maps,
    /// Where the helpers of each journal are.
    pub(crate) helpers: &'a Helpers,
    /// How the machine runs.
    pub settings: &'a Settings,
    /// What sees the calls of the controller.
    pub watch: &'a W,
    /// The top of the health of the machine.
    pub(crate) health: &'a Health,
}

/// A caller that waits for its answer from this machine.
pub(crate) type CallerOf<'a, P, W> = Caller<'a, <P as LocalProviders>::Time, <W as Watch>::Metrics>;

impl<'a, P: RpcProviders, W: Watch> Machinery<'a, P, W> {
    /// The caller of `request`, which came now.
    pub(crate) fn caller_of(&self, request: &impl Called) -> CallerOf<'a, P, W> {
        Caller::of(request, self.providers.time(), self.watch.metrics())
    }

    /// This machine says that it is the controller, until the value goes away.
    fn takes_office(&self) -> Office<paros_metrics::Held<&'a W::Metrics>> {
        let watch: &'a W = self.watch;
        Office::take(CONTROLLER.hold(watch.metrics(), [], 1))
    }
}

/// Runs the candidate of this machine, and the controller while it has the
/// turn, until the machine must stop. `plan` is the plan of the cell. `journals` are the newest descriptions of the control
/// journal and of the journal of the election that this machine has. `leaders`
/// gets each change of the leader: its data are the bytes of a
/// `CellControllerRef`.
///
/// A lost term, a refusal and a call with no answer are no error: the
/// controller goes on.
///
/// # Panics
///
/// When `Settings::checkpoint_every` is zero, or when [`Machinery::calls`] know no
/// cell: a programmer error.
pub async fn run_cell_controller<P: RpcProviders, W: Watch>(
    on: &Machinery<'_, P, W>,
    plan: &Plan,
    journals: [Description; 2],
    leaders: UnboundedSender<Option<Leader>>,
) -> MachineError {
    assert!(
        on.settings.checkpoint_every > 0,
        "a checkpoint comes after a record"
    );
    let [control, booked] = &journals;
    let opened = |who, description| journal::open(on, who, description);
    let server = CellControllerServer::register(on.rpc, AccessClass::Public);
    let (server, control, election) = match (
        server,
        opened(CellHandle::Controller, control),
        opened(CellHandle::Candidate, booked),
    ) {
        (Ok(server), Ok(control), Ok(election)) => (server, control, election),
        (Err(error), ..) => return error.into(),
        (_, Err(error), _) | (.., Err(error)) => return MachineError::Failed(error),
    };
    let cell = on.calls.cell().expect("a controller has a cell");
    // The state of a copy that read nothing yet.
    let formed = Cell::formed(plan);
    let named = (cell, booked.booking().journal);
    let registers = RpcRegisters::new(on.rpc.clone(), named, plan.registers());
    let registers = on.watch.registers(registers);
    let candidate = Candidate {
        on,
        server: Requests {
            server,
            cell,
            maps: on.maps.clone(),
        },
        control: &control.0,
        formed: &formed,
    };
    let candidate = pin!(candidate.run(election.0, registers, leaders));
    let (reads, votes) = (pin!(control.1.run()), pin!(election.1.run()));
    let receivers = future::select(reads, votes);
    match future::select(candidate, receivers).await {
        Either::Left((error, _)) => error,
        Either::Right((Either::Left((error, _)) | Either::Right((error, _)), _)) => {
            MachineError::Failed(error)
        }
    }
}

fn gone() -> MachineError {
    MachineError::Failed(io::Error::other("the network stopped"))
}

/// An error that ends the election of this machine.
fn election_ended(error: &ElectionError) -> MachineError {
    match error {
        ElectionError::Shutdown | ElectionError::NoAnswer => {
            MachineError::Failed(io::Error::other(error.to_string()))
        }
        ElectionError::Journal(_) => MachineError::Broken(error.to_string()),
    }
}

/// The requests to the controller of one cell.
struct Requests {
    server: CellControllerServer,
    cell: CellId,
    maps: Maps,
}

/// A request to the controller, and who asked.
type Request<'a, P, W> = (CallerOf<'a, P, W>, CellControllerRequest);

type CameTo<'a, P, W> = Came<Request<'a, P, W>, Asked<CallerOf<'a, P, W>>>;

impl Requests {
    /// The next request that this cell serves. Every other one gets its answer here.
    async fn next<'a, P: RpcProviders, W: Watch>(
        &mut self,
        on: &Machinery<'a, P, W>,
    ) -> Option<Request<'a, P, W>> {
        loop {
            let request = self.server.next().await?;
            let caller = on.caller_of(&request);
            let newest = self.maps.newest();
            let request = answer::controller_of(self.cell, newest.as_deref(), request, caller);
            if let Some(request) = request {
                return Some(request);
            }
        }
    }
}

/// Answers a request that this machine cannot serve it now.
fn refuse<P: RpcProviders, W: Watch>((caller, request): Request<'_, P, W>) {
    match request {
        CellControllerRequest::Create(asked) => caller.gets(asked.reply, &CreateReply::default()),
        CellControllerRequest::CreateNamespace(asked) => {
            caller.gets(asked.reply, &CreateReply::default());
        }
        CellControllerRequest::CreateTenant(asked) => {
            caller.gets(asked.reply, &CreateReply::default());
        }
        CellControllerRequest::Register(asked) => {
            caller.gets(asked.reply, &RegisterReply::default());
        }
        CellControllerRequest::Health(asked) => caller.gets(asked.reply, &HealthReply::default()),
    }
}

/// Does `work`, and refuses each request that comes meanwhile.
async fn busy<P: RpcProviders, W: Watch, T>(
    on: &Machinery<'_, P, W>,
    server: &mut Requests,
    work: impl Future<Output = T>,
) -> Result<T, MachineError> {
    let mut work = pin!(work.fuse());
    loop {
        futures::select_biased! {
            done = work => return Ok(done),
            request = server.next(on).fuse() => refuse::<P, W>(request.ok_or_else(gone)?),
        }
    }
}

/// One machine of the cell, as a candidate for the controller.
struct Candidate<'a, P: RpcProviders, W: Watch, J> {
    on: &'a Machinery<'a, P, W>,
    server: Requests,
    control: &'a J,
    formed: &'a Cell,
}

impl<P: RpcProviders, W: Watch, J: Journal> Candidate<'_, P, W, J> {
    /// Waits for the turn and reigns, again and again.
    async fn run(
        mut self,
        turns: impl Journal,
        registers: impl Registers,
        leaders: UnboundedSender<Option<Leader>>,
    ) -> MachineError {
        let me = self.server.server.interface_ref().encode_to_vec();
        let config = self.on.settings.election;
        let mut election = Election::new(self.on.providers.clone(), turns, registers, me, config);
        election.tell(leaders);
        loop {
            if let Err(error) = self.term(&mut election).await {
                return error;
            }
        }
    }

    /// Waits for the turn, and uses it until it ends.
    ///
    /// A lease that ran out does not end the reign: a slow journal can
    /// show the turn late, and the session is still open. The reign does
    /// nothing until the election gives the same term again. Then nobody else
    /// had the turn, and the controller goes on. Meanwhile another machine can
    /// reign, so this one does not say that it is the controller, and does not
    /// ask the machines how they are.
    async fn term<T: Journal, R: Registers>(
        &mut self,
        election: &mut Election<P, T, R>,
    ) -> Result<(), MachineError> {
        let ended = |error: ElectionError| election_ended(&error);
        let won = Box::pin(busy(self.on, &mut self.server, election.lead())).await?;
        let mut term = won.map_err(ended)?;
        let number = term.number();
        let holding = Holding::new(term.lease());
        {
            let (checks, on) = (Checks::default(), self.on);
            let (visit, mut asking) = unbounded();
            let (tell_visited, visited) = unbounded();
            let reigning = Reigning::new(self, &holding, &checks, (visit, visited));
            let office = Arc::clone(&reigning.office);
            let mut reign = pin!(reigning.run());
            loop {
                // The reign is first: a call that it may make goes before the
                // round of the election of the same moment.
                {
                    // The asks end with this block.
                    let visits = register::visits(on, &mut asking, &tell_visited);
                    let asks = pin!(async {
                        match future::select(pin!(checks.run(on)), pin!(visits)).await {
                            Either::Left((error, _)) => error,
                            Either::Right((never, _)) => match never {},
                        }
                    });
                    let works = future::select(reign.as_mut(), asks);
                    match future::select(works, pin!(term.lost())).await {
                        Either::Left((Either::Left((resigned, _)), _)) => break resigned?,
                        Either::Left((Either::Right((error, _)), _)) => return Err(error),
                        Either::Right((lost, _)) => match lost.map_err(ended)? {
                            Lost::Ended => return Ok(()),
                            Lost::Silent => {}
                        },
                    }
                }
                let served = in_office(&office).take().is_some();
                match future::select(reign.as_mut(), pin!(election.lead())).await {
                    // Its session can still be the first in line.
                    Either::Left((resigned, _)) => break resigned?,
                    Either::Right((won, _)) => term = won.map_err(ended)?,
                }
                if term.number() != number {
                    // The turn moved, and came back. The next call of
                    // `Election::lead` gives this term to a new reign.
                    return Ok(());
                }
                holding.goes_on(term.lease());
                // The reign can wait for a request, so it does not say it again.
                if served {
                    in_office(&office).get_or_insert_with(|| on.takes_office());
                }
            }
        }
        let gave_up = Box::pin(busy(self.on, &mut self.server, election.resign())).await?;
        gave_up.map_err(ended)
    }
}

/// What a reign has while its machine says that it is the controller: from the
/// first time that it serves, while it has the lease.
type InOffice<'a, M> = Option<Office<paros_metrics::Held<&'a M>>>;

fn in_office<T>(office: &Mutex<T>) -> MutexGuard<'_, T> {
    office.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The way of a registration to [`register::visits`], and the way back.
type Visits<C> = (UnboundedSender<Asked<C>>, UnboundedReceiver<Asked<C>>);

/// What a reign serves next.
enum Came<R, A> {
    Request(R),
    /// A registration whose address was asked.
    Visited(A),
}

/// The reign of one term.
struct Reigning<'a, P: RpcProviders, W: Watch, J> {
    on: &'a Machinery<'a, P, W>,
    server: &'a mut Requests,
    holding: &'a Holding<P::Time>,
    rules: Reign,
    /// Which machines answer, new for each reign.
    checks: &'a Checks,
    /// The controller's own copy of the cell, new for each reign.
    member: Member<Held<'a, J, P::Time>, Cell>,
    /// The request that this controller took, while its write has no answer.
    asked: Option<Asked<CallerOf<'a, P, W>>>,
    /// Takes a registration whose address somebody must ask first.
    visit: UnboundedSender<Asked<CallerOf<'a, P, W>>>,
    /// Gives it back, with who is there.
    visited: UnboundedReceiver<Asked<CallerOf<'a, P, W>>>,
    /// The new journal of that request, declared to a simulation, while the
    /// state does not show its booking.
    declared: Option<Declared>,
    office: Arc<Mutex<InOffice<'a, W::Metrics>>>,
    /// The last checkpoint or truncate did not end well: the time of the next
    /// try.
    compact_at: Option<Duration>,
    /// The state at this position misses no seat.
    whole_at: Option<Seq>,
    /// The state at this position moved no task and withdrew none at this time.
    still_at: Option<(Seq, Duration)>,
    /// The journals that got the seats that they missed, since the last time
    /// that none missed any.
    seated: BTreeSet<JournalId>,
    /// This reign gave a seat or moved tasks, and no request had its turn since then.
    gave_a_seat: bool,
    /// Where the last checkpoint starts, and about how many records it has.
    last_run: Option<(Seq, u64)>,
    /// What the balance of the cell does, from the first look of this reign until it gives
    /// its turn up: only the controller that reigns speaks for the cell.
    balance: Option<Health>,
}

impl<'a, P: RpcProviders, W: Watch, J: Journal> Reigning<'a, P, W, J> {
    fn new(
        candidate: &'a mut Candidate<'_, P, W, J>,
        holding: &'a Holding<P::Time>,
        checks: &'a Checks,
        (visit, visited): Visits<CallerOf<'a, P, W>>,
    ) -> Self {
        let on = candidate.on;
        let formed = candidate.formed.clone();
        Self {
            on,
            server: &mut candidate.server,
            holding,
            checks,
            rules: Reign::new(on.settings.reign),
            member: Member::new(
                Held {
                    journal: candidate.control,
                    holding,
                },
                WriterMode::Single,
                formed,
                Tunables::DEFAULT,
            ),
            asked: None,
            visit,
            visited,
            declared: None,
            office: Arc::default(),
            compact_at: None,
            whole_at: None,
            still_at: None,
            seated: BTreeSet::new(),
            gave_a_seat: false,
            last_run: None,
            balance: None,
        }
    }

    /// Runs until the controller must give its turn up.
    async fn run(mut self) -> Result<(), MachineError> {
        loop {
            match self.step() {
                Step::Wait => {
                    // It can wait for as long as another machine reigns.
                    self.give_up();
                    let wait = self
                        .on
                        .providers
                        .time()
                        .sleep(self.on.settings.election.poll);
                    let slept: Result<(), TimeError> = busy(self.on, self.server, wait).await?;
                    slept.map_err(|_| gone())?;
                }
                Step::Lead(uuid) => {
                    let led = busy(self.on, self.server, self.member.lead(uuid)).await?;
                    if self.ended(&led).await? == Answer::Done {
                        hint!("parosd: the cell controller took the control journal").await;
                    }
                }
                Step::Settle => {
                    let settled = busy(self.on, self.server, self.member.settle()).await?;
                    if settled == Ok(None) {
                        self.rules.settled_nothing();
                    } else {
                        self.ended(&settled).await?;
                    }
                }
                Step::Sync => {
                    let read = busy(self.on, self.server, self.member.sync()).await?;
                    self.ended(&read).await?;
                }
                Step::Unbook => {
                    // Without a state, nothing says which journals are booked.
                    if let Some(cell) = self.member.state() {
                        forming::unbook_others(cell);
                    }
                    self.declared = None;
                    self.rules.ended(Answer::Done, self.now());
                }
                Step::Serve => {
                    let on = self.on;
                    in_office(&self.office).get_or_insert_with(|| on.takes_office());
                    self.serve().await?;
                }
                Step::Resign => {
                    self.give_up();
                    return Ok(());
                }
            }
        }
    }

    fn now(&self) -> Duration {
        self.on.providers.time().timer()
    }

    /// What the controller may do now.
    fn step(&mut self) -> Step {
        let turn = self.holding.turn();
        let drawn = LeaderUuid(self.on.providers.random().random());
        let step = self.rules.next(turn, drawn);
        self.on.watch.step(step);
        step
    }

    /// Tells the rules how a call of the control journal ended.
    ///
    /// # Errors
    ///
    /// The answer is one that a correct journal never gives, or this version
    /// cannot read a record.
    async fn ended<T>(&mut self, result: &Result<T, Error>) -> Result<Answer, MachineError> {
        if let Err(Error::Fold(error)) = result {
            return Err((*error).into());
        }
        let Some(answer) = Answer::of(result) else {
            let error = result.as_ref().err();
            let what = format!("the control journal gives a wrong answer: {error:?}");
            return Err(MachineError::Broken(what));
        };
        self.rules.ended(answer, self.now());
        if answer == Answer::Refused {
            self.give_up();
            self.take_back().await?;
        }
        Ok(answer)
    }

    /// Another writer has the journal, which refuses every write of this one
    /// from now on. So when a whole read does not show the declared journal,
    /// nothing will ever book it.
    async fn take_back(&mut self) -> Result<(), MachineError> {
        let Some(mut declared) = self.declared.take() else {
            return Ok(());
        };
        let read = busy(self.on, self.server, self.member.sync()).await?;
        if let Err(Error::Fold(error)) = read {
            return Err(error.into());
        }
        // The read ends no wait after the refusal, and its silence counts.
        if let Some(answer @ (Answer::Done | Answer::Unknown)) = Answer::of(&read) {
            self.rules.ended(answer, self.now());
        }
        let mut bookings = self.member.state().into_iter().flat_map(Cell::bookings);
        if read.is_ok() && !bookings.any(|one| one.journal == declared.journal) {
            declared.sent = false;
        }
        Ok(())
    }

    /// This controller stops for now: the requests that wait go to the next
    /// one.
    fn give_up(&mut self) {
        self.balance = None;
        if let Some(asked) = self.asked.take() {
            asked.not_ready();
        }
        while let Ok(asked) = self.visited.try_recv() {
            asked.not_ready();
        }
    }

    /// The next request. `None` when none comes before the next look at the
    /// silent machines or the next try of a truncate, or when none waits while a
    /// journal misses a seat or a task must move.
    async fn request(&mut self) -> Result<Option<CameTo<'a, P, W>>, MachineError> {
        let now = self.now();
        // A machine can be silent since then.
        let look = now + self.on.settings.health;
        let at = self.compact_at.map_or(look, |at| at.min(look));
        let is_whole = self.missing().is_none() && self.move_of().is_none();
        let at = if is_whole { at } else { now };
        let next = self.server.next(self.on);
        let pause = self.on.providers.time().sleep(at.saturating_sub(now));
        futures::select_biased! {
            asked = self.visited.select_next_some() => Ok(Some(Came::Visited(asked))),
            request = pin!(next.fuse()) => {
                request.map(|request| Some(Came::Request(request))).ok_or_else(gone)
            }
            slept = pin!(pause.fuse()) => slept.map(|()| None).map_err(|_| gone()),
        }
    }

    /// Does one thing for the cell: the request that waits, a seat that a
    /// journal misses, the tasks that must move, a call that makes the control
    /// journal shorter, or the next request. After a seat or a move, a request goes
    /// first: a machine that comes back in a large cell, or that leaves it, does not
    /// stop the creations.
    async fn serve(&mut self) -> Result<(), MachineError> {
        if let Some(cell) = self.member.state() {
            self.checks.follow(cell);
        }
        if let Some(asked) = self.asked.take() {
            return self.takes(asked).await;
        }
        if !self.gave_a_seat && (self.seat().await? || self.moves().await?) {
            self.gave_a_seat = true;
            return Ok(());
        }
        if self.compact().await? {
            return Ok(());
        }
        // The next request has its turn now.
        self.gave_a_seat = false;
        let (caller, request) = match self.request().await? {
            Some(Came::Request(request)) => request,
            Some(Came::Visited(asked)) => return self.carry_out(asked).await,
            None => return Ok(()),
        };
        let asked = match request {
            CellControllerRequest::Create(asked) => Asked::journal(caller, asked),
            CellControllerRequest::CreateNamespace(asked) => Asked::namespace(caller, asked),
            CellControllerRequest::CreateTenant(asked) => Asked::tenant(caller, asked),
            CellControllerRequest::Register(asked) => Asked::machine(caller, asked),
            CellControllerRequest::Health(asked) => {
                // The wait for the request can outlast the turn, and then the
                // view is an old one.
                let reply = if self.holding.turn().held {
                    self.checks.reply()
                } else {
                    HealthReply::default()
                };
                caller.gets(asked.reply, &reply);
                None
            }
        };
        match asked {
            Some(asked) => self.takes(asked).await,
            None => Ok(()),
        }
    }

    /// Carries `asked` out, or first asks who is at the address of a registration.
    async fn takes(&mut self, asked: Asked<CallerOf<'a, P, W>>) -> Result<(), MachineError> {
        if let What::Machine { .. } = asked.what {
            // The wait for the request can outlast the turn, and then nobody asks the
            // address.
            if self.holding.turn().held {
                // The other end lives as long as the term.
                let _ = self.visit.unbounded_send(asked);
            } else {
                asked.not_ready();
            }
            return Ok(());
        }
        self.carry_out(asked).await
    }
}
