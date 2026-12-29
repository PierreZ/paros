//! The calls of `status`: they fill [`Facts`].
//!
//! ```text
//! who answers -> machines, plan, controller, tenants -> journals -> members -> positions
//! ```
//!
//! A status ends in [`LONGEST`], whatever the cell does: the steps share one time
//! limit (`Limits`). A call with no answer leaves its fact unknown.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::pin::{Pin, pin};
use std::time::Duration;

use futures::future::{Either, join, join_all, join3, join4, select};
use futures::stream::{self, FuturesUnordered, StreamExt};
use moonpool_core::LocalTimeProvider;
use moonpool_rpc::RpcProviders;
use paros_client::known::known;
use paros_client::load;
use paros_client::{
    Client, ClientError, Description, JournalHandle, MachineId, Named, NamespacePath, Owner,
    Patience, Seq, TenantName, UniverseId, Who,
};
use paros_control::cell::health::TaskHealth;
use paros_control::cell::{Decided, IndexRole, Report, Task};
use paros_journal::config::Role;
use paros_journal::handle::{CallError, Page};
use paros_protocol::{Health, HealthReply, MachinesRequest};

use crate::{JournalPath, Level, journals_of};

use super::{Asked, Controller, ControllerFact, Facts, JournalFact, MachineFact, NamespaceFact};

/// How long a machine is asked who it is, and the controller for the health. The
/// network can refuse a try with no fault of the machine: such a try is made again
/// in this time. A try with no answer at all takes the whole time. A machine that
/// got less time and gave no answer is not known to be down.
const ANSWER: Duration = Duration::from_secs(2);

/// How long the calls for the facts can take, all together, in `parosctl`.
/// Floor: above the usual wait for one answer.
pub const FACTS: Duration = Duration::from_secs(8);

/// The longest time of a [`gather()`] with [`FACTS`]: the addresses of the
/// caller, the facts, and the addresses that only the cell knows.
pub const LONGEST: Duration = FACTS.saturating_add(ANSWER.saturating_mul(2));

/// The time that a [`gather()`] with [`LONGEST`] leaves free at its end, for a timer that
/// wakes late and a clock that runs ahead. Floor: above the two together in moonpool,
/// 150 ms each.
const LATE: Duration = Duration::from_millis(300);

/// As [`LATE`], and between the calls for the facts and the last step. A timer later than
/// this takes time from the last step, and a silent machine is then not known to be down.
const GAP: Duration = Duration::from_millis(100);

/// The time limits of one [`gather()`].
#[derive(Clone, Copy)]
pub(crate) struct Limits {
    /// How long a machine is asked who it is, and the controller for the health.
    pub(crate) answer: Duration,
    /// How long the calls for the facts take, all together.
    facts: Duration,
}

impl Limits {
    /// The usual time for each step, and `facts` for the calls for the facts.
    fn usual(facts: Duration) -> Self {
        let answer = ANSWER;
        Self { answer, facts }
    }

    /// The limits of a gather for a caller with this patience.
    pub(crate) fn of(patience: Patience) -> Self {
        Self::within(patience.total.unwrap_or(LONGEST))
    }

    /// The limits of a gather that ends in `total`. With less time than [`LONGEST`],
    /// each step gets less, and what is not read is unknown.
    pub(crate) fn within(total: Duration) -> Self {
        let part = total.min(LONGEST) / 6;
        Self {
            answer: part,
            facts: part * 4,
        }
    }

    /// When the last step ends, at the latest. The first one began at `started`. A
    /// command with less time leaves less of it free.
    fn end(self, started: Duration) -> Duration {
        let end = (started + self.answer * 2).saturating_add(self.facts);
        end.saturating_sub(LATE.mul_f64(self.part()))
    }

    /// When the calls for the facts end, at the latest.
    fn end_of_facts(self, started: Duration) -> Duration {
        let gap = GAP.mul_f64(self.part());
        self.end(started).saturating_sub(self.answer + gap)
    }

    /// How long the last step can take when it begins at `now`: `answer`, or what is left.
    fn last(self, started: Duration, now: Duration) -> Duration {
        self.end(started).saturating_sub(now).min(self.answer)
    }

    /// The part of its usual time that a step has.
    fn part(self) -> f64 {
        self.answer.div_duration_f64(ANSWER)
    }

    /// Whether a step has less than its usual time.
    pub(crate) fn are_short(self) -> bool {
        self.answer < ANSWER
    }
}

/// The calls for the facts ask again soon. Their time limit is the one of [`Until`].
const TRY: Patience = Patience {
    pause: Duration::from_millis(100),
    ..Patience::DEFAULT
};

/// How long all nodes of a journal are asked for their leader, before they are asked
/// again: a call that follows a hint to a node that is gone stays there. Floor: above
/// the round trips to a node, and from there to the leader that it names.
const ROUND: Duration = Duration::from_secs(1);

/// How long a journal is asked, at the least, before its silence means that it does not
/// answer. Floor: above the time to elect a leader, plus one [`ROUND`] to find it.
const SILENT: Duration = Duration::from_secs(2);

/// How many calls run at the same time. A small limit costs time: the lists of many
/// tenants then run in rounds, and on a slow network no time is left for the reads. A call for
/// the members of a journal goes to each of its nodes.
const AT_ONCE: usize = 128;

/// A client whose calls all end at one time.
struct Until<P: RpcProviders> {
    client: Client<P>,
    end: Duration,
}

impl<P: RpcProviders> Until<P> {
    /// The answer of `call`, or `None` when the time is over.
    async fn get<T>(&self, call: impl Future<Output = T>) -> Option<T> {
        self.within(Duration::MAX, call).await
    }

    /// The time that is left.
    fn left(&self) -> Duration {
        let time = self.client.calls().providers().time();
        self.end.saturating_sub(time.timer())
    }

    /// As [`Self::get`], and the answer comes in `wait`.
    async fn within<T>(&self, wait: Duration, call: impl Future<Output = T>) -> Option<T> {
        let time = self.client.calls().providers().time();
        let left = self.left().min(wait);
        if left.is_zero() {
            return None;
        }
        time.timeout(left, call).await.ok()
    }
}

/// Asks the cell of `client` for everything that `status` prints. The calls
/// for the facts take no longer than `facts_for` together.
pub async fn gather<P: RpcProviders>(client: &Client<P>, facts_for: Duration) -> Facts {
    gather_about(client, Limits::usual(facts_for), None).await
}

/// What one `status` is about, when it is less than the whole cell.
#[derive(Clone, Copy)]
pub(crate) enum About<'a> {
    Tenant(&'a TenantName),
    Namespace(&'a NamespacePath),
    Journal(&'a JournalPath),
}

impl<'a> About<'a> {
    pub(crate) fn of(level: &'a Level) -> Option<Self> {
        match level {
            Level::Tenant { tenant } => Some(Self::Tenant(tenant)),
            Level::Namespace { namespace } => Some(Self::Namespace(namespace)),
            Level::Journal { journal } => Some(Self::Journal(journal)),
            Level::Universe | Level::Cell(_) | Level::Node { .. } => None,
        }
    }

    /// Whether it is about what paros keeps for itself.
    fn is_own(self) -> bool {
        let tenant = match self {
            Self::Tenant(tenant) => tenant,
            Self::Namespace(path) => &path.tenant,
            Self::Journal(path) => &path.of.tenant,
        };
        *tenant == TenantName::paros()
    }
}

/// As [`gather()`], for what `status` of `level` prints: it asks only for the journals
/// of the level.
pub async fn gather_level<P: RpcProviders>(
    client: &Client<P>,
    level: &Level,
    facts_for: Duration,
) -> Facts {
    gather_about(client, Limits::usual(facts_for), About::of(level)).await
}

/// As [`gather()`], and with `about` it asks for no other journal. A node that lost its
/// controller still knows where a journal is, and lists none. The journals of the cell
/// itself come with their own calls in both cases.
pub(crate) async fn gather_about<P: RpcProviders>(
    client: &Client<P>,
    limits: Limits,
    about: Option<About<'_>>,
) -> Facts {
    let time = client.calls().providers().time();
    let started = time.timer();
    let asks = client.calls().machines().iter().copied();
    let mut asked = if limits.are_short() {
        let ask = |at, within| async move { (at, answers_at(client, at, within).await) };
        until_one(time, asks, limits, ask).await
    } else {
        who(client, asks, limits.answer).await
    };
    let up: Vec<SocketAddr> = (asked.iter())
        .filter(|(_, asked)| !asked.is_silent())
        .map(|(socket, _)| *socket)
        .collect();
    let mut facts = Facts {
        cell: None,
        universe: None,
        asked: BTreeMap::new(),
        machines: None,
        controller: None,
        named: Controller::Unknown,
        heard: BTreeMap::new(),
        control: JournalFact::default(),
        election: JournalFact::default(),
        tenants: None,
        namespace: NamespaceFact::Unknown,
    };
    if !up.is_empty() {
        let slow = asked.iter().filter(|(_, asked)| **asked == Asked::Late);
        let slow: BTreeSet<SocketAddr> = slow.map(|(socket, _)| *socket).collect();
        let near = Until {
            end: (time.timer().saturating_add(limits.facts)).min(limits.end_of_facts(started)),
            client: client.reaching(up, TRY),
        };
        let (machines, (controller, named), (universe, journals), (tenants, namespace)) =
            Box::pin(join4(
                machines(&near),
                controller(&near, limits.answer, !slow.is_empty()),
                async {
                    match about {
                        Some(about) if !about.is_own() => Default::default(),
                        _ => of_the_cell(&near).await,
                    }
                },
                async {
                    match about {
                        Some(About::Namespace(path)) => of_namespace(&near, path).await,
                        Some(about) if about.is_own() => Default::default(),
                        Some(About::Journal(path)) => {
                            (of_one(&near, path).await, NamespaceFact::Unknown)
                        }
                        Some(About::Tenant(tenant)) => {
                            let tenants = vec![tenant.clone()];
                            (
                                Some(tenants_of(&near, tenants).await),
                                NamespaceFact::Unknown,
                            )
                        }
                        None => (tenants(&near).await, NamespaceFact::Unknown),
                    }
                },
            ))
            .await;
        (facts.machines, facts.controller, facts.tenants) = (machines, controller, tenants);
        facts.named = named;
        facts.namespace = namespace;
        facts.universe = universe;
        [facts.control, facts.election] = journals;
        let of_one = matches!(about, Some(About::Journal(_)));
        let now = time.timer();
        let wait = limits.last(started, now);
        let last = Until {
            end: now + wait,
            client: client.reaching(Vec::new(), TRY),
        };
        asked.extend(ask_the_rest(&last, wait, &mut facts, &asked, slow, of_one).await);
    }
    // The person can name the cell, and a node with no plan answers too, so the id is a
    // fact only when a node said it. With no answer at all, it is the cell that the
    // person asked for.
    let is_silent = asked.values().all(|asked| asked.is_silent());
    let is_fact = is_silent || client.calls().found_the_cell();
    facts.cell = client.calls().cell().filter(|_| is_fact);
    facts.asked = asked;
    facts
}

/// The last step: what answers at the addresses that only the cell knows, and at the
/// `slow` ones, which have a second chance. In `facts` it fills in the machines that
/// the controller does not hear, and with `of_one` what the controllers of its
/// journals decided and what its replicas hold. `asked` is what answered before.
async fn ask_the_rest<P: RpcProviders>(
    last: &Until<P>,
    wait: Duration,
    facts: &mut Facts,
    asked: &BTreeMap<SocketAddr, Asked>,
    slow: BTreeSet<SocketAddr>,
    of_one: bool,
) -> BTreeMap<SocketAddr, Asked> {
    let machines = facts.machines.iter().flatten();
    let more: BTreeSet<SocketAddr> = machines.map(|(_, machine)| machine.socket).collect();
    let more = more.into_iter().filter(|at| !asked.contains_key(at));
    let more = more.chain(slow);
    // One that is gone gave no answer before, and it costs no second wait.
    let can_answer = |id: &MachineId, at: &SocketAddr| match asked.get(at) {
        Some(Asked::Is(other)) => other == id,
        Some(Asked::Late | Asked::Answers) | None => true,
        Some(Asked::Silent | Asked::OtherCell(_)) => false,
    };
    let silent = facts.controller.iter().flat_map(|one| &one.health);
    let silent = silent.filter(|(_, health)| **health == Health::Silent);
    let silent = silent.filter_map(|(id, _)| {
        let at = facts.machines.as_ref()?.get(id)?.socket;
        can_answer(id, &at).then_some((*id, at))
    });
    // The tasks of a journal say themselves what they decided or hold: the journal that
    // waits can be one that the controller of the cell needs.
    let mut deciding = BTreeMap::new();
    if of_one {
        let journals = facts.named().into_iter();
        for (_, fact) in journals {
            deciding.extend(controllers_of(fact));
            deciding.extend(replicas_of(fact).map(|(_, id, at)| (id, at)));
        }
        deciding.retain(|id, at| can_answer(id, at));
    }
    let (more, heard, reports) = join3(
        who(&last.client, more, wait),
        heard(last, silent),
        reports(last, deciding.into_iter()),
    )
    .await;
    facts.heard = heard;
    let tenants = facts.tenants.iter_mut().flat_map(BTreeMap::values_mut);
    let journals = tenants.flatten().flat_map(BTreeMap::values_mut);
    for fact in journals.chain([&mut facts.control, &mut facts.election]) {
        fact.decided = decided_in(fact, &reports);
        fact.copied = copied_in(fact, &reports);
    }
    more
}

/// Runs `each`, [`AT_ONCE`] at a time.
fn every<F: Future>(each: impl Iterator<Item = F>) -> impl Future<Output = Vec<F::Output>> {
    // A list holds no closure of the caller, so the future is `Send` when
    // each one of `each` is.
    let each: Vec<F> = each.collect();
    stream::iter(each).buffered(AT_ONCE).collect()
}

/// What `ask` hears from each address of `sockets` in short `limits`.
///
/// Nothing is known without one node. So the calls go on after
/// `limits.answer`, until the first machine of the cell answers or each one had
/// [`ANSWER`], when the command has that time.
async fn until_one<F: Future<Output = (SocketAddr, Asked)>>(
    time: &impl LocalTimeProvider,
    sockets: impl Iterator<Item = SocketAddr>,
    limits: Limits,
    mut ask: impl FnMut(SocketAddr, Duration) -> F,
) -> BTreeMap<SocketAddr, Asked> {
    let whole = ANSWER.min(limits.answer + limits.facts);
    let mut asked: BTreeMap<_, _> = sockets.map(|socket| (socket, Asked::Late)).collect();
    let mut asks: FuturesUnordered<_> = asked.keys().map(|at| ask(*at, whole)).collect();
    let all = async { while hear(&mut asks, &mut asked).await.is_some() {} };
    let _ = time.timeout(limits.answer, all).await;
    if asked.values().any(|asked| !asked.is_silent()) {
        return asked;
    }
    // A try that the network lost takes the whole time, so a second one runs beside it.
    let late = asked.iter().filter(|(_, asked)| **asked == Asked::Late);
    late.for_each(|(at, _)| asks.push(ask(*at, whole.saturating_sub(limits.answer))));
    while hear(&mut asks, &mut asked)
        .await
        .is_some_and(Asked::is_silent)
    {}
    asked
}

/// Writes the next answer of `asks` in `asked`. A try that ends with none does not
/// replace what another one said.
async fn hear(
    asks: &mut FuturesUnordered<impl Future<Output = (SocketAddr, Asked)>>,
    asked: &mut BTreeMap<SocketAddr, Asked>,
) -> Option<Asked> {
    let (socket, said) = asks.next().await?;
    if !matches!(said, Asked::Silent | Asked::Late) || asked.get(&socket) == Some(&Asked::Late) {
        asked.insert(socket, said);
    }
    Some(said)
}

/// What answers at `socket` in `within`.
async fn answers_at<P: RpcProviders>(
    client: &Client<P>,
    socket: SocketAddr,
    within: Duration,
) -> Asked {
    match client.calls().who(socket, within).await {
        Who::Silent if within < ANSWER => Asked::Late,
        Who::Silent => Asked::Silent,
        Who::Answers => Asked::Answers,
        Who::Machine(id) => Asked::Is(id),
        Who::OtherCell(cell) => Asked::OtherCell(cell),
    }
}

/// What answers at each address of `sockets`. It takes no longer than the wait
/// for one machine that is silent.
async fn who<P: RpcProviders>(
    client: &Client<P>,
    sockets: impl Iterator<Item = SocketAddr>,
    within: Duration,
) -> BTreeMap<SocketAddr, Asked> {
    let one = |socket| async move { (socket, answers_at(client, socket, within).await) };
    // All at the same time: the limit of one address is the one of them all.
    let asked: Vec<_> = sockets.map(one).collect();
    join_all(asked).await.into_iter().collect()
}

async fn machines<P: RpcProviders>(near: &Until<P>) -> Option<BTreeMap<MachineId, MachineFact>> {
    let calls = near.client.calls();
    let request = MachinesRequest::default();
    let asked = calls.catalog(|at| at.machines(), &request);
    let reply = near.get(asked).await?;
    let fact = |one: paros_protocol::MachineOf| {
        let fact = MachineFact {
            socket: one.socket.parse().ok()?,
            in_service: one.in_service,
        };
        Some((MachineId(one.machine), fact))
    };
    reply.ok()?.machines.into_iter().map(fact).collect()
}

/// The controllers of the journal of `fact`: their machines, and where these are.
fn controllers_of(fact: &JournalFact) -> impl Iterator<Item = (MachineId, SocketAddr)> + '_ {
    let descriptions = fact.description.iter();
    descriptions.flat_map(|description| {
        let on = description.booking().controllers.values();
        on.map(|on| (*on, description.machines()[on]))
    })
}

/// Each replica of the journal of `fact`: its task, its machine, and where that is.
fn replicas_of(fact: &JournalFact) -> impl Iterator<Item = (Task, MachineId, SocketAddr)> + '_ {
    let descriptions = fact.description.iter();
    descriptions.flat_map(|description| {
        let booking = description.booking();
        let holders = booking.holders();
        let replicas = holders.filter(|(seat, ..)| seat.role == IndexRole::Replica);
        replicas.map(|(seat, on, _)| {
            let task = Task {
                tenant: booking.tenant,
                journal: booking.journal,
                role: seat.task(),
            };
            (task, on, description.machines()[&on])
        })
    })
}

/// What the replicas of the journal of `fact` hold, by the `reports` of their machines.
fn copied_in(fact: &JournalFact, reports: &BTreeMap<MachineId, Report>) -> BTreeMap<u32, u64> {
    let holds = |(index, (task, on, _)): (u32, (Task, MachineId, SocketAddr))| {
        let slot = reports.get(&on)?.holds.get(&task.name())?;
        Some((index, slot.0))
    };
    (0..).zip(replicas_of(fact)).filter_map(holds).collect()
}

/// What the controllers of the journal of `fact` decided, by the `reports` of their
/// machines.
fn decided_in(
    fact: &JournalFact,
    reports: &BTreeMap<MachineId, Report>,
) -> BTreeMap<MachineId, Decided> {
    let bookings = fact.description.iter().map(Description::booking);
    let decided = bookings.flat_map(|booking| {
        let controllers = booking.controllers.iter();
        controllers.filter_map(|(id, on)| {
            let task = Task {
                tenant: booking.tenant,
                journal: booking.journal,
                role: Role::Controller(*id),
            };
            let decided = reports.get(on)?.decided.get(&task.name())?;
            Some((*on, decided.clone()))
        })
    });
    decided.collect()
}

/// The machines of `silent` that still answer, each with its tasks whose store is gone.
/// The controller called them silent, so only an answer that comes after that counts.
async fn heard<P: RpcProviders>(
    until: &Until<P>,
    silent: impl Iterator<Item = (MachineId, SocketAddr)>,
) -> BTreeMap<MachineId, BTreeSet<String>> {
    let said = reports(until, silent).await.into_iter();
    said.map(|(id, report)| {
        let lost = report.tasks.into_iter();
        let lost = lost.filter(|(_, health)| *health == TaskHealth::Lost);
        (id, lost.map(|(name, _)| name).collect())
    })
    .collect()
}

/// What each of `machines` says about itself. One that gives no answer until the end of
/// `until`, or whose address another machine has, is not there.
async fn reports<P: RpcProviders>(
    until: &Until<P>,
    machines: impl Iterator<Item = (MachineId, SocketAddr)>,
) -> BTreeMap<MachineId, Report> {
    let calls = until.client.calls();
    let time = calls.providers().time();
    let ask = |(id, at)| {
        until.get(async move {
            // The network can refuse a try with no fault of the machine.
            loop {
                if let Some(report) = calls.report(at).await {
                    return (id, report);
                }
                let _ = time.sleep(TRY.pause).await;
            }
        })
    };
    let said = join_all(machines.map(ask)).await.into_iter().flatten();
    said.filter(|(id, report)| report.machine == *id).collect()
}

/// The controller that a machine names, when it answers as the controller.
/// Else what the machines say of it. `late` says that a machine had a short time and
/// gave no answer: it is not asked, and it can know the controller.
async fn controller<P: RpcProviders>(
    near: &Until<P>,
    within: Duration,
    late: bool,
) -> (Option<ControllerFact>, Controller) {
    let calls = near.client.calls();
    let asks = calls.machines().iter();
    let within = within.min(near.left());
    let mut said = join_all(asks.map(|machine| calls.health(*machine, within))).await;
    said.extend(late.then_some(Named::Unknown));
    let (named, reply) = named(said, within < ANSWER);
    let (Controller::At(socket), Some(reply)) = (named, reply) else {
        return (None, named);
    };
    let tasks = reply.machines.iter().flat_map(|one| &one.tasks);
    let lost = tasks.filter(|task| task.lost);
    let lost = lost.map(|task| task.name.clone()).collect();
    let load = reply.machines.iter().filter_map(|one| {
        let wire = one.load.as_ref()?;
        let load = load::from_wire(Some(wire));
        Some((MachineId(one.machine), load))
    });
    let load = load.collect();
    let health = reply.machines.into_iter().map(|one| {
        let health = Health::try_from(one.health).unwrap_or(Health::Unknown);
        (MachineId(one.machine), health)
    });
    let controller = ControllerFact {
        socket,
        health: health.collect(),
        lost,
        load,
    };
    (Some(controller), named)
}

/// The controller that the machines name in `said`, and its answer. After a `short`
/// time, a machine or a controller that gave no answer can be only slow. Then no
/// controller is known, whatever the other machines say.
fn named(said: Vec<Named>, short: bool) -> (Controller, Option<HealthReply>) {
    let mut named = Controller::Unknown;
    let mut late = false;
    let mut answer = None;
    for said in said {
        match said {
            Named::Silent(_) | Named::Unknown if short => late = true,
            Named::Silent(at) => named = Controller::Silent(at),
            Named::None if named == Controller::Unknown => named = Controller::None,
            Named::None | Named::Unknown => {}
            Named::At(at, reply) => answer = Some((at, reply)),
        }
    }
    match answer {
        Some((at, reply)) => (Controller::At(at), Some(reply)),
        None if late => (Controller::Unknown, None),
        None => (named, None),
    }
}

/// The universe of the cell, the control journal and the one of the election.
async fn of_the_cell<P: RpcProviders>(near: &Until<P>) -> (Option<UniverseId>, [JournalFact; 2]) {
    // The plan names the first tasks only.
    let Some(Ok(known)) = near.get(known(near.client.calls())).await else {
        return Default::default();
    };
    let universe = Some(known.plan.universe());
    let [control, election] = known.journals;
    let (control, election) = join(journal(near, control), journal(near, election)).await;
    (universe, [control, election])
}

type Tenants = BTreeMap<TenantName, Option<BTreeMap<JournalPath, JournalFact>>>;

/// The tenant of `path` with this journal only, or without it when the cell has no
/// such journal.
async fn of_one<P: RpcProviders>(near: &Until<P>, path: &JournalPath) -> Option<Tenants> {
    let of = near.client.namespace(path.of.clone());
    let journals = match near.get(of.describe(&path.journal)).await? {
        Ok(description) => {
            let fact = journal(near, description).await;
            BTreeMap::from([(path.clone(), fact)])
        }
        Err(ClientError::NotFound | ClientError::UnknownNamespace) => BTreeMap::new(),
        Err(ClientError::UnknownTenant) => return Some(Tenants::new()),
        Err(_) => return None,
    };
    Some(Tenants::from([(path.of.tenant.clone(), Some(journals))]))
}

async fn tenants<P: RpcProviders>(near: &Until<P>) -> Option<Tenants> {
    let tenants = near
        .get(near.client.tenants())
        .await?
        .ok()?
        .into_iter()
        .filter(|one| one.owner == Owner::Person)
        .map(|one| one.name);
    Some(tenants_of(near, tenants.collect()).await)
}

/// The journals of `tenants`. One that the cell does not have is not in the answer.
async fn tenants_of<P: RpcProviders>(near: &Until<P>, tenants: Vec<TenantName>) -> Tenants {
    let lists = every(tenants.into_iter().map(|name| async move {
        match near.get(journals_of(&near.client, &name)).await {
            Some(Ok(journals)) => Some((name, Some(journals))),
            Some(Err(ClientError::UnknownTenant)) => None,
            Some(Err(_)) | None => Some((name, None)),
        }
    }));
    let lists: Vec<_> = lists.await.into_iter().flatten().collect();
    read(near, &lists).await
}

/// The namespace `path`, and its tenant with the journals of this namespace only. The
/// journals of paros come with [`of_the_cell`].
async fn of_namespace<P: RpcProviders>(
    near: &Until<P>,
    path: &NamespacePath,
) -> (Option<Tenants>, NamespaceFact) {
    let pinned = match near.get(near.client.namespaces(&path.tenant)).await {
        Some(Ok(all)) => match all.iter().find(|one| one.name == path.namespace) {
            Some(one) => one.pinned,
            None => return (None, NamespaceFact::Missing),
        },
        Some(Err(ClientError::UnknownTenant)) => return (None, NamespaceFact::NoTenant),
        Some(Err(_)) | None => return (None, NamespaceFact::Unknown),
    };
    let there = NamespaceFact::There { pinned };
    if About::Namespace(path).is_own() {
        return (None, there);
    }
    let of = near.client.namespace(path.clone());
    let journals = near.get(of.list()).await.and_then(Result::ok);
    let journals = journals.map(|all| {
        let named = all.into_iter().map(|(journal, _)| JournalPath {
            of: path.clone(),
            journal,
        });
        named.collect()
    });
    let list = (path.tenant.clone(), journals);
    (Some(read(near, &[list]).await), there)
}

/// The facts of the journals in `lists`: of each tenant, the ones that a node gave.
async fn read<P: RpcProviders>(
    near: &Until<P>,
    lists: &[(TenantName, Option<Vec<JournalPath>>)],
) -> Tenants {
    // One list for all the tenants, so that the limit is for all the calls.
    let named = lists
        .iter()
        .flat_map(|(_, journals)| journals.iter().flatten());
    let facts = every(named.map(|path| async move {
        let of = near.client.namespace(path.of.clone());
        let (fact, open) = match near.get(of.describe(&path.journal)).await {
            Some(Ok(description)) => members(near, description).await,
            Some(Err(_)) | None => Default::default(),
        };
        (path, fact, open)
    }));
    // The positions come last: a journal that answers no read takes no time from the
    // state of the others.
    let facts = facts.await.into_iter();
    let facts = every(facts.map(|(path, mut fact, open)| async move {
        see(near, &mut fact, open).await;
        (path, fact)
    }));
    let facts = facts.await;
    let mut all: Tenants = (lists.iter())
        .map(|(tenant, journals)| (tenant.clone(), journals.as_ref().map(|_| BTreeMap::new())))
        .collect();
    for (path, fact) in facts {
        if let Some(Some(journals)) = all.get_mut(&path.of.tenant) {
            journals.insert(path.clone(), fact);
        }
    }
    all
}

/// A handle on a journal, and its runtime, which takes the answers.
type Open<P, R> = (JournalHandle<P>, Pin<Box<R>>);

/// The journal of `description`, with the members and the positions that it
/// answers.
async fn journal<P: RpcProviders>(near: &Until<P>, description: Description) -> JournalFact {
    let (mut fact, open) = members(near, description).await;
    see(near, &mut fact, open).await;
    fact
}

/// The first answer of `ask` in half of the time that is `left`: the other half stays
/// for the reads. `ask` runs again every [`ROUND`], so it finds a leader elected since.
/// Without an answer, it says whether that was long enough to mean something
/// ([`SILENT`]).
async fn in_rounds<T, E, F: Future<Output = Result<T, E>>>(
    time: &impl LocalTimeProvider,
    left: Duration,
    ask: impl Fn() -> F,
) -> (Option<T>, bool) {
    let whole = left / 2;
    let mut left = whole;
    while !left.is_zero() {
        let wait = ROUND.min(left);
        if let Ok(Ok(answer)) = time.timeout(wait, ask()).await {
            return (Some(answer), false);
        }
        left -= wait;
    }
    (None, whole >= SILENT)
}

/// The journal of `description`, with the members that it answers, and the
/// handle that heard them.
async fn members<P: RpcProviders>(
    near: &Until<P>,
    description: Description,
) -> (JournalFact, Option<Open<P, impl Future>>) {
    let mut fact = JournalFact::default();
    let mut config = description.config();
    // The limit is the one of `near`.
    config.tunables.call_timeout = FACTS;
    let mut open = None;
    if let Ok((handle, receiver)) = near.client.handle(config) {
        let mut runtime = Box::pin(receiver.run());
        let asks = async {
            let time = near.client.calls().providers().time();
            (fact.members, fact.silent) =
                in_rounds(time, near.left(), || handle.members_from_any()).await;
        };
        // A runtime of the tool that failed says nothing of the journal.
        let runs = matches!(select(pin!(asks), &mut runtime).await, Either::Left(_));
        open = (runs && fact.members.is_some()).then_some((handle, runtime));
    }
    fact.description = Some(description);
    (fact, open)
}

/// Fills in the positions of the journal `fact` and whether it is claimed, as the
/// handle of its members reads them. It is one read, as long as the time of `near`:
/// a read asks each node in turn, and a new one asks the same silent nodes again.
async fn see<P: RpcProviders>(
    near: &Until<P>,
    fact: &mut JournalFact,
    open: Option<Open<P, impl Future>>,
) {
    let Some((handle, runtime)) = open else {
        return;
    };
    let asks = async {
        match near.get(handle.read(Seq(0), 1)).await? {
            Ok(Page { view, .. }) | Err(CallError::Truncated(view)) => Some(view),
            Err(_) => None,
        }
    };
    if let Either::Left((Some(view), _)) = select(pin!(asks), runtime).await {
        fact.records = Some((view.first_seq.0, view.next_seq.0));
        fact.claimed = Some(view.leader.is_some());
    }
}

#[cfg(test)]
mod tests;
