//! The calls of `status`: they fill [`Facts`].
//!
//! ```text
//! machines, plan, controller, tenants -> journals -> members -> positions
//!        \\
//!         who answers at each address
//! ```
//!
//! A status has one time limit, [`LONGEST`], and prints what it has then. No call has
//! a limit of its own: it ends with an answer, or when the failure detector of the
//! transport says that the machine is dead. A machine with neither gave **no answer yet**, and
//! its facts are unknown.
//!
//! The two halves run at the same time. The first one says which machines there are, and the
//! second one asks each of them. A machine that the controller calls silent is asked one more
//! time then, because it can be back, or in reach of the tool only. One failed connection is
//! enough there: the controller and the tool agree.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::pin::{Pin, pin};
use std::time::Duration;

use futures::channel::mpsc::{UnboundedReceiver, UnboundedSender, unbounded};
use futures::future::{Either, join, join4, pending, select};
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

/// The longest time of a `status`. A machine whose address refuses the connection is known
/// to be dead after about 4 s, and one that gives no sign at all after 7 to 14 s: the
/// status then prints what it has. Floor: above the first, and two times `SILENT`.
pub const LONGEST: Duration = Duration::from_secs(10);

/// The part of its time that a [`gather()`] leaves free at its end, for a timer that
/// wakes late and a clock that runs ahead. Floor: above the two together in moonpool, 150 ms
/// each, for [`LONGEST`].
const LATE: f64 = 0.03;

/// The time of a gather for a caller with this patience.
pub(crate) fn time_for(patience: Patience) -> Duration {
    patience.total.unwrap_or(LONGEST).min(LONGEST)
}

/// The part of the time of a `status` that the search for the cell of a namespace gets at
/// the most: one in this many. The status itself says which node is silent.
pub(crate) const MAP_PART: u32 = 4;

/// The calls for the facts ask again soon. Their time limit is the one of [`Until`].
const TRY: Patience = Patience {
    pause: Duration::from_millis(100),
    ..Patience::DEFAULT
};

/// How often all nodes of a journal are asked for their leader: a call that follows a
/// hint to a node that is gone stays there. The older calls go on, so a slow answer counts
/// too.
const ROUND: Duration = Duration::from_secs(1);

/// How long a journal is asked, at the least, before its silence means that it does not
/// answer. It ends no call. Floor: above the time to elect a leader, plus one
/// [`ROUND`] to find it.
const SILENT: Duration = Duration::from_secs(2);

/// How many calls run at the same time. A small limit costs time: the lists of many
/// tenants then run in rounds, and on a slow network no time is left for the reads. A call for
/// the members of a journal goes to each of its nodes.
const AT_ONCE: usize = 128;

/// A client whose calls all end at one time.
struct Until<P: RpcProviders> {
    client: Client<P>,
    end: Duration,
    /// Takes each machine that the facts name.
    found: UnboundedSender<SocketAddr>,
}

impl<P: RpcProviders> Until<P> {
    /// The answer of `call`, or `None` when the time is over.
    async fn get<T>(&self, call: impl Future<Output = T>) -> Option<T> {
        let left = self.left();
        if left.is_zero() {
            return None;
        }
        let time = self.client.calls().providers().time();
        time.timeout(left, call).await.ok()
    }

    /// The facts name these machines.
    fn finds(&self, sockets: impl IntoIterator<Item = SocketAddr>) {
        for socket in sockets {
            // Nobody listens once the status is over.
            let _ = self.found.unbounded_send(socket);
        }
    }

    /// The time that is left.
    fn left(&self) -> Duration {
        let time = self.client.calls().providers().time();
        self.end.saturating_sub(time.timer())
    }
}

/// Asks the cell of `client` for everything that `status` prints, in the time `within`:
/// [`LONGEST`] for a person.
pub async fn gather<P: RpcProviders>(client: &Client<P>, within: Duration) -> Facts {
    let facts = gather_about(client, within, None).await;
    Facts {
        is_short: within < LONGEST,
        ..facts
    }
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
    within: Duration,
) -> Facts {
    let facts = gather_about(client, within, About::of(level)).await;
    Facts {
        is_short: within < LONGEST,
        ..facts
    }
}

/// As [`gather()`], and with `about` it asks for no other journal. A node that lost its
/// controller still knows where a journal is, and lists none. The journals of the cell
/// itself come with their own calls in both cases. The caller says if the time was short
/// ([`Facts::is_short`]).
pub(crate) async fn gather_about<P: RpcProviders>(
    client: &Client<P>,
    within: Duration,
    about: Option<About<'_>>,
) -> Facts {
    let time = client.calls().providers().time();
    let (found, mut machines) = unbounded();
    let named = client.calls().machines();
    let near = Until {
        end: time.timer().saturating_add(within.mul_f64(1.0 - LATE)),
        client: client.reaching(named.to_vec(), TRY),
        found,
    };
    let mut asks = Asks::new(|at| who(&near.client, at), named.iter().copied());
    let mut facts = pin!(facts_about(&near, about));
    let mut facts = loop {
        let ended = match select(facts.as_mut(), pin!(asks.next(&mut machines))).await {
            Either::Left((facts, _)) => Some(facts),
            Either::Right(_) => None,
        };
        // With nobody there, nobody gives a fact.
        let is_over = asks.are_all_gone(named).then(Facts::default);
        if let Some(facts) = ended.or(is_over) {
            break facts;
        }
    };
    asks.check(facts.silent());
    let mut has_time = true;
    while has_time && !asks.waits.is_empty() {
        has_time = near.get(asks.next(&mut machines)).await.is_some();
    }
    let Asks { asked, reports, .. } = asks;
    facts.hear(&reports, matches!(about, Some(About::Journal(_))));
    // The person can name the cell, and a node with no plan answers too, so the id is a
    // fact only when a node said it. With no answer at all, it is the cell that the
    // person asked for.
    let is_silent = asked.values().all(|asked| asked.is_silent());
    let is_fact = is_silent || client.calls().found_the_cell();
    facts.cell = client.calls().cell().filter(|_| is_fact);
    facts.asked = asked;
    facts
}

/// What the cell knows of itself, of its journals, and of its controller.
async fn facts_about<P: RpcProviders>(near: &Until<P>, about: Option<About<'_>>) -> Facts {
    let (machines, (controller, named), (universe, journals), (tenants, namespace)) =
        Box::pin(join4(
            machines(near),
            controller(near),
            async {
                match about {
                    Some(about) if !about.is_own() => Default::default(),
                    _ => of_the_cell(near).await,
                }
            },
            async {
                match about {
                    Some(About::Namespace(path)) => of_namespace(near, path).await,
                    Some(about) if about.is_own() => Default::default(),
                    Some(About::Journal(path)) => {
                        (of_one(near, path).await, NamespaceFact::Unknown)
                    }
                    Some(About::Tenant(tenant)) => {
                        let tenants = vec![tenant.clone()];
                        (
                            Some(tenants_of(near, tenants).await),
                            NamespaceFact::Unknown,
                        )
                    }
                    None => (tenants(near).await, NamespaceFact::Unknown),
                }
            },
        ))
        .await;
    let [control, election] = journals;
    Facts {
        universe,
        machines,
        controller,
        named,
        control,
        election,
        tenants,
        namespace,
        ..Facts::default()
    }
}

impl Facts {
    /// The addresses of the machines that the controller calls silent.
    fn silent(&self) -> BTreeSet<SocketAddr> {
        let health = self.controller.iter().flat_map(|one| &one.health);
        let silent = health.filter(|(_, health)| **health == Health::Silent);
        let silent = silent.filter_map(|(id, _)| self.machines.as_ref()?.get(id));
        silent.map(|machine| machine.socket).collect()
    }

    /// Takes the `reports` of the machines: the ones that the controller does not hear,
    /// and with `of_one`, for the status of one journal, what its tasks decided or hold. A
    /// journal that waits can be one that the controller of the cell needs, so its tasks
    /// say it themselves.
    fn hear(&mut self, reports: &BTreeMap<MachineId, Report>, of_one: bool) {
        let health = self.controller.iter().flat_map(|one| &one.health);
        let silent = health.filter(|(_, health)| **health == Health::Silent);
        let heard = silent.filter_map(|(id, _)| {
            let lost = reports.get(id)?.tasks.iter();
            let lost = lost.filter(|(_, health)| **health == TaskHealth::Lost);
            Some((*id, lost.map(|(name, _)| name.clone()).collect()))
        });
        self.heard = heard.collect();
        if !of_one {
            return;
        }
        let tenants = self.tenants.iter_mut().flat_map(BTreeMap::values_mut);
        let journals = tenants.flatten().flat_map(BTreeMap::values_mut);
        for fact in journals.chain([&mut self.control, &mut self.election]) {
            fact.decided = decided_in(fact, reports);
            fact.copied = copied_in(fact, reports);
        }
    }
}

/// What answers at each address, asked at the same time, with one question for each.
struct Asks<A, F> {
    ask: A,
    open: FuturesUnordered<F>,
    /// The addresses that gave no answer yet.
    waits: BTreeSet<SocketAddr>,
    asked: BTreeMap<SocketAddr, Asked>,
    /// What the machines that answered say about themselves.
    reports: BTreeMap<MachineId, Report>,
    /// The addresses of the machines that the controller calls silent. One failed
    /// connection is an answer there.
    checked: BTreeSet<SocketAddr>,
}

impl<A: Fn(SocketAddr) -> F, F: Future<Output = (SocketAddr, Who)>> Asks<A, F> {
    /// Asks each address of `sockets`.
    fn new(ask: A, sockets: impl Iterator<Item = SocketAddr>) -> Self {
        let mut asks = Self {
            ask,
            open: FuturesUnordered::new(),
            waits: BTreeSet::new(),
            asked: BTreeMap::new(),
            reports: BTreeMap::new(),
            checked: BTreeSet::new(),
        };
        sockets.for_each(|at| asks.asks(at));
        asks
    }

    /// Asks `at`, when it was not asked before.
    fn asks(&mut self, at: SocketAddr) {
        if self.asked.contains_key(&at) {
            return;
        }
        self.asked.insert(at, Asked::Late);
        self.waits.insert(at);
        self.open.push((self.ask)(at));
    }

    /// The controller calls the machines at `silent` silent. The ones that answered before
    /// are asked one more time: such an answer can be older than the crash. It counts until
    /// the new question ends.
    fn check(&mut self, silent: BTreeSet<SocketAddr>) {
        for at in &silent {
            if let Some(Asked::Is(_)) = self.asked.get(at) {
                self.waits.insert(*at);
                self.open.push((self.ask)(*at));
            }
            self.asks(*at);
        }
        self.checked = silent;
    }

    /// Takes the next answer, or the next machine of `found`.
    async fn next(&mut self, found: &mut UnboundedReceiver<SocketAddr>) {
        let ended = async {
            match self.open.next().await {
                Some(ended) => ended,
                None => pending().await,
            }
        };
        let next = match select(pin!(found.next()), pin!(ended)).await {
            Either::Left((Some(at), _)) => Err(at),
            Either::Left((None, ended)) => Ok(ended.await),
            Either::Right((ended, _)) => Ok(ended),
        };
        let (at, who) = match next {
            Ok(ended) => ended,
            Err(at) => return self.asks(at),
        };
        let asked = match who {
            // It can get its cell now, so its question goes on. Nobody waits for that.
            Who::Answers => {
                self.waits.remove(&at);
                self.asked.insert(at, Asked::Answers);
                self.open.push((self.ask)(at));
                return;
            }
            Who::Silent if !self.checked.contains(&at) => {
                self.open.push((self.ask)(at));
                return;
            }
            Who::Silent | Who::Dead => Asked::Silent,
            Who::OtherCell(cell) => Asked::OtherCell(cell),
            Who::Machine(report) => {
                let id = report.machine;
                self.reports.insert(id, *report);
                Asked::Is(id)
            }
        };
        self.waits.remove(&at);
        if let Some(Asked::Is(id)) = self.asked.insert(at, asked)
            && asked != Asked::Is(id)
        {
            self.reports.remove(&id);
        }
    }

    /// Whether no machine of the cell is at any address of `sockets`.
    fn are_all_gone(&self, sockets: &[SocketAddr]) -> bool {
        let is_gone = |at| {
            matches!(
                self.asked.get(at),
                Some(Asked::Silent | Asked::OtherCell(_))
            )
        };
        sockets.iter().all(is_gone)
    }
}

/// Runs `each`, [`AT_ONCE`] at a time.
fn every<F: Future>(each: impl Iterator<Item = F>) -> impl Future<Output = Vec<F::Output>> {
    // A list holds no closure of the caller, so the future is `Send` when
    // each one of `each` is.
    let each: Vec<F> = each.collect();
    stream::iter(each).buffered(AT_ONCE).collect()
}

/// What answers at `at`, asked one time. A question with no answer pauses before it ends, so
/// the next one is not at once.
async fn who<P: RpcProviders>(client: &Client<P>, at: SocketAddr) -> (SocketAddr, Who) {
    let calls = client.calls();
    let who = calls.who(at).await;
    if matches!(who, Who::Silent | Who::Answers)
        && calls.providers().time().sleep(TRY.pause).await.is_err()
    {
        // The program ends.
        return pending().await;
    }
    (at, who)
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
    let machines = reply.ok()?.machines.into_iter().map(fact);
    let machines: BTreeMap<MachineId, MachineFact> = machines.collect::<Option<_>>()?;
    near.finds(machines.values().map(|machine| machine.socket));
    Some(machines)
}

/// Each replica of the journal of `fact`: its task and its machine.
fn replicas_of(fact: &JournalFact) -> impl Iterator<Item = (Task, MachineId)> + '_ {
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
            (task, on)
        })
    })
}

/// What the replicas of the journal of `fact` hold, by the `reports` of their machines.
fn copied_in(fact: &JournalFact, reports: &BTreeMap<MachineId, Report>) -> BTreeMap<u32, u64> {
    let holds = |(index, (task, on)): (u32, (Task, MachineId))| {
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

/// The controller that a machine names, when it answers as the controller.
/// Else what the machines say of it. The first answer of a controller ends the questions.
async fn controller<P: RpcProviders>(near: &Until<P>) -> (Option<ControllerFact>, Controller) {
    let calls = near.client.calls();
    let time = calls.providers().time();
    let ask = |at| {
        near.get(async move {
            loop {
                let said = calls.health(at).await;
                if said != Named::Unknown || time.sleep(TRY.pause).await.is_err() {
                    return said;
                }
            }
        })
    };
    let mut asks: FuturesUnordered<_> = calls.machines().iter().map(|at| ask(*at)).collect();
    let mut said = Vec::new();
    while let Some(one) = asks.next().await {
        let one = one.unwrap_or(Named::Unknown);
        if let Named::At(socket, reply) = one {
            return (Some(controller_fact(socket, reply)), Controller::At(socket));
        }
        said.push(one);
    }
    (None, named(&said))
}

/// What the controller at `socket` says in `reply`.
fn controller_fact(socket: SocketAddr, reply: HealthReply) -> ControllerFact {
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
    ControllerFact {
        socket,
        health: health.collect(),
        lost,
        load,
    }
}

/// What the machines say in `said` of a controller that did not answer. A machine that gave
/// no answer yet can know one, so nobody says then that there is none.
fn named(said: &[Named]) -> Controller {
    let down = said.iter().find_map(|said| match said {
        Named::Down(at) => Some(Controller::Silent(*at)),
        _ => None,
    });
    let has = |one: &Named| said.contains(one);
    match down {
        Some(down) => down,
        None if has(&Named::None) && !has(&Named::Unknown) => Controller::None,
        None => Controller::Unknown,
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
/// for the reads. A new `ask` begins every [`ROUND`], so it finds a leader elected since, and
/// the ones before go on. Without an answer, it says whether that was long enough to mean
/// something ([`SILENT`]).
async fn in_rounds<T, E, F: Future<Output = Result<T, E>>>(
    time: &impl LocalTimeProvider,
    left: Duration,
    ask: impl Fn() -> F,
) -> (Option<T>, bool) {
    let whole = left / 2;
    let asks = async {
        let mut open = FuturesUnordered::new();
        loop {
            open.push(ask());
            let mut round = pin!(time.sleep(ROUND));
            loop {
                let ended = async {
                    match open.next().await {
                        Some(ended) => ended,
                        None => pending().await,
                    }
                };
                match select(pin!(ended), round.as_mut()).await {
                    Either::Left((Ok(answer), _)) => return answer,
                    Either::Left((Err(_), _)) => {}
                    Either::Right((Ok(()), _)) => break,
                    // The program ends.
                    Either::Right((Err(_), _)) => return pending().await,
                }
            }
        }
    };
    match time.timeout(whole, asks).await {
        Ok(answer) => (Some(answer), false),
        Err(_) => (None, whole >= SILENT),
    }
}

/// The journal of `description`, with the members that it answers, and the
/// handle that heard them.
async fn members<P: RpcProviders>(
    near: &Until<P>,
    description: Description,
) -> (JournalFact, Option<Open<P, impl Future>>) {
    let mut fact = JournalFact::default();
    near.finds(description.machines().values().copied());
    let mut config = description.config();
    // The limit is the one of `near`.
    config.tunables.call_timeout = LONGEST;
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
