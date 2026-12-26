//! The calls of `status`: they fill [`Facts`].
//!
//! ```text
//! who answers -> machines, plan, controller, tenants -> journals -> members -> positions
//! ```
//!
//! A status ends in [`LONGEST`], whatever the cell does: the calls for the
//! facts share one time limit. A call with no answer leaves its fact unknown.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::pin::{Pin, pin};
use std::time::Duration;

use futures::future::{Either, join, join_all, join4, select};
use futures::stream::{self, StreamExt};
use moonpool_core::LocalTimeProvider;
use moonpool_rpc::RpcProviders;
use paros_client::known::known;
use paros_client::{
    Client, ClientError, Description, JournalHandle, MachineId, Named, Owner, Patience, Seq,
    TenantName, UniverseId, Who,
};
use paros_journal::handle::{CallError, Page};
use paros_protocol::{Health, MachinesRequest};

use crate::{JournalPath, journals_of};

use super::{Asked, Controller, ControllerFact, Facts, JournalFact, MachineFact};

/// How long a machine is asked who it is, and the controller for the health, when
/// the command has the time. The network can refuse a try with no fault of the machine: such a try is
/// made again in this time. A try with no answer at all takes the whole time.
const ANSWER: Duration = Duration::from_secs(2);

/// How long the calls for the facts can take, all together, in `parosctl`.
/// Floor: above the longest wait for one answer ([`Patience::call`]).
pub const FACTS: Duration = Duration::from_secs(8);

/// The longest time of a [`gather()`] with [`FACTS`]: the addresses of the
/// caller, the facts, and the addresses that only the cell knows.
pub const LONGEST: Duration = FACTS.saturating_add(ANSWER.saturating_mul(2));

/// The time limits of one [`gather()`].
#[derive(Clone, Copy)]
pub(crate) struct Limits {
    /// How long a machine is asked who it is, and the controller for the health.
    answer: Duration,
    /// How long the calls for the facts take, all together.
    facts: Duration,
}

impl Limits {
    /// The limits of a gather that ends in `total`. With less time than [`LONGEST`],
    /// each step gets less, and what is not read is unknown.
    pub(crate) fn within(total: Duration) -> Self {
        let part = total.min(LONGEST) / 6;
        Self {
            answer: part,
            facts: part * 4,
        }
    }
}

/// The calls for the facts ask again soon. Their time limit is [`FACTS`].
const TRY: Patience = Patience {
    pause: Duration::from_millis(100),
    ..Patience::DEFAULT
};

/// The waits for the answer of one node of a journal: every node is asked with the
/// first one, then every node with the second one. A journal that lost its first
/// disks still names their nodes, and they come first. So a node that is gone
/// costs little, and one that is slow still has its time.
const NODE: [Duration; 2] = [Duration::from_millis(250), Duration::from_secs(1)];

/// How many calls run at the same time.
const AT_ONCE: usize = 16;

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

    /// Whether the time is over.
    fn is_over(&self) -> bool {
        self.client.calls().providers().time().timer() >= self.end
    }

    /// As [`Self::get`], and the answer comes in `wait`.
    async fn within<T>(&self, wait: Duration, call: impl Future<Output = T>) -> Option<T> {
        let time = self.client.calls().providers().time();
        let left = self.end.saturating_sub(time.timer()).min(wait);
        if left.is_zero() {
            return None;
        }
        time.timeout(left, call).await.ok()
    }
}

/// Asks the cell of `client` for everything that `status` prints. The calls
/// for the facts take no longer than `facts_for` together.
pub async fn gather<P: RpcProviders>(client: &Client<P>, facts_for: Duration) -> Facts {
    let limits = Limits {
        answer: ANSWER,
        facts: facts_for,
    };
    gather_about(client, limits, None).await
}

/// As [`gather()`], and with a journal in `about` it asks for no other journal. A
/// node that lost its controller still knows where a journal is, and lists none. The
/// journals of the cell itself come with their own calls in both cases.
pub(crate) async fn gather_about<P: RpcProviders>(
    client: &Client<P>,
    limits: Limits,
    about: Option<&JournalPath>,
) -> Facts {
    let mut asked = who(
        client,
        client.calls().machines().iter().copied(),
        limits.answer,
    )
    .await;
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
        control: JournalFact::default(),
        election: JournalFact::default(),
        tenants: None,
    };
    if !up.is_empty() {
        let near = Until {
            end: client
                .calls()
                .providers()
                .time()
                .timer()
                .saturating_add(limits.facts),
            client: client.reaching(up, TRY),
        };
        let (machines, (controller, named), (universe, journals), tenants) = Box::pin(join4(
            machines(&near),
            controller(&near, limits.answer),
            async {
                match about {
                    Some(path) if !is_own(path) => Default::default(),
                    _ => of_the_cell(&near).await,
                }
            },
            async {
                match about {
                    Some(path) if is_own(path) => None,
                    Some(path) => one(&near, path).await,
                    None => tenants(&near).await,
                }
            },
        ))
        .await;
        let more = machines.iter().flat_map(BTreeMap::values);
        let more: BTreeSet<SocketAddr> = more.map(|machine| machine.socket).collect();
        let more = more.into_iter().filter(|at| !asked.contains_key(at));
        asked.extend(who(client, more, limits.answer).await);
        (facts.machines, facts.controller, facts.tenants) = (machines, controller, tenants);
        facts.named = named;
        facts.universe = universe;
        [facts.control, facts.election] = journals;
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

/// Runs `each`, [`AT_ONCE`] at a time.
fn every<F: Future>(each: impl Iterator<Item = F>) -> impl Future<Output = Vec<F::Output>> {
    // A list holds no closure of the caller, so the future is `Send` when
    // each one of `each` is.
    let each: Vec<F> = each.collect();
    stream::iter(each).buffered(AT_ONCE).collect()
}

/// What answers at each address of `sockets`. It takes no longer than the wait
/// for one machine that is silent.
async fn who<P: RpcProviders>(
    client: &Client<P>,
    sockets: impl Iterator<Item = SocketAddr>,
    within: Duration,
) -> BTreeMap<SocketAddr, Asked> {
    let one = |socket| async move {
        let asked = match client.calls().who(socket, within).await {
            Who::Silent => Asked::Silent,
            Who::Answers => Asked::Answers,
            Who::Machine(id) => Asked::Is(id),
            Who::OtherCell(cell) => Asked::OtherCell(cell),
        };
        (socket, asked)
    };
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

/// The controller that a machine names, when it answers as the controller.
/// Else what the machines say of it.
async fn controller<P: RpcProviders>(
    near: &Until<P>,
    within: Duration,
) -> (Option<ControllerFact>, Controller) {
    let calls = near.client.calls();
    let asks = calls.machines().iter();
    let mut named = Controller::Unknown;
    let mut answer = None;
    for said in join_all(asks.map(|machine| calls.health(*machine, within))).await {
        match said {
            Named::Silent(at) => named = Controller::Silent(at),
            Named::None if named == Controller::Unknown => named = Controller::None,
            Named::None | Named::Unknown => {}
            Named::At(at, reply) => answer = Some((at, reply)),
        }
    }
    let Some((socket, reply)) = answer else {
        return (None, named);
    };
    let tasks = reply.machines.iter().flat_map(|one| &one.tasks);
    let lost = tasks.filter(|task| task.lost);
    let lost = lost.map(|task| task.name.clone()).collect();
    let health = reply.machines.into_iter().map(|one| {
        let health = Health::try_from(one.health).unwrap_or(Health::Unknown);
        (MachineId(one.machine), health)
    });
    let controller = ControllerFact {
        socket,
        health: health.collect(),
        lost,
    };
    (Some(controller), Controller::At(socket))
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

/// Whether the journal `path` is one of paros itself.
fn is_own(path: &JournalPath) -> bool {
    path.of.tenant == TenantName::paros()
}

type Tenants = BTreeMap<TenantName, Option<BTreeMap<JournalPath, JournalFact>>>;

/// The tenant of `path` with this journal only, or without it when the cell has no
/// such journal.
async fn one<P: RpcProviders>(near: &Until<P>, path: &JournalPath) -> Option<Tenants> {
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
    let lists = every(tenants.map(|name| async move {
        let journals = near.get(journals_of(&near.client, &name)).await;
        (name, journals.and_then(Result::ok))
    }));
    let lists = lists.await;
    // One list for the whole cell, so that the limit is for all its calls.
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
    // The positions come last: a journal that answers no read takes no time from
    // the state of the others.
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
    Some(all)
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

/// The journal of `description`, with the members that it answers, and the
/// handle that heard them. There is one call for each node, and a call after one
/// with no answer asks the next node.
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
            for wait in NODE {
                for _ in description.booking().nodes.all() {
                    if near.is_over() {
                        return;
                    }
                    if let Some(Ok(members)) = near.within(wait, handle.members()).await {
                        fact.members = Some(members);
                        return;
                    }
                }
            }
            fact.silent = !near.is_over();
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
