//! The calls of `status`: they fill [`Facts`]. `show` takes [`who`] from here.
//!
//! ```text
//! who answers -> machines, plan, controller, tenants -> journals -> members
//! ```
//!
//! A status ends in [`LONGEST`], whatever the cell does: the calls for the
//! facts share one time limit. A call with no answer leaves its fact unknown.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::pin::pin;
use std::time::Duration;

use futures::future::{Either, join, join_all, join4, select};
use futures::stream::{self, StreamExt};
use moonpool_core::LocalTimeProvider;
use moonpool_rpc::RpcProviders;
use paros_client::known::known;
use paros_client::{
    Client, ClientError, Description, JournalName, MachineId, Named, Patience, Seq, TenantName, Who,
};
use paros_journal::handle::CallError;
use paros_journal::wire::Members;
use paros_protocol::{Health, MachinesRequest};

use super::{Asked, Controller, ControllerFact, Facts, JournalFact, MachineFact};

/// How long a machine is asked who it is, and the controller for the health.
/// The network can refuse a try with no fault of the machine: such a try is
/// made again in this time. A try with no answer at all takes the whole time.
const ANSWER: Duration = Duration::from_secs(2);

/// How long the calls for the facts can take, all together, in `parosctl`.
/// Floor: above the longest wait for one answer ([`Patience::call`]).
pub const FACTS: Duration = Duration::from_secs(8);

/// The longest time of a [`gather()`] with [`FACTS`]: the addresses of the
/// caller, the facts, and the addresses that only the cell knows.
pub const LONGEST: Duration = FACTS.saturating_add(ANSWER.saturating_mul(2));

/// The calls for the facts ask again soon. Their time limit is [`FACTS`].
const TRY: Patience = Patience {
    pause: Duration::from_millis(100),
    ..Patience::DEFAULT
};

/// The wait for the answer of one node of a journal.
const NODE: Duration = Duration::from_secs(1);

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
        let time = self.client.calls().providers().time();
        let left = self.end.saturating_sub(time.timer());
        if left.is_zero() {
            return None;
        }
        time.timeout(left, call).await.ok()
    }
}

/// Asks the cell of `client` for everything that `status` prints. The calls
/// for the facts take no longer than `facts_for` together.
pub async fn gather<P: RpcProviders>(client: &Client<P>, facts_for: Duration) -> Facts {
    let mut asked = who(client, client.calls().machines().iter().copied()).await;
    let up: Vec<SocketAddr> = (asked.iter())
        .filter(|(_, asked)| **asked != Asked::Silent)
        .map(|(socket, _)| *socket)
        .collect();
    let mut facts = Facts {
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
                .saturating_add(facts_for),
            client: client.reaching(up, TRY),
        };
        let (machines, (controller, named), journals, tenants) = Box::pin(join4(
            machines(&near),
            controller(&near),
            of_the_cell(&near),
            tenants(&near),
        ))
        .await;
        let more = machines.iter().flat_map(BTreeMap::values);
        let more: BTreeSet<SocketAddr> = more.map(|machine| machine.socket).collect();
        let more = more.into_iter().filter(|at| !asked.contains_key(at));
        asked.extend(who(client, more).await);
        (facts.machines, facts.controller, facts.tenants) = (machines, controller, tenants);
        facts.named = named;
        [facts.control, facts.election] = journals;
    }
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
pub async fn who<P: RpcProviders>(
    client: &Client<P>,
    sockets: impl Iterator<Item = SocketAddr>,
) -> BTreeMap<SocketAddr, Asked> {
    let one = |socket| async move {
        let asked = match client.calls().who(socket, ANSWER).await {
            Who::Silent => Asked::Silent,
            Who::Answers => Asked::Answers,
            Who::Machine(id) => Asked::Is(id),
        };
        (socket, asked)
    };
    // All at the same time: the limit of one address is the one of them all.
    let asked: Vec<_> = sockets.map(one).collect();
    join_all(asked).await.into_iter().collect()
}

async fn machines<P: RpcProviders>(near: &Until<P>) -> Option<BTreeMap<MachineId, MachineFact>> {
    let calls = near.client.calls();
    let asked = calls.catalog(|at| at.machines(), &MachinesRequest {});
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
async fn controller<P: RpcProviders>(near: &Until<P>) -> (Option<ControllerFact>, Controller) {
    let calls = near.client.calls();
    let asks = calls.machines().iter();
    let mut named = Controller::Unknown;
    let mut answer = None;
    for said in join_all(asks.map(|machine| calls.health(*machine, ANSWER))).await {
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

/// The control journal and the one of the election.
async fn of_the_cell<P: RpcProviders>(near: &Until<P>) -> [JournalFact; 2] {
    // The plan names the first tasks only.
    let Some(Ok(known)) = near.get(known(near.client.calls())).await else {
        return Default::default();
    };
    let [control, election] = known.journals;
    let (control, election) = join(journal(near, control), journal(near, election)).await;
    [control, election]
}

type Tenants = BTreeMap<TenantName, Option<BTreeMap<JournalName, JournalFact>>>;

async fn tenants<P: RpcProviders>(near: &Until<P>) -> Option<Tenants> {
    let tenants = near
        .get(near.client.tenants())
        .await?
        .ok()?
        .into_iter()
        .map(|(name, _)| name);
    let lists = every(tenants.map(|name| async move {
        let of = near.client.tenant(name.clone());
        let journals = near.get(of.list()).await;
        (name, journals.and_then(Result::ok))
    }));
    let lists = lists.await;
    // One list for the whole cell, so that the limit is for all its calls.
    let named = lists.iter().flat_map(|(tenant, journals)| {
        let journals = journals.iter().flatten();
        journals.map(move |(name, _)| (tenant.clone(), name.clone()))
    });
    let facts = every(named.map(|(tenant, name)| async move {
        let of = near.client.tenant(tenant.clone());
        let fact = match near.get(of.describe(&name)).await {
            Some(Ok(description)) => journal(near, description).await,
            Some(Err(_)) | None => JournalFact::default(),
        };
        (tenant, name, fact)
    }));
    let facts = facts.await;
    let mut all: Tenants = (lists.iter())
        .map(|(tenant, journals)| (tenant.clone(), journals.as_ref().map(|_| BTreeMap::new())))
        .collect();
    for (tenant, name, fact) in facts {
        if let Some(Some(journals)) = all.get_mut(&tenant) {
            journals.insert(name, fact);
        }
    }
    Some(all)
}

/// The journal of `description`, with the members that it answers.
async fn journal<P: RpcProviders>(near: &Until<P>, description: Description) -> JournalFact {
    let answers = near.get(members(&near.client, &description)).await;
    let (members, records) = match answers {
        Some(Ok((members, records))) => (Some(Ok::<_, ClientError>(members)), records),
        Some(Err(error)) => (Some(Err(error)), None),
        None => (None, None),
    };
    JournalFact {
        records,
        silent: matches!(members, Some(Ok(None))),
        description: Some(description),
        members: members.and_then(Result::ok).flatten(),
    }
}

/// The members in force and the positions, or `None` when no leader says them. There is one call
/// for each node, and a call after one with no answer asks the next node.
async fn members<P: RpcProviders>(
    client: &Client<P>,
    description: &Description,
) -> Result<(Option<Members>, Option<(u64, u64)>), ClientError> {
    let mut config = description.config();
    config.tunables.call_timeout = NODE;
    let (handle, receiver) = client.handle(config)?;
    let asks = async {
        for _ in description.booking().nodes.all() {
            if let Ok(members) = handle.members().await {
                let view = match handle.read(Seq(0), 1).await {
                    Ok(page) => Some(page.view),
                    Err(CallError::Truncated(view)) => Some(view),
                    Err(_) => None,
                };
                let records = view.map(|view| (view.first_seq.0, view.next_seq.0));
                return (Some(members), records);
            }
        }
        (None, None)
    };
    match select(pin!(asks), pin!(receiver.run())).await {
        Either::Left((answers, _)) => Ok(answers),
        // The runtime of the tool failed: that says nothing of the journal.
        Either::Right((error, _)) => Err(ClientError::Runtime(error)),
    }
}
