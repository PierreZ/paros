//! The calls of `status`: they fill [`Facts`].
//!
//! ```text
//! who answers -> machines, plan, controller, tenants -> journals -> members
//! ```
//!
//! Every call has a short limit, so the status of a dead cell ends in some
//! seconds. A call with no answer leaves its fact unknown.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::pin::pin;
use std::time::Duration;

use futures::future::{Either, join, join_all, join4, select};
use futures::stream::{self, StreamExt};
use moonpool_rpc::RpcProviders;
use paros_client::{Client, Description, JournalName, MachineId, Patience, TenantName, Who};
use paros_control::cell::Cell;
use paros_journal::wire::Members;
use paros_protocol::{Health, HealthReply, MachinesRequest, PlanRequest};

use super::{Asked, ControllerFact, Facts, JournalFact, MachineFact};

/// How long a call to a machine is tried. The network can refuse one try, so
/// a machine gets more than one in this time.
const TRY: Patience = Patience {
    call: Duration::from_secs(2),
    pause: Duration::from_millis(100),
    ..Patience::DEFAULT
};

/// The wait for the answer of one node of a journal.
const NODE: Duration = Duration::from_secs(1);

/// How many calls run at the same time.
const AT_ONCE: usize = 16;

/// Asks the cell of `client` for everything that `status` prints.
pub async fn gather<P: RpcProviders>(client: &Client<P>) -> Facts {
    let mut asked = who(client, client.calls().machines().iter().copied()).await;
    let up: Vec<SocketAddr> = (asked.iter())
        .filter(|(_, asked)| **asked != Asked::Silent)
        .map(|(socket, _)| *socket)
        .collect();
    let mut facts = Facts {
        asked: BTreeMap::new(),
        machines: None,
        controller: None,
        control: JournalFact::default(),
        election: JournalFact::default(),
        tenants: None,
    };
    if !up.is_empty() {
        let near = client.reaching(up, TRY);
        let (machines, controller, journals, tenants) = join4(
            machines(&near),
            controller(&near),
            of_the_cell(&near),
            tenants(&near),
        )
        .await;
        let more = machines.iter().flat_map(BTreeMap::values);
        let more: BTreeSet<SocketAddr> = more.map(|machine| machine.socket).collect();
        let more = more.into_iter().filter(|at| !asked.contains_key(at));
        asked.extend(who(client, more).await);
        (facts.machines, facts.controller, facts.tenants) = (machines, controller, tenants);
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

/// What answers at each address of `sockets`.
async fn who<P: RpcProviders>(
    client: &Client<P>,
    sockets: impl Iterator<Item = SocketAddr>,
) -> BTreeMap<SocketAddr, Asked> {
    let one = |socket| async move {
        let asked = match client.calls().who(socket, TRY.call).await {
            Who::Silent => Asked::Silent,
            Who::Answers => Asked::Answers,
            Who::Machine(id) => Asked::Is(id),
        };
        (socket, asked)
    };
    every(sockets.map(one)).await.into_iter().collect()
}

async fn machines<P: RpcProviders>(client: &Client<P>) -> Option<BTreeMap<MachineId, MachineFact>> {
    let calls = client.calls();
    let reply = calls.catalog(|at| at.machines(), &MachinesRequest {}).await;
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
async fn controller<P: RpcProviders>(client: &Client<P>) -> Option<ControllerFact> {
    let calls = client.calls();
    let asks = client.calls().machines().iter();
    let said = join_all(asks.map(|machine| calls.health(*machine, TRY.call))).await;
    let (socket, HealthReply { machines, .. }) = said.into_iter().flatten().next()?;
    let health = machines.into_iter().map(|one| {
        let health = Health::try_from(one.health).unwrap_or(Health::Unknown);
        (MachineId(one.machine), health)
    });
    Some(ControllerFact {
        socket,
        health: health.collect(),
    })
}

/// The control journal and the one of the election.
async fn of_the_cell<P: RpcProviders>(client: &Client<P>) -> [JournalFact; 2] {
    let calls = client.calls();
    let reply = calls.catalog(|at| at.plan(), &PlanRequest {}).await;
    let plan = (reply.ok()).and_then(|reply| paros_control::cell::Plan::from_bytes(&reply.plan));
    let Some(plan) = plan else {
        return Default::default();
    };
    let cell = Cell::formed(&plan);
    let fact = |booking| journal(client, Some(cell.describe(booking)));
    let (control, election) = join(fact(plan.control()), fact(plan.election())).await;
    [control, election]
}

type Tenants = BTreeMap<TenantName, Option<BTreeMap<JournalName, JournalFact>>>;

async fn tenants<P: RpcProviders>(client: &Client<P>) -> Option<Tenants> {
    let tenants = client
        .tenants()
        .await
        .ok()?
        .into_iter()
        .map(|(name, _)| name);
    let lists = every(tenants.map(|name| async move {
        let journals = client.tenant(name.clone()).list().await;
        (name, journals.ok())
    }));
    let lists = lists.await;
    // One list for the whole cell, so that the limit is for all its calls.
    let named = lists.iter().flat_map(|(tenant, journals)| {
        let journals = journals.iter().flatten();
        journals.map(move |(name, _)| (tenant.clone(), name.clone()))
    });
    let facts = every(named.map(|(tenant, name)| async move {
        let description = client.tenant(tenant.clone()).describe(&name).await;
        (tenant, name, journal(client, description.ok()).await)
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
async fn journal<P: RpcProviders>(
    client: &Client<P>,
    description: Option<Description>,
) -> JournalFact {
    let members = match &description {
        Some(description) => members(client, description).await,
        None => None,
    };
    JournalFact {
        description,
        members,
    }
}

/// The members in force. One call asks one node, and the next call asks the
/// node after it: each node gets a call.
async fn members<P: RpcProviders>(
    client: &Client<P>,
    description: &Description,
) -> Option<Members> {
    let mut config = description.config();
    config.tunables.call_timeout = NODE;
    let (handle, receiver) = client.handle(config).ok()?;
    let asks = async {
        for _ in description.booking().nodes.all() {
            if let Ok(members) = handle.members().await {
                return Some(members);
            }
        }
        None
    };
    match select(pin!(asks), pin!(receiver.run())).await {
        Either::Left((members, _)) => members,
        Either::Right(_) => None,
    }
}
