//! The scenarios of `docs/design/cell.md` that belong to the client.
//!
//! Each control breaks one rule, and the scenario must name it.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::pin::pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use futures::future::{Either, join, select, try_join};
use moonpool_rpc::{AccessClass, BootstrapAddress, ErrorReason, RpcHandle, WellKnownRef};
use moonpool_sim::{
    RandomProvider, SimContext, SimProviders, SimulationResult, TimeProvider, Workload,
};
use paros_client::election::Config;
use paros_client::{
    Client, ClientError, Journal, JournalError, JournalHandle, JournalId, JournalName, Namespace,
    NamespaceName, NamespacePath, Owner, Patience, RequestId, Seq, TenantName, Universe, Value,
    WriteLimits,
};
use paros_control::cell::health::Heard;
use paros_control::cell::{Description, MachineId, Shape, Task};
use paros_journal::config::Role;
use paros_protocol::{
    Beat, BeatRequest, CatalogPlan, CatalogRef, OpenRequest, PlanRequest, REGISTER, Status,
    WHERE_IS, WhereIs, WhereRequest,
};
use parosctl::status::{Duty, JournalFact, JournalLine, LONGEST, RoleLine, gather, report};
use parosd::metrics::{CONTROLLER, MACHINES as MACHINES_SEEN};

use crate::cell::{
    self, Creates, HEALS, MACHINES, Machines, POLL, Stays, failed, on_journal, parosctl, socket,
    untimed, with_client, with_runtime,
};

/// A request that waits for news takes this time at least. Less than `Settings::news`: the
/// clock of the machine can run ahead.
const WAITS: Duration = Duration::from_millis(1_500);

/// Longer than a scenario.
const LONG: Duration = Duration::from_hours(1);

/// Each call asks each machine one time.
const ONCE: Patience = Patience {
    total: Some(Duration::ZERO),
    ..Patience::DEFAULT
};

/// A person waits for the end of each call.
const OWES: Patience = Patience {
    total: Some(Duration::from_secs(30)),
    ..Patience::DEFAULT
};

fn tenant(name: &str) -> TenantName {
    TenantName::new(name).expect("a name")
}

fn journal(name: &str) -> JournalName {
    JournalName::new(name).expect("a name")
}

fn acme() -> TenantName {
    tenant("acme")
}

fn orders() -> JournalName {
    journal("orders")
}

fn value(record: &str) -> Value {
    Value::from(record.as_bytes())
}

fn ip(socket: SocketAddr) -> String {
    socket.ip().to_string()
}

fn sockets() -> impl Iterator<Item = SocketAddr> {
    (1..=MACHINES).map(socket)
}

/// The scenarios. A field is a control: with `true`, the rule is broken.
#[derive(Clone, Copy, Debug)]
enum Case {
    /// `two_tenants_use_one_name`
    TwoTenants {
        /// A journal is found by its name alone.
        by_name_alone: bool,
    },
    /// `create_answer_is_lost`, `controller_dies_after_its_write`
    LostAnswer {
        /// The client draws a new request id for each try.
        new_request: bool,
    },
    /// `two_namespaces_use_one_name`
    TwoNamespaces {
        /// The client draws a new request id for each try.
        new_request: bool,
    },
    /// `two_clients_create_one_name`
    TwoClients,
    /// `client_knows_one_dead_machine`
    DeadMachine {
        /// The client asks only its first machine.
        asks_the_first: bool,
    },
    /// `machine_reads_an_old_state`
    OldState {
        /// The cut machine takes a control journal that does not answer for
        /// one with nothing new.
        trusts_silence: bool,
    },
    /// `open_while_the_journal_heals`
    Heals,
    /// `journal_goes_on_with_no_controller`
    NoController,
    /// `a_controller_with_no_lease_leaves_its_office`,
    /// `a_controller_that_gets_its_term_again_says_so`
    CutController {
        /// The controller is cut until another machine has its place; else only
        /// its reads of the journal of the election have no answer.
        takeover: bool,
    },
    /// `status_keeps_the_members_when_its_time_ends`
    StatusTime,
    /// `a_map_that_no_machine_has_ends_the_call_in_time`
    LostMap,
    /// `a_slow_new_store_costs_the_controller_no_term`
    SlowStore {
        /// The candidate of the slow machine waits for the disk too.
        candidate_waits: bool,
    },
    /// `a_register_answers_while_its_machine_starts_on_a_slow_disk`
    SlowStart,
    /// `a_cell_of_six_goes_on_when_three_machines_die_one_after_the_other`
    MachinesDie {
        /// No record that puts other registers in force reaches the journal, so each
        /// controller gives its turn up for nothing.
        keeps_registers: bool,
    },
    /// `a_cell_of_eight_goes_on_when_four_machines_die_one_after_the_other`
    SparesDie {
        /// No record that gives a node or a matchmaker to another machine lands.
        no_new_spare: bool,
    },
    /// `a_machine_that_comes_back_deletes_the_stores_of_its_old_nodes_and_matchmakers`
    VotersLeave,
    /// `an_open_journal_goes_on_when_each_batcher_moved`
    BatchersMove {
        /// The handle never hears of a new place.
        keeps_places: bool,
        /// The handle asks a machine first that reads nothing new.
        first_is_stale: bool,
    },
}

/// The one client process of a run.
struct Program(Machines, Case);

#[async_trait]
impl Workload for Program {
    fn name(&self) -> &'static str {
        "program"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let Self(machines, case) = self;
        with_runtime(ctx, Patience::DEFAULT, async |client, _, rpc| {
            if let Case::SlowStart = case {
                slow_start(ctx, machines, client, rpc).await?;
            }
            client.init(WriteLimits::DEFAULT).await.map_err(failed)?;
            create_tenant(ctx, client, &acme()).await?;
            let done = match *case {
                Case::TwoTenants { by_name_alone } => two_tenants(ctx, client, by_name_alone).await,
                Case::LostAnswer { new_request } => {
                    lost_answer(ctx, machines, client, rpc, new_request).await
                }
                Case::TwoNamespaces { new_request } => {
                    two_namespaces(ctx, machines, client, new_request).await
                }
                Case::TwoClients => two_clients(ctx, client).await,
                Case::DeadMachine { asks_the_first } => {
                    dead_machine(ctx, machines, client, asks_the_first).await
                }
                Case::OldState { trusts_silence } => {
                    old_state(ctx, machines, client, trusts_silence).await
                }
                Case::Heals => heals(ctx, machines, client).await,
                Case::NoController => no_controller(ctx, machines, client).await,
                Case::CutController { takeover } => cut_controller(ctx, machines, takeover).await,
                Case::StatusTime => status_time(ctx, client).await,
                Case::LostMap => lost_map(ctx).await,
                Case::SlowStore { candidate_waits } => {
                    slow_store(ctx, machines, client, rpc, candidate_waits).await
                }
                // It is done: it comes before the cell is formed.
                Case::SlowStart => Ok(()),
                Case::MachinesDie { keeps_registers } => {
                    machines.lock().stays = keeps_registers.then_some(Stays::Registers);
                    let losses = if keeps_registers { 2 } else { 3 };
                    machines_die(ctx, machines, client, losses).await
                }
                Case::VotersLeave => {
                    machines_die(ctx, machines, client, 1).await?;
                    refilled(ctx, machines, client, 7).await?;
                    voters_leave(ctx, machines, client).await?;
                    whole(ctx, machines, client).await
                }
                Case::SparesDie { no_new_spare } => {
                    machines.lock().stays = no_new_spare.then_some(Stays::Spares);
                    machines_die(ctx, machines, client, 4).await?;
                    // Four machines are left: as many as a grid has members.
                    refilled(ctx, machines, client, 4).await?;
                    whole(ctx, machines, client).await
                }
                Case::BatchersMove {
                    keeps_places,
                    first_is_stale,
                } => batchers_move(ctx, machines, client, keeps_places, first_is_stale).await,
            };
            done?;
            quiet(ctx, machines, client).await
        })
        .await
    }
}

fn request(ctx: &SimContext) -> RequestId {
    RequestId(ctx.random().random())
}

/// Makes `call` until it says more than "ask again", for [`HEALS`] at most.
async fn settled<T, F: Future<Output = Result<T, ClientError>>>(
    ctx: &SimContext,
    call: impl Fn() -> F,
) -> SimulationResult<Result<T, ClientError>> {
    let settles = async {
        loop {
            match call().await {
                Err(ClientError::NoAnswer | ClientError::NotReady) => {}
                answer => return Ok(answer),
            }
            ctx.time().sleep(POLL).await.map_err(failed)?;
        }
    };
    // A call to a cell that never answers has no end of its own.
    let settled = moonpool_core::LocalTimeProvider::timeout(ctx.time(), HEALS, settles).await;
    settled.unwrap_or(Ok(Err(ClientError::NoAnswer)))
}

async fn create_tenant(
    ctx: &SimContext,
    client: &Client<SimProviders>,
    name: &TenantName,
) -> SimulationResult<()> {
    let id = request(ctx);
    let created = settled(ctx, || client.create_tenant_as(name, id));
    created.await?.map(|_| ()).map_err(failed)
}

/// Creates `name` in `of`, under one request id.
async fn create(
    ctx: &SimContext,
    of: &Namespace<'_, SimProviders>,
    name: &JournalName,
) -> SimulationResult<JournalId> {
    let id = request(ctx);
    let created = settled(ctx, || of.create_as(name, id));
    created.await?.map_err(failed)
}

/// The names of the tasks that the machine at `at` runs. The network can lose a call,
/// so it asks until the machine answers. `None` for a machine that is down, and for
/// one with no answer before `end`.
async fn tasks_at(
    ctx: &SimContext,
    machines: &Machines,
    client: &Client<SimProviders>,
    at: SocketAddr,
    end: Duration,
) -> SimulationResult<Option<BTreeSet<String>>> {
    while !machines.lock().down.contains(&ip(at)) {
        let report = client.calls().report(at).await;
        if let Some(report) = report {
            return Ok(Some(report.tasks.into_keys().collect()));
        }
        if ctx.time().now() >= end {
            break;
        }
        ctx.time().sleep(POLL).await.map_err(failed)?;
    }
    Ok(None)
}

/// A task that `journals` book on a machine that is up, and that does not run there.
async fn not_started(
    ctx: &SimContext,
    machines: &Machines,
    client: &Client<SimProviders>,
    journals: &[Description],
    end: Duration,
) -> SimulationResult<Option<String>> {
    let mut runs = BTreeMap::new();
    for journal in journals {
        let booking = journal.booking();
        for (role, on) in booking.tasks() {
            let at = journal.machines()[&on];
            if let Entry::Vacant(asked) = runs.entry(at) {
                asked.insert(tasks_at(ctx, machines, client, at, end).await?);
            }
            if machines.lock().down.contains(&ip(at)) {
                continue;
            }
            let task = Task {
                tenant: booking.tenant,
                journal: booking.journal,
                role,
            };
            let task = task.name();
            let known = runs[&at].as_ref();
            if !known.is_some_and(|tasks| tasks.contains(&task)) {
                return Ok(Some(format!("{at} does not run {task}")));
            }
        }
    }
    Ok(None)
}

/// Waits until each machine that is up runs every task that `journals` book
/// on it.
async fn started(
    ctx: &SimContext,
    machines: &Machines,
    client: &Client<SimProviders>,
    journals: &[Description],
) -> SimulationResult<()> {
    let end = ctx.time().now() + HEALS;
    while let Some(why) = not_started(ctx, machines, client, journals, end).await? {
        if ctx.time().now() >= end {
            return Err(failed(why));
        }
        ctx.time().sleep(POLL).await.map_err(failed)?;
    }
    Ok(())
}

/// Every journal that the cell holds now.
async fn every_journal(
    ctx: &SimContext,
    client: &Client<SimProviders>,
) -> SimulationResult<Vec<Description>> {
    let mut journals = Vec::new();
    let tenants = settled(ctx, || client.tenants()).await?.map_err(failed)?;
    for tenant in tenants.into_iter().map(|one| one.name) {
        let namespaces = settled(ctx, || client.namespaces(&tenant)).await?;
        for namespace in namespaces.map_err(failed)? {
            let of = client.namespace(NamespacePath {
                tenant: tenant.clone(),
                namespace: namespace.name,
            });
            let named = settled(ctx, || of.list()).await?.map_err(failed)?;
            for (name, _) in named {
                let described = settled(ctx, || of.describe(&name)).await?;
                journals.push(described.map_err(failed)?);
            }
        }
    }
    Ok(journals)
}

/// The end of a run: every journal of the cell runs on its machines. The
/// fault engine fails a run that stops while a journal lacks a copy. A task can move
/// meanwhile, so each look asks the cell again.
async fn quiet(
    ctx: &SimContext,
    machines: &Machines,
    client: &Client<SimProviders>,
) -> SimulationResult<()> {
    let end = ctx.time().now() + HEALS;
    loop {
        let journals = every_journal(ctx, client).await?;
        let Some(why) = not_started(ctx, machines, client, &journals, end).await? else {
            return Ok(());
        };
        if ctx.time().now() >= end {
            return Err(failed(why));
        }
        ctx.time().sleep(POLL).await.map_err(failed)?;
    }
}

/// Writes `record` to `name` as its one writer, and gives the whole journal.
async fn write(
    of: &Namespace<'_, SimProviders>,
    name: &JournalName,
    record: &str,
) -> SimulationResult<Vec<Value>> {
    on_journal(of, name, async |journal| {
        journal.take_over().await.map_err(failed)?;
        journal.write(vec![value(record)]).await.map_err(failed)?;
        journal.read(Seq(0), Seq(u64::MAX)).await.map_err(failed)
    })
    .await
}

/// The journal of `name` in `of`. With `by_name_alone`, the one of the first
/// tenant that has the name.
async fn find<'a>(
    client: &'a Client<SimProviders>,
    of: &TenantName,
    name: &JournalName,
    by_name_alone: bool,
) -> SimulationResult<(Namespace<'a, SimProviders>, Description)> {
    let mut tenants = vec![of.clone()];
    if by_name_alone {
        let all = client.tenants().await.map_err(failed)?;
        let of_people = all.into_iter().filter(|one| one.owner == Owner::Person);
        tenants = of_people.map(|one| one.name).collect();
    }
    for tenant in tenants {
        let tenant = client.namespace(NamespacePath::default_of(tenant));
        match tenant.describe(name).await {
            Ok(found) => return Ok((tenant, found)),
            Err(ClientError::NotFound) => {}
            Err(error) => return Err(failed(error)),
        }
    }
    Err(failed(format!("tenants: no journal {name}")))
}

/// Two tenants use one name for two journals.
async fn two_tenants(
    ctx: &SimContext,
    client: &Client<SimProviders>,
    by_name_alone: bool,
) -> SimulationResult<()> {
    let tenants = [acme(), tenant("beta")];
    create_tenant(ctx, client, &tenants[1]).await?;
    let mut created = Vec::new();
    for of in &tenants {
        created.push(
            create(
                ctx,
                &client.namespace(NamespacePath::default_of(of.clone())),
                &orders(),
            )
            .await?,
        );
    }
    create(
        ctx,
        &client.namespace(NamespacePath::default_of(acme())),
        &journal("bills"),
    )
    .await?;
    for (of, id) in tenants.iter().zip(&created) {
        let (found, opened) = find(client, of, &orders(), by_name_alone).await?;
        if opened.booking().journal != *id {
            return Err(failed(format!("tenants: {of} opens a journal of another")));
        }
        let read = write(&found, &orders(), of.as_str()).await?;
        if read != [value(of.as_str())] {
            return Err(failed(format!("tenants: {of}/orders holds {read:?}")));
        }
    }
    // What a person sees.
    for (words, text) in [
        (
            &["tenant", "list"][..],
            "TENANT  NOTE\nacme\nbeta\nparos   used by paros\n",
        ),
        (
            &["tenant", "list", "--json"],
            "{\"tenants\":[{\"tenant\":\"acme\",\"used_by_paros\":false},\
             {\"tenant\":\"beta\",\"used_by_paros\":false},\
             {\"tenant\":\"paros\",\"used_by_paros\":true}]}\n",
        ),
        (
            &["journal", "list", "acme"],
            "JOURNAL\nacme/default/bills\nacme/default/orders\n",
        ),
        (
            &["journal", "list", "beta"],
            "JOURNAL\nbeta/default/orders\n",
        ),
        (&["journal", "read", "beta/default/orders"], "beta\n"),
        (
            &["journal", "read", "beta/default/orders", "--json"],
            "{\"position\":0,\"record\":\"beta\"}\n",
        ),
    ] {
        assert_eq!(parosctl(ctx, words).await?, Ok(text.to_owned()));
    }
    // Another program asks for a name under a request id of its own.
    for (words, error) in [
        (
            &["journal", "create", "acme/default/orders"][..],
            "journal acme/default/orders exists already",
        ),
        (&["tenant", "create", "acme"], "tenant acme exists already"),
        (
            &["journal", "status", "beta/default/bills"],
            "journal beta/default/bills does not exist",
        ),
        (
            &["journal", "read", "beta/default/bills"],
            "journal beta/default/bills does not exist",
        ),
        (
            &["journal", "list", "nobody"],
            "tenant nobody does not exist",
        ),
    ] {
        assert_eq!(parosctl(ctx, words).await?, Err(error.to_string()));
    }
    for (words, text) in [
        (&["tenant", "create", "zeta"][..], "Tenant zeta created\n"),
        (
            &["journal", "create", "zeta/default/orders"],
            "Journal zeta/default/orders created on 5 nodes, survives the loss of 1\n",
        ),
    ] {
        let printed = parosctl(ctx, words).await?.map(|text| untimed(&text));
        assert_eq!(printed, Ok(text.to_owned()));
    }
    Ok(())
}

/// The controller dies after it wrote a journal and before it answers. The
/// client asks again.
async fn lost_answer(
    ctx: &SimContext,
    machines: &Machines,
    client: &Client<SimProviders>,
    rpc: &RpcHandle<SimProviders>,
    new_request: bool,
) -> SimulationResult<()> {
    let mut first_lives = BTreeMap::new();
    for machine in sockets() {
        first_lives.insert(ip(machine), catalog(ctx, rpc, machine).await?);
    }
    let client = client.reaching(sockets().collect(), ONCE);
    let of = client.namespace(NamespacePath::default_of(acme()));
    machines.lock().dies_after = Some(Creates::Journal);
    let first = request(ctx);
    let name = orders();
    let ask = || {
        let id = if new_request { request(ctx) } else { first };
        of.create_as(&name, id)
    };
    let id = settled(ctx, ask)
        .await?
        .map_err(|error| failed(format!("repeat: {error}")))?;
    let died = machines.lock().died.clone();
    let died = died.ok_or_else(|| failed("no controller died"))?;
    assert!(machines.lock().down.remove(&died), "{died} is down");

    // Another call under the same id, and the list, name the same journal.
    let again = settled(ctx, ask).await?.map_err(failed)?;
    let listed = settled(ctx, || of.list()).await?;
    let listed = listed.map_err(failed)?;
    if again != id || listed != [(orders(), id)] {
        return Err(failed(format!("repeat: {id:?}, {again:?}, {listed:?}")));
    }
    is_gone(ctx, rpc, &first_lives[&died]).await
}

/// The controller dies after it wrote a namespace and before it answers, and the
/// client asks again. Then the two namespaces of the tenant use one name for two
/// journals.
async fn two_namespaces(
    ctx: &SimContext,
    machines: &Machines,
    client: &Client<SimProviders>,
    new_request: bool,
) -> SimulationResult<()> {
    machines.lock().dies_after = Some(Creates::Namespace);
    let once = client.reaching(sockets().collect(), ONCE);
    let first = request(ctx);
    let born = NamespacePath::default_of(acme());
    let path = NamespacePath {
        tenant: acme(),
        namespace: NamespaceName::new("eu").expect("a name"),
    };
    let ask = || {
        let id = if new_request { request(ctx) } else { first };
        once.create_namespace_as(&path, id)
    };
    let created = settled(ctx, ask).await?;
    created.map_err(|error| failed(format!("repeat: {error}")))?;
    let died = machines.lock().died.clone();
    let died = died.ok_or_else(|| failed("no controller died"))?;
    assert!(machines.lock().down.remove(&died), "{died} is down");

    let again = settled(ctx, || client.create_namespace_as(&path, first)).await?;
    assert!(again.is_ok(), "the same request: {again:?}");
    let other = request(ctx);
    let taken = settled(ctx, || client.create_namespace_as(&path, other)).await?;
    assert!(matches!(taken, Err(ClientError::NameTaken)), "{taken:?}");
    let known = settled(ctx, || client.namespaces(&path.tenant)).await?;
    let known = known.map_err(failed)?;
    let names: Vec<_> = known.iter().map(|one| one.name.as_str()).collect();
    assert_eq!(names, ["default", "eu"]);
    assert!(known.iter().all(|one| !one.pinned), "{known:?}");

    for (path, record) in [(&born, "born"), (&path, "eu")] {
        let of = client.namespace(path.clone());
        let id = create(ctx, &of, &orders()).await?;
        assert_eq!(write(&of, &orders(), record).await?, [value(record)]);
        let listed = settled(ctx, || of.list()).await?.map_err(failed)?;
        assert_eq!(listed, [(orders(), id)], "{path}");
    }
    for (words, text) in [
        (
            ["journal", "list", "acme"],
            "JOURNAL\nacme/default/orders\nacme/eu/orders\n",
        ),
        (["journal", "read", "acme/default/orders"], "born\n"),
        (["journal", "read", "acme/eu/orders"], "eu\n"),
    ] {
        assert_eq!(parosctl(ctx, &words).await?, Ok(text.to_owned()));
    }
    Ok(())
}

/// The catalog of `machine`, a reference to the process that runs now.
async fn catalog(
    ctx: &SimContext,
    rpc: &RpcHandle<SimProviders>,
    machine: SocketAddr,
) -> SimulationResult<CatalogRef> {
    let at = BootstrapAddress::Resolved(machine);
    let target = WellKnownRef::<WhereIs>::new(at, WHERE_IS, AccessClass::Public);
    let calls = target.at(machine).bind(rpc);
    let end = ctx.time().now() + HEALS;
    while ctx.time().now() < end {
        let known = calls.try_get_reply(&WhereRequest {}).await;
        if let Some(catalog) = known.ok().and_then(|at| at.catalog) {
            return Ok(catalog);
        }
        ctx.time().sleep(POLL).await.map_err(failed)?;
    }
    Err(failed(format!("{machine} has no catalog")))
}

/// `reference_of_a_dead_process`: a call through `old` never reaches the
/// later process at the same address, which refuses it.
async fn is_gone(
    ctx: &SimContext,
    rpc: &RpcHandle<SimProviders>,
    old: &CatalogRef,
) -> SimulationResult<()> {
    let old = old.bind(rpc).map_err(failed)?;
    let old = old.method::<CatalogPlan>();
    let end = ctx.time().now() + HEALS;
    while ctx.time().now() < end {
        match old.try_get_reply(&PlanRequest::default()).await {
            Ok(_) => return Err(failed("a dead process answers")),
            Err(error) if error.reason() == &ErrorReason::StaleIncarnation => return Ok(()),
            // The process starts, or the call was refused for another reason.
            Err(_) => {}
        }
        ctx.time().sleep(POLL).await.map_err(failed)?;
    }
    Err(failed("no machine refuses the reference of a dead process"))
}

/// Two clients create one name at the same time. One of them gets it.
async fn two_clients(ctx: &SimContext, client: &Client<SimProviders>) -> SimulationResult<()> {
    let ask = async |client: &Client<SimProviders>| {
        let (of, name, id) = (
            client.namespace(NamespacePath::default_of(acme())),
            orders(),
            request(ctx),
        );
        settled(ctx, || of.create_as(&name, id)).await
    };
    let other = with_client(ctx, Patience::DEFAULT, ask);
    let (one, other) = join(ask(client), other).await;
    let id = match (one?, other?) {
        (Ok(id), Err(ClientError::NameTaken)) | (Err(ClientError::NameTaken), Ok(id)) => id,
        both => return Err(failed(format!("one name: {both:?}"))),
    };
    let listed = client
        .namespace(NamespacePath::default_of(acme()))
        .list()
        .await
        .map_err(failed)?;
    assert_eq!(listed, [(orders(), id)]);
    nothing_in_paros(ctx, client).await
}

/// A client gets no name of Paros, and nothing in the tenant `paros`.
async fn nothing_in_paros(ctx: &SimContext, client: &Client<SimProviders>) -> SimulationResult<()> {
    let paros = TenantName::paros();
    let id = request(ctx);
    let tenant = settled(ctx, || client.create_tenant_as(&paros, id)).await?;
    assert!(
        matches!(tenant, Err(ClientError::ReservedName)),
        "{tenant:?}"
    );
    let known = client.tenants().await.map_err(failed)?;
    let of_paros = known.iter().filter(|one| one.owner == Owner::Paros);
    assert!(of_paros.map(|one| &one.name).eq([&paros]), "{known:?}");
    let namespaces = client.namespaces(&paros).await.map_err(failed)?;
    let [own] = namespaces.as_slice() else {
        return Err(failed(format!("one namespace of paros: {namespaces:?}")));
    };
    assert!(own.pinned, "{own:?}");
    let path = NamespacePath {
        tenant: paros.clone(),
        namespace: NamespaceName::new("mine").expect("a name"),
    };
    let namespace = settled(ctx, || client.create_namespace_as(&path, id)).await?;
    assert!(
        matches!(namespace, Err(ClientError::OfParos)),
        "{namespace:?}"
    );
    let path = NamespacePath {
        tenant: paros,
        namespace: own.name.clone(),
    };
    let (of, name) = (client.namespace(path), JournalName::control());
    let journal = settled(ctx, || of.create_as(&name, id)).await?;
    assert!(matches!(journal, Err(ClientError::OfParos)), "{journal:?}");
    let listed = of.list().await.map_err(failed)?;
    let listed = listed.iter().map(|(name, _)| name);
    assert!(listed.eq([&name, &JournalName::election()]));
    let opened = of.open(&name).await.map(|_| ());
    assert!(matches!(opened, Err(ClientError::OfParos)), "{opened:?}");
    on_journal(&of, &name, async |journal| only_read(journal).await).await?;
    person_in_paros(ctx, own.name.as_str()).await
}

/// What a person sees of the namespace `own` of Paros with `parosctl`.
async fn person_in_paros(ctx: &SimContext, own: &str) -> SimulationResult<()> {
    let of = format!("paros/{own}");
    let (control, election) = (format!("{of}/control"), format!("{of}/election"));
    let listed = parosctl(ctx, &["journal", "list", "paros"]).await?;
    assert_eq!(listed, Ok(format!("JOURNAL\n{control}\n{election}\n")));
    let read = parosctl(ctx, &["journal", "read", &control, "--limit", "1"]).await?;
    assert!(read.as_ref().is_ok_and(|text| !text.is_empty()), "{read:?}");
    for words in [
        ["journal", "status", &control],
        ["tenant", "status", "paros"],
    ] {
        let status = parosctl(ctx, &words).await?;
        assert!(status.is_ok(), "{words:?}: {status:?}");
    }
    let mine = format!("{of}/mine");
    let nowhere = "acme/nowhere/orders";
    let unknown = "namespace acme/nowhere does not exist";
    for (words, error) in [
        (
            &["journal", "create", &mine][..],
            "this tenant belongs to paros itself",
        ),
        (
            &["journal", "write", &control, "foreign"],
            "this journal belongs to paros itself: you only read it",
        ),
        (
            &["journal", "claim", &election],
            "this journal belongs to paros itself: you only read it",
        ),
        (
            &["journal", "release", &election],
            "this journal belongs to paros itself: you only read it",
        ),
        (&["journal", "create", nowhere], unknown),
        (&["journal", "read", nowhere], unknown),
    ] {
        let refused = parosctl(ctx, words).await?;
        assert!(
            refused.as_ref().is_err_and(|text| text.contains(error)),
            "{words:?}: {refused:?}"
        );
    }
    Ok(())
}

/// A person reads a journal of Paros, and each call that changes it is refused
/// before it sends something.
async fn only_read(journal: &mut Journal<'_, SimProviders>) -> SimulationResult<()> {
    let view = journal.view().await.map_err(failed)?;
    let read = journal.read(view.first_seq, view.next_seq).await;
    assert!(!read.map_err(failed)?.is_empty(), "the state of the cell");
    let writer = view.leader.expect("the controller leads");
    let record = || vec![Value::from(b"foreign")];
    let refused = [
        journal.append(record()).await.map(|_| ()),
        journal.take_over().await.map(|_| ()),
        journal.release(writer).await.map(|_| ()),
        journal.write(record()).await.map(|_| ()),
        journal.handle().map(|_| ()),
    ];
    let is_refused = |one: &Result<(), JournalError>| matches!(one, Err(JournalError::OfParos));
    assert!(refused.iter().all(is_refused), "{refused:?}");
    Ok(())
}

/// The first machine that the client knows is dead.
async fn dead_machine(
    ctx: &SimContext,
    machines: &Machines,
    client: &Client<SimProviders>,
    asks_the_first: bool,
) -> SimulationResult<()> {
    let dead = ctx.random().random_range(1..MACHINES + 1);
    machines.lock().down.insert(ip(socket(dead)));
    ctx.time().sleep(2 * POLL).await.map_err(failed)?;
    let mut known = vec![socket(dead)];
    if !asks_the_first {
        known.extend(sockets().filter(|other| *other != socket(dead)));
    }
    let client = client.reaching(known, OWES);
    let of = client.namespace(NamespacePath::default_of(acme()));
    let created = create(ctx, &of, &orders()).await;
    created.map_err(|error| failed(format!("dead machine: {error}")))?;
    let read = write(&of, &orders(), "one").await?;
    assert_eq!(read, [value("one")]);
    Ok(())
}

/// A machine that no other machine reaches never says that a new journal is
/// not there.
async fn old_state(
    ctx: &SimContext,
    machines: &Machines,
    client: &Client<SimProviders>,
    trusts_silence: bool,
) -> SimulationResult<()> {
    let cut = socket(ctx.random().random_range(1..MACHINES + 1));
    machines.lock().trusts_silence = trusts_silence.then(|| ip(cut));
    let others: Vec<_> = sockets().filter(|other| *other != cut).collect();
    // The machine knows the tenant.
    let alone = client.reaching(vec![cut], ONCE);
    let listed = settled(ctx, || alone.tenants()).await?;
    let listed = listed.map_err(failed)?;
    let people = listed.iter().filter(|one| one.owner == Owner::Person);
    assert!(people.map(|one| &one.name).eq([&acme()]), "{listed:?}");

    let pairs = |others: &[SocketAddr]| -> Vec<_> {
        others.iter().map(|other| (ip(cut), ip(*other))).collect()
    };
    machines.cut(ctx, pairs(&others), LONG).await?;
    let creator = client.reaching(others.clone(), Patience::DEFAULT);
    let id = create(
        ctx,
        &creator.namespace(NamespacePath::default_of(acme())),
        &orders(),
    )
    .await?;

    // The client that created the journal names the position of the creation
    // in its calls. That alone protects it from a machine that trusts
    // silence, so the control is red only by the client that knows nothing.
    let creator = creator.reaching(vec![cut], ONCE);
    for (who, asks) in [("the creator", &creator), ("a new client", &alone)] {
        // The machine says it three times. A lost connection gives no answer
        // to a client that asks one time, so it asks again.
        let (end, mut said) = (ctx.time().now() + HEALS, 0);
        while said < 3 {
            match asks
                .namespace(NamespacePath::default_of(acme()))
                .describe(&orders())
                .await
            {
                Err(ClientError::NotReady) => said += 1,
                Err(ClientError::NoAnswer) if ctx.time().now() < end => {}
                other => return Err(failed(format!("old state: {who} gets {other:?}"))),
            }
        }
    }
    // The next machine answers.
    let mut all = vec![cut];
    all.extend(&others);
    let all = client.reaching(all, Patience::DEFAULT);
    let found = all
        .namespace(NamespacePath::default_of(acme()))
        .describe(&orders())
        .await;
    assert_eq!(found.map_err(failed)?.booking().journal, id);

    machines.cut(ctx, pairs(&others), Duration::ZERO).await?;
    let (of, name) = (alone.namespace(NamespacePath::default_of(acme())), orders());
    let found = settled(ctx, || of.describe(&name));
    assert_eq!(found.await?.map_err(failed)?.booking().journal, id);
    Ok(())
}

/// A program that opened a journal goes on after the journal replaced a dead
/// member.
async fn heals(
    ctx: &SimContext,
    machines: &Machines,
    client: &Client<SimProviders>,
) -> SimulationResult<()> {
    let of = client.namespace(NamespacePath::default_of(acme()));
    create(ctx, &of, &orders()).await?;
    let described = of.describe(&orders()).await.map_err(failed)?;
    let members = &described.booking().nodes.members;
    let nth = ctx.random().random_range(0..members.len());
    let (dead, machine) = members.iter().nth(nth).expect("a member");
    on_journal(&of, &orders(), async |journal| {
        journal.take_over().await.map_err(failed)?;
        journal.write(vec![value("one")]).await.map_err(failed)?;
        let opened = journal.handle().map_err(failed)?.clone();
        let machine = ip(described.machines()[machine]);
        machines.lock().down.insert(machine);
        let end = ctx.time().now() + HEALS;
        loop {
            if let Ok(now) = opened.members().await
                && !now.moving
                && !now.members.contains(dead)
            {
                assert_eq!(now.members.len(), members.len());
                break;
            }
            if ctx.time().now() >= end {
                return Err(failed("heals: the dead member is still in force"));
            }
            ctx.time().sleep(POLL).await.map_err(failed)?;
        }
        journal.write(vec![value("two")]).await.map_err(failed)?;
        // The handle of the start still gets answers, so the program did not
        // open the journal again.
        let page = opened.read(Seq(0), 10).await;
        let page = page.map_err(|error| failed(format!("heals: {error:?}")))?;
        assert_eq!(page.records, [value("one"), value("two")]);
        Ok(())
    })
    .await
}

/// Two members of the grid of the control journal are cut from the cell: no
/// column or no row is whole, and one spare node replaces only one of them. A
/// journal that loses one member of each set goes on, and no journal can be
/// created.
async fn no_controller(
    ctx: &SimContext,
    machines: &Machines,
    client: &Client<SimProviders>,
) -> SimulationResult<()> {
    let plan = parosd::join::plan(client.calls()).await.map_err(failed)?;
    let control = plan.control().nodes.members.values();
    let control: Vec<String> = control.map(|id| ip(plan.machines()[id])).collect();
    let of = client.namespace(NamespacePath::default_of(acme()));
    let two = |one: usize| (0..one).map(move |other| [one, other]);
    let pairs = (0..control.len()).flat_map(two);
    let pairs: Vec<_> = pairs.map(|pair| pair.map(|at| &control[at])).collect();
    // The two members to cut, and a journal that loses at most one node and one
    // matchmaker with them.
    let mut found = None;
    for n in 0..10 {
        let name = journal(&format!("orders-{n}"));
        create(ctx, &of, &name).await?;
        let described = of.describe(&name).await.map_err(failed)?;
        let on = |members: Vec<&MachineId>| -> BTreeSet<_> {
            let members = members.into_iter();
            members.map(|id| ip(described.machines()[id])).collect()
        };
        let booking = described.booking();
        let roles = [
            on(booking.nodes.members.values().collect()),
            on(booking.matchmakers.members.values().collect()),
        ];
        let goes_on = |cut: &&[&String; 2]| {
            (roles.iter()).all(|members| !cut.iter().all(|one| members.contains(*one)))
        };
        if let Some(cut) = pairs.iter().find(goes_on) {
            found = Some((name, cut.map(String::clone), described));
            break;
        }
    }
    let (name, cut, described) = found.expect("five machines have such a journal");
    // A machine learns of a new journal from the control journal, which does
    // not answer in the cut.
    started(ctx, machines, client, &[described]).await?;
    let pairs: Vec<_> = (cut.iter())
        .flat_map(|one| sockets().map(move |other| (one.clone(), ip(other))))
        .filter(|(one, other)| one != other)
        .collect();
    machines.cut(ctx, pairs.clone(), LONG).await?;

    let request = request(ctx);
    let late = journal("late");
    let ends = client.reaching(sockets().collect(), OWES);
    let ends = ends.namespace(NamespacePath::default_of(acme()));
    let created = ends.create_as(&late, request).await;
    if !matches!(created, Err(ClientError::NotReady)) {
        return Err(failed(format!("no controller: create gives {created:?}")));
    }
    for n in 1..4 {
        let read = write(&of, &name, &format!("{n}")).await;
        let read = read.map_err(|error| failed(format!("no controller: {error}")))?;
        assert_eq!(read.len(), n);
    }

    machines.cut(ctx, pairs, Duration::ZERO).await?;
    let created = settled(ctx, || of.create_as(&late, request));
    created.await?.map(|_| ()).map_err(failed)
}

/// The time of a `status` ends between the answer with the members of a journal
/// and the one with its records. The members stay known.
async fn status_time(ctx: &SimContext, client: &Client<SimProviders>) -> SimulationResult<()> {
    let of = client.namespace(NamespacePath::default_of(acme()));
    create(ctx, &of, &orders()).await?;
    let read = write(&of, &orders(), "one").await;
    read.map_err(|error| failed(format!("status time: {error}")))?;
    // From no time at all to enough for every call. The two answers can be close,
    // so each round looks two times closer.
    for round in 0..8 {
        let step = Duration::from_millis(5) / (1 << round);
        for n in 0.. {
            let facts = gather(client, step * n).await;
            let named = facts.tenants.iter().flat_map(BTreeMap::values).flatten();
            let mut all = vec![&facts.control, &facts.election];
            all.extend(named.flat_map(BTreeMap::values));
            let short = |fact: &&JournalFact| fact.members.is_some() && fact.records.is_none();
            if all.iter().any(short) {
                return Ok(());
            }
            // The two journals of the cell, and the created one.
            if all.len() == 3 && all.iter().all(|fact| fact.records.is_some()) {
                break;
            }
        }
    }
    Err(failed("status time: no status has members and no records"))
}

/// A machine names a map newer than the one that each machine gives: the one that had it is
/// gone. A call of the universe ends in its patience, and does not ask without a pause.
async fn lost_map(ctx: &SimContext) -> SimulationResult<()> {
    with_runtime(ctx, OWES, async |_, universe, _| {
        calls_a_lost_map(ctx, universe).await
    })
    .await
}

async fn calls_a_lost_map(
    ctx: &SimContext,
    universe: &Universe<SimProviders>,
) -> SimulationResult<()> {
    let total = OWES.total.expect("it has an end");
    let map = universe.map().await.map_err(failed)?;
    let newer = map.version() + 1;
    let runs = AtomicUsize::new(0);
    let began = ctx.time().now();
    let path = NamespacePath::default_of(acme());
    let ended = universe.call(&path, async |_| {
        runs.fetch_add(1, Ordering::Relaxed);
        Err::<(), _>(ClientError::NotHere(newer))
    });
    let ended = ended.await;
    let took = ctx.time().now().saturating_sub(began);
    let most = total.as_nanos() / Patience::DEFAULT.pause.as_nanos() + 1;
    let runs = runs.into_inner();
    if !matches!(ended, Err(ClientError::NotReady)) || took > total * 2 || runs as u128 > most {
        return Err(failed(format!(
            "lost map: {ended:?} after {runs} runs and {took:?}"
        )));
    }
    Ok(())
}

/// Waits until the machines that say that they are the controller, and the ones that
/// count the machines, are what `holds` asks for.
async fn office(
    ctx: &SimContext,
    machines: &Machines,
    what: &str,
    holds: impl Fn(&[String], &[String]) -> bool,
) -> SimulationResult<()> {
    let end = ctx.time().now() + HEALS;
    loop {
        let controllers = machines.say(CONTROLLER.definition());
        let counting = machines.say(MACHINES_SEEN.definition());
        if holds(&controllers, &counting) {
            return Ok(());
        }
        if ctx.time().now() >= end {
            return Err(failed(format!(
                "{what}: {controllers:?} say that they are the controller, and \
                 {counting:?} count the machines"
            )));
        }
        ctx.time().sleep(POLL).await.map_err(failed)?;
    }
}

/// The controller loses its lease in silence, and nobody asks it for anything. With
/// `takeover` it is cut from the other machines until another machine has its place.
/// Else its beats go on and only its reads of the journal of the election have no
/// answer, so its session stays open and it gets its term again. Then only one machine
/// says that it is the controller, and counts the machines.
async fn cut_controller(
    ctx: &SimContext,
    machines: &Machines,
    takeover: bool,
) -> SimulationResult<()> {
    let old = machines.lock().led.last().cloned();
    let old = old.expect("a controller made the tenant");
    let others = sockets().map(ip).filter(|other| *other != old);
    let pairs: Vec<_> = others.map(|other| (old.clone(), other)).collect();
    if takeover {
        machines.cut(ctx, pairs.clone(), LONG).await?;
    } else {
        machines.lock().blind = Some(old.clone());
    }
    office(ctx, machines, "no lease", |controllers, counting| {
        !controllers.contains(&old) && !counting.contains(&old)
    })
    .await?;
    let alone = |one: &String, controllers: &[String], counting: &[String]| {
        [controllers, counting]
            .iter()
            .all(|says| *says == [one.clone()])
    };
    if takeover {
        office(ctx, machines, "takeover", |controllers, counting| {
            let new = machines.lock().led.last().cloned();
            new.is_some_and(|new| new != old && alone(&new, controllers, counting))
        })
        .await?;
        return machines.cut(ctx, pairs, Duration::ZERO).await;
    }
    let led = machines.lock().led.clone();
    machines.lock().blind = None;
    office(ctx, machines, "the same term", |controllers, counting| {
        alone(&old, controllers, counting)
    })
    .await?;
    let now = machines.lock().led.clone();
    if now != led {
        return Err(failed(format!(
            "cut controller: {now:?} asked for the control journal, and it was {led:?}"
        )));
    }
    Ok(())
}

/// The disk of the machine of the controller takes longer than a term lives to make a
/// store of a new journal. The machine waits for it, and its controller goes on in
/// its term.
async fn slow_store(
    ctx: &SimContext,
    machines: &Machines,
    client: &Client<SimProviders>,
    rpc: &RpcHandle<SimProviders>,
    candidate_waits: bool,
) -> SimulationResult<()> {
    let of = client.namespace(NamespacePath::default_of(acme()));
    create(ctx, &of, &orders()).await?;
    let led = machines.lock().led.clone();
    {
        let mut faults = machines.lock();
        faults.slow = led.last().cloned();
        faults.candidate_waits = candidate_waits;
    }
    create(ctx, &of, &journal("late")).await?;
    beats_a_slow_machine(ctx, machines, client, rpc).await?;
    let end = ctx.time().now() + HEALS;
    while machines.lock().waited == 0 {
        if ctx.time().now() >= end {
            return Err(failed("slow store: the machine made no store"));
        }
        ctx.time().sleep(POLL).await.map_err(failed)?;
    }
    machines.lock().slow = None;
    let now = machines.lock().led.clone();
    if now != led {
        return Err(failed(format!(
            "slow store: {now:?} asked for the control journal, and it was {led:?}"
        )));
    }
    Ok(())
}

/// One machine is slow to make its first stores, which `cell init` waits for. It
/// serves nothing in that time. Its register answers, and knows its cell, and the machine
/// gives its report.
async fn slow_start(
    ctx: &SimContext,
    machines: &Machines,
    client: &Client<SimProviders>,
    rpc: &RpcHandle<SimProviders>,
) -> SimulationResult<()> {
    machines.lock().slow = Some(ip(socket(ctx.random().random_range(1..MACHINES + 1))));
    let forms = async {
        let end = ctx.time().now() + HEALS;
        while let Err(error) = client.init(WriteLimits::DEFAULT).await {
            if ctx.time().now() >= end {
                return Err(failed(error));
            }
            ctx.time().sleep(POLL).await.map_err(failed)?;
        }
        Ok(())
    };
    let beats = async {
        beats_a_slow_machine(ctx, machines, client, rpc).await?;
        machines.lock().slow = None;
        Ok(())
    };
    try_join(forms, beats).await.map(|_| ())
}

/// The slow machine takes a beat of the election and gives its report while it waits for
/// its disk.
async fn beats_a_slow_machine(
    ctx: &SimContext,
    machines: &Machines,
    client: &Client<SimProviders>,
    rpc: &RpcHandle<SimProviders>,
) -> SimulationResult<()> {
    let slow = machines.lock().slow.clone().expect("a slow machine");
    let slow = sockets().find(|at| ip(*at) == slow).expect("its address");
    let at = BootstrapAddress::Resolved(slow);
    let target = WellKnownRef::<Beat>::new(at, REGISTER, AccessClass::Public);
    let calls = target.at(slow).bind(rpc);
    // Before the client found the cell, the register refuses a call for no cell.
    let (cell, right) = match client.calls().cell() {
        Some(cell) => (cell.0, Status::Done),
        None => (0, Status::OtherCell),
    };
    let request = BeatRequest {
        cell,
        ..BeatRequest::default()
    };
    let end = ctx.time().now() + HEALS;
    while ctx.time().now() < end {
        machines.until(ctx, |faults| faults.waits_for_disk).await?;
        let reply = calls.try_get_reply(&request).await;
        let heard = client.calls().hears(slow).await;
        if machines.lock().waits_for_disk
            && let (Ok(reply), Heard::Report(_)) = (reply, heard)
        {
            return match reply.status() {
                status if status == right => Ok(()),
                other => Err(failed(format!("register: a slow machine says {other:?}"))),
            };
        }
        ctx.time().sleep(POLL).await.map_err(failed)?;
    }
    Err(failed(
        "register: a slow machine gives no answer or no report",
    ))
}

/// `losses` machines of the cell stop for good, any of them, each one after the cell healed
/// from the loss before and each journal has its spares again. After each loss, a
/// controller still creates a tenant, and a journal keeps its records and takes one more.
async fn machines_die(
    ctx: &SimContext,
    machines: &Machines,
    client: &Client<SimProviders>,
    losses: usize,
) -> SimulationResult<()> {
    let plan = parosd::join::plan(client.calls()).await.map_err(failed)?;
    let mut left: Vec<_> = plan.machines().keys().copied().collect();
    let of = client.namespace(NamespacePath::default_of(acme()));
    create(ctx, &of, &orders()).await?;
    let mut records = Vec::new();
    for nth in 1..=losses {
        let machine = left.swap_remove(ctx.random().random_range(0..left.len()));
        refilled(ctx, machines, client, left.len() + 1).await?;
        whole(ctx, machines, client).await?;
        machines.lock().down.insert(ip(plan.machines()[&machine]));
        // A leader that a loss leaves with too few registers still leads for a lease.
        let sleep = ctx.time().sleep(2 * Config::DEFAULT.timeout);
        sleep.await.map_err(failed)?;
        if nth > 1 {
            // Now just a majority of the first registers is left. A controller that cannot
            // change them gives its turn up again and again, often after a few seconds. So
            // on a slow disk a creation seldom ends in one term.
            machines.lock().writes_wait = Duration::from_secs(5);
        }
        let name = tenant(&format!("after-{nth}"));
        let created = create_tenant(ctx, client, &name).await;
        created.map_err(|error| failed(format!("machines die: after loss {nth}: {error}")))?;
        machines.lock().writes_wait = Duration::ZERO;
        let record = format!("after-{nth}");
        records.push(value(&record));
        let read = write(&of, &orders(), &record).await?;
        if read != records {
            let why = format!("machines die: after loss {nth}, the journal holds {read:?}");
            return Err(failed(why));
        }
    }
    Ok(())
}

/// The machine that is down comes back, although other machines have the seats of its nodes
/// and of its matchmakers. Waits until the cell took them out, and until the machine holds
/// the store of no node and no matchmaker but the ones that the cell booked on it since.
async fn voters_leave(
    ctx: &SimContext,
    machines: &Machines,
    client: &Client<SimProviders>,
) -> SimulationResult<()> {
    let back = machines.lock().down.pop_first().expect("a dead machine");
    let stores = |machines: &Machines| machines.lock().voters[&back].clone();
    let old = stores(machines);
    let of = |kind: &str| old.iter().any(|store| store.contains(kind));
    assert!(
        of("-node-") && of("-matchmaker-"),
        "it has a node and a matchmaker of some journal: {old:?}"
    );
    let end = ctx.time().now() + HEALS;
    loop {
        let journals = every_journal(ctx, client).await?;
        let mut booked = BTreeSet::new();
        let mut left = 0;
        for one in &journals {
            let booking = one.booking();
            left += booking.nodes.left.len() + booking.matchmakers.left.len();
            let here = booking.tasks();
            let here = here.filter(|(role, on)| {
                matches!(role, Role::Node(_) | Role::Matchmaker(_))
                    && ip(one.machines()[on]) == back
            });
            booked.extend(here.map(|(role, _)| {
                let task = Task {
                    tenant: booking.tenant,
                    journal: booking.journal,
                    role,
                };
                task.name()
            }));
        }
        let now = stores(machines);
        if left == 0 && now.is_disjoint(&old) && now.is_subset(&booked) {
            return Ok(());
        }
        if ctx.time().now() >= end {
            let why = format!("old voters: {left} are booked, and {back} holds {now:?}");
            return Err(failed(why));
        }
        ctx.time().sleep(POLL).await.map_err(failed)?;
    }
}

/// Waits until `up` machines are enough for each journal, or carry as many seats of its
/// nodes, and of its matchmakers, as it had at its birth.
async fn refilled(
    ctx: &SimContext,
    machines: &Machines,
    client: &Client<SimProviders>,
    up: usize,
) -> SimulationResult<()> {
    let end = ctx.time().now() + HEALS;
    let wants = |members: usize| up.min(members + Shape::SPARES);
    loop {
        let down = machines.lock().down.clone();
        let short = every_journal(ctx, client)
            .await?
            .into_iter()
            .find_map(|one| {
                let booking = one.booking();
                let runs = |on: &MachineId| !down.contains(&ip(one.machines()[on]));
                let nodes = booking.nodes.held().filter(|(_, on)| runs(on)).count();
                let matchmakers = booking
                    .matchmakers
                    .held()
                    .filter(|(_, on)| runs(on))
                    .count();
                let is_short = nodes < wants(booking.nodes.members.len())
                    || matchmakers < wants(booking.matchmakers.members.len());
                is_short.then(|| {
                    format!("spares: {nodes} nodes and {matchmakers} matchmakers on {up} machines, {down:?} down: {booking:?}")
                })
            });
        let Some(why) = short else {
            return Ok(());
        };
        if ctx.time().now() >= end {
            return Err(failed(why));
        }
        ctx.time().sleep(POLL).await.map_err(failed)?;
    }
}

/// Each machine with a batcher of a journal stops, one after the other, until the cell
/// gave its batcher to another one. In the end no batcher is where it was when the program
/// opened the journal. The program writes with the handle that it has.
async fn batchers_move(
    ctx: &SimContext,
    machines: &Machines,
    client: &Client<SimProviders>,
    keeps_places: bool,
    first_is_stale: bool,
) -> SimulationResult<()> {
    let of = client.namespace(NamespacePath::default_of(acme()));
    let name = orders();
    create(ctx, &of, &name).await?;
    let describe = || of.describe(&name);
    let born = settled(ctx, describe).await?.map_err(failed)?;
    // A client that has the newest description waits for the next one, as soon as the
    // machine that it asks read the journal.
    let asked = OpenRequest {
        tenant: acme().to_string(),
        namespace: NamespaceName::default().to_string(),
        name: name.to_string(),
        known: Some(born.booking().version()),
        ..OpenRequest::default()
    };
    let end = ctx.time().now() + HEALS;
    loop {
        let from = ctx.time().now();
        let answer = client.calls().catalog(|at| at.open(), &asked).await;
        answer.map_err(failed)?;
        let now = ctx.time().now();
        if now.saturating_sub(from) >= WAITS {
            break;
        }
        if now >= end {
            return Err(failed("batchers: an open with nothing new does not wait"));
        }
        ctx.time().sleep(POLL).await.map_err(failed)?;
    }
    // The place of each batcher, by its index.
    let of_batchers = |journal: &Description| -> Vec<SocketAddr> {
        let tasks = journal.booking().tasks();
        let batchers = tasks.filter(|(role, _)| matches!(role, Role::Batcher(_)));
        batchers.map(|(_, on)| journal.machines()[&on]).collect()
    };
    let all: Vec<_> = (1..=MACHINES).map(socket).collect();
    let has_one = of_batchers(&born);
    let stale = all.iter().find(|at| !has_one.contains(at));
    let stale = *stale.expect("a machine with no batcher");
    let others = all.iter().filter(|at| **at != stale);
    // The test itself asks no stale machine.
    let looks = client.reaching(others.clone().copied().collect(), Patience::DEFAULT);
    let looks_at = looks.namespace(NamespacePath::default_of(acme()));
    let describe = || looks_at.describe(&name);
    let work = async |handle: &JournalHandle<SimProviders>| {
        let first = handle.append(vec![value("one")]).await;
        first.map_err(|error| failed(format!("batchers: {error:?}")))?;
        if first_is_stale {
            machines.lock().stale = Some(ip(stale));
        }
        for (index, at) in of_batchers(&born).into_iter().enumerate() {
            // The one before comes back only now: a machine that starts runs its old
            // batcher until it reads that it moved, so the last one stays away.
            machines.lock().down.clear();
            whole(ctx, machines, &looks).await?;
            machines.lock().down.insert(ip(at));
            let end = ctx.time().now() + HEALS;
            loop {
                let now = settled(ctx, describe).await?.map_err(failed)?;
                if of_batchers(&now)[index] != at {
                    break;
                }
                if ctx.time().now() >= end {
                    return Err(failed(format!("batchers: {at} keeps its batcher")));
                }
                ctx.time().sleep(POLL).await.map_err(failed)?;
            }
            whole(ctx, machines, &looks).await?;
        }
        // A person sees why each of them moved.
        let printed = parosctl(ctx, &["cell", "history"]).await?.map_err(failed)?;
        for at in of_batchers(&born) {
            let told = printed.lines().any(|line| {
                line.contains(&format!(": batcher goes from {at} to "))
                    && line.ends_with(&format!("because {at} was lost"))
            });
            if !told {
                return Err(failed(format!("batchers: no reason for {at}: {printed}")));
            }
        }
        let end = ctx.time().now() + HEALS;
        while handle.append(vec![value("two")]).await.is_err() {
            if ctx.time().now() >= end {
                return Err(failed("batchers: the open journal takes no write"));
            }
        }
        machines.lock().down.clear();
        machines.lock().stale = None;
        Ok(())
    };
    if keeps_places {
        let (handle, receiver) = client.handle(born.config()).map_err(failed)?;
        return match select(pin!(work(&handle)), pin!(receiver.run())).await {
            Either::Left((ended, _)) => ended,
            Either::Right((error, _)) => Err(failed(error)),
        };
    }
    let list = [stale].into_iter().chain(others.copied()).collect();
    let its_own = client.reaching(list, Patience::DEFAULT);
    let its_own = its_own.namespace(NamespacePath::default_of(acme()));
    let of = if first_is_stale { &its_own } else { &of };
    on_journal(of, &name, async |journal| {
        let handle = journal.handle().map_err(failed)?.clone();
        work(&handle).await
    })
    .await
}

/// Waits until no machine that is down holds a member in force of a journal of the
/// cell, or has the place of another task of it.
async fn whole(
    ctx: &SimContext,
    machines: &Machines,
    client: &Client<SimProviders>,
) -> SimulationResult<()> {
    let end = ctx.time().now() + HEALS;
    loop {
        let facts = gather(client, LONGEST).await;
        let moves = |fact: &JournalFact| fact.members.as_ref().is_none_or(|now| now.moving);
        let is_member = |role: &RoleLine| !role.spare && role.duty != Duty::Controller;
        let down = machines.lock().down.clone();
        let heals = |line: &JournalLine| {
            let roles = line.roles.iter().flatten();
            line.roles.is_none()
                || roles
                    .filter(|role| is_member(role))
                    .any(|role| down.contains(&ip(role.socket)))
        };
        let journals = report(&facts).journals;
        if !moves(&facts.control) && !moves(&facts.election) && !journals.iter().any(heals) {
            return Ok(());
        }
        if ctx.time().now() >= end {
            return Err(failed(format!("{down:?} are still in force")));
        }
        ctx.time().sleep(POLL).await.map_err(failed)?;
    }
}

fn red(case: Case) -> Option<(u64, String)> {
    let machines = Machines::default();
    let program = Program(machines.clone(), case);
    let count = match case {
        Case::MachinesDie { .. } => 6,
        Case::SparesDie { .. } | Case::VotersLeave => 8,
        _ => MACHINES,
    };
    cell::red_with(count, &machines, |simulation| simulation.workload(program))
}

fn holds(case: Case) {
    cell::holds(&format!("{case:?}"), || red(case), 4);
}

fn turns_red(case: Case, rule: &str) {
    cell::turns_red(&format!("{case:?}"), || red(case), rule, &[]);
}

#[test]
fn two_tenants_use_one_name() {
    holds(Case::TwoTenants {
        by_name_alone: false,
    });
}

#[test]
fn a_journal_that_is_found_by_its_name_alone_turns_red() {
    let case = Case::TwoTenants {
        by_name_alone: true,
    };
    turns_red(case, "tenants:");
}

#[test]
fn create_answer_is_lost() {
    holds(Case::LostAnswer { new_request: false });
}

#[test]
fn a_repeat_under_a_new_request_id_turns_red() {
    let taken = format!("repeat: {}", ClientError::NameTaken);
    turns_red(Case::LostAnswer { new_request: true }, &taken);
}

#[test]
fn two_namespaces_use_one_name() {
    holds(Case::TwoNamespaces { new_request: false });
}

#[test]
fn a_namespace_under_a_new_request_id_turns_red() {
    let taken = format!("repeat: {}", ClientError::NameTaken);
    turns_red(Case::TwoNamespaces { new_request: true }, &taken);
}

#[test]
fn two_clients_create_one_name() {
    holds(Case::TwoClients);
}

#[test]
fn client_knows_one_dead_machine() {
    holds(Case::DeadMachine {
        asks_the_first: false,
    });
}

#[test]
fn a_client_that_asks_only_its_first_machine_turns_red() {
    let case = Case::DeadMachine {
        asks_the_first: true,
    };
    let silent = format!(
        "dead machine: Invalid simulation state: {}",
        ClientError::NoAnswer
    );
    turns_red(case, &silent);
}

#[test]
fn machine_reads_an_old_state() {
    holds(Case::OldState {
        trusts_silence: false,
    });
}

#[test]
fn a_machine_that_trusts_a_silent_control_journal_turns_red() {
    let case = Case::OldState {
        trusts_silence: true,
    };
    turns_red(case, "old state: a new client gets Err(NotFound)");
}

#[test]
fn open_while_the_journal_heals() {
    holds(Case::Heals);
}

#[test]
fn journal_goes_on_with_no_controller() {
    holds(Case::NoController);
}

#[test]
fn a_controller_with_no_lease_leaves_its_office() {
    holds(Case::CutController { takeover: true });
}

#[test]
fn a_controller_that_gets_its_term_again_says_so() {
    holds(Case::CutController { takeover: false });
}

#[test]
fn status_keeps_the_members_when_its_time_ends() {
    holds(Case::StatusTime);
}

#[test]
fn a_map_that_no_machine_has_ends_the_call_in_time() {
    holds(Case::LostMap);
}

#[test]
fn a_slow_new_store_costs_the_controller_no_term() {
    holds(Case::SlowStore {
        candidate_waits: false,
    });
}

#[test]
fn a_register_answers_while_its_machine_starts_on_a_slow_disk() {
    holds(Case::SlowStart);
}

#[test]
fn a_candidate_that_waits_for_a_slow_new_store_turns_red() {
    let case = Case::SlowStore {
        candidate_waits: true,
    };
    turns_red(case, "asked for the control journal");
}

#[test]
fn a_cell_of_six_goes_on_when_three_machines_die_one_after_the_other() {
    holds(Case::MachinesDie {
        keeps_registers: false,
    });
}

/// A journal has two spares of each kind at its birth, so the losses after the second one
/// need new ones.
#[test]
fn a_cell_of_eight_goes_on_when_four_machines_die_one_after_the_other() {
    holds(Case::SparesDie {
        no_new_spare: false,
    });
}

#[test]
fn a_machine_that_comes_back_deletes_the_stores_of_its_old_nodes_and_matchmakers() {
    holds(Case::VotersLeave);
}

#[test]
fn a_cell_that_gives_no_new_spare_turns_red() {
    let case = Case::SparesDie { no_new_spare: true };
    turns_red(case, "spares: ");
}

#[test]
fn an_election_whose_new_registers_never_land_turns_red() {
    let case = Case::MachinesDie {
        keeps_registers: true,
    };
    turns_red(case, "machines die: after loss 2");
}

#[test]
fn an_open_journal_goes_on_when_each_batcher_moved() {
    holds(Case::BatchersMove {
        keeps_places: false,
        first_is_stale: false,
    });
}

/// The machine that the client asks first answers, with the places that it read before
/// its reads of the control journal got no answer.
#[test]
fn an_open_journal_goes_on_when_its_first_machine_is_stale() {
    holds(Case::BatchersMove {
        keeps_places: false,
        first_is_stale: true,
    });
}

#[test]
fn a_handle_that_keeps_the_old_batchers_turns_red() {
    let case = Case::BatchersMove {
        keeps_places: true,
        first_is_stale: false,
    };
    turns_red(case, "batchers: the open journal takes no write");
}
