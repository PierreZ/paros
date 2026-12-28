//! A program that uses a cell: it creates a tenant and a journal, lists the
//! journals of the tenant, opens one, writes it and reads it.
//!
//! The network, the client and the tasks of the journal are the real ones,
//! under moonpool-sim. The machines are played: the first one answers from a
//! cell that it keeps in memory, and each of the four runs its tasks of the
//! one journal that they know. `parosd` is the real machine.
//!
//! Run it with `cargo run -p paros-client --example client`.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::pin::pin;

use async_trait::async_trait;
use futures::future::{self, BoxFuture, Either, FutureExt};
use futures::lock::Mutex;
use moonpool_rpc::{AccessClass, IncomingRequest, RpcConfig, RpcDriver, RpcHandle};
use moonpool_sim::{
    Process, SimContext, SimProviders, SimulationBuilder, SimulationError, SimulationResult,
    Workload,
};
use paros_client::{
    Client, ClientError, Journal, JournalError, JournalId, JournalName, NamespacePath, Patience,
    RequestId, Seq, TenantName, Value, WriteLimits, rpc_config,
};
use paros_control::cell::{Cell, CellId, CellIds, MachineId, Plan, TenantId, UniverseId};
use paros_journal::config::{Address, JournalConfig};
use paros_journal::numbers::NoMetrics;
use paros_journal::task::{
    TaskError, run_batcher, run_matchmaker, run_node, run_proxy_leader, run_replica, run_unbatcher,
};
use paros_journal_moonpool::address::host;
use paros_journal_moonpool::storage::{JournalConfig as StoreConfig, StoreKind, journal_id};
use paros_journal_moonpool::{
    Bounded, JournalRpc, MatchmakerStore, MoonpoolClock, MoonpoolRandom, NodeStore, SharedDisk,
};
use paros_protocol::{
    Catalog, CatalogServer, CellController, CellControllerServer, CreateNamespaceRequest,
    CreateReply, CreateRequest, CreateTenantRequest, HealthReply, HealthRequest,
    ListNamespacesRequest, ListReply, ListRequest, ListTenantsRequest, Listed, MachinesReply,
    MachinesRequest, MapReply, MapRequest, OpenReply, OpenRequest, PlanReply, PlanRequest,
    RegisterReply, RegisterRequest, ReportReply, ReportRequest, Status, WHERE_IS, WhereIs,
    WhereReply,
};

fn failed(error: impl std::fmt::Display) -> SimulationError {
    SimulationError::InvalidState(error.to_string())
}

/// The machine at `10.0.1.1`, the one that the program knows.
fn socket(n: u8) -> SocketAddr {
    SocketAddr::from(([10, 0, 1, n], 4500))
}

/// The runtime of the process at `me`. Every process of a cell and every
/// client runs with `rpc_config`.
async fn listen(
    ctx: &SimContext,
    me: SocketAddr,
) -> SimulationResult<(RpcDriver<SimProviders>, RpcHandle<SimProviders>, RpcConfig)> {
    let config = rpc_config(WriteLimits::DEFAULT, RpcConfig::default());
    let providers = ctx.providers().clone();
    let listening = RpcDriver::listen(providers, &me.to_string(), config.clone()).await;
    let (driver, rpc) = listening.map_err(failed)?;
    Ok((driver, rpc, config))
}

/// The program.
struct Program;

#[async_trait]
impl Workload for Program {
    fn name(&self) -> &'static str {
        "program"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let me: SocketAddr = format!("{}:6000", ctx.my_ip()).parse().map_err(failed)?;
        let (driver, rpc, config) = listen(ctx, me).await?;
        let journals = JournalRpc::register(&rpc, &config).map_err(failed)?;
        let providers = ctx.providers().clone();
        let machines = vec![socket(1)];
        let client = Client::new(providers, rpc, journals, me, machines, Patience::DEFAULT);
        // The program polls the driver beside its own work.
        match future::select(pin!(use_cell(&client)), pin!(driver.run())).await {
            Either::Left((done, _)) => done.map_err(failed),
            Either::Right((error, _)) => Err(failed(error)),
        }
    }
}

async fn use_cell(client: &Client<SimProviders>) -> Result<(), ClientError> {
    let acme = TenantName::new("acme").expect("a name");
    let tenant = client.namespace(NamespacePath::default_of(acme.clone()));
    let orders = JournalName::new("orders").expect("a name");
    let early = tenant.create(&orders).await;
    assert!(matches!(early, Err(ClientError::UnknownTenant)));
    let first = RequestId(1);
    let tenant_id = client.create_tenant_as(&acme, first).await?;
    println!("create_tenant: tenant {acme} exists");

    let id = tenant.create(&orders).await?;
    println!("create: journal {orders} exists");

    // The answer to an old request does not make the client forget the journal.
    assert_eq!(client.create_tenant_as(&acme, first).await?, tenant_id);

    let again = tenant.create(&orders).await;
    assert!(matches!(again, Err(ClientError::NameTaken)), "{again:?}");
    println!("create again: the name is taken");

    assert_eq!(tenant.list().await?, [(orders.clone(), id)]);
    println!("list: one journal");

    // The program runs `receiving.run()` beside the calls of the journal.
    let (mut journal, receiving) = tenant.journal(&orders).await?;
    let used = pin!(use_journal(&mut journal));
    match future::select(used, pin!(receiving.run())).await {
        Either::Left((used, _)) => used.expect("the journal answers"),
        Either::Right((error, _)) => return Err(ClientError::Runtime(error)),
    }

    let unknown = JournalName::new("unknown").expect("a name");
    let missing = tenant.open(&unknown).await.map(|_| ());
    assert!(matches!(missing, Err(ClientError::NotFound)), "{missing:?}");
    println!("open unknown: no such journal");
    Ok(())
}

/// Writes the journal and reads it.
async fn use_journal(journal: &mut Journal<'_, SimProviders>) -> Result<(), JournalError> {
    let early = journal.write(vec![Value::from(b"early")]).await;
    assert!(matches!(early, Err(JournalError::NotWriter)), "{early:?}");

    let view = journal.take_over().await?;
    assert_eq!(view.next_seq, Seq(0));
    println!("take_over: this program is the writer");

    let records = [b"one", b"two"].map(Value::from);
    let at = journal.write(records.to_vec()).await?;
    assert_eq!(at, Seq(0));
    println!("write: two records from position {}", at.0);

    let end = journal.view().await?.next_seq;
    assert_eq!(journal.read(at, end).await?, records);
    println!("read: the same two records");
    Ok(())
}

/// The first played machine. It keeps the names of one tenant, and each journal
/// has the machines of the control journal.
struct Machine {
    cell: Cell,
    names: Mutex<Names>,
}

#[derive(Default)]
struct Names {
    tenant: Option<String>,
    /// The name of each journal, and the request that created it.
    journals: BTreeMap<String, Vec<u8>>,
}

/// The positions of the two records. The program reads after it wrote both, so
/// a call that does not name the last one gets no answer.
const TENANT_AT: u64 = 0;
const JOURNAL_AT: u64 = 1;

impl Catalog for Machine {
    async fn open(&self, request: OpenRequest) -> OpenReply {
        let known = self.names.lock().await.journals.contains_key(&request.name);
        let status = if request.position != Some(JOURNAL_AT) {
            Status::NotReady
        } else if known {
            Status::Done
        } else {
            Status::NotFound
        };
        OpenReply {
            status: status.into(),
            description: self.cell.describe(self.cell.control()).to_bytes(),
            ..OpenReply::default()
        }
    }

    async fn list(&self, request: ListRequest) -> ListReply {
        if request.position != Some(JOURNAL_AT) {
            return ListReply::default();
        }
        let names = self.names.lock().await;
        let page = names.journals.keys().map(|name| Listed {
            name: name.clone(),
            id: self.cell.control().journal.0,
            ..Listed::default()
        });
        ListReply {
            status: Status::Done.into(),
            page: page.collect(),
            ..ListReply::default()
        }
    }

    fn report(&self, _: ReportRequest) -> impl Future<Output = ReportReply> {
        future::ready(ReportReply::default())
    }

    fn machines(&self, _: MachinesRequest) -> impl Future<Output = MachinesReply> {
        future::ready(MachinesReply::default())
    }

    fn map(&self, _: MapRequest) -> impl Future<Output = MapReply> {
        future::ready(MapReply::default())
    }

    fn plan(&self, _: PlanRequest) -> impl Future<Output = PlanReply> {
        future::ready(PlanReply::default())
    }

    fn list_namespaces(&self, _: ListNamespacesRequest) -> impl Future<Output = ListReply> {
        future::ready(ListReply::default())
    }

    fn list_tenants(&self, _: ListTenantsRequest) -> impl Future<Output = ListReply> {
        future::ready(ListReply::default())
    }
}

impl CellController for Machine {
    async fn create(&self, request: CreateRequest) -> CreateReply {
        let mut names = self.names.lock().await;
        let status = if names.tenant.is_some() && request.position.is_none() {
            Status::NotReady
        } else if names.tenant.as_ref() == Some(&request.tenant) {
            let wanted = request.request;
            let first = names.journals.entry(request.name);
            // An answer can be lost: the same request again is no conflict.
            if *first.or_insert_with(|| wanted.clone()) == wanted {
                Status::Done
            } else {
                Status::NameTaken
            }
        } else {
            Status::UnknownTenant
        };
        let JournalId(id) = self.cell.control().journal;
        CreateReply {
            status: status.into(),
            id,
            position: JOURNAL_AT,
            ..CreateReply::default()
        }
    }

    async fn create_tenant(&self, request: CreateTenantRequest) -> CreateReply {
        self.names.lock().await.tenant = Some(request.name);
        CreateReply {
            status: Status::Done.into(),
            id: 4,
            position: TENANT_AT,
            ..CreateReply::default()
        }
    }

    fn create_namespace(&self, _: CreateNamespaceRequest) -> impl Future<Output = CreateReply> {
        future::ready(CreateReply::default())
    }

    fn register(&self, _: RegisterRequest) -> impl Future<Output = RegisterReply> {
        future::ready(RegisterReply::default())
    }

    fn health(&self, _: HealthRequest) -> impl Future<Output = HealthReply> {
        future::ready(HealthReply::default())
    }
}

/// Runs the tasks that `journal` has on the machine at `me`: a node and a
/// matchmaker, each on a new store, and the ones that keep nothing.
async fn run_tasks(
    ctx: &SimContext,
    journal: &JournalConfig,
    rpc: &RpcHandle<SimProviders>,
    config: &RpcConfig,
    me: SocketAddr,
) -> SimulationResult<()> {
    let is_here = |at: &Address| host(at) == me.to_string();
    let node = journal.nodes.iter().find(|(_, at)| is_here(at));
    let matchmaker = journal.matchmakers.iter().find(|(_, at)| is_here(at));
    let (node, node_at) = node.expect("a node on each machine");
    let (matchmaker, matchmaker_at) = matchmaker.expect("a matchmaker on each machine");
    let network = JournalRpc::register(rpc, config).map_err(failed)?;
    let node_network = network.network(journal, node_at).map_err(failed)?;
    let matchmaker_network = network.network(journal, matchmaker_at).map_err(failed)?;

    let limit = journal.tunables.storage_timeout;
    let disk = Bounded::new(ctx.storage().clone(), ctx.time().clone(), limit);
    let files = StoreConfig::small();
    let id = journal_id(journal.journal, StoreKind::Node, node.0);
    let first = journal.node_config(*node);
    let formatted = NodeStore::format(disk.clone(), "node", id, files.clone(), first);
    formatted.await.map_err(failed)?;
    // The stores of the node and of the replica share the disk of the machine.
    let shared = SharedDisk::default();
    let node_store = NodeStore::new(disk.clone(), "node", id, files.clone(), &shared);
    let id = journal_id(journal.journal, StoreKind::Matchmaker, matchmaker.0);
    let formatted = MatchmakerStore::format(disk.clone(), "matchmaker", id, files.clone());
    formatted.await.map_err(failed)?;
    let matchmaker_store = MatchmakerStore::new(disk.clone(), "matchmaker", id, files.clone());

    let clock = MoonpoolClock(ctx.time().clone());
    let random = MoonpoolRandom(ctx.random().clone());
    let node = run_node(
        journal,
        *node,
        node_store,
        node_network,
        clock.clone(),
        random,
        NoMetrics,
    );
    let matchmaker = run_matchmaker(
        journal,
        *matchmaker,
        matchmaker_store,
        matchmaker_network,
        clock.clone(),
    );
    let here = |tasks: &[Address]| -> Vec<(usize, Address)> {
        let tasks = tasks.iter().cloned().enumerate();
        tasks.filter(|(_, at)| is_here(at)).collect()
    };
    let to = |at: &Address| network.network(journal, at).map_err(failed);
    let mut others: Vec<BoxFuture<'_, Result<(), TaskError>>> = Vec::new();
    for (index, at) in here(&journal.replicas) {
        let id = journal_id(journal.journal, StoreKind::Replica, index as u64);
        let first = journal.replica_config(index);
        let formatted = NodeStore::format(disk.clone(), "replica", id, files.clone(), first);
        formatted.await.map_err(failed)?;
        let store = NodeStore::new(disk.clone(), "replica", id, files.clone(), &shared);
        others.push(run_replica(journal, index, store, to(&at)?, clock.clone(), |_| {}).boxed());
    }
    for (index, at) in here(&journal.proxy_leaders) {
        others.push(run_proxy_leader(journal, index, to(&at)?).boxed());
    }
    for (index, at) in here(&journal.batchers) {
        others.push(run_batcher(journal, index, to(&at)?, clock.clone()).boxed());
    }
    for (index, at) in here(&journal.unbatchers) {
        others.push(run_unbatcher(journal, index, to(&at)?).boxed());
    }
    let ended = Box::pin(future::join3(
        node,
        matchmaker,
        future::try_join_all(others),
    ))
    .await;
    Err(failed(format!("the tasks stopped: {ended:?}")))
}

struct MachineProcess;

#[async_trait]
impl Process for MachineProcess {
    fn name(&self) -> &'static str {
        "machine"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let machines = (1..=4).map(|n| (MachineId(u64::from(n)), socket(n)));
        let ids = CellIds {
            universe: UniverseId(0x0A11),
            cell: CellId(0xCE),
            tenant: TenantId(1),
            control: JournalId(2),
            election: JournalId(3),
        };
        let plan = Plan::new(ids, machines, WriteLimits::DEFAULT).map_err(failed)?;
        let machine = Machine {
            cell: Cell::formed(&plan),
            names: Mutex::default(),
        };
        let at: SocketAddr = format!("{}:4500", ctx.my_ip()).parse().map_err(failed)?;
        let (driver, rpc, config) = listen(ctx, at).await?;
        let journal = machine.cell.describe(machine.cell.control()).config();
        let tasks = run_tasks(ctx, &journal, &rpc, &config, at);
        if at != socket(1) {
            let (driver, tasks) = (pin!(driver.run()), pin!(tasks));
            let life = future::select(driver, tasks);
            future::select(pin!(ctx.shutdown().cancelled()), life).await;
            return Ok(());
        }
        let public = AccessClass::Public;
        let catalog = CatalogServer::register(&rpc, public).map_err(failed)?;
        let controller = CellControllerServer::register(&rpc, public).map_err(failed)?;
        let at = WhereReply {
            catalog: Some(catalog.interface_ref()),
            controller: Some(controller.interface_ref()),
            formation: None,
            cell: Some(plan.cell().0),
        };
        let known = rpc.register_well_known::<WhereIs>(WHERE_IS, public);
        let (_, mut asked) = known.map_err(failed)?;
        let where_is = async {
            while let Some(IncomingRequest { reply, .. }) = asked.recv().await {
                // A caller that left does not read its answer.
                let _ = reply.send(&at);
            }
        };
        let serve = future::join4(
            catalog.serve(&machine),
            controller.serve(&machine),
            where_is,
            tasks,
        );
        let (run, serve) = (pin!(driver.run()), pin!(serve));
        let life = future::select(run, serve);
        future::select(pin!(ctx.shutdown().cancelled()), life).await;
        Ok(())
    }
}

fn main() {
    let report = SimulationBuilder::new()
        .processes(4, || Box::new(MachineProcess))
        .workload(Program)
        .set_iterations(1)
        .run()
        .expect("the simulation is configured");
    assert!(
        report.seeds_failing.is_empty(),
        "a seed failed: {:?}",
        report.failure_causes
    );
}
