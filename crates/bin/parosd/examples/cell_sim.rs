//! `parosctl` against a cell of three machines, on moonpool-rpc under
//! moonpool-sim.
//!
//! The network, the calls, the client and the commands are the real ones. The machines
//! are played: a shared list of commands stands for the control journal, a
//! shared value for the election, machine 1 is always the controller, and no machine runs a task.
//!
//! Machine 1 writes the first creation and dies before it answers. It
//! starts again at the same address, with a new identity. The command asks
//! again under the same request id and gets the journal that exists, and a
//! reference of the first life is refused.
//!
//! Run it with `cargo run -p parosd --example cell_sim`.

use std::net::SocketAddr;
use std::pin::pin;
use std::sync::Arc;

use async_trait::async_trait;
use clap::Parser;
use futures::channel::oneshot;
use futures::future::{self, Either};
use futures::lock::Mutex;
use moonpool_core::{LocalProviders, RandomProvider};
use moonpool_rpc::{
    AccessClass, BootstrapAddress, ErrorReason, IncomingRequest, RpcConfig, RpcDriver, RpcHandle,
    WellKnownRef,
};
use moonpool_sim::{
    Process, SimContext, SimProviders, SimulationBuilder, SimulationError, SimulationResult,
    Workload,
};
use paros_client::{Calls, Client, ClientError, Patience, rpc_config};
use paros_consensus::journal::{JournalId, Seq};
use paros_control::cell::{
    Cell, CellIds, Command, Creation, Done, MachineId, Plan, Refusal, TenantId, WriteLimits,
};
use paros_journal_moonpool::JournalRpc;
use paros_protocol::{
    Catalog, CatalogServer, CellController, CellControllerRef, CellControllerServer, CreateReply,
    CreateRequest, CreateTenantRequest, FormationServer, HealthReply, HealthRequest, ListReply,
    ListRequest, ListTenantsRequest, MachinesReply, MachinesRequest, OpenReply, OpenRequest,
    PlanReply, PlanRequest, RegisterReply, RegisterRequest, ReportReply, ReportRequest, Status,
    WHERE_IS, WhereIs, WhereRequest,
};
use paros_replicated_state_machine::StateMachine;
use parosctl::{Cli, CommandError};
use parosd::{answer, join};

/// The machines of the cell: the processes `10.0.1.1` to `10.0.1.3`.
const MACHINES: u8 = 3;

/// The address of machine `n`, from 1.
fn socket(n: u8) -> SocketAddr {
    SocketAddr::from(([10, 0, 1, n], 4500))
}

fn plan() -> Plan {
    let machines = (1..=MACHINES).map(|n| (MachineId(u64::from(n)), socket(n)));
    let ids = CellIds {
        tenant: TenantId(1),
        control: JournalId(2),
        election: JournalId(3),
    };
    Plan::new(ids, machines, WriteLimits::DEFAULT).expect("three machines")
}

fn failed(error: impl std::fmt::Display) -> SimulationError {
    SimulationError::InvalidState(error.to_string())
}

/// Stands for the two journals of the cell.
#[derive(Clone, Default)]
struct Journals {
    /// The commands of the control journal, in order.
    control: Arc<Mutex<Vec<Command>>>,
    /// The controller that the election names.
    controller: Arc<Mutex<Option<CellControllerRef>>>,
}

impl Journals {
    /// Folds the whole journal, after it wrote `command` if there is one.
    /// Answers the cell and the last outcome.
    async fn fold(&self, command: Option<Command>) -> (Cell, Option<Result<Done, Refusal>>) {
        let mut commands = self.control.lock().await;
        commands.extend(command);
        let mut cell = Cell::formed(&plan());
        let mut last = None;
        for (at, command) in (0..).zip(commands.iter()) {
            last = Some(cell.apply(Seq(at), command.clone()));
        }
        (cell, last)
    }

    async fn write(&self, command: Command) -> Result<Done, Refusal> {
        let (_, outcome) = self.fold(Some(command)).await;
        outcome.expect("the command was folded")
    }
}

/// What one machine answers.
struct Machine {
    providers: SimProviders,
    journals: Journals,
    /// Ends the first life of machine 1, at its first creation.
    crash: Mutex<Option<oneshot::Sender<()>>>,
}

impl Catalog for Machine {
    async fn open(&self, request: OpenRequest) -> OpenReply {
        answer::open(Some(&self.journals.fold(None).await.0), &request)
    }

    async fn list(&self, request: ListRequest) -> ListReply {
        answer::list(Some(&self.journals.fold(None).await.0), &request)
    }

    fn report(&self, _: ReportRequest) -> impl Future<Output = ReportReply> {
        future::ready(ReportReply::default())
    }

    async fn machines(&self, _: MachinesRequest) -> MachinesReply {
        answer::machines(Some(&self.journals.fold(None).await.0))
    }

    fn plan(&self, _: PlanRequest) -> impl Future<Output = PlanReply> {
        future::ready(answer::plan(Some(&plan())))
    }

    async fn list_tenants(&self, request: ListTenantsRequest) -> ListReply {
        answer::list_tenants(Some(&self.journals.fold(None).await.0), &request)
    }
}

impl CellController for Machine {
    async fn create(&self, request: CreateRequest) -> CreateReply {
        let Some((tenant, name, id)) = answer::creation(&request) else {
            return CreateReply {
                status: Status::BadRequest.into(),
                ..CreateReply::default()
            };
        };
        let cell = self.journals.fold(None).await.0;
        let Some(cell) = answer::current(Some(&cell), request.position) else {
            return CreateReply::default();
        };
        let outcome = loop {
            let drawn = JournalId(self.providers.random().random());
            // Every machine answers here.
            match cell.create(&tenant, &name, id, drawn, |_| true) {
                Err(Refusal::UsedId) => {}
                Ok(Creation::Done(journal)) => break Ok(Done::Created(journal)),
                Ok(Creation::Write(command)) => break self.journals.write(command).await,
                Err(refusal) => break Err(refusal),
            }
        };
        if let Some(crash) = self.crash.lock().await.take() {
            println!("machine 1 wrote journal {tenant}/{name}, and dies before it answers");
            let _ = crash.send(());
            future::pending::<()>().await;
        }
        answer::created(outcome)
    }

    async fn create_tenant(&self, request: CreateTenantRequest) -> CreateReply {
        let Some((name, id)) = answer::tenant_creation(&request) else {
            return CreateReply {
                status: Status::BadRequest.into(),
                ..CreateReply::default()
            };
        };
        let cell = self.journals.fold(None).await.0;
        loop {
            let drawn = TenantId(self.providers.random().random());
            let outcome = match cell.create_tenant(&name, id, drawn) {
                Err(Refusal::UsedId) => continue,
                Ok(Creation::Done(tenant)) => Ok(Done::CreatedTenant(tenant)),
                Ok(Creation::Write(command)) => self.journals.write(command).await,
                Err(refusal) => Err(refusal),
            };
            return answer::created(outcome);
        }
    }

    async fn register(&self, request: RegisterRequest) -> RegisterReply {
        let Some((machine, socket)) = answer::registration(&request) else {
            return RegisterReply {
                status: Status::BadRequest.into(),
            };
        };
        let cell = self.journals.fold(None).await.0;
        let outcome = match cell.join(machine, socket) {
            Ok(None) => Ok(Done::Registered),
            Ok(Some(command)) => self.journals.write(command).await,
            Err(refusal) => Err(refusal),
        };
        answer::registered(outcome)
    }

    fn health(&self, _: HealthRequest) -> impl Future<Output = HealthReply> {
        // No machine checks another one here: the answer is "not ready".
        future::ready(HealthReply::default())
    }
}

/// The runtime of the process at `me`.
async fn listen(
    ctx: &SimContext,
    me: SocketAddr,
) -> SimulationResult<(RpcDriver<SimProviders>, RpcHandle<SimProviders>)> {
    let config = rpc_config(WriteLimits::DEFAULT, RpcConfig::default());
    RpcDriver::listen(ctx.providers().clone(), &me.to_string(), config)
        .await
        .map_err(failed)
}

/// Serves the calls of machine `n` until the runtime ends.
async fn serve(machine: &Machine, n: u8, rpc: &RpcHandle<SimProviders>) -> SimulationResult<()> {
    let catalog = CatalogServer::register(rpc, AccessClass::Public).map_err(failed)?;
    let here = catalog.interface_ref();
    // The plan is there from the start: nobody forms this cell.
    let form = FormationServer::register(rpc, AccessClass::Public).map_err(failed)?;
    let form = form.interface_ref();
    let (_, mut asked) = rpc
        .register_well_known::<WhereIs>(WHERE_IS, AccessClass::Public)
        .map_err(failed)?;
    let where_is = async {
        while let Some(IncomingRequest { reply, .. }) = asked.recv().await {
            let controller = machine.journals.controller.lock().await.clone();
            // A caller that left does not read its answer.
            let _ = reply.send(&answer::where_is(&here, &form, controller.as_ref()));
        }
    };
    let controller = async {
        if n == 1 {
            let server = CellControllerServer::register(rpc, AccessClass::Public)?;
            *machine.journals.controller.lock().await = Some(server.interface_ref());
            server.serve(machine).await;
        }
        Ok::<(), moonpool_rpc::RpcError>(())
    };
    let ((), (), served) = future::join3(catalog.serve(machine), where_is, controller).await;
    served.map_err(failed)
}

/// The process of one machine.
struct MachineProcess {
    journals: Journals,
}

#[async_trait]
impl Process for MachineProcess {
    fn name(&self) -> &'static str {
        "machine"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let n = (1..=MACHINES)
            .find(|n| socket(*n).ip().to_string() == ctx.my_ip())
            .ok_or_else(|| failed("a process outside the cell"))?;
        let mut lives = if n == 1 { 2 } else { 1 };
        let mut stopped = pin!(ctx.shutdown().cancelled());
        while lives > 0 {
            lives -= 1;
            let (crash, crashed) = oneshot::channel();
            let machine = Machine {
                providers: ctx.providers().clone(),
                journals: self.journals.clone(),
                crash: Mutex::new((lives > 0).then_some(crash)),
            };
            let (driver, rpc) = listen(ctx, socket(n)).await?;
            let life = async {
                let served = pin!(serve(&machine, n, &rpc));
                match future::select(pin!(driver.run()), served).await {
                    Either::Left((error, _)) => failed(error),
                    Either::Right((served, _)) => served.err().unwrap_or(failed("no server")),
                }
            };
            let crash = async {
                // The last life has no crash.
                if crashed.await.is_err() {
                    future::pending::<()>().await;
                }
            };
            // The end of the life drops the runtime with all its endpoints.
            let (life, crash) = (pin!(life), pin!(crash));
            match future::select(stopped.as_mut(), future::select(life, crash)).await {
                Either::Left(((), _)) => return Ok(()),
                Either::Right((Either::Left((error, _)), _)) => return Err(error),
                Either::Right((Either::Right(((), _)), _)) => {}
            }
        }
        Ok(())
    }
}

/// The program that uses the cell.
struct Program;

#[async_trait]
impl Workload for Program {
    fn name(&self) -> &'static str {
        "program"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let me: SocketAddr = format!("{}:6000", ctx.my_ip()).parse().map_err(failed)?;
        let (driver, rpc) = listen(ctx, me).await?;
        let config = rpc_config(WriteLimits::DEFAULT, RpcConfig::default());
        let machines: Vec<SocketAddr> = (1..=MACHINES).map(socket).collect();
        let calls = Calls::new(
            ctx.providers().clone(),
            rpc.clone(),
            machines.clone(),
            Patience::DEFAULT,
        );
        let client = Client::new(
            ctx.providers().clone(),
            rpc.clone(),
            JournalRpc::register(&rpc, &config).map_err(failed)?,
            me,
            machines,
            Patience::DEFAULT,
        );
        match future::select(pin!(use_cell(&client, &calls, &rpc)), pin!(driver.run())).await {
            Either::Left((done, _)) => done,
            Either::Right((error, _)) => Err(failed(error)),
        }
    }
}

/// The controller, as the first machine that knows it says.
async fn controller(rpc: &RpcHandle<SimProviders>) -> CellControllerRef {
    let first = socket(1);
    let target = WellKnownRef::<WhereIs>::new(
        BootstrapAddress::Resolved(first),
        WHERE_IS,
        AccessClass::Public,
    );
    let calls = target.at(first).bind(rpc);
    loop {
        let patience = Patience::DEFAULT.call;
        let known = calls.try_get_reply_within(&WhereRequest {}, patience).await;
        if let Some(controller) = known.ok().and_then(|at| at.controller) {
            return controller;
        }
    }
}

/// Runs a command as a person types it, and answers what it prints.
async fn parosctl(
    client: &Client<SimProviders>,
    line: &str,
) -> SimulationResult<Result<String, CommandError>> {
    let words = ["parosctl", "--cell", "10.0.1.1:4500"];
    let cli = Cli::try_parse_from(words.into_iter().chain(line.split(' '))).map_err(failed)?;
    let printed = cli.command.run(client).await;
    println!("\n$ parosctl {line}");
    match &printed {
        Ok(text) => print!("{text}"),
        Err(error) => println!("ERROR: {error}"),
    }
    Ok(printed)
}

async fn use_cell(
    client: &Client<SimProviders>,
    calls: &Calls<SimProviders>,
    rpc: &RpcHandle<SimProviders>,
) -> SimulationResult<()> {
    let first_life = controller(rpc).await;

    let tenant = parosctl(client, "tenant create acme").await?;
    let tenant = tenant.map_err(failed)?;
    assert_eq!(tenant, "The tenant `acme' has been created\n");

    // The controller dies on this call. The client repeats it.
    let created = parosctl(client, "create acme/orders").await?;
    let created = created.map_err(failed)?;
    assert_eq!(created, "The journal `acme/orders' has been created\n");

    // The identity of the first life is gone for ever, at the same address.
    let request = CreateRequest::default();
    let old = first_life.bind(rpc).map_err(failed)?;
    let old = old.method::<paros_protocol::CellControllerCreate>();
    let refused = loop {
        // The connection to the first life can still be open here. A call on
        // it says only that it broke, so the caller asks again.
        let error = old.try_get_reply(&request).await;
        let error = error.expect_err("a stale reference");
        if error.reason() != &ErrorReason::Disconnected {
            break error;
        }
    };
    assert_eq!(refused.reason(), &ErrorReason::StaleIncarnation);
    assert_ne!(first_life, controller(rpc).await);
    println!("the reference of the first life is refused: {refused}");

    // The name is taken for every other request.
    let taken = parosctl(client, "create acme/orders").await?;
    assert!(
        matches!(taken, Err(CommandError::Client(ClientError::NameTaken))),
        "{taken:?}"
    );

    // Another tenant has its own journal with the same name.
    for line in [
        "tenant create zeta",
        "create zeta/orders",
        "create acme/bills",
    ] {
        parosctl(client, line).await?.map_err(failed)?;
    }
    let tenants = parosctl(client, "tenant list").await?.map_err(failed)?;
    assert_eq!(tenants, "  1. acme\n  2. zeta\n");
    let listed = parosctl(client, "list acme").await?.map_err(failed)?;
    assert_eq!(listed, "  1. acme/bills\n  2. acme/orders\n");
    let listed = parosctl(client, "list zeta").await?.map_err(failed)?;
    assert_eq!(listed, "  1. zeta/orders\n");
    let shown = parosctl(client, "show acme/orders")
        .await?
        .map_err(failed)?;
    assert!(shown.contains("- 10.0.1.1:4500, 10.0.1.2:4500, 10.0.1.3:4500\n"));
    let missing = parosctl(client, "show acme/unknown").await?;
    assert!(
        matches!(missing, Err(CommandError::Client(ClientError::NotFound))),
        "{missing:?}"
    );

    let nobody = parosctl(client, "list nobody").await?;
    assert!(matches!(
        nobody,
        Err(CommandError::Client(ClientError::UnknownTenant))
    ));

    // A new machine takes the plan from any machine, then registers.
    assert_eq!(join::plan(calls).await.map_err(failed)?, plan());
    let joined = join::register(calls, MachineId(4), socket(4)).await;
    joined.map_err(failed)?;
    println!("\nmachine 4 is in the cell");
    Ok(())
}

fn main() {
    let journals = Journals::default();
    let report = SimulationBuilder::new()
        .processes(usize::from(MACHINES), move || {
            Box::new(MachineProcess {
                journals: journals.clone(),
            })
        })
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
