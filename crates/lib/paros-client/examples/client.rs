//! A program that uses a cell: it creates a journal, lists the journals and
//! opens one.
//!
//! The network and the client are the real ones, under moonpool-sim. One
//! machine is played: it answers from a cell that it keeps in memory, and
//! runs no task. So the program stops at the handle.
//!
//! Run it with `cargo run -p paros-client --example client`.

use std::net::SocketAddr;
use std::pin::pin;

use async_trait::async_trait;
use futures::future::{self, Either};
use futures::lock::Mutex;
use moonpool_rpc::{AccessClass, IncomingRequest, RpcConfig, RpcDriver, RpcHandle};
use moonpool_sim::{
    Process, SimContext, SimProviders, SimulationBuilder, SimulationError, SimulationResult,
    Workload,
};
use paros_client::{
    Client, ClientError, JournalId, JournalName, Patience, WriteLimits, rpc_config,
};
use paros_control::cell::{Cell, MachineId, Plan};
use paros_journal_moonpool::JournalRpc;
use paros_protocol::{
    Catalog, CatalogServer, CellController, CellControllerServer, CreateReply, CreateRequest,
    HealthReply, HealthRequest, ListReply, ListRequest, Listed, OpenReply, OpenRequest,
    RegisterReply, RegisterRequest, Status, WHERE_IS, WhereIs, WhereReply,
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
    let orders = JournalName::new("orders").expect("a name");
    let id = client.create(&orders).await?;
    println!("create: journal {orders} exists");

    let again = client.create(&orders).await;
    assert!(matches!(again, Err(ClientError::NameTaken)), "{again:?}");
    println!("create again: the name is taken");

    assert_eq!(client.list().await?, [(orders.clone(), id)]);
    println!("list: one journal");

    // The handle has the four calls of a journal. A program that makes them
    // runs `receiver.run()` beside them.
    let (_handle, _receiver) = client.open(&orders).await?;
    println!("open: a handle on journal {orders}");

    let unknown = JournalName::new("unknown").expect("a name");
    let missing = client.open(&unknown).await.map(|_| ());
    assert!(matches!(missing, Err(ClientError::NotFound)), "{missing:?}");
    println!("open unknown: no such journal");
    Ok(())
}

/// The played machine. Each journal has the machines of the control journal.
struct Machine {
    cell: Cell,
    names: Mutex<Vec<String>>,
}

impl Catalog for Machine {
    async fn open(&self, request: OpenRequest) -> OpenReply {
        let known = self.names.lock().await.contains(&request.name);
        let status = if known {
            Status::Done
        } else {
            Status::NotFound
        };
        OpenReply {
            status: status.into(),
            description: self.cell.describe(self.cell.control()).to_bytes(),
        }
    }

    async fn list(&self, _: ListRequest) -> ListReply {
        let names = self.names.lock().await;
        let journals = names.iter().map(|name| Listed {
            name: name.clone(),
            journal: self.cell.control().journal.0,
        });
        ListReply {
            status: Status::Done.into(),
            journals: journals.collect(),
            more: false,
        }
    }
}

impl CellController for Machine {
    async fn create(&self, request: CreateRequest) -> CreateReply {
        let mut names = self.names.lock().await;
        let taken = names.contains(&request.name);
        if !taken {
            names.push(request.name);
        }
        let status = if taken {
            Status::NameTaken
        } else {
            Status::Done
        };
        let JournalId(journal) = self.cell.control().journal;
        CreateReply {
            status: status.into(),
            journal,
        }
    }

    fn register(&self, _: RegisterRequest) -> impl Future<Output = RegisterReply> {
        future::ready(RegisterReply::default())
    }

    fn health(&self, _: HealthRequest) -> impl Future<Output = HealthReply> {
        future::ready(HealthReply::default())
    }
}

struct MachineProcess;

#[async_trait]
impl Process for MachineProcess {
    fn name(&self) -> &'static str {
        "machine"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let machines = (1..=3).map(|n| (MachineId(u64::from(n)), socket(n)));
        let plan = Plan::new(machines, WriteLimits::DEFAULT).map_err(failed)?;
        let machine = Machine {
            cell: Cell::formed(&plan),
            names: Mutex::default(),
        };
        let (driver, rpc, _) = listen(ctx, socket(1)).await?;
        let public = AccessClass::Public;
        let catalog = CatalogServer::register(&rpc, public).map_err(failed)?;
        let controller = CellControllerServer::register(&rpc, public).map_err(failed)?;
        let at = WhereReply {
            catalog: Some(catalog.interface_ref()),
            controller: Some(controller.interface_ref()),
        };
        let known = rpc.register_well_known::<WhereIs>(WHERE_IS, public);
        let (_, mut asked) = known.map_err(failed)?;
        let where_is = async {
            while let Some(IncomingRequest { reply, .. }) = asked.recv().await {
                // A caller that left does not read its answer.
                let _ = reply.send(&at);
            }
        };
        let serve = future::join3(
            catalog.serve(&machine),
            controller.serve(&machine),
            where_is,
        );
        let (run, serve) = (pin!(driver.run()), pin!(serve));
        let life = future::select(run, serve);
        future::select(pin!(ctx.shutdown().cancelled()), life).await;
        Ok(())
    }
}

fn main() {
    let report = SimulationBuilder::new()
        .processes(1, || Box::new(MachineProcess))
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
