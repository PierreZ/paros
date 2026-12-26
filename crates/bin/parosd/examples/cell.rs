//! A program that uses a cell of five machines, on the simulated network and
//! disks of moonpool-sim.
//!
//! The machines are the real ones ([`parosd::run`]): they elect a controller,
//! and each journal runs on them. Two tenants use one journal name for two
//! journals. Then one machine dies, and both journals go on.
//!
//! Run it with `cargo run -p parosd --example cell`.

use std::net::SocketAddr;
use std::pin::pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use async_trait::async_trait;
use futures::future::{Either, select};
use moonpool_rpc::{RpcConfig, RpcDriver};
use moonpool_sim::{
    Process, SimContext, SimProviders, SimulationBuilder, SimulationError, SimulationResult,
    TimeProvider, Workload,
};
use paros_client::{
    Client, JournalName, Namespace, NamespacePath, Patience, Seq, TenantName, Value, WriteLimits,
    rpc_config,
};
use paros_journal_moonpool::JournalRpc;
use paros_metrics::NoMetrics;
use parosd::{Reports, Settings};

/// The machines of the cell: the processes `10.0.1.1` to `10.0.1.5`.
const MACHINES: u8 = 5;

/// The end of a journal, wherever it is.
const END: Seq = Seq(u64::MAX);

/// The address of machine `n`, from 1.
fn socket(n: u8) -> SocketAddr {
    SocketAddr::from(([10, 0, 1, n], 4500))
}

fn failed(error: impl std::fmt::Display) -> SimulationError {
    SimulationError::InvalidState(error.to_string())
}

fn records(texts: &[&str]) -> Vec<Value> {
    let texts = texts.iter();
    texts.map(|text| Value::from(text.as_bytes())).collect()
}

/// The machine that has to die, and whether it is dead.
#[derive(Clone, Default)]
struct Dead(Arc<Mutex<(Option<SocketAddr>, bool)>>);

impl Dead {
    fn get(&self) -> MutexGuard<'_, (Option<SocketAddr>, bool)> {
        self.0.lock().expect("no thread panicked")
    }

    /// Waits until it `is` so.
    async fn until(
        &self,
        ctx: &SimContext,
        is: impl Fn(&(Option<SocketAddr>, bool)) -> bool,
    ) -> SimulationResult<()> {
        while !is(&self.get()) {
            let slept = ctx.time().sleep(Duration::from_millis(10)).await;
            slept.map_err(failed)?;
        }
        Ok(())
    }
}

/// One machine of the cell, until it dies.
struct Machine(Dead);

#[async_trait]
impl Process for Machine {
    fn name(&self) -> &'static str {
        "machine"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let me: SocketAddr = format!("{}:4500", ctx.my_ip()).parse().map_err(failed)?;
        let others = (1..=MACHINES).map(socket).filter(|other| *other != me);
        let settings = Settings::new(me, "parosd", others.collect());
        let watch = Reports(
            |machine, found| println!("{me}: {machine:?} starts, {found:?}"),
            NoMetrics,
        );
        let death = self.0.until(ctx, |dead| dead.0 == Some(me));
        let runs = parosd::run(ctx.providers().clone(), &settings, &watch);
        match select(pin!(runs), pin!(death)).await {
            Either::Left((ended, _)) => Err(failed(format!("{me}: {ended:?}"))),
            Either::Right((died, _)) => {
                self.0.get().1 = true;
                println!("{me}: dead");
                died
            }
        }
    }
}

/// The program that uses the cell.
struct Program(Dead);

#[async_trait]
impl Workload for Program {
    fn name(&self) -> &'static str {
        "program"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        // A client listens, because a journal sends its answers to it.
        let config = rpc_config(WriteLimits::DEFAULT, RpcConfig::default());
        let at = format!("{}:0", ctx.my_ip());
        let listening = RpcDriver::listen(ctx.providers().clone(), &at, config.clone());
        let (driver, rpc) = listening.await.map_err(failed)?;
        let me = rpc.address().expect("the runtime listens");
        let journals = JournalRpc::register(&rpc, &config).map_err(failed)?;
        let client = Client::new(
            ctx.providers().clone(),
            rpc,
            journals,
            me,
            (1..=MACHINES).map(socket).collect(),
            Patience::DEFAULT,
        );
        match select(pin!(use_cell(ctx, &client, &self.0)), pin!(driver.run())).await {
            Either::Left((done, _)) => done,
            Either::Right((error, _)) => Err(failed(error)),
        }
    }
}

async fn use_cell(
    ctx: &SimContext,
    client: &Client<SimProviders>,
    dead: &Dead,
) -> SimulationResult<()> {
    client.init(WriteLimits::DEFAULT).await.map_err(failed)?;

    // Each tenant has its own journal `orders`.
    let orders = JournalName::new("orders").expect("a name");
    let [acme, beta] = ["acme", "beta"].map(|name| TenantName::new(name).expect("a name"));
    for name in [&acme, &beta] {
        client.create_tenant(name).await.map_err(failed)?;
        let tenant = client.namespace(NamespacePath::default_of(name.clone()));
        let id = tenant.create(&orders).await.map_err(failed)?;
        println!("{name}/orders is {id:?}");
    }
    let (acme, beta) = (
        client.namespace(NamespacePath::default_of(acme)),
        client.namespace(NamespacePath::default_of(beta)),
    );

    append(&acme, &orders, &["a1", "a2"]).await?;
    append(&beta, &orders, &["b1", "b2", "b3"]).await?;
    assert_eq!(read(&acme, &orders).await?, records(&["a1", "a2"]));
    assert_eq!(read(&beta, &orders).await?, records(&["b1", "b2", "b3"]));

    // The first records go. Each journal keeps its own place.
    trim(&acme, &orders, Seq(1)).await?;
    trim(&beta, &orders, Seq(2)).await?;
    assert_eq!(read(&acme, &orders).await?, records(&["a2"]));
    assert_eq!(read(&beta, &orders).await?, records(&["b3"]));

    // A machine with a member of both journals dies.
    let one = acme.describe(&orders).await.map_err(failed)?;
    let other = beta.describe(&orders).await.map_err(failed)?;
    let mut members = one.booking().nodes.members.values();
    let others = &other.booking().nodes.members;
    let both = members.find(|on| others.values().any(|other| other == *on));
    // Two groups of four among five machines share three.
    let machine = one.machines()[both.expect("a machine with both")];
    dead.get().0 = Some(machine);
    dead.until(ctx, |dead| dead.1).await?;

    append(&acme, &orders, &["a3"]).await?;
    append(&beta, &orders, &["b4"]).await?;
    assert_eq!(read(&acme, &orders).await?, records(&["a2", "a3"]));
    assert_eq!(read(&beta, &orders).await?, records(&["b3", "b4"]));
    println!("both journals go on without the dead machine");
    Ok(())
}

/// Writes `texts` at the end of the journal, as its one writer.
async fn append(
    tenant: &Namespace<'_, SimProviders>,
    name: &JournalName,
    texts: &[&str],
) -> SimulationResult<()> {
    let (mut journal, receiving) = tenant.journal(name).await.map_err(failed)?;
    let work = async {
        // It replaces the writer before it, which can write nothing more.
        journal.take_over().await.map_err(failed)?;
        journal.write(records(texts)).await.map_err(failed)
    };
    // The answers of the journal arrive only while `receiving` runs.
    let at = match select(pin!(work), pin!(receiving.run())).await {
        Either::Left((done, _)) => done?,
        Either::Right((error, _)) => return Err(failed(error)),
    };
    println!("{texts:?} are at {at:?}");
    Ok(())
}

/// Every record that the journal still has.
async fn read(
    tenant: &Namespace<'_, SimProviders>,
    name: &JournalName,
) -> SimulationResult<Vec<Value>> {
    let (mut journal, receiving) = tenant.journal(name).await.map_err(failed)?;
    let work = async {
        let first = journal.view().await.map_err(failed)?.first_seq;
        journal.read(first, END).await.map_err(failed)
    };
    match select(pin!(work), pin!(receiving.run())).await {
        Either::Left((done, _)) => done,
        Either::Right((error, _)) => Err(failed(error)),
    }
}

/// Lets every record before `up_to` go.
async fn trim(
    tenant: &Namespace<'_, SimProviders>,
    name: &JournalName,
    up_to: Seq,
) -> SimulationResult<()> {
    let (mut journal, receiving) = tenant.journal(name).await.map_err(failed)?;
    let work = async {
        let seen = journal.take_over().await.map_err(failed)?.next_seq;
        let writer = journal.writer().expect("it took over");
        let trimmed = journal
            .handle()
            .map_err(failed)?
            .truncate(writer, up_to, seen)
            .await;
        trimmed.map_err(|error| failed(format!("{error:?}")))
    };
    let view = match select(pin!(work), pin!(receiving.run())).await {
        Either::Left((done, _)) => done?,
        Either::Right((error, _)) => return Err(failed(error)),
    };
    assert_eq!(view.first_seq, up_to);
    Ok(())
}

fn main() {
    let dead = Dead::default();
    let program = Program(dead.clone());
    let report = SimulationBuilder::new()
        .processes(usize::from(MACHINES), move || {
            Box::new(Machine(dead.clone()))
        })
        .workload(program)
        .set_iterations(1)
        .run()
        .expect("the simulation is configured");
    assert!(
        report.seeds_failing.is_empty(),
        "a seed failed: {:?}",
        report.failure_causes
    );
}
