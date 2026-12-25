//! What a call makes of machines that answer late, that take their plan
//! meanwhile, or that are in another cell. The machines are played.

use std::net::SocketAddr;
use std::pin::pin;
use std::time::Duration;

use async_trait::async_trait;
use futures::future::{Either, join, select};
use moonpool_core::LocalTimeProvider as _;
use moonpool_rpc::{AccessClass, RpcConfig, RpcDriver, RpcHandle};
use moonpool_sim::{
    Process, SimContext, SimProviders, SimulationBuilder, SimulationError, SimulationResult,
    Workload,
};
use paros_client::{CallError, Calls, CellId, Patience, Who};
use paros_protocol::{
    CatalogRequest, CatalogServer, ListReply, ListTenantsRequest, Status, WHERE_IS, WhereIs,
    WhereReply,
};

/// The time that a machine takes for a late answer: more than
/// [`Patience::next`], and less than [`Patience::call`].
const LATE: Duration = Duration::from_millis(500);

fn failed(error: impl std::fmt::Display) -> SimulationError {
    SimulationError::InvalidState(error.to_string())
}

async fn listen(
    ctx: &SimContext,
    port: u16,
) -> SimulationResult<(RpcDriver<SimProviders>, RpcHandle<SimProviders>)> {
    let at = format!("{}:{port}", ctx.my_ip());
    let listening = RpcDriver::listen(ctx.providers().clone(), &at, RpcConfig::default());
    listening.await.map_err(failed)
}

/// A machine that is silent for the first question, and answers each later
/// one after [`LATE`].
struct Machine;

#[async_trait]
impl Process for Machine {
    fn name(&self) -> &'static str {
        "machine"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let (driver, rpc) = listen(ctx, 4500).await?;
        let known = rpc.register_well_known::<WhereIs>(WHERE_IS, AccessClass::Public);
        let (_, mut asked) = known.map_err(failed)?;
        let answers = async {
            let _silent = asked.recv().await;
            while let Some(question) = asked.recv().await {
                let _ = ctx.time().sleep(LATE).await;
                // A caller that left does not read its answer.
                let _ = question.reply.send(&WhereReply::default());
            }
        };
        let life = join(driver.run(), answers);
        select(pin!(ctx.shutdown().cancelled()), pin!(life)).await;
        Ok(())
    }
}

/// Asks the machine in two rounds, and the time is over in the second one.
struct Asks;

#[async_trait]
impl Workload for Asks {
    fn name(&self) -> &'static str {
        "asks"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let (driver, rpc) = listen(ctx, 6000).await?;
        let machine = SocketAddr::from(([10, 0, 1, 1], 4500));
        let call = Patience::DEFAULT.call;
        let patience = Patience {
            pause: Duration::from_millis(1),
            total: call + LATE / 5,
            ..Patience::DEFAULT
        };
        let calls = Calls::new(ctx.providers().clone(), rpc, vec![machine], patience);
        let request = ListTenantsRequest::default();
        let asked = calls.catalog(|at| at.list_tenants(), &request);
        let Either::Left((answer, _)) = select(pin!(asked), pin!(driver.run())).await else {
            return Err(failed("the runtime ended"));
        };
        // The machine answers, and has no service.
        match answer {
            Err(CallError::NotReady) => Ok(()),
            other => Err(failed(format!(
                "the last question was cut short: {other:?}"
            ))),
        }
    }
}

/// The cell of the calls, and another one.
const MINE: CellId = CellId(0xCE);
const OTHER: CellId = CellId(0xCF);

/// A machine with a catalog that lists no tenant.
#[derive(Clone, Copy)]
enum Plays {
    /// It has no cell, and takes the plan of [`MINE`] just before the first call
    /// comes.
    Forms,
    /// The first machine is in [`OTHER`], and every later one is silent.
    IsElsewhere,
}

#[async_trait]
impl Process for Plays {
    fn name(&self) -> &'static str {
        "machine"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let mut cell = match self {
            Self::Forms => None,
            Self::IsElsewhere if ctx.my_ip() == "10.0.1.1" => Some(OTHER.0),
            Self::IsElsewhere => {
                ctx.shutdown().cancelled().await;
                return Ok(());
            }
        };
        let (driver, rpc) = listen(ctx, 4500).await?;
        let known = rpc.register_well_known::<WhereIs>(WHERE_IS, AccessClass::Public);
        let (_, mut asked) = known.map_err(failed)?;
        let catalog = CatalogServer::register(&rpc, AccessClass::Public);
        let mut catalog = catalog.map_err(failed)?;
        let here = catalog.interface_ref();
        let answers = async {
            loop {
                match select(pin!(asked.recv()), pin!(catalog.next())).await {
                    Either::Left((Some(question), _)) => {
                        let _ = question.reply.send(&WhereReply {
                            catalog: Some(here.clone()),
                            cell,
                            ..WhereReply::default()
                        });
                    }
                    Either::Right((Some(CatalogRequest::ListTenants(asked)), _)) => {
                        let mine = *cell.get_or_insert(MINE.0);
                        let status = if asked.request.cell == mine {
                            Status::Done
                        } else {
                            Status::OtherCell
                        };
                        let _ = asked.reply.send(&ListReply {
                            status: status.into(),
                            ..ListReply::default()
                        });
                    }
                    _ => return,
                }
            }
        };
        let life = join(driver.run(), answers);
        select(pin!(ctx.shutdown().cancelled()), pin!(life)).await;
        Ok(())
    }
}

/// Lists the tenants of a cell of two machines.
struct Lists(Plays);

#[async_trait]
impl Workload for Lists {
    fn name(&self) -> &'static str {
        "lists"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let (driver, rpc) = listen(ctx, 6000).await?;
        let machines = [1, 2].map(|n| SocketAddr::from(([10, 0, 1, n], 4500)));
        let patience = Patience {
            total: Patience::DEFAULT.call * 2,
            ..Patience::DEFAULT
        };
        let calls = Calls::new(ctx.providers().clone(), rpc, machines.to_vec(), patience);
        let asks = async {
            let request = ListTenantsRequest::default();
            match self.0 {
                Plays::Forms => {
                    let answer = calls.catalog(|at| at.list_tenants(), &request).await;
                    assert!(answer.is_ok(), "{answer:?}");
                    assert_eq!(calls.cell(), Some(MINE));
                }
                Plays::IsElsewhere => {
                    calls.keep_to(MINE).expect("new calls have no cell");
                    let answer = calls.catalog(|at| at.list_tenants(), &request).await;
                    assert_eq!(answer.err(), Some(CallError::NoneOfCell(OTHER)));
                    let who = calls.who(machines[0], patience.call).await;
                    assert_eq!(who, Who::OtherCell(OTHER));
                }
            }
        };
        match select(pin!(asks), pin!(driver.run())).await {
            Either::Left(_) => Ok(()),
            Either::Right(_) => Err(failed("the runtime ended")),
        }
    }
}

fn lists(plays: Plays) {
    let report = SimulationBuilder::new()
        .processes(2, move || Box::new(plays))
        .workload(Lists(plays))
        .set_iterations(20)
        .run()
        .expect("the simulation is configured");
    let red = &report.seeds_failing;
    assert!(red.is_empty(), "{red:?}: {:?}", report.failure_causes);
}

#[test]
fn a_machine_that_takes_its_plan_before_the_call_is_asked_again() {
    lists(Plays::Forms);
}

#[test]
fn a_machine_of_another_cell_is_named_beside_a_silent_one() {
    lists(Plays::IsElsewhere);
}

#[test]
fn a_question_that_waits_when_the_time_is_over_gets_its_answer() {
    let report = SimulationBuilder::new()
        .processes(1, || Box::new(Machine))
        .workload(Asks)
        .set_iterations(20)
        .run()
        .expect("the simulation is configured");
    let red = &report.seeds_failing;
    assert!(red.is_empty(), "{red:?}: {:?}", report.failure_causes);
}
