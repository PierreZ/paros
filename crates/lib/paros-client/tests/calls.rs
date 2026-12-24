//! How long a call waits for machines that answer late. The machines are
//! played: they answer only where their services are, and they have none.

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
use paros_client::{CallError, Calls, Patience};
use paros_protocol::{ListTenantsRequest, WHERE_IS, WhereIs, WhereReply};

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
