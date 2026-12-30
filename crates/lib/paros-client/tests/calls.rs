//! What a call makes of machines that answer late, that take their plan
//! meanwhile, or that are in another cell. The machines are played.

use std::net::SocketAddr;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use futures::future::{BoxFuture, Either, FutureExt as _, join, select};
use futures::stream::{FuturesUnordered, StreamExt as _};
use moonpool_core::LocalTimeProvider as _;
use moonpool_rpc::{AccessClass, RpcConfig, RpcDriver, RpcHandle};
use moonpool_sim::{
    Process, SimContext, SimProviders, SimulationBuilder, SimulationError, SimulationResult,
    Workload,
};
use paros_client::{CallError, Calls, CellId, Patience, Who};
use paros_control::cell::health::Heard;
use paros_protocol::{
    CatalogRequest, CatalogServer, ListReply, ListTenantsRequest, OpenReply, OpenRequest,
    ReportReply, Status, WHERE_IS, WhereIs, WhereReply,
};

/// The time that a machine takes for a late answer: longer than any silence of a
/// connection that lives, which a call must not count.
const LATE: Duration = Duration::from_secs(8);

/// How long a machine keeps a request that waits for news.
const NEWS: Duration = Duration::from_secs(2);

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

/// A machine that answers each question after [`LATE`].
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

/// Asks the machine, and the time is over long before the answer.
struct Asks;

#[async_trait]
impl Workload for Asks {
    fn name(&self) -> &'static str {
        "asks"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let (driver, rpc) = listen(ctx, 6000).await?;
        let machine = SocketAddr::from(([10, 0, 1, 1], 4500));
        let patience = Patience {
            total: Some(LATE / 8),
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
    /// Each machine is in [`MINE`]. It says at once where its services are, and
    /// answers each other call after [`LATE`].
    IsSlow,
    /// Each machine is in [`MINE`], and keeps a request that waits for news for [`NEWS`].
    Keeps,
    /// The first machine takes connections and never says a word, as one that is frozen.
    /// Every later one is in [`MINE`].
    IsFrozen,
}

/// One machine of the cell.
struct Member {
    plays: Plays,
    /// The requests that wait for news that the machines got.
    kept: Arc<AtomicUsize>,
}

#[async_trait]
impl Process for Member {
    fn name(&self) -> &'static str {
        "machine"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let mut cell = match self.plays {
            Plays::Forms => None,
            Plays::IsSlow | Plays::Keeps => Some(MINE.0),
            Plays::IsFrozen if ctx.my_ip() != "10.0.1.1" => Some(MINE.0),
            Plays::IsFrozen => {
                let _silent = listen(ctx, 4500).await?;
                ctx.shutdown().cancelled().await;
                return Ok(());
            }
            Plays::IsElsewhere if ctx.my_ip() == "10.0.1.1" => Some(OTHER.0),
            Plays::IsElsewhere => {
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
        // A machine answers each question beside the others: a late answer holds up
        // no other question.
        let late = if matches!(self.plays, Plays::IsSlow) {
            LATE
        } else {
            Duration::ZERO
        };
        let answers = async {
            let mut owed = FuturesUnordered::new();
            loop {
                let question = pin!(asked.recv());
                let request = pin!(catalog.next());
                let next = select(question, request);
                let next = if owed.is_empty() {
                    next.await
                } else {
                    match select(next, owed.next()).await {
                        Either::Left((next, _)) => next,
                        Either::Right(_) => continue,
                    }
                };
                match next {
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
                        let reply = ListReply {
                            status: status.into(),
                            ..ListReply::default()
                        };
                        owed.push(answer(ctx, late, move || {
                            let _ = asked.reply.send(&reply);
                        }));
                    }
                    Either::Right((Some(CatalogRequest::Report(asked)), _)) => {
                        owed.push(answer(ctx, late, move || {
                            let _ = asked.reply.send(&ReportReply {
                                status: Status::Done.into(),
                                ..ReportReply::default()
                            });
                        }));
                    }
                    Either::Right((Some(CatalogRequest::Open(asked)), _)) => {
                        self.kept.fetch_add(1, Ordering::Relaxed);
                        owed.push(answer(ctx, NEWS, move || {
                            let _ = asked.reply.send(&OpenReply {
                                status: Status::Done.into(),
                                ..OpenReply::default()
                            });
                        }));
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

/// Sends an answer after `after`. A caller that left does not read its answer.
fn answer<'a>(
    ctx: &'a SimContext,
    after: Duration,
    send: impl FnOnce() + Send + 'a,
) -> BoxFuture<'a, ()> {
    async move {
        if !after.is_zero() {
            let _ = ctx.time().sleep(after).await;
        }
        send();
    }
    .boxed()
}

/// Lists the tenants of a cell of two machines.
struct Lists(Plays, Arc<AtomicUsize>);

#[async_trait]
impl Workload for Lists {
    fn name(&self) -> &'static str {
        "lists"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let (driver, rpc) = listen(ctx, 6000).await?;
        let machines = [1, 2].map(|n| SocketAddr::from(([10, 0, 1, n], 4500)));
        let patience = Patience {
            total: match self.0 {
                Plays::IsElsewhere => Some(Duration::from_secs(6)),
                _ => None,
            },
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
                Plays::IsSlow => {
                    let began = ctx.time().now();
                    let answer = calls.catalog(|at| at.list_tenants(), &request).await;
                    assert!(answer.is_ok(), "{answer:?}");
                    let took = ctx.time().now().saturating_sub(began);
                    assert!((LATE..LATE * 2).contains(&took), "{took:?}");
                    // So does its report, and the machine is never dead.
                    let heard = heard(&calls, machines[0]).await;
                    assert!(matches!(heard, Heard::Report(_)), "{heard:?}");
                }
                Plays::IsFrozen => {
                    // It holds up nothing: the other machine answers.
                    let began = ctx.time().now();
                    let answer = calls.catalog(|at| at.list_tenants(), &request).await;
                    assert!(answer.is_ok(), "{answer:?}");
                    let took = ctx.time().now().saturating_sub(began);
                    assert!(took < Duration::from_secs(3), "{took:?}");
                    // A question to it ends, because its connection is lost.
                    assert!(calls.report(machines[0]).await.is_none());
                    // And then the detector says that the machine is dead.
                    let dead = heard(&calls, machines[0]).await;
                    assert_eq!(dead, Heard::Dead);
                    let lives = heard(&calls, machines[1]).await;
                    assert!(matches!(lives, Heard::Report(_)), "{lives:?}");
                }
                Plays::Keeps => {
                    let request = OpenRequest {
                        known: Some(1),
                        ..OpenRequest::default()
                    };
                    self.1.store(0, Ordering::Relaxed);
                    for _ in 0..10 {
                        let answer = calls.catalog(|at| at.open(), &request).await;
                        assert!(answer.is_ok(), "{answer:?}");
                    }
                    // The network can cut a machine that has the request, and then another
                    // one gets it. That is rare. With no rule, another machine gets each request
                    // after 200 ms, so the count is 20.
                    let kept = self.1.load(Ordering::Relaxed);
                    assert!(kept < 15, "the machines got 10 requests {kept} times");
                }
                Plays::IsElsewhere => {
                    calls.keep_to(MINE).expect("new calls have no cell");
                    let answer = calls.catalog(|at| at.list_tenants(), &request).await;
                    assert_eq!(answer.err(), Some(CallError::NoneOfCell(OTHER)));
                    // The network can cut a connection, and then the caller asks again.
                    let who = loop {
                        match calls.who(machines[0]).await {
                            Who::Silent => {}
                            who => break who,
                        }
                    };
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

/// Asks the machine at `socket` until an ask says something of it.
async fn heard(calls: &Calls<SimProviders>, socket: SocketAddr) -> Heard {
    loop {
        match calls.hears(socket).await {
            Heard::Nothing => {}
            heard => return heard,
        }
    }
}

fn lists(plays: Plays) {
    let kept = Arc::new(AtomicUsize::new(0));
    let counts = Arc::clone(&kept);
    let member = move || Member {
        plays,
        kept: Arc::clone(&counts),
    };
    let report = SimulationBuilder::new()
        .processes(2, move || Box::new(member()))
        .workload(Lists(plays, kept))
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
fn a_machine_that_answers_late_is_not_taken_for_a_dead_one() {
    lists(Plays::IsSlow);
}

#[test]
fn a_request_that_waits_for_news_goes_to_one_machine() {
    lists(Plays::Keeps);
}

#[test]
fn a_frozen_machine_holds_up_no_call() {
    lists(Plays::IsFrozen);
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
