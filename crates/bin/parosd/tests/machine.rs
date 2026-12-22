//! Real machines on the simulated network and disks of moonpool-sim, with no
//! fault: what a machine and `cell init` refuse. `parosd-sim` runs the machine
//! under faults.

use std::collections::BTreeMap;
use std::future::pending;
use std::net::SocketAddr;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use clap::Parser;
use futures::future::{Either, select};
use moonpool_rpc::{RpcConfig, RpcDriver};
use moonpool_sim::{
    Process, SimContext, SimProviders, SimulationBuilder, SimulationError, SimulationResult,
    TimeProvider, Workload,
};
use paros_client::{Calls, Client, Formed, InitError, Patience, rpc_config};
use paros_control::cell::{Plan, WriteLimits};
use paros_journal_moonpool::JournalRpc;
use parosctl::Cli;
use parosd::{MachineError, Settings, Unwatched, join};

/// The machines of the cell: the processes `10.0.1.1` to `10.0.1.5`.
const MACHINES: u8 = 5;

/// Limits that no cell of these tests has.
const OTHER: WriteLimits = WriteLimits {
    records: 512,
    ..WriteLimits::DEFAULT
};

/// More time than a machine needs to learn the plan, or to stop.
const LONG: Duration = Duration::from_secs(20);

/// The time between two looks at [`Machines`].
const POLL: Duration = Duration::from_millis(50);

fn socket(n: u8) -> SocketAddr {
    SocketAddr::from(([10, 0, 1, n], 4500))
}

fn failed(error: impl std::fmt::Display) -> SimulationError {
    SimulationError::InvalidState(error.to_string())
}

/// How the operator starts a machine.
#[derive(Clone, Copy)]
struct Life {
    /// The directory of its disk. Another one is a new disk.
    dir: &'static str,
    limits: WriteLimits,
    /// Whether it knows the other machines.
    others: bool,
}

const FIRST: Life = Life {
    dir: "first",
    limits: WriteLimits::DEFAULT,
    others: true,
};

/// What the operator asked of each machine, and how each machine ended.
#[derive(Clone, Default)]
struct Machines(Arc<Mutex<BTreeMap<String, Started>>>);

struct Started {
    life: Life,
    /// How many times the operator started the machine.
    times: usize,
    /// Which of these starts runs now.
    runs: usize,
    ended: Option<String>,
}

impl Machines {
    fn with<T>(&self, machine: &str, with: impl FnOnce(&mut Started) -> T) -> T {
        let mut machines = self.0.lock().expect("no test thread panicked");
        with(machines.entry(machine.to_owned()).or_insert(Started {
            life: FIRST,
            times: 1,
            runs: 0,
            ended: None,
        }))
    }

    /// Stops `machine` and starts it as `life`. Returns once it runs.
    async fn start(
        &self,
        ctx: &SimContext,
        machine: SocketAddr,
        life: Life,
    ) -> SimulationResult<()> {
        let machine = machine.ip().to_string();
        self.with(&machine, |started| {
            started.life = life;
            started.times += 1;
            started.ended = None;
        });
        while self.with(&machine, |started| started.runs < started.times) {
            ctx.time().sleep(POLL).await.map_err(failed)?;
        }
        Ok(())
    }

    /// Why `machine` ended by itself, if it did within [`LONG`].
    async fn end(&self, ctx: &SimContext, machine: SocketAddr) -> SimulationResult<Option<String>> {
        let end = ctx.time().now() + LONG;
        while ctx.time().now() < end {
            let ended = self.with(&machine.ip().to_string(), |started| started.ended.clone());
            if ended.is_some() {
                return Ok(ended);
            }
            ctx.time().sleep(POLL).await.map_err(failed)?;
        }
        Ok(None)
    }
}

/// One machine: [`parosd::run`], started as the operator says.
struct Machine(Machines);

#[async_trait]
impl Process for Machine {
    fn name(&self) -> &'static str {
        "machine"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let me = ctx.my_ip();
        let machines = &self.0;
        let lives = async {
            loop {
                let (life, times) = machines.with(me, |started| {
                    started.runs = started.times;
                    (started.life, started.times)
                });
                let at = format!("{me}:4500").parse().map_err(failed)?;
                let others = (1..=MACHINES).map(socket).filter(|other| *other != at);
                let others = others.filter(|_| life.others).collect();
                let settings = Settings {
                    limits: life.limits,
                    ..Settings::new(at, life.dir, others)
                };
                let run = async {
                    let error = parosd::run(ctx.providers().clone(), &settings, &Unwatched).await;
                    let ended = match error {
                        MachineError::Broken(why) => why,
                        MachineError::Failed(error) => format!("failed: {error}"),
                    };
                    machines.with(me, |started| started.ended = Some(ended));
                    pending::<()>().await;
                };
                let again = async {
                    while machines.with(me, |started| started.times) == times {
                        ctx.time()
                            .sleep(Duration::from_millis(50))
                            .await
                            .map_err(failed)?;
                    }
                    Ok::<_, SimulationError>(())
                };
                match select(pin!(run), pin!(again)).await {
                    Either::Left(((), _)) => unreachable!("an ended machine waits"),
                    Either::Right((again, _)) => again?,
                }
            }
        };
        let stopped = ctx.shutdown().cancelled();
        match select(pin!(lives), pin!(stopped)).await {
            Either::Left((ended, _)) => ended,
            Either::Right(((), _)) => Ok(()),
        }
    }
}

/// What the operator does to a formed cell.
#[derive(Clone, Copy)]
enum Case {
    /// Two first members of a journal get a new disk.
    LostDisks,
    /// A machine starts with other write limits.
    OtherLimits,
}

struct Operator(Machines, Case);

#[async_trait]
impl Workload for Operator {
    fn name(&self) -> &'static str {
        "operator"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let me: SocketAddr = format!("{}:6000", ctx.my_ip()).parse().map_err(failed)?;
        let config = rpc_config(WriteLimits::DEFAULT, RpcConfig::default());
        let providers = ctx.providers().clone();
        let (driver, rpc) = RpcDriver::listen(providers.clone(), &me.to_string(), config.clone())
            .await
            .map_err(failed)?;
        let machines: Vec<SocketAddr> = (1..=MACHINES).map(socket).collect();
        let patience = Patience::DEFAULT;
        let journals = JournalRpc::register(&rpc, &config).map_err(failed)?;
        let client = Client::new(
            providers.clone(),
            rpc.clone(),
            journals,
            me,
            machines.clone(),
            patience,
        );
        let calls = Calls::new(providers, rpc, machines, patience);
        let case = async {
            self.init(ctx).await?;
            let plan = join::plan(&calls).await.map_err(failed)?;
            match self.1 {
                Case::LostDisks => lost_disks(ctx, &self.0, &client, &plan).await,
                Case::OtherLimits => other_limits(ctx, &self.0).await,
            }
        };
        match select(pin!(case), pin!(driver.run())).await {
            Either::Left((done, _)) => done,
            Either::Right((error, _)) => Err(failed(error)),
        }
    }
}

impl Operator {
    /// Forms the cell with the program `parosctl`, as a person does.
    async fn init(&self, ctx: &SimContext) -> SimulationResult<()> {
        let cell: Vec<String> = (1..=MACHINES).map(|n| socket(n).to_string()).collect();
        let (cell, listen) = (cell.join(","), format!("{}:6001", ctx.my_ip()));
        let line = ["parosctl", "--cell", &cell, "--listen", &listen, "init"];
        let cli = Cli::try_parse_from(line).map_err(failed)?;
        let printed = parosctl::program::run(ctx.providers().clone(), &cli);
        let printed = printed.await.map_err(failed)?;
        let ready = (1..=MACHINES).map(|n| (socket(n), Formed::Ready));
        assert_eq!(printed, parosctl::formed(&ready.collect::<Vec<_>>()));
        Ok(())
    }
}

async fn lost_disks(
    ctx: &SimContext,
    machines: &Machines,
    client: &Client<SimProviders>,
    plan: &Plan,
) -> SimulationResult<()> {
    let mut members = plan.control().nodes.members.values();
    let mut next = || plan.machines()[members.next().expect("three first nodes")];
    let new_disk = Life {
        dir: "second",
        ..FIRST
    };

    let one = next();
    machines.start(ctx, one, new_disk).await?;
    let formed = client.init(WriteLimits::DEFAULT).await.map_err(failed)?;
    for (machine, state) in formed {
        assert_eq!(state == Formed::LostItsDisk, machine == one, "{machine}");
    }

    machines.start(ctx, next(), new_disk).await?;
    let formed = client.init(WriteLimits::DEFAULT).await;
    assert_eq!(formed, Err(InitError::LostMajority));
    Ok(())
}

async fn other_limits(ctx: &SimContext, machines: &Machines) -> SimulationResult<()> {
    let refused = Some("the machine runs with other write limits than its cell".to_owned());
    // It holds the plan already.
    let holds = Life {
        limits: OTHER,
        ..FIRST
    };
    machines.start(ctx, socket(1), holds).await?;
    assert_eq!(machines.end(ctx, socket(1)).await?, refused);

    // It learns the plan from another machine.
    let learns = Life {
        dir: "second",
        ..holds
    };
    machines.start(ctx, socket(2), learns).await?;
    assert_eq!(machines.end(ctx, socket(2)).await?, refused);

    // The plan did not reach its disk: alone, it has nothing to refuse.
    let alone = Life {
        others: false,
        ..learns
    };
    machines.start(ctx, socket(2), alone).await?;
    assert_eq!(machines.end(ctx, socket(2)).await?, None);
    Ok(())
}

fn run(case: Case) {
    let machines = Machines::default();
    let operated = machines.clone();
    let report = SimulationBuilder::new()
        .processes(usize::from(MACHINES), move || {
            Box::new(Machine(machines.clone()))
        })
        .workload(Operator(operated, case))
        .set_iterations(1)
        .run()
        .expect("the simulation is configured");
    assert!(
        report.seeds_failing.is_empty(),
        "a seed failed: {:?}",
        report.failure_causes
    );
}

#[test]
fn init_never_says_ready_for_a_cell_that_lost_a_majority() {
    run(Case::LostDisks);
}

#[test]
fn a_machine_refuses_a_cell_with_other_write_limits() {
    run(Case::OtherLimits);
}
