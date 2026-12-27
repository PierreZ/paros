//! The registers of the election, each in a process of its own.
//!
//! A register is memory, so the fault engine takes any of them, all at once too. It
//! comes back with nothing. At times it also starts again by itself: the faults of
//! the low levels restart few processes.

use std::net::SocketAddr;
use std::time::Duration;

use async_trait::async_trait;
use moonpool_rpc::{AccessClass, RpcConfig, RpcDriver};
use moonpool_sim::{
    Process, RandomProvider, SimContext, SimProviders, SimulationError, SimulationResult,
    TimeProvider,
};
use paros_client::CellId;
use paros_client::election::RpcRegisters;
use paros_client::election::register::Register;
use paros_consensus::journal::JournalId;
use paros_protocol::{Beat, REGISTER};

use crate::candidate::place_in;
use crate::event::{Event, Registry};
use crate::planted::Break;
use crate::truth::Truth;

/// The group of the processes of the registers, and the name of each one.
pub const GROUP: &str = "register";

/// The move of a register that starts again.
pub(crate) const AGAIN: &str = "register started again by itself";

/// The cell of the election.
const CELL: CellId = CellId(1);

/// The name of the journal of the election for the registers.
const JOURNAL: JournalId = JournalId(1);

/// The port of each register.
const PORT: u16 = 4_600;

/// The first port of the network runtimes that call the registers.
const CALLER_PORT: u16 = 30_000;

/// The longest life of a register before it starts again by itself, in
/// milliseconds.
const LIFE_MS: u64 = 60_000;

/// A register goes away after this time at most, in milliseconds, when the election
/// can live through it.
const GOES_MS: u64 = 40_000;

/// The longest time that one is away and comes back, in milliseconds.
const AWAY_MS: u64 = 60_000;

/// The network runtime of a member, polled beside its calls.
pub type Driver = RpcDriver<SimProviders>;

fn stopped(error: impl std::fmt::Display) -> SimulationError {
    SimulationError::IoError(error.to_string())
}

/// The process of one register.
pub struct RegisterProcess {
    planted: Option<Break>,
}

impl RegisterProcess {
    /// A register, with a planted break or none.
    #[must_use]
    pub fn new(planted: Option<Break>) -> Self {
        Self { planted }
    }

    /// May register `me` go now? The others that answer must be a majority of the
    /// registers in force: past that the election cannot heal. So the third one of six
    /// waits until a leader took the two before it out.
    fn may_go(&self, registry: &Registry, me: usize, count: usize) -> bool {
        let there = (0..count).filter(|one| *one != me && !registry.is_away(*one));
        if self.planted == Some(Break::NoNewSet) {
            return there.count() >= 2;
        }
        // A record that nobody read yet can hold a new set.
        if registry.hides_a_set() {
            return false;
        }
        let Ok(truth) = Truth::of(&registry.records()) else {
            return false;
        };
        let is_in_force = |place: usize| truth.set.is_none_or(|set| set >> place & 1 == 1);
        let set = (0..count).filter(|place| is_in_force(*place)).count();
        there.filter(|place| is_in_force(*place)).count() > set / 2
    }
}

#[async_trait]
impl Process for RegisterProcess {
    fn name(&self) -> &str {
        GROUP
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let at = format!("{}:{PORT}", ctx.my_ip());
        let listening = RpcDriver::listen(ctx.providers().clone(), &at, RpcConfig::default());
        let (driver, rpc) = listening.await.map_err(stopped)?;
        let registered = rpc.register_well_known::<Beat>(REGISTER, AccessClass::Public);
        let (_, mut beats) = registered.map_err(stopped)?;
        let registry = Registry::of(ctx.state());
        let random = ctx.random();
        let serves = async {
            let mut register = Register::new(random.random());
            let (me, count) = (
                place_in(ctx, GROUP),
                ctx.topology().ips_in_group(GROUP).len(),
            );
            let mut goes = Duration::from_millis(random.random_range(1..GOES_MS));
            loop {
                let life = Duration::from_millis(random.random_range(1..LIFE_MS));
                let end = ctx.time().now() + life;
                while let Some(asked) = beats.recv().await {
                    if ctx.time().now() > end && !registry.calm() {
                        registry.record(Event::Count(AGAIN));
                        register = Register::new(random.random());
                        break;
                    }
                    if ctx.time().now() > goes
                        && !registry.calm()
                        && !registry.is_away(me)
                        && self.may_go(&registry, me, count)
                    {
                        let long = random.random_range(1..AWAY_MS);
                        let is_gone =
                            self.planted == Some(Break::NoNewSet) || random.random_bool(0.4);
                        registry.takes(me, (!is_gone).then(|| registry.now() + long));
                        goes = ctx.time().now()
                            + Duration::from_millis(long + random.random_range(1..GOES_MS));
                    }
                    if registry.is_away(me) {
                        // It comes back with nothing, as a new process.
                        register = Register::new(random.random());
                        continue;
                    }
                    let answer = register.answer(Some(CELL), &asked.request);
                    asked.reply.send(&answer);
                }
            }
        };
        moonpool_sim::select! {
            () = ctx.shutdown().cancelled() => Ok(()),
            error = driver.run() => Err(stopped(error)),
            () = serves => Ok(()),
        }
    }
}

/// The registers of the run, for a member on the machine of `ctx`. A call waits
/// for `patience`.
///
/// # Errors
///
/// The network runtime does not start.
pub async fn reach(
    ctx: &SimContext,
    patience: Duration,
) -> SimulationResult<(Driver, RpcRegisters<SimProviders>)> {
    // Each runtime of the run has a port of its own: a program that starts again
    // meets no late message of the one before.
    let port = u16::try_from(Registry::of(ctx.state()).new_caller())
        .ok()
        .and_then(|number| CALLER_PORT.checked_add(number))
        .ok_or_else(|| stopped("no port is left"))?;
    let at = format!("{}:{port}", ctx.my_ip());
    let listening = RpcDriver::listen(ctx.providers().clone(), &at, RpcConfig::default());
    let (driver, rpc) = listening.await.map_err(stopped)?;
    let machines = ctx.topology().ips_in_group(GROUP).into_iter();
    let machines = machines.map(|ip| format!("{ip}:{PORT}").parse::<SocketAddr>());
    let machines: Vec<_> = machines.collect::<Result<_, _>>().map_err(stopped)?;
    Ok((
        driver,
        RpcRegisters::new(rpc, (CELL, JOURNAL), machines, patience),
    ))
}
