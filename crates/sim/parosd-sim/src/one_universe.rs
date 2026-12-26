//! Two cells in one universe, and the judge **place**: a machine never says of a namespace
//! of the other cell that it does not exist, and a client finds the cell of a namespace.
//!
//! It is half of the runs with a second cell ([`crate::neighbour`]). In the other half, the
//! two cells are two universes that use the same names.
//!
//! The first cell has the first half of the buckets, and the neighbour has the second half.
//! Each program takes the names whose bucket is in the half of its own cell. No directory
//! exists yet, so the harness gives the map of the two cells to each machine, at a moment of
//! its own after both cells are formed. Until then the machine has the map of its plan, which
//! gives every namespace to its own cell. So for a time the machines, and a client that read
//! the first map, disagree.

use std::net::SocketAddr;
use std::time::Duration;

use moonpool_sim::{
    RandomProvider, SimContext, SimProviders, SimulationResult, TimeProvider, swarm_op_enabled,
};
use paros_client::{CallError, Calls, ClientError, Universe};
use paros_control::cell::NamespacePath;
use paros_control::universe::{Bucket, Map};
use paros_protocol::{ListRequest, OpenRequest};
use parosd::place::Maps;

use crate::creator::{Created, journal_name, journals};
use crate::neighbour::{self, NEIGHBOUR};
use crate::planted::Break;
use crate::record::Record;
use crate::{GROUP, failed};

/// The swarm id of a run whose two cells are in one universe.
const ONE: u8 = 31;

/// The first bucket of the neighbour.
const HALF: u16 = Bucket::COUNT / 2;

/// The longest time that a machine keeps its first map after both cells are formed.
const LATE: Duration = Duration::from_secs(20);

/// The most time between two questions while the faults run.
const PAUSE: Duration = Duration::from_secs(4);

/// How often somebody looks whether both cells are formed.
const POLL: Duration = Duration::from_millis(500);

/// The count of a client that had the map of one cell, and then found the other cell.
const OLD_MAP: &str = "client with an old map found the other cell";

/// The count of a machine that says "not here" while the faults run.
const REFUSED: &str = "namespace of the other cell refused while the faults run";

/// The count of the end of a run.
const AFTER: &str = "every machine knows the namespaces of the other cell";

/// What the runs with one universe must do.
pub(crate) const MUST: [&str; 3] = [OLD_MAP, REFUSED, AFTER];

/// Whether the two cells of this run are in one universe.
pub(crate) fn is_one(ctx: &SimContext) -> bool {
    !neighbour::others(ctx).is_empty() && swarm_op_enabled(ONE)
}

/// `base`, or the first `base-1`, `base-2`.. for which `path` gives a namespace of the cell of
/// `ctx`. In a run with two universes, or with one cell, it is always `base`.
pub(crate) fn name_here<T>(
    ctx: &SimContext,
    base: &str,
    path: impl Fn(&str) -> (T, NamespacePath),
) -> T {
    let near = neighbour::group(ctx) == NEIGHBOUR;
    let is_here = |at: &NamespacePath| !is_one(ctx) || (Bucket::of(at).number() >= HALF) == near;
    let more = (1..).map(|n| format!("{base}-{n}"));
    let mut names = std::iter::once(base.to_owned()).chain(more);
    let found = names.find_map(|name| {
        let (name, at) = path(&name);
        is_here(&at).then_some(name)
    });
    found.expect("half of the names are of each cell")
}

/// The map of the two cells, once both are formed.
fn map(ctx: &SimContext) -> Option<Map> {
    let plan = |group| Record::known(ctx.state(), group)?.plan();
    let (first, second) = (plan(GROUP)?, plan(NEIGHBOUR)?);
    let at = first.machines().values().copied();
    let map = Map::of_one(first.universe(), first.cell(), at);
    let map = map.with_cell(second.cell(), second.machines().values().copied())?;
    let half = Bucket::new(HALF)?;
    let last = Bucket::new(Bucket::COUNT - 1)?;
    map.with_buckets(half, last, second.cell())
}

fn known(ip: &str) -> String {
    format!("parosd-sim {ip} has the map")
}

/// Whether the harness gave the map of the two cells to the machine at `ip`.
fn has_map(ctx: &SimContext, ip: &str) -> bool {
    ctx.state().get::<bool>(&known(ip)).is_some()
}

/// The map that the machine of `ctx` starts with. One that had the map of the two cells before
/// its restart has it at once: it will read it in the control journal of its cell.
pub(crate) fn first(ctx: &SimContext, planted: Option<Break>) -> Maps {
    let maps = Maps::default();
    if has_map(ctx, ctx.my_ip()) {
        give(ctx, &maps, planted);
    }
    maps
}

fn give(ctx: &SimContext, maps: &Maps, planted: Option<Break>) {
    if let Some(map) = map(ctx).filter(|_| planted != Some(Break::ForgetsTheMap)) {
        maps.learn(map);
    }
}

/// Gives the map to the machine of `ctx`, which holds `maps`, at some moment after both cells
/// are formed. Never returns.
pub(crate) async fn learns(ctx: &SimContext, maps: &Maps, planted: Option<Break>) {
    let me = ctx.my_ip();
    let give = async {
        while is_one(ctx) && !has_map(ctx, me) {
            let pause = if map(ctx).is_some() {
                LATE.mul_f64(ctx.random().random_ratio())
            } else {
                POLL
            };
            ctx.time().sleep(pause).await.ok()?;
            if pause != POLL && map(ctx).is_some() {
                give(ctx, maps, planted);
                ctx.state().publish(&known(me), true);
            }
        }
        Some(())
    };
    give.await;
    std::future::pending::<()>().await;
}

/// The client that asks for the namespaces of the other cell ([module docs](self)).
pub(crate) struct Traveller {
    ctx: SimContext,
    record: Record,
    /// For each machine of its own cell, the calls that ask it alone, one time.
    machines: Vec<(SocketAddr, Calls<SimProviders>)>,
    /// It knows the machines of its own cell only.
    universe: Universe<SimProviders>,
}

impl Traveller {
    pub(crate) fn new(
        ctx: &SimContext,
        machines: Vec<(SocketAddr, Calls<SimProviders>)>,
        universe: Universe<SimProviders>,
    ) -> Self {
        Self {
            ctx: ctx.clone(),
            record: Record::of(ctx),
            machines,
            universe,
        }
    }

    /// A journal of a person in the other cell, once there is one.
    fn journal_there(&self) -> Option<Created> {
        let there = neighbour::other_record(&self.ctx)?.reigns().cell()?;
        journals(&there).next()
    }

    /// Asks the machine at `at` of its own cell for a journal of the other one. Did the machine
    /// refuse both questions? A machine that has only its first map is not asked.
    async fn asks(
        &self,
        (at, calls): &(SocketAddr, Calls<SimProviders>),
        journal: &Created,
    ) -> SimulationResult<bool> {
        if !has_map(&self.ctx, &at.ip().to_string()) {
            return Ok(false);
        }
        let (tenant, namespace) = (
            journal.path.tenant.to_string(),
            journal.path.namespace.to_string(),
        );
        let open = OpenRequest {
            tenant: tenant.clone(),
            namespace: namespace.clone(),
            name: journal_name().to_string(),
            ..OpenRequest::default()
        };
        let list = ListRequest {
            tenant,
            namespace,
            ..ListRequest::default()
        };
        let opened = calls.catalog(|at| at.open(), &open).await.map(|_| "open");
        let listed = calls.catalog(|at| at.list(), &list).await.map(|_| "list");
        let mut refused = 0;
        for answer in [opened, listed] {
            match answer {
                Err(CallError::NotHere(_)) => refused += 1,
                Err(CallError::NoAnswer | CallError::NotReady) => {}
                other => {
                    let path = &journal.path;
                    let why =
                        format!("place: {at} answers for {path} of the other cell: {other:?}");
                    return Err(failed(why));
                }
            }
        }
        Ok(refused == 2)
    }

    /// Looks for a journal of the other cell with the map. Did the client find it?
    async fn finds(&self, journal: &Created) -> SimulationResult<bool> {
        let Ok(before) = self.universe.map().await else {
            return Ok(false);
        };
        let path = &journal.path;
        let found = self.universe.call(path, |cell| async move {
            let there = cell.namespace(path.clone());
            there.describe(&journal_name()).await
        });
        let found = match found.await {
            Ok(found) => found.booking().journal,
            Err(ClientError::NoAnswer | ClientError::NotReady) => return Ok(false),
            // The machine of its own cell has only its first map: it knows no other cell, as
            // before the cells were in one universe.
            Err(ClientError::UnknownTenant) if !self.all_have_the_map() => return Ok(false),
            Err(error) => return Err(failed(format!("place: no {path} for a client: {error}"))),
        };
        if found != journal.entry.booking.journal {
            let why = format!("place: {path} is {:x} for a client", found.0);
            return Err(failed(why));
        }
        if before.cells().len() == 1 {
            self.record.count(OLD_MAP);
        }
        Ok(true)
    }

    fn all_have_the_map(&self) -> bool {
        let mut machines = self.machines.iter();
        machines.all(|(at, _)| has_map(&self.ctx, &at.ip().to_string()))
    }

    /// Asks at random moments until `end`, while the faults run.
    pub(crate) async fn work(&self, end: Duration) -> SimulationResult<()> {
        let (time, random) = (self.ctx.time(), self.ctx.random());
        while is_one(&self.ctx) && time.now() < end {
            let pause = PAUSE.mul_f64(random.random_ratio());
            time.sleep(pause).await.map_err(failed)?;
            let Some(journal) = self.journal_there() else {
                // It reads the map while its cell is alone in it.
                let _ = self.universe.map().await;
                continue;
            };
            let one = &self.machines[random.random_range(0..self.machines.len())];
            if self.asks(one, &journal).await? && self.record.has_faults() {
                self.record.count(REFUSED);
            }
            self.finds(&journal).await?;
        }
        Ok(())
    }

    /// Each machine of its own cell says that a namespace of the other cell is not here, and the
    /// client finds its journal.
    pub(crate) async fn after(&self, end: Duration) -> SimulationResult<()> {
        if !is_one(&self.ctx) {
            return Ok(());
        }
        let late = |what: String| failed(format!("liveness: {what}"));
        let journal = self.journal_there();
        let journal = journal.ok_or_else(|| late("the other cell has no journal".to_owned()))?;
        for one in &self.machines {
            while !self.asks(one, &journal).await? {
                if self.ctx.time().now() >= end {
                    return Err(late(format!("{} does not say \"not here\"", one.0)));
                }
                self.ctx.time().sleep(POLL).await.map_err(failed)?;
            }
        }
        while !self.finds(&journal).await? {
            if self.ctx.time().now() >= end {
                return Err(late(format!("no client finds {}", journal.path)));
            }
        }
        self.record.count(AFTER);
        Ok(())
    }
}
