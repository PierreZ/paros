//! Two cells in one universe, and the judge **place**: a machine never says of a namespace
//! of the other cell that it does not exist, no controller creates something in one, and a
//! client finds the cell of a namespace.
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
use std::sync::Arc;
use std::time::Duration;

use moonpool_sim::{
    RandomProvider, SimContext, SimProviders, SimulationResult, TimeProvider, swarm_op_enabled,
};
use paros_client::{CallError, Calls, Client, ClientError, Universe};
use paros_control::cell::{NamespacePath, TenantName};
use paros_control::universe::{Bucket, Map};
use paros_protocol::{
    CreateNamespaceRequest, CreateRequest, CreateTenantRequest, ListNamespacesRequest, ListRequest,
    OpenRequest,
};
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

/// The count of a controller that creates nothing in a namespace of the other cell.
const NOT_CREATED: &str = "creation in a namespace of the other cell refused";

/// The count of the end of a run.
const AFTER: &str = "every machine knows the namespaces of the other cell";

/// What the runs with one universe must do.
pub(crate) const MUST: [&str; 4] = [OLD_MAP, REFUSED, NOT_CREATED, AFTER];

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
    let is_here = |at: &NamespacePath| !is_one(ctx) || is_of_the_cell(ctx, at);
    first_name(base, path, is_here)
}

/// Whether `at` is a namespace of the cell of `ctx`, in a run with one universe.
fn is_of_the_cell(ctx: &SimContext, at: &NamespacePath) -> bool {
    (Bucket::of(at).number() >= HALF) == (neighbour::group(ctx) == NEIGHBOUR)
}

/// `base`, or the first `base-1`, `base-2`.. for which `path` gives a namespace that is `right`.
fn first_name<T>(
    base: &str,
    path: impl Fn(&str) -> (T, NamespacePath),
    right: impl Fn(&NamespacePath) -> bool,
) -> T {
    let more = (1..).map(|n| format!("{base}-{n}"));
    let mut names = std::iter::once(base.to_owned()).chain(more);
    let found = names.find_map(|name| {
        let (name, at) = path(&name);
        right(&at).then_some(name)
    });
    found.expect("half of the names are of each cell")
}

/// The map of the two cells for the machine or the program of `ctx`, once both cells are
/// formed. No cell can join a universe yet, so each one drew the id of a universe: the map has
/// the one of the cell of `ctx`.
fn map(ctx: &SimContext) -> Option<Map> {
    let plan = |group| Record::known(ctx.state(), group)?.plan();
    let (first, second) = (plan(GROUP)?, plan(NEIGHBOUR)?);
    let at = first.machines().values().copied();
    let near = plan(neighbour::group(ctx))?;
    let map = Map::of_one(near.universe(), first.cell(), at);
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
    planted: Option<Break>,
}

impl Traveller {
    pub(crate) fn new(
        ctx: &SimContext,
        machines: Vec<(SocketAddr, Calls<SimProviders>)>,
        universe: Universe<SimProviders>,
        planted: Option<Break>,
    ) -> Self {
        Self {
            ctx: ctx.clone(),
            record: Record::of(ctx),
            machines,
            universe,
            planted,
        }
    }

    /// The same client with the first map of its cell, which has one cell: a program that did
    /// not run since then has it.
    pub(crate) fn with_the_first_map(mut self) -> Self {
        if let Some(plan) = self.record.plan() {
            let at = plan.machines().values().copied();
            let map = Map::of_one(plan.universe(), plan.cell(), at);
            self.universe = self.universe.with_map(map);
        }
        self
    }

    /// A journal of a person in the other cell, once there is one.
    fn journal_there(&self) -> Option<Created> {
        let there = neighbour::other_record(&self.ctx)?.reigns().cell()?;
        journals(&there).next()
    }

    /// A namespace of the other cell that nobody creates.
    fn nobody_there(&self) -> NamespacePath {
        let path = |name: &str| {
            let tenant = TenantName::new(name).expect("a name");
            let at = NamespacePath::default_of(tenant);
            (at.clone(), at)
        };
        first_name("nobody", path, |at| !is_of_the_cell(&self.ctx, at))
    }

    /// Asks the machine at `at` of its own cell for `path`, a namespace of the other cell. Did the machine
    /// refuse each question? A machine that has only its first map is not asked.
    async fn asks(
        &self,
        (at, calls): &(SocketAddr, Calls<SimProviders>),
        path: &NamespacePath,
    ) -> SimulationResult<bool> {
        if !has_map(&self.ctx, &at.ip().to_string()) {
            return Ok(false);
        }
        let (tenant, namespace) = (path.tenant.to_string(), path.namespace.to_string());
        let open = OpenRequest {
            tenant: tenant.clone(),
            namespace: namespace.clone(),
            name: journal_name().to_string(),
            ..OpenRequest::default()
        };
        let list = ListRequest {
            tenant: tenant.clone(),
            namespace,
            ..ListRequest::default()
        };
        let namespaces = ListNamespacesRequest {
            tenant,
            ..ListNamespacesRequest::default()
        };
        let opened = calls.catalog(|at| at.open(), &open).await.map(|_| "open");
        let listed = calls.catalog(|at| at.list(), &list).await.map(|_| "list");
        let all = calls.catalog(|at| at.list_namespaces(), &namespaces).await;
        let all = all.map(|_| "list_namespaces");
        all_refused(&at.to_string(), path, [opened, listed, all])
    }

    /// Asks the controller that the machine at `at` names to create the tenant, the namespace
    /// and a journal in `there`. Did it refuse each one? Any machine of the cell can be the
    /// controller, so nobody is asked before all of them have the map.
    async fn creates(
        &self,
        (at, calls): &(SocketAddr, Calls<SimProviders>),
        there: &NamespacePath,
    ) -> SimulationResult<bool> {
        if !self.all_have_the_map() {
            return Ok(false);
        }
        // The planted break is a controller that does not look at the map: it answers as for a
        // name of its own cell.
        let here = self.record.reigns().cell();
        let here = here.and_then(|cell| journals(&cell).next());
        let here = here.filter(|_| self.planted == Some(Break::CreatesForAnyCell));
        let path = here.map_or_else(|| there.clone(), |here| here.path);
        let request = || {
            let id: u128 = self.ctx.random().random();
            id.to_le_bytes().to_vec()
        };
        let (tenant, namespace) = (path.tenant.to_string(), path.namespace.to_string());
        let new_tenant = CreateTenantRequest {
            name: tenant.clone(),
            request: request(),
            ..CreateTenantRequest::default()
        };
        let new_namespace = CreateNamespaceRequest {
            tenant: tenant.clone(),
            name: namespace.clone(),
            request: request(),
            ..CreateNamespaceRequest::default()
        };
        let new_journal = CreateRequest {
            tenant,
            namespace,
            name: journal_name().to_string(),
            request: request(),
            ..CreateRequest::default()
        };
        let tenant = calls.controller(|at| at.create_tenant(), &new_tenant).await;
        let namespace = calls.controller(|at| at.create_namespace(), &new_namespace);
        let namespace = namespace.await;
        let journal_made = calls.controller(|at| at.create(), &new_journal).await;
        let answers = [
            tenant.map(|_| "create_tenant"),
            namespace.map(|_| "create_namespace"),
            journal_made.map(|_| "create"),
        ];
        let who = format!("the controller of {at}");
        let is_refused = all_refused(&who, there, answers)?;
        if is_refused {
            self.record.count(NOT_CREATED);
        }
        Ok(is_refused)
    }

    /// Looks for a journal of the other cell with the map. Did the client find it?
    async fn finds(&self, journal: &Created) -> SimulationResult<bool> {
        let Ok(before) = self.universe.map().await else {
            return Ok(false);
        };
        // A machine that gets the map after the call began can still answer without it.
        let knows = self.all_have_the_map();
        let path = &journal.path;
        let describe = |cell: Arc<Client<SimProviders>>| async move {
            let there = cell.namespace(path.clone());
            there.describe(&journal_name()).await
        };
        let found = if self.planted == Some(Break::KeepsItsMap) {
            match self.universe.client_of(path).await {
                Ok(cell) => describe(cell).await,
                Err(error) => Err(error),
            }
        } else {
            self.universe.call(path, describe).await
        };
        let found = match found {
            Ok(found) => found.booking().journal,
            Err(ClientError::NoAnswer | ClientError::NotReady) => return Ok(false),
            // The machine of its own cell has only its first map: it knows no other cell, as
            // before the cells were in one universe.
            Err(ClientError::UnknownTenant) if !knows => return Ok(false),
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
            let journal = self.journal_there();
            // A machine refuses every namespace of the other cell, also one that does not exist.
            // So it does not wait for the first journal there, which can come after the faults.
            let there = journal.as_ref();
            let there = there.map_or_else(|| self.nobody_there(), |journal| journal.path.clone());
            let one = &self.machines[random.random_range(0..self.machines.len())];
            if self.asks(one, &there).await? && self.record.has_faults() {
                self.record.count(REFUSED);
            }
            self.creates(one, &there).await?;
            if let Some(journal) = journal {
                self.finds(&journal).await?;
            } else {
                // It reads the map while its cell is alone in it.
                let _ = self.universe.map().await;
            }
        }
        Ok(())
    }

    /// Each machine of its own cell, and its controller, says that a namespace of the other cell
    /// is not here, and the client finds its journal. It must start with the first map
    /// ([`Self::with_the_first_map`]).
    pub(crate) async fn after(&self, end: Duration) -> SimulationResult<()> {
        if !is_one(&self.ctx) {
            return Ok(());
        }
        let late = |what: String| failed(format!("liveness: {what}"));
        let journal = self.journal_there();
        let journal = journal.ok_or_else(|| late("the other cell has no journal".to_owned()))?;
        for one in &self.machines {
            while !(self.asks(one, &journal.path).await?
                && self.creates(one, &journal.path).await?)
            {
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

/// Whether `who` said "not here" to every question on `path`, a namespace of the other cell. An
/// answer can be missing, and every other one is red.
fn all_refused(
    who: &str,
    path: &NamespacePath,
    answers: [Result<&str, CallError>; 3],
) -> SimulationResult<bool> {
    let mut refused = 0;
    for answer in answers {
        match answer {
            Err(CallError::NotHere(_)) => refused += 1,
            Err(CallError::NoAnswer | CallError::NotReady) => {}
            other => {
                let why = format!("place: {who} answers for {path} of the other cell: {other:?}");
                return Err(failed(why));
            }
        }
    }
    Ok(refused == 3)
}
