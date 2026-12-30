//! Two cells in one run, and the judge **cell**: no machine serves a call that
//! names another cell, and no machine enters another cell.
//!
//! The neighbour is a whole second cell: machines of its own, and a program of its
//! own with its own [`Record`]. So every judge of the simulation holds for each of
//! the two, while the faults hit both. A run has a neighbour only when its campaign
//! asks for one ([`crate::campaign::Campaign::beside`]).
//!
//! Three things bring the two cells together:
//!
//! - **The lost caller** ([`LostCaller`]). It sends every call of the catalog and of
//!   the controller to the machines of the other cell, with the id of its own cell.
//!   [`Calls`](paros_client::Calls) never sends such a call to a machine that says
//!   its cell, so the lost caller goes around it. A machine of a cell must answer
//!   [`Status::OtherCell`].
//! - **The mixed list.** Once a cell is formed, its operator starts each machine with
//!   the machines of both cells in `--cell`, and with `--cell-id`. A machine that lost
//!   its disk must find its own cell among them.
//! - **The mixed client.** It has the machines of both cells and the id of its own
//!   one, and asks the questions of the judge "wall" ([`crate::wall`]). Each
//!   `parosctl <thing> status` has the same list and the same id, and must say which machines
//!   are of the other cell ([`crate::status`]).
//!
//! Every created journal has the same name in both cells, and the first tenants too in a
//! run whose cells are two universes, so an answer of the wrong cell looks like a right
//! one. In the other runs the two cells are one universe (`one_universe`).

use std::net::SocketAddr;
use std::time::Duration;

use moonpool_rpc::{AccessClass, BootstrapAddress, RpcHandle, WellKnownRef};
use moonpool_sim::{
    RandomProvider, SimContext, SimProviders, SimulationResult, TimeProvider, WorkloadTopology,
};
use paros_control::cell::{Cell, CellId, NamespaceName};
use paros_protocol::{
    CatalogClient, CellControllerClient, CreateNamespaceRequest, CreateRequest,
    CreateTenantRequest, HealthRequest, ListNamespacesRequest, ListRequest, ListTenantsRequest,
    MachinesRequest, OpenRequest, PlanRequest, RegisterRequest, ReportRequest, Status, WHERE_IS,
    WhereIs, WhereReply, WhereRequest,
};

use crate::creator::{journal_name, journals};
use crate::one_universe;
use crate::planted::Break;
use crate::record::Record;
use crate::{GROUP, failed, socket};

/// The name of the group of the machines of the neighbour.
pub const NEIGHBOUR: &str = "neighbour";

/// The name of the program of the cell that every run has.
pub(crate) const PROGRAM: &str = "program";

/// The name of the program of the neighbour.
pub(crate) const NEIGHBOUR_PROGRAM: &str = "neighbour program";

/// The most time between two visits of the lost caller while the faults run.
const PAUSE: Duration = Duration::from_secs(4);

/// How long one of its calls waits.
const CALL: Duration = Duration::from_secs(3);

/// What the runs with two cells must do.
pub const MUST: [&str; 20] = [
    "`plan` for another cell refused",
    "`report` for another cell refused",
    "`machines` for another cell refused",
    "`open` for another cell refused",
    "`list` for another cell refused",
    "`list_namespaces` for another cell refused",
    "`list_tenants` for another cell refused",
    "`health` for another cell refused",
    "`register` for another cell refused",
    "`create_tenant` for another cell refused",
    "`create_namespace` for another cell refused",
    "`create` for another cell refused",
    AFTER,
    EMPTY_AMONG_BOTH,
    CLIENT_AMONG_BOTH,
    STATUS_AMONG_BOTH,
    one_universe::MUST[0],
    one_universe::MUST[1],
    one_universe::MUST[2],
    one_universe::MUST[3],
];

/// The count of a machine that refuses a call when the faults are over.
const AFTER: &str = "call for another cell refused after the faults";

/// The count of a machine that starts with an empty disk and the mixed list.
pub(crate) const EMPTY_AMONG_BOTH: &str = "empty machine starts with the machines of two cells";

/// The count of a client that has the machines of both cells and finds its own.
pub(crate) const CLIENT_AMONG_BOTH: &str = "client with the machines of two cells found its own";

/// The count of a `status` that names a machine of the other cell.
pub(crate) const STATUS_AMONG_BOTH: &str = "status named a machine of the other cell";

/// The group of the machines of the cell of `ctx`, a machine or a program.
pub(crate) fn group(ctx: &SimContext) -> &'static str {
    let neighbour = match ctx.topology().my_group() {
        Some(group) => group == NEIGHBOUR,
        // moonpool names the other programs to a program, and not itself.
        None => ctx.peer(PROGRAM).is_some(),
    };
    if neighbour { NEIGHBOUR } else { GROUP }
}

fn other(group: &str) -> &'static str {
    if group == NEIGHBOUR { GROUP } else { NEIGHBOUR }
}

/// The addresses of the machines of the cell of `ctx`.
pub(crate) fn machines(ctx: &SimContext) -> Vec<String> {
    ctx.topology().ips_in_group(group(ctx))
}

/// The sockets of the machines of the cell of `ctx`.
pub(crate) fn own(ctx: &SimContext) -> Vec<SocketAddr> {
    sockets(ctx.topology(), group(ctx))
}

/// The machines of the other cell. A run with one cell has none.
pub(crate) fn others(ctx: &SimContext) -> Vec<SocketAddr> {
    sockets(ctx.topology(), other(group(ctx)))
}

/// The record of the other cell, once there is one.
pub(crate) fn other_record(ctx: &SimContext) -> Option<Record> {
    Record::known(ctx.state(), other(group(ctx)))
}

fn sockets(topology: &WorkloadTopology, group: &str) -> Vec<SocketAddr> {
    let machines = topology.ips_in_group(group);
    machines.iter().map(|ip| socket(ip)).collect()
}

/// Waits until the program of the other cell ended its `run` too: moonpool stops every
/// machine when the first one returns. Answers how long it waited.
pub(crate) async fn ends_together(ctx: &SimContext) -> SimulationResult<Duration> {
    let ended = |group: &str| format!("parosd-sim run ended {group}");
    let mine = group(ctx);
    ctx.state().publish(&ended(mine), true);
    let since = ctx.time().now();
    if others(ctx).is_empty() {
        return Ok(Duration::ZERO);
    }
    while ctx.state().get::<bool>(&ended(other(mine))).is_none() {
        ctx.time().sleep(PAUSE / 8).await.map_err(failed)?;
    }
    Ok(ctx.time().now().saturating_sub(since))
}

/// Why `cell` has a machine of the other one.
pub(crate) fn red(ctx: &SimContext, cell: &Cell) -> Option<String> {
    let others = others(ctx);
    let mut all = cell.machines().iter();
    let (id, machine) = all.find(|(_, one)| others.contains(&one.socket))?;
    Some(format!(
        "cell: {id} at {} is a machine of the other cell",
        machine.socket
    ))
}

/// What the machine that the lost caller visits answered.
#[derive(Default)]
struct Heard {
    /// Did it refuse a call?
    refused: bool,
    /// The calls that it did not refuse, with its answers.
    served: Vec<String>,
}

/// Sends `$request` as the call `$call` of `$service`, and notes the answer. A call
/// with no answer says nothing.
macro_rules! ask {
    ($caller:expr, $heard:expr, $service:expr, $call:ident, $request:expr) => {{
        let request = $request;
        let service = $service.$call();
        let answer = service.try_get_reply_within(&request, CALL).await;
        let call = stringify!($call);
        match answer.ok().map(|reply| reply.status()) {
            None => {}
            Some(Status::OtherCell) => {
                $heard.refused = true;
                let what = concat!("`", stringify!($call), "` for another cell refused");
                $caller.record.count(what);
            }
            Some(status) => $heard.served.push(format!("{status:?} to `{call}`")),
        }
    }};
}

/// A client that has the wrong addresses ([module docs](self)).
pub(crate) struct LostCaller {
    ctx: SimContext,
    rpc: RpcHandle<SimProviders>,
    record: Record,
    planted: Option<Break>,
}

impl LostCaller {
    pub(crate) fn new(
        ctx: &SimContext,
        rpc: &RpcHandle<SimProviders>,
        planted: Option<Break>,
    ) -> Self {
        Self {
            ctx: ctx.clone(),
            rpc: rpc.clone(),
            record: Record::of(ctx),
            planted,
        }
    }

    /// Visits the machines of the other cell at random moments until `end`.
    pub(crate) async fn work(&self, end: Duration) -> SimulationResult<()> {
        let machines = others(&self.ctx);
        let (time, random) = (self.ctx.time(), self.ctx.random());
        while !machines.is_empty() && time.now() < end {
            let pause = PAUSE.mul_f64(random.random_ratio());
            time.sleep(pause).await.map_err(failed)?;
            let machine = machines[random.random_range(0..machines.len())];
            self.visit(machine).await?;
        }
        Ok(())
    }

    /// Visits each machine of the other cell one time, after the faults. One can be
    /// down: the program of its cell stops it, and judges that it comes back.
    pub(crate) async fn after(&self) -> SimulationResult<()> {
        for machine in others(&self.ctx) {
            if self.visit(machine).await? {
                self.record.count(AFTER);
            }
        }
        Ok(())
    }

    /// Sends every call to `machine`. Did it refuse one? A machine in no cell has no id
    /// to check, so it gets no call. The services that a machine names end with its
    /// process, so a machine that answers is still in the cell that it said.
    async fn visit(&self, machine: SocketAddr) -> SimulationResult<bool> {
        let at = BootstrapAddress::Resolved(machine);
        let known = WellKnownRef::<WhereIs>::new(at, WHERE_IS, AccessClass::Public);
        let known = known.at(machine).bind(&self.rpc);
        let (Some(plan), Ok(said)) = (
            self.record.plan(),
            known.try_get_reply_within(&WhereRequest {}, CALL).await,
        ) else {
            return Ok(false);
        };
        let Some(there) = said.cell else {
            return Ok(false);
        };
        let mine = plan.cell();
        if CellId(there) == mine {
            let why = format!("cell: {machine} says that it is in the cell of another one");
            return Err(failed(why));
        }
        // The planted break is a machine that does not check: the call names its cell.
        let named = if self.planted == Some(Break::ServesAnyCell) {
            there
        } else {
            mine.0
        };
        let mut heard = Heard::default();
        self.asks_the_catalog(&said, named, &mut heard).await?;
        self.asks_the_controller(&said, named, &mut heard).await?;
        if heard.served.is_empty() {
            return Ok(heard.refused);
        }
        // Every call has its answer first, so one wrong answer hides no other one.
        let served = heard.served.join(", ");
        let why = format!("cell: {machine} answers for another cell: {served}");
        Err(failed(why))
    }

    async fn asks_the_catalog(
        &self,
        said: &WhereReply,
        cell: u64,
        heard: &mut Heard,
    ) -> SimulationResult<()> {
        let Some(at) = &said.catalog else {
            return Ok(());
        };
        let catalog = CatalogClient::bind(at, &self.rpc).map_err(failed)?;
        let tenant = self.tenant();
        ask!(self, heard, catalog, plan, PlanRequest { cell });
        ask!(self, heard, catalog, report, ReportRequest { cell });
        ask!(self, heard, catalog, machines, MachinesRequest { cell });
        ask!(
            self,
            heard,
            catalog,
            open,
            OpenRequest {
                cell,
                tenant: tenant.clone(),
                namespace: NamespaceName::default().to_string(),
                name: journal_name().to_string(),
                position: None,
                known: None,
            }
        );
        ask!(
            self,
            heard,
            catalog,
            list,
            ListRequest {
                cell,
                tenant: tenant.clone(),
                namespace: NamespaceName::default().to_string(),
                ..ListRequest::default()
            }
        );
        ask!(
            self,
            heard,
            catalog,
            list_namespaces,
            ListNamespacesRequest {
                cell,
                tenant,
                ..ListNamespacesRequest::default()
            }
        );
        ask!(
            self,
            heard,
            catalog,
            list_tenants,
            ListTenantsRequest {
                cell,
                ..ListTenantsRequest::default()
            }
        );
        Ok(())
    }

    async fn asks_the_controller(
        &self,
        said: &WhereReply,
        cell: u64,
        heard: &mut Heard,
    ) -> SimulationResult<()> {
        let Some(at) = &said.controller else {
            return Ok(());
        };
        let controller = CellControllerClient::bind(at, &self.rpc).map_err(failed)?;
        let request = || {
            let random = self.ctx.random();
            (0..16).map(|_| random.random()).collect::<Vec<u8>>()
        };
        ask!(self, heard, controller, health, HealthRequest { cell });
        // A machine that runs, so a controller that does not check would take it.
        if let Some(cell_of_mine) = self.record.reigns().cell()
            && let Some((id, one)) = cell_of_mine
                .machines()
                .iter()
                .find(|(_, one)| one.in_service)
        {
            ask!(
                self,
                heard,
                controller,
                register,
                RegisterRequest {
                    cell,
                    machine: id.0,
                    socket: one.socket.to_string(),
                }
            );
        }
        ask!(
            self,
            heard,
            controller,
            create_tenant,
            CreateTenantRequest {
                cell,
                name: "lost".to_owned(),
                request: request(),
            }
        );
        ask!(
            self,
            heard,
            controller,
            create_namespace,
            CreateNamespaceRequest {
                cell,
                tenant: self.tenant(),
                name: "lost".to_owned(),
                request: request(),
                position: None,
            }
        );
        ask!(
            self,
            heard,
            controller,
            create,
            CreateRequest {
                cell,
                tenant: self.tenant(),
                namespace: NamespaceName::default().to_string(),
                name: "lost".to_owned(),
                request: request(),
                position: None,
            }
        );
        Ok(())
    }

    /// A tenant with a journal, if there is one yet: the other cell has the same names.
    fn tenant(&self) -> String {
        let cell = self.record.reigns().cell();
        let first = cell.and_then(|cell| journals(&cell).next());
        first.map_or_else(|| "lost".to_owned(), |one| one.path.tenant.to_string())
    }
}
