//! The judge **wall**: a tenant sees its own journals, and none of another one.
//!
//! Every journal of a run has the same name ([`journal_name`]), and most tenants
//! have none. A stranger asks one machine at a time for that name in a tenant
//! that has no journal, and for the journals of that tenant. It does so while the
//! faults run on half of the seeds, and on each seed after them. While the faults
//! run, the cell can create one there at any moment, so the judge holds each
//! answer to the tenant that the journal belongs to. After they stop, each
//! machine must say that there is no journal, and give an empty list.
//!
//! The records that cross from one journal to another one are for the ledger: no
//! two journals of a run get an equal block, so a journal that shows a block of
//! another one shows a record that nobody sent to it.

use std::net::SocketAddr;
use std::time::Duration;

use moonpool_sim::{
    RandomProvider, SimContext, SimProviders, SimulationResult, TimeProvider, swarm_op_enabled,
};
use paros_client::{CallError, Calls};
use paros_consensus::journal::JournalId;
use paros_control::cell::{Cell, Description, NamespaceName, Owner, TenantName};
use paros_protocol::{ListRequest, OpenRequest, Status};

use crate::creator::{journal_name, journals};
use crate::failed;
use crate::neighbour;
use crate::planted::Break;
use crate::record::Record;

/// The most time between two questions while the faults run.
const PAUSE: Duration = Duration::from_secs(4);

/// The swarm id of a stranger that asks while the faults run. It is one draw
/// for the whole run, because [`Stranger::work`] can run two times in it.
const ASKS: u8 = 22;

/// The client that knows the name of a journal and not the tenant that has it.
pub(crate) struct Stranger {
    ctx: SimContext,
    record: Record,
    /// For each machine, the calls that ask it alone, one time.
    machines: Vec<(SocketAddr, Calls<SimProviders>)>,
    planted: Option<Break>,
}

/// The journals of `tenant` in `cell`.
fn of(cell: &Cell, tenant: &TenantName) -> Vec<JournalId> {
    let own = journals(cell).filter(|one| one.path.tenant == *tenant);
    own.map(|one| one.entry.booking.journal).collect()
}

/// The answer to a question, or `None` when the machine has none now.
fn answered<T>(answer: Result<T, CallError>) -> SimulationResult<Option<T>> {
    match answer {
        Ok(answer) => Ok(Some(answer)),
        // `NoneOfCell`: only machines of the other cell were there to answer.
        Err(CallError::NoAnswer | CallError::NotReady | CallError::NoneOfCell(_)) => Ok(None),
        Err(error) => Err(failed(format!("wall: {error}"))),
    }
}

impl Stranger {
    pub(crate) fn new(
        ctx: &SimContext,
        machines: Vec<(SocketAddr, Calls<SimProviders>)>,
        planted: Option<Break>,
    ) -> Self {
        Self {
            ctx: ctx.clone(),
            record: Record::of(ctx),
            machines,
            planted,
        }
    }

    fn cell(&self) -> Cell {
        let cell = self.record.reigns().cell();
        cell.expect("the stranger asks a cell that is formed")
    }

    /// Judges a journal that a machine showed for `tenant`, against the state
    /// after the answer.
    fn judge(&self, tenant: &TenantName, shown: JournalId) -> SimulationResult<()> {
        if of(&self.cell(), tenant).contains(&shown) {
            return Ok(());
        }
        let id = shown.0;
        let why = format!("wall: {tenant} is shown {id:x}, which it does not have");
        Err(failed(why))
    }

    /// A tenant with no journal, while another tenant has one.
    fn tenant(&self) -> Option<TenantName> {
        let cell = self.cell();
        journals(&cell).next()?;
        let tenants = cell.tenants_of(Owner::Person);
        let without = tenants.filter(|(_, one)| one.journals().next().is_none());
        let without: Vec<_> = without.map(|(name, _)| name).collect();
        let some = without.len().checked_sub(1)?;
        Some(without[self.ctx.random().random_range(0..some + 1)].clone())
    }

    /// Judges the journals that a machine opens and lists for `tenant`, each
    /// answer alone. Did the machine answer both questions?
    async fn ask(
        &self,
        calls: &Calls<SimProviders>,
        tenant: &TenantName,
    ) -> SimulationResult<bool> {
        // The planted break looks the journal up by its name alone: it is the one
        // of the first tenant that has this name.
        let first = journals(&self.cell()).next().map(|one| one.path.tenant);
        let asked = first.filter(|_| self.planted == Some(Break::OpensByNameAlone));
        let request = OpenRequest {
            tenant: asked.as_ref().unwrap_or(tenant).to_string(),
            namespace: NamespaceName::default().to_string(),
            name: journal_name().to_string(),
            position: None,
            ..OpenRequest::default()
        };
        match calls.catalog(|at| at.open(), &request).await {
            Err(CallError::Refused(Status::NotFound)) => {}
            opened => {
                let Some(opened) = answered(opened)? else {
                    return Ok(false);
                };
                let opened = Description::from_bytes(&opened.description);
                let opened = opened.ok_or_else(|| failed("wall: a journal with no booking"))?;
                self.judge(tenant, opened.booking().journal)?;
            }
        }
        let request = ListRequest {
            after: String::new(),
            tenant: tenant.to_string(),
            namespace: NamespaceName::default().to_string(),
            position: None,
            ..ListRequest::default()
        };
        let listed = calls.catalog(|at| at.list(), &request).await;
        let Some(listed) = answered(listed)? else {
            return Ok(false);
        };
        for one in &listed.page {
            self.judge(tenant, JournalId(one.id))?;
        }
        Ok(true)
    }

    /// Asks machines at random moments until `end`, while the faults run. On half
    /// of the seeds it asks none: a machine that is asked reads the control journal
    /// at once, and that hides one that never reads by itself
    /// ([`Break::StopsReading`]).
    pub(crate) async fn work(&self, end: Duration) -> SimulationResult<()> {
        let (time, random) = (self.ctx.time(), self.ctx.random());
        if !swarm_op_enabled(ASKS) {
            return Ok(());
        }
        while time.now() < end {
            let pause = PAUSE.mul_f64(random.random_ratio());
            time.sleep(pause).await.map_err(failed)?;
            let Some(tenant) = self.tenant() else {
                continue;
            };
            let (_, calls) = &self.machines[random.random_range(0..self.machines.len())];
            let asked = self.ask(calls, &tenant).await?;
            if asked && self.record.has_faults() {
                self.record.count("tenant with no journal asked for one");
            }
        }
        Ok(())
    }

    /// Each machine says that a tenant has no journal. The cell creates nothing
    /// now.
    pub(crate) async fn after(&self, end: Duration) -> SimulationResult<()> {
        let tenant = self.tenant();
        let tenant = tenant.ok_or_else(|| failed("wall: every tenant has a journal"))?;
        for (machine, calls) in &self.machines {
            while !self.ask(calls, &tenant).await? {
                if self.ctx.time().now() >= end {
                    let why = format!("liveness: {machine} says nothing of {tenant}");
                    return Err(failed(why));
                }
            }
        }
        if !neighbour::others(&self.ctx).is_empty() {
            self.record.count(neighbour::CLIENT_AMONG_BOTH);
        }
        self.record.count("every machine keeps the tenants apart");
        Ok(())
    }
}
