//! The judge **wall**: a namespace shows its own journals, and none of another one.
//!
//! Every journal of a run has the same name ([`journal_name`]), and most namespaces
//! have none. A stranger asks one machine at a time for that name in a namespace
//! that has no journal, and for the journals of that namespace. It does so while the
//! faults run on half of the seeds, and on each seed after them. While the faults
//! run, the cell can create one there at any moment, so the judge holds each
//! answer to the namespace that the journal belongs to. After they stop, each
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
use paros_control::cell::{Cell, Description, NamespacePath, Owner};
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

/// The client that knows the name of a journal and not the namespace that has it.
pub(crate) struct Stranger {
    ctx: SimContext,
    record: Record,
    /// For each machine, the calls that ask it alone, one time.
    machines: Vec<(SocketAddr, Calls<SimProviders>)>,
    planted: Option<Break>,
}

/// The journals of the namespace `path` in `cell`.
fn of(cell: &Cell, path: &NamespacePath) -> Vec<JournalId> {
    let own = journals(cell).filter(|one| one.path == *path);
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

/// Whether the stranger asks while the faults run, and not only after them.
pub(crate) fn asks_often() -> bool {
    swarm_op_enabled(ASKS)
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

    /// Judges a journal that a machine showed for `path`, against the state
    /// after the answer.
    fn judge(&self, path: &NamespacePath, shown: JournalId) -> SimulationResult<()> {
        if of(&self.cell(), path).contains(&shown) {
            return Ok(());
        }
        let id = shown.0;
        let why = format!("wall: {path} is shown {id:x}, which it does not have");
        Err(failed(why))
    }

    /// The namespaces with no journal in `cell`.
    fn empty(cell: &Cell) -> Vec<NamespacePath> {
        let tenants = cell.tenants_of(Owner::Person);
        let every = tenants.flat_map(|(tenant, one)| {
            one.namespaces.keys().map(|namespace| NamespacePath {
                tenant: tenant.clone(),
                namespace: namespace.clone(),
            })
        });
        every.filter(|path| of(cell, path).is_empty()).collect()
    }

    /// A namespace with no journal, while another one has one.
    fn some_empty(&self) -> Option<NamespacePath> {
        let cell = self.cell();
        journals(&cell).next()?;
        let mut without = Self::empty(&cell);
        if without.is_empty() {
            return None;
        }
        let one = self.ctx.random().random_range(0..without.len());
        Some(without.swap_remove(one))
    }

    /// A namespace with no journal, in a tenant that has one.
    fn sibling(&self) -> Option<NamespacePath> {
        let cell = self.cell();
        let used: Vec<_> = journals(&cell).map(|one| one.path.tenant).collect();
        let mut without = Self::empty(&cell).into_iter();
        without.find(|path| used.contains(&path.tenant))
    }

    /// Judges the journals that a machine opens and lists for `path`, each
    /// answer alone. Did the machine answer both questions?
    async fn ask(
        &self,
        calls: &Calls<SimProviders>,
        path: &NamespacePath,
    ) -> SimulationResult<bool> {
        let first = || journals(&self.cell()).next().map(|one| one.path);
        // One break changes the question of `open`, and the other one the one of `list`.
        let (opens, lists) = match self.planted {
            // It looks the journal up by its name alone: it is the one of the first
            // namespace that has this name.
            Some(Break::OpensByNameAlone) => (first(), None),
            Some(Break::ForgetsTheNamespace) => {
                (None, Some(NamespacePath::default_of(path.tenant.clone())))
            }
            _ => (None, None),
        };
        let asked = opens.as_ref().unwrap_or(path);
        let request = OpenRequest {
            tenant: asked.tenant.to_string(),
            namespace: asked.namespace.to_string(),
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
                self.judge(path, opened.booking().journal)?;
            }
        }
        let asked = lists.as_ref().unwrap_or(path);
        let request = ListRequest {
            after: String::new(),
            tenant: asked.tenant.to_string(),
            namespace: asked.namespace.to_string(),
            position: None,
            ..ListRequest::default()
        };
        let listed = calls.catalog(|at| at.list(), &request).await;
        let Some(listed) = answered(listed)? else {
            return Ok(false);
        };
        for one in &listed.page {
            self.judge(path, JournalId(one.id))?;
        }
        Ok(true)
    }

    /// Asks machines at random moments until `end`, while the faults run. On half
    /// of the seeds it asks none: a machine that is asked reads the control journal
    /// at once, and that hides one that never reads by itself
    /// ([`Break::StopsReading`]).
    pub(crate) async fn work(&self, end: Duration) -> SimulationResult<()> {
        let (time, random) = (self.ctx.time(), self.ctx.random());
        if !asks_often() {
            return Ok(());
        }
        while time.now() < end {
            let pause = PAUSE.mul_f64(random.random_ratio());
            time.sleep(pause).await.map_err(failed)?;
            // Half of the questions are about a namespace beside one with a journal.
            let sibling = self.sibling().filter(|_| random.random_bool(0.5));
            let Some(path) = sibling.or_else(|| self.some_empty()) else {
                continue;
            };
            let (_, calls) = &self.machines[random.random_range(0..self.machines.len())];
            let asked = self.ask(calls, &path).await?;
            if asked && self.record.has_faults() {
                self.record.count("namespace with no journal asked for one");
            }
        }
        Ok(())
    }

    /// Each machine says that a namespace has no journal, and that one beside a namespace
    /// with a journal has none. The cell creates nothing now.
    pub(crate) async fn after(&self, end: Duration) -> SimulationResult<()> {
        let path = self.some_empty();
        let path = path.ok_or_else(|| failed("wall: every namespace has a journal"))?;
        let sibling = self.sibling();
        for path in [Some(&path), sibling.as_ref()].into_iter().flatten() {
            for (machine, calls) in &self.machines {
                while !self.ask(calls, path).await? {
                    if self.ctx.time().now() >= end {
                        let why = format!("liveness: {machine} says nothing of {path}");
                        return Err(failed(why));
                    }
                }
            }
        }
        if sibling.is_some() {
            self.record
                .count("every machine keeps two namespaces of one tenant apart");
        }
        if !neighbour::others(&self.ctx).is_empty() {
            self.record.count(neighbour::CLIENT_AMONG_BOTH);
        }
        self.record
            .count("every machine keeps the namespaces apart");
        Ok(())
    }
}
