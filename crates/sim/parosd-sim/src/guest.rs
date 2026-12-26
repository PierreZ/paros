//! The judge **paros**: a person changes nothing in the tenant `paros`, which
//! holds the journals of the cell itself.
//!
//! A guest asks the cell for what belongs to Paros, with the client that every
//! person has: a tenant with a reserved name, a namespace and a journal in the
//! tenant `paros`, and a write to the control journal, to the journal of the
//! election or to the directory of the universe. It does so while the faults run on half of the seeds, and on each
//! seed after them. Each time the cell or the client must refuse, and name the
//! reason. The guest reads the journals, as a person can.
//!
//! What a foreign record does to the cell is for the other judges.

use std::pin::pin;
use std::time::Duration;

use futures::future::{self, Either};
use moonpool_sim::{
    RandomProvider, SimContext, SimProviders, SimulationResult, TimeProvider, swarm_op_enabled,
};
use paros_client::{
    Client, ClientError, Description, Journal, JournalError, JournalName, NamespaceName,
    NamespacePath, Owner, RequestId, TenantName, Value,
};

use crate::creator::journal_name;
use crate::failed;
use crate::one_universe;
use crate::planted::Break;
use crate::program::seen;
use crate::record::Record;

/// The most time between two visits while the faults run.
const PAUSE: Duration = Duration::from_secs(4);

/// The swarm id of a guest that asks while the faults run. A machine that is
/// asked reads the control journal, so on the other seeds none asks
/// ([`crate::wall`]).
const ASKS: u8 = 29;

/// The count of a visit while the faults run: the cell refused all of it.
pub(crate) const UNDER_FAULTS: &str = "person refused in the tenant of paros while the faults run";

/// The count of a visit after the faults.
pub(crate) const AFTER: &str = "person refused in the tenant of paros after the faults";

/// A person that wants to change what belongs to Paros.
pub(crate) struct Guest<'a> {
    ctx: SimContext,
    record: Record,
    client: &'a Client<SimProviders>,
    planted: Option<Break>,
}

/// The answer to `what`, which must be a refusal. `None` when the cell has no
/// answer now.
fn refused<T>(
    what: &str,
    answer: Result<T, ClientError>,
    is_right: impl Fn(&ClientError) -> bool,
) -> SimulationResult<Option<()>> {
    match answer {
        Err(ClientError::NoAnswer | ClientError::NotReady) => Ok(None),
        Err(error) if is_right(&error) => Ok(Some(())),
        Err(error) => Err(failed(format!("paros: a person {what}: {error}"))),
        Ok(_) => Err(failed(format!(
            "paros: a person {what}, and the cell did it"
        ))),
    }
}

impl<'a> Guest<'a> {
    pub(crate) fn new(
        ctx: &SimContext,
        client: &'a Client<SimProviders>,
        planted: Option<Break>,
    ) -> Self {
        Self {
            ctx: ctx.clone(),
            record: Record::of(ctx),
            client,
            planted,
        }
    }

    fn request(&self) -> RequestId {
        RequestId(self.ctx.random().random())
    }

    /// Asks for one thing after the other. `false` when the cell did not answer
    /// one of them.
    async fn visit(&self) -> SimulationResult<bool> {
        let cell = self.record.reigns().cell();
        let plan = self.record.plan().zip(cell);
        let (plan, cell) = plan.expect("the guest asks a cell that is formed");
        let of_paros = |error: &ClientError| matches!(error, ClientError::OfParos);

        let names = ["paros", "paros-tools"];
        let name = names[self.ctx.random().random_range(0..names.len())];
        let name = TenantName::new(name).expect("a good name");
        let made = self.client.create_tenant_as(&name, self.request()).await;
        let is_reserved = |error: &ClientError| matches!(error, ClientError::ReservedName);
        if refused("creates a reserved tenant", made, is_reserved)?.is_none() {
            return Ok(false);
        }

        let own = NamespacePath::of_cell(plan.cell());
        // The planted break is a controller that does not look at the owner: it
        // does the same in `paros` as in the tenant of a person.
        let person = cell.tenants_of(Owner::Person).next();
        let tenant = person.filter(|_| self.planted == Some(Break::ServesAnyOwner));
        let tenant = tenant.map_or(&own.tenant, |(name, _)| name);
        let path = NamespacePath {
            tenant: tenant.clone(),
            namespace: NamespaceName::new("mine").expect("a good name"),
        };
        let made = self.client.create_namespace_as(&path, self.request()).await;
        if refused("creates a namespace of paros", made, of_paros)?.is_none() {
            return Ok(false);
        }

        let own = self.client.namespace(own);
        let names = [
            JournalName::control(),
            JournalName::election(),
            journal_name(),
        ];
        let name = &names[self.ctx.random().random_range(0..names.len())];
        let made = own.create_as(name, self.request()).await;
        if refused("creates a journal of paros", made, of_paros)?.is_none() {
            return Ok(false);
        }

        // Of two cells in one universe, only one has the directory that the map names.
        let has_directory = cell.directory().is_some() && !one_universe::is_one(&self.ctx);
        let (own, name) = match self.ctx.random().random_range(0..3) {
            2 if has_directory => {
                let universe = self.client.namespace(NamespacePath::of_universe());
                (universe, &JournalName::directory())
            }
            0 => (own, &names[0]),
            _ => (own, &names[1]),
        };
        let Some(description) = seen(own.describe(name).await)? else {
            return Ok(false);
        };
        let Some((mut journal, receiving)) = seen(own.journal(name).await)? else {
            return Ok(false);
        };
        let used = pin!(self.writes(&mut journal, name, &description));
        match future::select(used, pin!(receiving.run())).await {
            Either::Left((used, _)) => used,
            Either::Right((error, _)) => Err(failed(error)),
        }
    }

    /// Reads the journal `name` of Paros, then makes one call that changes it.
    async fn writes(
        &self,
        journal: &mut Journal<'_, SimProviders>,
        name: &JournalName,
        description: &Description,
    ) -> SimulationResult<bool> {
        let view = match journal.view().await {
            Ok(view) => view,
            Err(
                JournalError::NoAnswer
                | JournalError::Open(ClientError::NoAnswer | ClientError::NotReady),
            ) => return Ok(false),
            Err(error) => return Err(failed(format!("paros: a person reads {name}: {error}"))),
        };
        let record = vec![Value::from(b"foreign")];
        let call = self.ctx.random().random_range(0..4);
        let ended = match call {
            _ if self.planted == Some(Break::WritesToAnyOwner) => {
                self.writes_anyway(description).await?
            }
            0 => journal.append(record).await.map(|_| ()),
            1 => journal.write(record).await.map(|_| ()),
            2 => journal.take_over().await.map(|_| ()),
            _ => match view.leader {
                Some(leader) => journal.release(leader).await.map(|_| ()),
                None => journal.handle().map(|_| ()),
            },
        };
        match ended {
            Err(JournalError::OfParos) => Ok(true),
            ended => Err(failed(format!(
                "paros: a person writes to {name}: {ended:?}"
            ))),
        }
    }

    /// The planted break: a client that does not look at the owner. It opens the
    /// journal of `description` as if a person had it, and appends to it.
    async fn writes_anyway(
        &self,
        description: &Description,
    ) -> SimulationResult<Result<(), JournalError>> {
        let opened = self.client.handle(description.config());
        let (journal, receiver) = opened.map_err(failed)?;
        let append = pin!(journal.append(vec![Value::from(b"foreign")]));
        match future::select(append, pin!(receiver.run())).await {
            Either::Left((ended, _)) => Ok(ended.map(|_| ()).map_err(|_| JournalError::NoAnswer)),
            Either::Right((error, _)) => Err(failed(error)),
        }
    }

    /// Visits the cell at random moments until `end`, while the faults run, on
    /// half of the seeds.
    pub(crate) async fn work(&self, end: Duration) -> SimulationResult<()> {
        let (time, random) = (self.ctx.time(), self.ctx.random());
        if !swarm_op_enabled(ASKS) {
            return Ok(());
        }
        while time.now() < end {
            let pause = PAUSE.mul_f64(random.random_ratio());
            time.sleep(pause).await.map_err(failed)?;
            if self.visit().await? && self.record.has_faults() {
                self.record.count(UNDER_FAULTS);
            }
        }
        Ok(())
    }

    /// The faults stopped: the cell refuses each thing before `end`, and the tenant
    /// `paros` holds the two journals of the cell, the directory of the universe, and
    /// nothing else.
    pub(crate) async fn after(&self, end: Duration) -> SimulationResult<()> {
        while !self.visit().await? {
            if self.ctx.time().now() >= end {
                return Err(failed("liveness: a person gets no refusal"));
            }
        }
        let cell = self.record.reigns().cell();
        let cell = cell.expect("the guest asks a cell that is formed");
        let mut of_paros = cell.tenants_of(Owner::Paros);
        let journals = of_paros.clone().flat_map(|(_, one)| one.journals());
        let journals: Vec<_> = journals.map(|(_, name, _)| name.as_str()).collect();
        let namespaces = of_paros.next().map(|(_, one)| one.namespaces.len());
        if journals != ["control", "election", "directory"] || namespaces != Some(2) {
            let why = format!("paros: its tenant holds {journals:?} in {namespaces:?} namespaces");
            return Err(failed(why));
        }
        self.record.count(AFTER);
        Ok(())
    }
}
