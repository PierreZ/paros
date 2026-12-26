//! The part of the program that creates tenants and journals: a client of the
//! controller of the cell.
//!
//! Each creation has one request id. The program sends the request until it
//! gets the answer, as a client that must know the end does, and it sends
//! some requests again after that. On some calls it leaves when the record is
//! written, before the answer comes, and sends the request again. The judge **create** holds the answers to
//! three rules:
//!
//! - the answers to one request name one id and one position;
//! - no name is taken: each name goes with one request;
//! - the control journal holds the creation at the position of the answer.
//!
//! Each namespace has at most one journal, always with the same name. The second journal
//! is in another tenant, or in a second namespace of the tenant of the first one: so
//! two tenants, or two namespaces of one tenant, use one name for two journals.

use std::collections::{BTreeMap, BTreeSet};
use std::pin::pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use futures::future::{self, Either};
use moonpool_sim::{
    RandomProvider, SimContext, SimProviders, SimulationResult, TimeProvider, chaos_window,
    in_chaos, swarm_op_enabled,
};
use paros_client::{CallError, Calls};
use paros_consensus::journal::Seq;
use paros_control::cell::{
    Cell, JournalEntry, JournalName, NamespaceName, NamespacePath, Owner, RequestId, TenantName,
};
use paros_protocol::{
    CreateNamespaceRequest, CreateReply, CreateRequest, CreateTenantRequest, Status,
};

use crate::failed;
use crate::one_universe::name_here;
use crate::record::Record;

/// The count of the tenants that the controller answered for.
pub(crate) const TENANT: &str = "tenant created";

/// The count of the ones that it answered for while the faults ran.
pub(crate) const TENANT_UNDER_FAULTS: &str = "tenant created while the faults run";

/// How many journals a run creates.
pub(crate) const JOURNALS: usize = 2;

/// The swarm id of a run that creates all of [`JOURNALS`] before the quiet tail.
const BOTH: u8 = 26;

/// The swarm id of a run whose second journal is in a second namespace of the tenant of
/// the first one. In another run it is in another tenant.
const NAMESPACES: u8 = 30;

/// How many journals the program asks for before the quiet tail: one or two. Always
/// two in a run that replaces every machine, where the second one is asked for just
/// after a loss.
pub(crate) fn asked_journals(record: &Record) -> usize {
    if record.is_replacing() || swarm_op_enabled(BOTH) {
        JOURNALS
    } else {
        1
    }
}

/// How long the program asks for a journal before it does something else: the
/// cell can have too few machines for it.
const JOURNAL_FOR: Duration = Duration::from_secs(20);

/// The odds that the program sends a request again after its answer.
const AGAIN: f64 = 0.3;

/// The odds that the program stops just before it gets the answer of a
/// creation, as a client that dies, and sends the request again. A cell with
/// no fault must hold this too.
const STOPS: f64 = 0.2;

/// How often the program looks whether the creation is written.
const LOOK: Duration = Duration::from_millis(1);

/// How long a journal waits at most for a machine that loses its disk.
const LOSS_FOR: Duration = Duration::from_secs(90);

/// How often the program looks for the loss.
const LOSS_POLL: Duration = Duration::from_millis(50);

/// The name of each created journal.
pub(crate) fn journal_name() -> JournalName {
    JournalName::new("orders").expect("a good name")
}

/// The namespaces that the program creates in a tenant, beside `default`: the first one
/// stays empty, and the second one gets a journal.
fn more_of(ctx: &SimContext, tenant: &TenantName) -> [NamespacePath; 2] {
    ["empty", "second"].map(|name| {
        name_here(ctx, name, |name| {
            let path = NamespacePath {
                tenant: tenant.clone(),
                namespace: NamespaceName::new(name).expect("a good name"),
            };
            (path.clone(), path)
        })
    })
}

/// A journal of a person.
#[derive(Clone, Debug)]
pub(crate) struct Created {
    /// Its namespace.
    pub(crate) path: NamespacePath,
    pub(crate) entry: JournalEntry,
    /// The position of the record that created it.
    pub(crate) at: Seq,
}

/// Every journal that a person created in `cell`.
pub(crate) fn journals(cell: &Cell) -> impl Iterator<Item = Created> {
    cell.tenants_of(Owner::Person).flat_map(|(name, tenant)| {
        tenant.journals().map(move |(namespace, _, entry)| Created {
            path: NamespacePath {
                tenant: name.clone(),
                namespace: namespace.clone(),
            },
            entry: entry.clone(),
            at: entry.born.expect("a record created it").at,
        })
    })
}

/// What the program asked for and does not know the end of. It outlives the
/// phases of a run.
#[derive(Clone, Default)]
pub(crate) struct Asks(Arc<Mutex<State>>);

#[derive(Default)]
struct State {
    /// How many tenants the program named.
    tenants: usize,
    /// The journal that it asked for.
    journal: Option<(NamespacePath, RequestId)>,
    /// The namespaces that it asked for.
    namespaces: BTreeMap<NamespacePath, RequestId>,
}

impl Asks {
    fn with<T>(&self, work: impl FnOnce(&mut State) -> T) -> T {
        work(&mut self.0.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

/// A request to the controller.
enum Ask {
    Tenant(CreateTenantRequest),
    Namespace(CreateNamespaceRequest),
    Journal(CreateRequest),
}

/// The client of the controller.
pub(crate) struct Creator {
    ctx: SimContext,
    record: Record,
    /// For each machine, the calls that ask it alone, one time. So the
    /// program sees each try that got no answer.
    calls: Vec<Calls<SimProviders>>,
    /// The one that answered last: a client asks that machine first.
    last: AtomicUsize,
}

impl Creator {
    pub(crate) fn new(ctx: &SimContext, calls: Vec<Calls<SimProviders>>) -> Self {
        Self {
            ctx: ctx.clone(),
            record: Record::of(ctx),
            calls,
            last: AtomicUsize::new(0),
        }
    }

    fn cell(&self) -> Cell {
        let cell = self.record.reigns().cell();
        cell.expect("the program creates in a cell that is formed")
    }

    fn over(&self, end: Duration) -> bool {
        self.ctx.time().now() >= end
    }

    fn request(&self) -> RequestId {
        RequestId(self.ctx.random().random())
    }

    /// Creates tenants and journals until `end`, and gives `created` each
    /// journal of the cell, one time: a journal has one writer. The cell can
    /// hold a journal before the program gets the answer of its creation.
    pub(crate) async fn work(
        &self,
        mut created: impl FnMut(Created),
        end: Duration,
    ) -> SimulationResult<()> {
        let mut given = BTreeSet::new();
        let mut give = |journal: Created| {
            if given.insert(journal.entry.booking.journal.0) {
                created(journal);
            }
        };
        while !self.over(end) {
            journals(&self.cell()).for_each(&mut give);
            let few = journals(&self.cell()).count() < asked_journals(&self.record);
            if few && self.ctx.random().random_bool(0.6) {
                let soon = || end.min(self.ctx.time().now() + JOURNAL_FOR);
                // The namespace comes before the loss: the journal is asked for at once
                // after it.
                if self.place_for_a_journal(soon()).await?.is_some()
                    && self.waits_for_a_loss(end).await?
                    && let Some(journal) = self.create_journal(soon()).await?
                {
                    give(journal);
                }
            } else if !self.create_tenant(end).await? {
                return Ok(());
            }
            // A run that replaces every machine is long, and shows nothing more
            // with many tenants.
            let most = if self.record.is_replacing() { 5.0 } else { 0.3 };
            let pause = self.ctx.random().random_ratio() * most;
            let slept = self.ctx.time().sleep(Duration::from_secs_f64(pause)).await;
            slept.map_err(failed)?;
        }
        Ok(())
    }

    /// In a run that replaces every machine, the second journal waits until a
    /// machine loses its disk and the cell does not know it yet: the first one
    /// goes through every loss. The controller can still hold the machine for
    /// one that answers, and must not book a member on it. No loss comes after the
    /// faults, so the wait ends with them. `false` when `end` came first: the journal
    /// then waits for a loss of the next phase.
    async fn waits_for_a_loss(&self, end: Duration) -> SimulationResult<bool> {
        let until = end.min(self.ctx.time().now() + LOSS_FOR);
        while self.record.is_replacing() && !self.record.is_quiet() && !self.over(until) {
            let cell = self.cell();
            // An older try can still make the second one.
            if !(1..JOURNALS).contains(&journals(&cell).count()) {
                return Ok(true);
            }
            let is_in = |id| cell.machines().get(id).is_some_and(|one| one.in_service);
            if self.record.all_gone(&self.ctx).iter().any(is_in) {
                self.record
                    .count("journal asked for just after a machine lost its disk");
                return Ok(true);
            }
            self.ctx.time().sleep(LOSS_POLL).await.map_err(failed)?;
        }
        Ok(!self.over(end))
    }

    /// Creates a tenant. `false` when that did not end before `end`.
    pub(crate) async fn create_tenant(&self, end: Duration) -> SimulationResult<bool> {
        let number = self.record.asks().with(|state| {
            state.tenants += 1;
            state.tenants
        });
        let request = self.request();
        let name = name_here(&self.ctx, &format!("tenant-{number}"), |name| {
            let tenant = TenantName::new(name).expect("a good name");
            (name.to_owned(), NamespacePath::default_of(tenant))
        });
        let ask = Ask::Tenant(CreateTenantRequest {
            name,
            request: request.0.to_le_bytes().to_vec(),
            ..CreateTenantRequest::default()
        });
        let Some(reply) = self.ask(&ask, request, end).await? else {
            return Ok(false);
        };
        let cell = self.cell();
        let mut tenants = cell.tenants_of(Owner::Person);
        let made = tenants.any(|(_, one)| {
            one.id.0 == reply.id && one.born.is_some_and(|born| born.at.0 == reply.position)
        });
        if !made {
            return Err(failed(format!("create: no tenant at its place: {reply:?}")));
        }
        self.record.count(TENANT);
        if self.record.has_faults() {
            self.record.count(TENANT_UNDER_FAULTS);
        }
        Ok(true)
    }

    /// Whether the program asked for a journal and does not know the end of it.
    pub(crate) fn waits_for_a_journal(&self) -> bool {
        self.record.asks().with(|state| state.journal.is_some())
    }

    /// The namespace of the next journal: it has none, and it may not exist yet.
    fn place(&self, cell: &Cell) -> Option<NamespacePath> {
        if swarm_op_enabled(NAMESPACES)
            && let Some(first) = journals(cell).next()
        {
            let [_, second] = more_of(&self.ctx, &first.path.tenant);
            if journals(cell).all(|one| one.path != second) {
                return Some(second);
            }
        }
        let mut tenants = cell.tenants_of(Owner::Person);
        let (name, _) = tenants.find(|(_, tenant)| tenant.journals().next().is_none())?;
        Some(NamespacePath::default_of(name.clone()))
    }

    /// Creates the namespace `path`. `false` when that did not end before `end`: the
    /// next call goes on with the same request.
    async fn create_namespace(
        &self,
        path: &NamespacePath,
        end: Duration,
    ) -> SimulationResult<bool> {
        let asks = self.record.asks();
        let new = self.request();
        let request = asks.with(|state| *state.namespaces.entry(path.clone()).or_insert(new));
        let ask = Ask::Namespace(CreateNamespaceRequest {
            tenant: path.tenant.to_string(),
            name: path.namespace.to_string(),
            request: request.0.to_le_bytes().to_vec(),
            ..CreateNamespaceRequest::default()
        });
        let Some(reply) = self.ask(&ask, request, end).await? else {
            return Ok(false);
        };
        asks.with(|state| state.namespaces.remove(path));
        let cell = self.cell();
        let born = cell.namespace(path).ok().and_then(|one| one.born);
        if born.is_none_or(|born| born.at.0 != reply.position) {
            let why = format!("create: no namespace {path} at its place: {reply:?}");
            return Err(failed(why));
        }
        self.record.count("namespace created");
        Ok(true)
    }

    /// The namespace of the next journal and the request for this journal. It creates
    /// the namespace when the cell does not have it. `None` when no tenant is free, or
    /// when that did not end before `end`: the next call goes on with the same place.
    async fn place_for_a_journal(
        &self,
        end: Duration,
    ) -> SimulationResult<Option<(NamespacePath, RequestId)>> {
        let asks = self.record.asks();
        let asked = asks
            .with(|state| state.journal.clone())
            .or_else(|| Some((self.place(&self.cell())?, self.request())));
        let Some((path, request)) = asked else {
            return Ok(None);
        };
        if path.namespace != NamespaceName::default() {
            for one in more_of(&self.ctx, &path.tenant) {
                // With an open request, the creation can be there and its answer not.
                let is_open = asks.with(|state| state.namespaces.contains_key(&one));
                if (is_open || self.cell().namespace(&one).is_err())
                    && !self.create_namespace(&one, end).await?
                {
                    return Ok(None);
                }
            }
        }
        Ok(Some((path, request)))
    }

    /// Creates a journal in a namespace that has none, and answers it. `None`
    /// when no tenant is free, or when that did not end before `end`: the next
    /// call goes on with the same request.
    pub(crate) async fn create_journal(&self, end: Duration) -> SimulationResult<Option<Created>> {
        let Some((path, request)) = self.place_for_a_journal(end).await? else {
            return Ok(None);
        };
        // Only now, and not with its namespace: this request can be at the controller from
        // here on, and the quiet tail ends each request that is open.
        let asks = self.record.asks();
        asks.with(|state| state.journal = Some((path.clone(), request)));
        let ask = Ask::Journal(CreateRequest {
            tenant: path.tenant.to_string(),
            namespace: path.namespace.to_string(),
            name: journal_name().to_string(),
            request: request.0.to_le_bytes().to_vec(),
            position: None,
            ..CreateRequest::default()
        });
        let Some(reply) = self.ask(&ask, request, end).await? else {
            return Ok(None);
        };
        asks.with(|state| state.journal = None);
        let cell = self.cell();
        let created = journals(&cell).find(|one| {
            let entry = &one.entry;
            entry.booking.journal.0 == reply.id && one.at.0 == reply.position && one.path == path
        });
        let Some(created) = created else {
            let why = format!("create: no journal of {path} at its place: {reply:?}");
            return Err(failed(why));
        };
        self.record.count("journal created");
        if self.record.has_faults() {
            self.record.count("journal created while the faults run");
        }
        let what = format_args!("creates {:x} of {path}", reply.id);
        self.record.note(&self.ctx, what);
        Ok(Some(created))
    }

    /// Another client asks for the name of `created`, which `tenant` has, with a
    /// request of its own: `same` sends the one that created it, for
    /// `Break::SharesNames`. The cell must refuse it.
    pub(crate) async fn name_is_taken(
        &self,
        created: &Created,
        same: bool,
        end: Duration,
    ) -> SimulationResult<()> {
        let request = if same {
            created.entry.born.expect("a person created it").request
        } else {
            self.request()
        };
        let ask = CreateRequest {
            tenant: created.path.tenant.to_string(),
            namespace: created.path.namespace.to_string(),
            name: journal_name().to_string(),
            request: request.0.to_le_bytes().to_vec(),
            ..CreateRequest::default()
        };
        for calls in self.calls.iter().cycle() {
            match calls.controller(|at| at.create(), &ask).await {
                Err(CallError::Refused(Status::NameTaken)) => {
                    self.record.count("second client refused a name");
                    return Ok(());
                }
                Err(CallError::NotReady | CallError::NoAnswer) if self.over(end) => {
                    return Err(failed("liveness: no answer about a name that is taken"));
                }
                Err(CallError::NotReady | CallError::NoAnswer) => {}
                other => {
                    let why =
                        format!("create: two requests for one name, the second got {other:?}");
                    return Err(failed(why));
                }
            }
        }
        unreachable!("the cell has machines")
    }

    /// Sends `ask` until it has an answer, and again on a share of the tries.
    /// `None` without an answer before `end`.
    async fn ask(
        &self,
        ask: &Ask,
        request: RequestId,
        end: Duration,
    ) -> SimulationResult<Option<CreateReply>> {
        let reigns = self.record.reigns();
        let waited = !reigns.serves();
        let Some(first) = self.send(ask, request, end).await? else {
            return Ok(None);
        };
        reigns.answered(request);
        if in_chaos() && chaos_window() > 0 {
            self.record.count("creation answered in a later wave");
        }
        if waited {
            self.record.count("create during a takeover");
        }
        if self.ctx.random().random_bool(AGAIN) {
            let Some(second) = self.send(ask, request, end).await? else {
                return Ok(Some(first));
            };
            self.record.count("create sent again after its answer");
            if second != first {
                return Err(failed(format!("create: {first:?}, then {second:?}")));
            }
        }
        Ok(Some(first))
    }

    async fn send(
        &self,
        ask: &Ask,
        request: RequestId,
        end: Duration,
    ) -> SimulationResult<Option<CreateReply>> {
        let (mut lost, mut stopped) = (false, false);
        let first = self.last.load(Ordering::Relaxed);
        for (at, calls) in self.calls.iter().enumerate().cycle().skip(first) {
            let held = self.record.reigns().holds(request);
            let answer = async {
                match ask {
                    Ask::Tenant(ask) => calls.controller(|at| at.create_tenant(), ask).await,
                    Ask::Namespace(ask) => calls.controller(|at| at.create_namespace(), ask).await,
                    Ask::Journal(ask) => calls.controller(|at| at.create(), ask).await,
                }
            };
            let stops = !held && self.ctx.random().random_bool(STOPS);
            let written = self.is_written(request, stops);
            let answer = match future::select(pin!(answer), pin!(written)).await {
                Either::Left((answer, _)) => answer,
                Either::Right(((), _)) => {
                    // The record is there, so the next call does not stop.
                    stopped = true;
                    continue;
                }
            };
            match answer {
                Ok(reply) => {
                    self.last.store(at, Ordering::Relaxed);
                    if lost && held {
                        self.record.count("create sent again after a lost answer");
                    }
                    if stopped {
                        self.record.count("create sent again by a client that left");
                    }
                    return Ok(Some(reply));
                }
                Err(CallError::NotReady | CallError::NoAnswer) if self.over(end) => {
                    return Ok(None);
                }
                Err(CallError::NotReady | CallError::NoAnswer) => lost = true,
                Err(error) => return Err(failed(format!("create: {error}"))),
            }
        }
        unreachable!("the cell has machines")
    }

    /// Ends when the control journal holds the record of `request`: an answer
    /// can be on its way then. Never ends when the client does not stop.
    async fn is_written(&self, request: RequestId, stops: bool) {
        let reigns = self.record.reigns();
        while !stops || !reigns.holds(request) {
            if !stops || self.ctx.time().sleep(LOOK).await.is_err() {
                future::pending::<()>().await;
            }
        }
    }
}
