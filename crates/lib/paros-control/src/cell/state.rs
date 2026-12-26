//! The state of a cell: the fold of the control journal.
//!
//! Each command is judged at its place in the journal, so every machine
//! holds the same cell at the same position. An id is never used again,
//! and a booking is never withdrawn: it only grows.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;

use paros_consensus::NodeId;
use paros_consensus::journal::{JournalId, Seq};
use paros_consensus::membership::MatchmakerId;
use paros_replicated_state_machine::StateMachine;

use super::bytes::{Reader, Writer};
use super::command::{Command, Created, Done, Refusal};
use super::description::Description;
use super::id::{
    CellId, JournalName, MachineId, NamespaceName, NamespacePath, RequestId, TenantId, TenantName,
    UniverseId,
};
use super::index::Index;
use super::placement::{self, Booking, Fault, LAST_ID, Wanted, free_after};
use super::plan::{FIRST_ID, Plan, WriteLimits};
use super::shape::{IndexSeat, Shape};
use super::team::Now;
use super::tenant::{Birth, JournalEntry, Namespace, Owner, Tenant};

/// A machine of the cell.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Machine {
    /// The address of its one network runtime. It never changes.
    pub socket: SocketAddr,
    /// `false` once another machine registered at the same address: this
    /// one lost its disk. It keeps its bookings and gets no new one. The other
    /// one takes its seats ([`Cell::missing`]).
    pub in_service: bool,
}

/// What the controller does with a request to create a tenant, a namespace or a
/// journal.
/// `I` is the id of what it creates.
#[derive(Clone, Debug, PartialEq, Eq)]
#[expect(
    clippy::large_enum_variant,
    reason = "a creation is the answer of one call, and is never stored"
)]
pub enum Creation<I> {
    /// It exists already, by this request: give the same answer.
    Done(Created<I>),
    /// Write this command, then answer its outcome.
    Write(Command),
}

/// The seats that a journal misses at one address: a lost machine had them, and
/// the machine that replaced it does not have them yet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Missing {
    /// The tenant of the journal.
    pub tenant: TenantId,
    /// The journal.
    pub journal: JournalId,
    /// The machine in service at the address: it must take the seats.
    pub on: MachineId,
    /// Whether the seat of a node is missing.
    pub node: bool,
    /// Whether the seat of a matchmaker is missing.
    pub matchmaker: bool,
    /// Whether the seat of a controller is missing.
    pub controller: bool,
    /// The tasks with an index whose seats are missing.
    pub places: BTreeSet<IndexSeat>,
}

impl Missing {
    pub(super) fn any(&self) -> bool {
        self.node || self.matchmaker || self.controller || !self.places.is_empty()
    }
}

/// The state of a cell.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cell {
    universe: UniverseId,
    id: CellId,
    /// The plan says that the cell makes its universe, and no record began it.
    owes_universe: bool,
    limits: WriteLimits,
    next_id: u64,
    machines: BTreeMap<MachineId, Machine>,
    last: Option<Seq>,
    tenants: BTreeMap<TenantName, Tenant>,
    index: Index,
}

impl Cell {
    /// The cell before the first record of the control journal: the
    /// machines of `plan`, and the tenant `paros` with the two journals of the
    /// cell.
    #[must_use]
    pub fn formed(plan: &Plan) -> Self {
        let machines = plan.machines().iter().map(|(id, socket)| {
            let machine = Machine {
                socket: *socket,
                in_service: true,
            };
            (*id, machine)
        });
        let journal = |name, booking: &Booking| {
            let entry = JournalEntry {
                born: None,
                booking: booking.clone(),
            };
            (name, entry)
        };
        let own = Namespace {
            born: None,
            pinned: true,
            catalog: plan.catalog(),
            journals: BTreeMap::from([
                journal(JournalName::control(), plan.control()),
                journal(JournalName::election(), plan.election()),
            ]),
        };
        let paros = Tenant {
            id: plan.control().tenant,
            owner: Owner::Paros,
            born: None,
            namespaces: BTreeMap::from([(NamespaceName::of_cell(plan.cell()), own)]),
        };
        let tenants = BTreeMap::from([(TenantName::paros(), paros)]);
        Self {
            universe: plan.universe(),
            id: plan.cell(),
            owes_universe: plan.makes_universe(),
            limits: plan.limits(),
            next_id: plan.free_id(),
            machines: machines.collect(),
            last: None,
            index: Index::of(&tenants),
            tenants,
        }
    }

    /// The id of its universe.
    #[must_use]
    pub const fn universe(&self) -> UniverseId {
        self.universe
    }

    /// The id of the cell.
    #[must_use]
    pub const fn id(&self) -> CellId {
        self.id
    }

    /// The machines, lost ones included.
    #[must_use]
    pub fn machines(&self) -> &BTreeMap<MachineId, Machine> {
        &self.machines
    }

    /// The tenants by name, with their journals. The tenant `paros` is one of
    /// them.
    #[must_use]
    pub fn tenants(&self) -> &BTreeMap<TenantName, Tenant> {
        &self.tenants
    }

    /// The tenants that belong to `owner`, by name.
    pub fn tenants_of(&self, owner: Owner) -> impl Iterator<Item = (&TenantName, &Tenant)> + Clone {
        let tenants = self.tenants.iter();
        tenants.filter(move |(_, tenant)| tenant.owner == owner)
    }

    /// The namespace `path`.
    ///
    /// # Errors
    ///
    /// - [`Refusal::UnknownTenant`]: the cell has no such tenant.
    /// - [`Refusal::UnknownNamespace`]: the tenant has no such namespace.
    pub fn namespace(&self, path: &NamespacePath) -> Result<&Namespace, Refusal> {
        let tenant = self.tenants.get(&path.tenant);
        let namespaces = &tenant.ok_or(Refusal::UnknownTenant)?.namespaces;
        let namespace = namespaces.get(&path.namespace);
        namespace.ok_or(Refusal::UnknownNamespace)
    }

    /// The position after the last command that this copy took.
    #[must_use]
    pub fn position(&self) -> Seq {
        Seq(self.last.map_or(0, |last| last.0 + 1))
    }

    /// Whether this copy read the record at `position`, the one of a
    /// [`Created`].
    #[must_use]
    pub fn read(&self, position: Seq) -> bool {
        self.last.is_some_and(|last| last >= position)
    }

    /// The journal `name` of the cell itself, if there is one.
    fn own(&self, name: &JournalName) -> Option<&JournalEntry> {
        let own = self.namespace(&NamespacePath::of_cell(self.id)).ok()?;
        own.journals.get(name)
    }

    /// The booking of the control journal.
    ///
    /// # Panics
    ///
    /// Never: each cell has it.
    #[must_use]
    pub fn control(&self) -> &Booking {
        let entry = self.own(&JournalName::control());
        &entry.expect("a cell has its control journal").booking
    }

    /// The booking of the journal of the election.
    ///
    /// # Panics
    ///
    /// Never: each cell has it.
    #[must_use]
    pub fn election(&self) -> &Booking {
        let entry = self.own(&JournalName::election());
        &entry.expect("a cell has its election journal").booking
    }

    /// Every booking: the control journal, then the journal of the election, then
    /// the others by name. A lost machine is replaced in this order
    /// ([`Cell::missing`]).
    pub fn bookings(&self) -> impl Iterator<Item = &Booking> + Clone {
        let first = [self.control(), self.election()];
        let journals = self.tenants.values().flat_map(Tenant::journals);
        let others = journals.map(|(_, _, entry)| &entry.booking);
        let others = others.filter(move |one| first.iter().all(|own| own.journal != one.journal));
        first.into_iter().chain(others)
    }

    /// The booking of `journal` of `tenant`.
    fn booking(&self, tenant: TenantId, journal: JournalId) -> Option<&Booking> {
        let (path, name) = self.index.journal(journal)?;
        let booking = &self.namespace(path).ok()?.journals.get(name)?.booking;
        (booking.tenant == tenant).then_some(booking)
    }

    /// [`Cell::booking`], to give it seats.
    fn booking_mut(&mut self, tenant: TenantId, journal: JournalId) -> Option<&mut Booking> {
        let (path, name) = self.index.journal(journal)?;
        let namespaces = &mut self.tenants.get_mut(&path.tenant)?.namespaces;
        let journals = &mut namespaces.get_mut(&path.namespace)?.journals;
        let booking = &mut journals.get_mut(name)?.booking;
        (booking.tenant == tenant).then_some(booking)
    }

    /// The machine in service at `socket`.
    fn serving(&self, socket: SocketAddr) -> Option<MachineId> {
        let mut machines = self.machines.iter();
        let there = machines.find(|(_, one)| one.in_service && one.socket == socket);
        there.map(|(id, _)| *id)
    }

    /// What the call `register` of `machine` at `socket` asks the controller
    /// to write, or `None` when the machine is in service already.
    ///
    /// # Errors
    ///
    /// - [`Refusal::Moved`]: the machine registered at another address.
    /// - [`Refusal::Replaced`]: another machine took its address.
    pub fn join(&self, machine: MachineId, socket: SocketAddr) -> Result<Option<Command>, Refusal> {
        if let Some(known) = self.machines.get(&machine) {
            if known.socket != socket {
                return Err(Refusal::Moved);
            }
            return self.in_service(machine).map(|()| None);
        }
        Ok(Some(Command::Register {
            machine,
            socket,
            replaces: self.serving(socket),
        }))
    }

    /// What `create_tenant(name)` under `request` asks the controller to do.
    /// `drawn` are random ids for a new tenant and for the catalog of its namespace
    /// `default`.
    ///
    /// # Errors
    ///
    /// - [`Refusal::ReservedName`]: the name is for Paros alone.
    /// - [`Refusal::NameTaken`]: another request created the tenant.
    /// - [`Refusal::UsedId`]: draw another id and ask again.
    pub fn create_tenant(
        &self,
        name: &TenantName,
        request: RequestId,
        drawn: (TenantId, JournalId),
    ) -> Result<Creation<TenantId>, Refusal> {
        if name.is_reserved() {
            return Err(Refusal::ReservedName);
        }
        if let Some(known) = self.tenants.get(name) {
            return repeated(known.born, request, known.id).map(Creation::Done);
        }
        let (tenant, catalog) = drawn;
        self.new_tenant_id(tenant)?;
        self.new_journal_id(catalog)?;
        Ok(Creation::Write(Command::CreateTenant {
            name: name.clone(),
            request,
            tenant,
            catalog,
        }))
    }

    /// The tenant `name`, to create something in it for a person.
    fn of_a_person(&self, name: &TenantName) -> Result<&Tenant, Refusal> {
        let tenant = self.tenants.get(name).ok_or(Refusal::UnknownTenant)?;
        match tenant.owner {
            Owner::Person => Ok(tenant),
            Owner::Paros => Err(Refusal::OfParos),
        }
    }

    /// What `create_namespace(path)` under `request` asks the controller to do.
    /// `drawn` is a random id for the catalog of a new namespace.
    ///
    /// # Errors
    ///
    /// - [`Refusal::UnknownTenant`]: the cell has no such tenant.
    /// - [`Refusal::OfParos`]: the tenant belongs to Paros.
    /// - [`Refusal::NameTaken`]: another request created the namespace.
    /// - [`Refusal::UsedId`]: draw another id and ask again.
    pub fn create_namespace(
        &self,
        path: &NamespacePath,
        request: RequestId,
        drawn: JournalId,
    ) -> Result<Creation<()>, Refusal> {
        let tenant = self.of_a_person(&path.tenant)?;
        if let Some(known) = tenant.namespaces.get(&path.namespace) {
            return repeated(known.born, request, ()).map(Creation::Done);
        }
        self.new_journal_id(drawn)?;
        Ok(Creation::Write(Command::CreateNamespace {
            name: path.namespace.clone(),
            request,
            tenant: tenant.id,
            catalog: drawn,
        }))
    }

    /// The record that begins to make the universe, or `None` when the cell has none
    /// to make. `drawn` is a random id for the catalog of `paros/universe`.
    ///
    /// The controller makes the universe in three steps, and each one looks at what
    /// the last ones left: this record, then [`Cell::create_directory`], then the
    /// first record of the directory
    /// ([`Origin::of`](crate::universe::Origin::of)).
    ///
    /// # Errors
    ///
    /// [`Refusal::UsedId`]: draw another id and ask again.
    pub fn begin_universe(
        &self,
        request: RequestId,
        drawn: JournalId,
    ) -> Result<Option<Command>, Refusal> {
        if !self.owes_universe {
            return Ok(None);
        }
        self.new_journal_id(drawn)?;
        Ok(Some(Command::BeginUniverse {
            request,
            catalog: drawn,
        }))
    }

    /// The record that creates the directory journal, or `None` when the cell does not
    /// hold `paros/universe` or has the journal. `drawn` and `answers` are as in
    /// [`Cell::create`].
    ///
    /// # Errors
    ///
    /// - [`Refusal::UsedId`]: draw another id and ask again.
    /// - [`Refusal::TooFewMachines`]: ask again later.
    pub fn create_directory(
        &self,
        request: RequestId,
        drawn: JournalId,
        answers: impl Fn(MachineId) -> bool,
    ) -> Result<Option<Command>, Refusal> {
        let path = NamespacePath::of_universe();
        let Ok(namespace) = self.namespace(&path) else {
            return Ok(None);
        };
        let name = JournalName::directory();
        if namespace.journals.contains_key(&name) {
            return Ok(None);
        }
        let paros = self.control().tenant;
        self.birth(paros, path.namespace, name, request, drawn, answers)
            .map(Some)
    }

    /// The booking of the directory journal, when the cell holds it.
    #[must_use]
    pub fn directory(&self) -> Option<&Booking> {
        let namespace = self.namespace(&NamespacePath::of_universe()).ok()?;
        let entry = namespace.journals.get(&JournalName::directory())?;
        Some(&entry.booking)
    }

    /// What `create(name)` in the namespace `path` under `request` asks the controller
    /// to do. `drawn` is a random id for a new journal. `answers` says which
    /// machines the controller knows to answer: only they are members. A
    /// machine that does not answer can be a spare when no other one is left.
    ///
    /// # Errors
    ///
    /// - [`Refusal::UnknownTenant`]: the cell has no such tenant.
    /// - [`Refusal::OfParos`]: the tenant belongs to Paros.
    /// - [`Refusal::UnknownNamespace`]: the tenant has no such namespace.
    /// - [`Refusal::NameTaken`]: another request created the journal.
    /// - [`Refusal::UsedId`]: draw another id and ask again.
    /// - [`Refusal::TooFewMachines`]: fewer machines answer than a journal
    ///   has members. Ask again later.
    pub fn create(
        &self,
        path: &NamespacePath,
        name: &JournalName,
        request: RequestId,
        drawn: JournalId,
        answers: impl Fn(MachineId) -> bool,
    ) -> Result<Creation<JournalId>, Refusal> {
        let tenant = self.of_a_person(&path.tenant)?;
        let namespace = self.namespace(path)?;
        if let Some(known) = namespace.journals.get(name) {
            let journal = known.booking.journal;
            return repeated(known.born, request, journal).map(Creation::Done);
        }
        let (tenant, namespace) = (tenant.id, path.namespace.clone());
        self.birth(tenant, namespace, name.clone(), request, drawn, answers)
            .map(Creation::Write)
    }

    /// The record of a new journal, which it places.
    fn birth(
        &self,
        tenant: TenantId,
        namespace: NamespaceName,
        name: JournalName,
        request: RequestId,
        drawn: JournalId,
        answers: impl Fn(MachineId) -> bool,
    ) -> Result<Command, Refusal> {
        self.new_journal_id(drawn)?;
        let in_service = self.machines.iter().filter(|(_, one)| one.in_service);
        let machines = in_service.map(|(id, _)| (*id, answers(*id)));
        let wanted = Wanted {
            tenant,
            journal: drawn,
            shape: Shape::CELL,
        };
        let now = self.now();
        let booking = placement::place(wanted, machines, self.bookings(), &now, self.next_id)
            .ok_or(Refusal::TooFewMachines)?;
        Ok(Command::Create {
            namespace,
            name,
            request,
            booking,
        })
    }

    /// The machine in service at the address of each lost one.
    fn now(&self) -> Now {
        let in_service = self.machines.iter().filter(|(_, one)| one.in_service);
        let at: BTreeMap<SocketAddr, MachineId> =
            in_service.map(|(id, one)| (one.socket, *id)).collect();
        let lost = self.machines.iter().filter(|(_, one)| !one.in_service);
        let lost = lost.filter_map(|(id, one)| Some((*id, *at.get(&one.socket)?)));
        lost.collect()
    }

    /// The seats of `booking` that `on`, a machine in service, must take: for
    /// each kind of task, another machine at its address has a seat, and `on`
    /// has none. One machine at a time is in service at an address, so the
    /// other one is lost.
    fn missed(&self, booking: &Booking, on: MachineId) -> Missing {
        let socket = |id: MachineId| self.machines.get(&id).map(|one| one.socket);
        let lost = |id: MachineId| socket(id) == socket(on);
        let misses = |seats: &mut dyn Iterator<Item = MachineId>| {
            let mut any = false;
            for seat in seats {
                if seat == on {
                    return false;
                }
                any |= lost(seat);
            }
            any
        };
        let places = booking.places.iter();
        let places = places.filter(|(_, seats)| misses(&mut seats.iter().copied()));
        Missing {
            tenant: booking.tenant,
            journal: booking.journal,
            on,
            node: misses(&mut booking.nodes.all().map(|(_, seat)| seat)),
            matchmaker: misses(&mut booking.matchmakers.all().map(|(_, seat)| seat)),
            controller: misses(&mut booking.controllers.values().copied()),
            places: places.map(|(seat, _)| *seat).collect(),
        }
    }

    /// Every seat that a journal misses, the ones of the control journal
    /// first, then the ones of the journal of the election.
    ///
    /// A machine is lost for good when another one registered at its address.
    /// The new machine takes its seats, so a journal stays on the addresses of
    /// its birth. A machine that is only silent keeps its seats: nobody
    /// registered at its address.
    #[must_use]
    pub fn missing(&self) -> Vec<Missing> {
        let now = self.now();
        let of = |booking| -> Vec<Missing> {
            let seats = Booking::tasks(booking);
            let on: BTreeSet<MachineId> =
                seats.filter_map(|(_, seat)| now.replaces(seat)).collect();
            let missed = on.into_iter().map(|on| self.missed(booking, on));
            missed.filter(Missing::any).collect()
        };
        self.bookings().flat_map(of).collect()
    }

    /// The record that gives the seats of `missing`, one of
    /// [`Cell::missing`], with new ids. The controller writes one, then looks
    /// again: the next one needs the ids after these.
    ///
    /// # Panics
    ///
    /// When the cell used every `u64` as an id: that never happens.
    #[must_use]
    pub fn seat(&self, missing: &Missing) -> Command {
        let mut ids = self.next_id..;
        let mut id = |wanted: bool| {
            let id = || ids.next().expect("a cell never uses every u64");
            wanted.then(id)
        };
        Command::Seat {
            tenant: missing.tenant,
            journal: missing.journal,
            on: missing.on,
            node: id(missing.node).map(NodeId),
            matchmaker: id(missing.matchmaker).map(MatchmakerId),
            controller: id(missing.controller).map(NodeId),
            places: missing.places.clone(),
        }
    }

    /// What a client needs to reach the journal `name` of the namespace `path`,
    /// or `None` when the namespace has no such journal.
    ///
    /// # Errors
    ///
    /// The ones of [`Cell::namespace`].
    pub fn open(
        &self,
        path: &NamespacePath,
        name: &JournalName,
    ) -> Result<Option<Description>, Refusal> {
        let entry = self.namespace(path)?.journals.get(name);
        Ok(entry.map(|entry| self.describe(&entry.booking)))
    }

    /// The description of the journal of `booking`, one of
    /// [`Cell::bookings`].
    ///
    /// # Panics
    ///
    /// When `booking` is not one of this cell: a programmer error.
    #[must_use]
    pub fn describe(&self, booking: &Booking) -> Description {
        let tasks = booking.tasks();
        let sockets = tasks.map(|(_, on)| (on, self.machines[&on].socket));
        let gone = booking.tasks().map(|(_, on)| on);
        let gone = gone.filter(|on| !self.machines[on].in_service);
        Description::new(booking.clone(), sockets.collect(), self.limits)
            .expect("the cell knows each machine of a booking")
            .with_gone(gone)
    }

    /// Whether `machine` can get a booking.
    fn in_service(&self, machine: MachineId) -> Result<(), Refusal> {
        match self.machines.get(&machine) {
            None => Err(Refusal::UnknownMachine(machine)),
            Some(known) if known.in_service => Ok(()),
            Some(_) => Err(Refusal::Replaced),
        }
    }

    fn register(
        &mut self,
        machine: MachineId,
        socket: SocketAddr,
        replaces: Option<MachineId>,
    ) -> Result<Done, Refusal> {
        if self.join(machine, socket)?.is_none() {
            return Ok(Done::Registered);
        }
        let there = self.serving(socket);
        if there != replaces {
            return Err(Refusal::Stale);
        }
        if let Some(old) = there.and_then(|old| self.machines.get_mut(&old)) {
            old.in_service = false;
        }
        let new = Machine {
            socket,
            in_service: true,
        };
        self.machines.insert(machine, new);
        Ok(Done::Registered)
    }

    /// Whether `id` can name a new tenant.
    fn new_tenant_id(&self, id: TenantId) -> Result<(), Refusal> {
        if self.index.tenant(id).is_some() || id == TenantId(0) {
            Err(Refusal::UsedId)
        } else {
            Ok(())
        }
    }

    /// Whether `id` can name a new journal or a new catalog. The id is unique in the
    /// cell, not only in the tenant.
    fn new_journal_id(&self, id: JournalId) -> Result<(), Refusal> {
        if self.index.uses(id) || id == JournalId(0) {
            Err(Refusal::UsedId)
        } else {
            Ok(())
        }
    }

    fn found(
        &mut self,
        at: Seq,
        name: TenantName,
        request: RequestId,
        (id, catalog): (TenantId, JournalId),
    ) -> Result<Done, Refusal> {
        if name.is_reserved() {
            return Err(Refusal::ReservedName);
        }
        if let Some(known) = self.tenants.get(&name) {
            return repeated(known.born, request, known.id).map(Done::CreatedTenant);
        }
        self.new_tenant_id(id)?;
        self.new_journal_id(catalog)?;
        let born = Birth { request, at };
        let tenant = Tenant {
            id,
            owner: Owner::Person,
            born: Some(born),
            namespaces: BTreeMap::from([(NamespaceName::default(), Namespace::new(born, catalog))]),
        };
        self.index.add_catalog(catalog);
        self.index.add_tenant(id, name.clone());
        self.tenants.insert(name, tenant);
        Ok(Done::CreatedTenant(Created { id, at }))
    }

    fn found_namespace(
        &mut self,
        at: Seq,
        name: NamespaceName,
        request: RequestId,
        (tenant, catalog): (TenantId, JournalId),
    ) -> Result<Done, Refusal> {
        let tenant = self.index.tenant(tenant).ok_or(Refusal::UnknownTenant)?;
        let tenant = tenant.clone();
        if let Some(known) = self.of_a_person(&tenant)?.namespaces.get(&name) {
            return repeated(known.born, request, ()).map(Done::CreatedNamespace);
        }
        self.deploy(&tenant, name, Birth { request, at }, catalog)
    }

    fn begin(&mut self, at: Seq, request: RequestId, catalog: JournalId) -> Result<Done, Refusal> {
        if !self.owes_universe {
            return Err(Refusal::NoUniverse);
        }
        let NamespacePath { tenant, namespace } = NamespacePath::of_universe();
        let done = self.deploy(&tenant, namespace, Birth { request, at }, catalog)?;
        self.owes_universe = false;
        Ok(done)
    }

    /// The new namespace `name` of `tenant` is in this cell.
    fn deploy(
        &mut self,
        tenant: &TenantName,
        name: NamespaceName,
        born: Birth,
        catalog: JournalId,
    ) -> Result<Done, Refusal> {
        self.new_journal_id(catalog)?;
        let tenant = self.tenants.get_mut(tenant);
        let namespaces = &mut tenant.ok_or(Refusal::UnknownTenant)?.namespaces;
        namespaces.insert(name, Namespace::new(born, catalog));
        self.index.add_catalog(catalog);
        let created = Created {
            id: (),
            at: born.at,
        };
        Ok(Done::CreatedNamespace(created))
    }

    fn book(
        &mut self,
        at: Seq,
        namespace: NamespaceName,
        name: JournalName,
        request: RequestId,
        booking: Booking,
    ) -> Result<Done, Refusal> {
        let journal = booking.journal;
        let tenant = self.index.tenant(booking.tenant);
        let path = NamespacePath {
            tenant: tenant.ok_or(Refusal::UnknownTenant)?.clone(),
            namespace,
        };
        if let Some(known) = self.namespace(&path)?.journals.get(&name) {
            let journal = known.booking.journal;
            return repeated(known.born, request, journal).map(Done::Created);
        }
        self.new_journal_id(journal)?;
        booking
            .check_birth(|machine| self.in_service(machine).is_ok())
            .map_err(Refusal::BadBooking)?;
        self.next_id = booking
            .ids_from(self.next_id)
            .map_err(Refusal::BadBooking)?;
        let tenant = self.tenants.get_mut(&path.tenant);
        let namespaces = &mut tenant.ok_or(Refusal::UnknownTenant)?.namespaces;
        let namespace = namespaces.get_mut(&path.namespace);
        let journals = &mut namespace.ok_or(Refusal::UnknownNamespace)?.journals;
        let entry = JournalEntry {
            born: Some(Birth { request, at }),
            booking,
        };
        journals.insert(name.clone(), entry);
        self.index.add_journal(journal, path, name);
        Ok(Done::Created(Created { id: journal, at }))
    }

    /// Gives seats in `journal` of `tenant` to the machine `on`. A machine that
    /// misses none of a role takes none of that role.
    fn take_seats(
        &mut self,
        (tenant, journal): (TenantId, JournalId),
        on: MachineId,
        node: Option<NodeId>,
        matchmaker: Option<MatchmakerId>,
        controller: Option<NodeId>,
        places: &BTreeSet<IndexSeat>,
    ) -> Result<Done, Refusal> {
        let booking = self.booking(tenant, journal);
        let booking = booking.ok_or(Refusal::UnknownJournal)?;
        self.in_service(on)?;
        let missed = self.missed(booking, on);
        let kinds = [
            (node.map(|id| id.0), missed.node),
            (matchmaker.map(|id| id.0), missed.matchmaker),
            (controller.map(|id| id.0), missed.controller),
        ];
        let mut taken = kinds.iter().filter(|(id, _)| id.is_some()).peekable();
        if (taken.peek().is_none() && places.is_empty())
            || taken.any(|(_, missed)| !missed)
            || !places.is_subset(&missed.places)
        {
            return Err(Refusal::Seated);
        }
        let ids = kinds.iter().filter_map(|(id, _)| *id);
        self.next_id = free_after(ids, self.next_id).map_err(Refusal::BadBooking)?;
        let booking = self.booking_mut(tenant, journal);
        let booking = booking.ok_or(Refusal::UnknownJournal)?;
        booking.nodes.spares.extend(node.map(|id| (id, on)));
        let matchmaker = matchmaker.map(|id| (id, on));
        booking.matchmakers.spares.extend(matchmaker);
        booking.controllers.extend(controller.map(|id| (id, on)));
        for (_, seats) in booking
            .places
            .iter_mut()
            .filter(|(seat, _)| places.contains(seat))
        {
            seats.push(on);
        }
        Ok(Done::Seated)
    }

    /// Whether the addresses of `booking` are the ones of a birth: one for each
    /// first member, for each controller and for each task with an index, and at
    /// most [`Shape::SPARES`] more for the spares. A seat that comes later adds
    /// no address.
    fn on_its_addresses(&self, booking: &Booking) -> bool {
        let count = |seats: &mut dyn Iterator<Item = MachineId>| {
            let sockets: BTreeSet<SocketAddr> = seats
                .filter_map(|on| Some(self.machines.get(&on)?.socket))
                .collect();
            sockets.len()
        };
        let shape = &booking.shape;
        let (matchmakers, controllers) = (Shape::MATCHMAKERS, Shape::CONTROLLERS);
        count(&mut booking.nodes.members.values().copied()) == shape.members()
            && count(&mut booking.matchmakers.members.values().copied()) == matchmakers
            && count(&mut booking.nodes.all().map(|(_, on)| on)) <= shape.most_machines()
            && count(&mut booking.matchmakers.all().map(|(_, on)| on))
                <= matchmakers + Shape::SPARES
            && count(&mut booking.controllers.values().copied()) == controllers
            && booking
                .places
                .values()
                .all(|on| count(&mut on.iter().copied()) == 1)
            && shape.counts().all(|(role, tasks)| {
                let of_role = booking.places.iter().filter(|(seat, _)| seat.role == role);
                let mut on = of_role.flat_map(|(_, on)| on.iter().copied());
                u32::try_from(count(&mut on)) == Ok(tasks)
            })
    }

    /// Whether the plan made the tenant `paros`, the namespace of the cell and its
    /// two journals, and a record that this copy read made each other entry.
    /// Only the namespace of the cell is pinned. The tenant `paros` has no other one
    /// than `universe`, and has that one only when the cell began its universe.
    fn births_fit(&self) -> bool {
        let own = NamespacePath::of_cell(self.id);
        let of_universe = NamespacePath::of_universe();
        let names = [JournalName::control(), JournalName::election()];
        // `None` is for an entry of the plan.
        let fits = |born: Option<Birth>, of_plan: bool| match born {
            Some(born) => !of_plan && self.read(born.at),
            None => of_plan,
        };
        let tenant_fits = |(name, tenant): (&TenantName, &Tenant)| {
            let of_paros = *name == own.tenant;
            let owner = if of_paros {
                Owner::Paros
            } else {
                Owner::Person
            };
            tenant.owner == owner
                && name.is_reserved() == of_paros
                && fits(tenant.born, of_paros)
                && tenant.namespaces.iter().all(|(name, one)| {
                    let is_own = of_paros && *name == own.namespace;
                    let is_universe = !self.owes_universe && *name == of_universe.namespace;
                    let mut journals = one.journals.iter();
                    one.pinned == is_own
                        && (is_own || is_universe || !of_paros)
                        && fits(one.born, is_own)
                        && journals
                            .all(|(name, entry)| fits(entry.born, is_own && names.contains(name)))
                })
        };
        names.iter().all(|name| self.own(name).is_some()) && self.tenants.iter().all(tenant_fits)
    }

    /// Whether a state read from bytes keeps the rules of the fold.
    fn check(&self) -> Result<(), Fault> {
        // A machine leaves the service only for its replacement: each address
        // has one machine in service.
        let in_service = self.machines.values().filter(|one| one.in_service);
        let sockets: BTreeSet<SocketAddr> = in_service.clone().map(|one| one.socket).collect();
        if sockets.len() < in_service.count() {
            return Err(Fault::SharedMachine);
        }
        let mut machines = self.machines.iter();
        if let Some((lost, _)) = machines.find(|(_, one)| !sockets.contains(&one.socket)) {
            return Err(Fault::NotInService(*lost));
        }
        if self.next_id > LAST_ID + 1 || !self.births_fit() {
            return Err(Fault::UsedId);
        }
        let mut tenants = BTreeSet::from([TenantId(0)]);
        for tenant in self.tenants.values() {
            let mut journals = tenant.journals();
            let of_another = |entry: &JournalEntry| entry.booking.tenant != tenant.id;
            if !tenants.insert(tenant.id) || journals.any(|(_, _, entry)| of_another(entry)) {
                return Err(Fault::UsedId);
            }
        }
        let mut journals = BTreeSet::from([JournalId(0)]);
        let namespaces = self
            .tenants
            .values()
            .flat_map(|one| one.namespaces.values());
        if !namespaces
            .map(|one| one.catalog)
            .all(|id| journals.insert(id))
        {
            return Err(Fault::UsedId);
        }
        let mut tasks = BTreeSet::new();
        for booking in self.bookings() {
            booking.check(|machine| self.machines.contains_key(&machine))?;
            if !self.on_its_addresses(booking) {
                return Err(Fault::WrongCount);
            }
            let new = journals.insert(booking.journal) && booking.ids().all(|id| tasks.insert(id));
            if !new || booking.ids_from(FIRST_ID)? > self.next_id {
                return Err(Fault::UsedId);
            }
        }
        Ok(())
    }
}

/// The answer to `request` for a name that the record of `born` took: the same
/// answer when it is the same request.
fn repeated<I>(born: Option<Birth>, request: RequestId, id: I) -> Result<Created<I>, Refusal> {
    let same = born.filter(|born| born.request == request);
    let same = same.map(|born| Created { id, at: born.at });
    same.ok_or(Refusal::NameTaken)
}

impl StateMachine for Cell {
    type Command = Command;
    type Outcome = Result<Done, Refusal>;

    fn encode(command: &Command) -> Vec<u8> {
        command.to_bytes()
    }

    fn decode(bytes: &[u8]) -> Option<Command> {
        Command::from_bytes(bytes)
    }

    fn apply(&mut self, at: Seq, command: Command) -> Self::Outcome {
        let done = match command {
            Command::Register {
                machine,
                socket,
                replaces,
            } => self.register(machine, socket, replaces),
            Command::CreateTenant {
                name,
                request,
                tenant,
                catalog,
            } => self.found(at, name, request, (tenant, catalog)),
            Command::CreateNamespace {
                name,
                request,
                tenant,
                catalog,
            } => self.found_namespace(at, name, request, (tenant, catalog)),
            Command::BeginUniverse { request, catalog } => self.begin(at, request, catalog),
            Command::Create {
                namespace,
                name,
                request,
                booking,
            } => self.book(at, namespace, name, request, booking),
            Command::Seat {
                tenant,
                journal,
                on,
                node,
                matchmaker,
                controller,
                places,
            } => self.take_seats((tenant, journal), on, node, matchmaker, controller, &places),
        }?;
        self.last = Some(at);
        Ok(done)
    }

    fn checkpoint(&self) -> Vec<u8> {
        let mut out = Writer::new();
        out.u64(self.universe.0);
        out.u64(self.id.0);
        out.u8(u8::from(self.owes_universe));
        out.limits(self.limits);
        out.u64(self.next_id);
        out.u8(u8::from(self.last.is_some()));
        out.u64(self.last.map_or(0, |last| last.0));
        out.count(self.machines.len());
        for (id, machine) in &self.machines {
            out.u64(id.0);
            out.socket(machine.socket);
            out.u8(u8::from(machine.in_service));
        }
        out.count(self.tenants.len());
        for (name, tenant) in &self.tenants {
            out.text(name.as_str());
            tenant.write(&mut out);
        }
        out.finish()
    }

    fn restore(bytes: &[u8]) -> Option<Self> {
        let mut input = Reader::new(bytes)?;
        let mut cell = Self {
            universe: UniverseId(input.u64()?),
            id: CellId(input.u64()?),
            owes_universe: input.flag()?,
            limits: input.limits()?,
            next_id: input.u64()?,
            last: {
                let read = input.flag()?;
                let last = Seq(input.u64()?);
                read.then_some(last)
            },
            machines: input.map(|input| {
                let id = MachineId(input.u64()?);
                let machine = Machine {
                    socket: input.socket()?,
                    in_service: input.flag()?,
                };
                Some((id, machine))
            })?,
            tenants: input.map(|input| {
                let name = TenantName::new(input.text()?)?;
                Some((name, Tenant::read(input)?))
            })?,
            index: Index::default(),
        };
        input.end()?;
        cell.check().ok()?;
        cell.index = Index::of(&cell.tenants);
        Some(cell)
    }
}

#[cfg(test)]
mod tests;
