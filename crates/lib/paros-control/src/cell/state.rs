//! The state of a cell: the fold of the control journal.
//!
//! Each command is judged at its place in the journal, so every machine
//! holds the same cell at the same position. An id is never used again,
//! and a booking is never withdrawn.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;

use paros_consensus::journal::{JournalId, Seq, WriterMode};
use paros_replicated_state_machine::StateMachine;

use super::bytes::{Reader, Writer};
use super::command::{Command, Created, Done, Refusal};
use super::description::Description;
use super::id::{JournalName, MachineId, RequestId, TenantId, TenantName};
use super::placement::{self, Booking, Fault, LAST_ID, MEMBERS, Wanted};
use super::plan::{FIRST_ID, Plan, WriteLimits};

/// A machine of the cell.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Machine {
    /// The address of its one network runtime. It never changes.
    pub socket: SocketAddr,
    /// `false` once another machine registered at the same address: this
    /// one lost its disk. It keeps its bookings and gets no new one.
    pub in_service: bool,
}

/// A tenant of the cell: its own names for its journals.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Tenant {
    /// Its id.
    pub id: TenantId,
    /// The request that created it.
    pub request: RequestId,
    /// The position of the record that created it.
    pub at: Seq,
    /// Its journals by name.
    pub journals: BTreeMap<JournalName, JournalEntry>,
}

/// A journal of a tenant.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JournalEntry {
    /// The request that created it.
    pub request: RequestId,
    /// The position of the record that created it.
    pub at: Seq,
    /// Its ids and its machines.
    pub booking: Booking,
}

/// What the controller does with a request to create a tenant or a journal.
/// `I` is the id of what it creates.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Creation<I> {
    /// It exists already, by this request: give the same answer.
    Done(Created<I>),
    /// Write this command, then answer its outcome.
    Write(Command),
}

/// The state of a cell.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cell {
    limits: WriteLimits,
    next_id: u64,
    machines: BTreeMap<MachineId, Machine>,
    last: Option<Seq>,
    control: Booking,
    election: Booking,
    tenants: BTreeMap<TenantName, Tenant>,
}

impl Cell {
    /// The cell before the first record of the control journal: the
    /// machines and the two journals of `plan`.
    #[must_use]
    pub fn formed(plan: &Plan) -> Self {
        let machines = plan.machines().iter().map(|(id, socket)| {
            let machine = Machine {
                socket: *socket,
                in_service: true,
            };
            (*id, machine)
        });
        Self {
            limits: plan.limits(),
            next_id: plan.free_id(),
            machines: machines.collect(),
            last: None,
            control: plan.control().clone(),
            election: plan.election().clone(),
            tenants: BTreeMap::new(),
        }
    }

    /// The machines, lost ones included.
    #[must_use]
    pub fn machines(&self) -> &BTreeMap<MachineId, Machine> {
        &self.machines
    }

    /// The tenants by name, with their journals. The cell tenant has no name
    /// and is not one of them.
    #[must_use]
    pub fn tenants(&self) -> &BTreeMap<TenantName, Tenant> {
        &self.tenants
    }

    /// Whether this copy read the record at `position`, the one of a
    /// [`Created`].
    #[must_use]
    pub fn read(&self, position: Seq) -> bool {
        self.last.is_some_and(|last| last >= position)
    }

    /// The booking of the control journal.
    #[must_use]
    pub fn control(&self) -> &Booking {
        &self.control
    }

    /// The booking of the journal of the election.
    #[must_use]
    pub fn election(&self) -> &Booking {
        &self.election
    }

    /// Every booking, the ones of the cell tenant first.
    pub fn bookings(&self) -> impl Iterator<Item = &Booking> + Clone {
        let journals = self.tenants.values().flat_map(|one| one.journals.values());
        let journals = journals.map(|entry| &entry.booking);
        [&self.control, &self.election].into_iter().chain(journals)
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
    /// `drawn` is a random id for a new tenant.
    ///
    /// # Errors
    ///
    /// - [`Refusal::NameTaken`]: another request created the tenant.
    /// - [`Refusal::UsedId`]: draw another id and ask again.
    pub fn create_tenant(
        &self,
        name: &TenantName,
        request: RequestId,
        drawn: TenantId,
    ) -> Result<Creation<TenantId>, Refusal> {
        if let Some(known) = self.tenants.get(name) {
            return repeated(known.request, request, known.id, known.at).map(Creation::Done);
        }
        self.new_tenant_id(drawn)?;
        Ok(Creation::Write(Command::CreateTenant {
            name: name.clone(),
            request,
            tenant: drawn,
        }))
    }

    /// What `create(name)` in `tenant` under `request` asks the controller
    /// to do. `drawn` is a random id for a new journal. `answers` says which
    /// machines the controller knows to answer: only they are members. A
    /// machine that does not answer can be a spare when no other one is left.
    ///
    /// # Errors
    ///
    /// - [`Refusal::UnknownTenant`]: the cell has no such tenant.
    /// - [`Refusal::NameTaken`]: another request created the journal.
    /// - [`Refusal::UsedId`]: draw another id and ask again.
    /// - [`Refusal::TooFewMachines`]: fewer than [`MEMBERS`] machines
    ///   answer. Ask again later.
    pub fn create(
        &self,
        tenant: &TenantName,
        name: &JournalName,
        request: RequestId,
        drawn: JournalId,
        answers: impl Fn(MachineId) -> bool,
    ) -> Result<Creation<JournalId>, Refusal> {
        let tenant = self.tenants.get(tenant).ok_or(Refusal::UnknownTenant)?;
        if let Some(known) = tenant.journals.get(name) {
            let journal = known.booking.journal;
            return repeated(known.request, request, journal, known.at).map(Creation::Done);
        }
        self.new_journal_id(drawn)?;
        let in_service = self.machines.iter().filter(|(_, one)| one.in_service);
        let machines = in_service.map(|(id, _)| (*id, answers(*id)));
        let wanted = Wanted {
            tenant: tenant.id,
            journal: drawn,
            writers: WriterMode::Single,
        };
        let booking = placement::place(wanted, machines, self.bookings(), self.next_id)
            .ok_or(Refusal::TooFewMachines)?;
        Ok(Creation::Write(Command::Create {
            name: name.clone(),
            request,
            booking,
        }))
    }

    /// What a client needs to reach the journal `name` of `tenant`.
    ///
    /// # Errors
    ///
    /// [`Refusal::UnknownTenant`] when the cell has no such tenant. `None`
    /// when the tenant has no such journal.
    pub fn open(
        &self,
        tenant: &TenantName,
        name: &JournalName,
    ) -> Result<Option<Description>, Refusal> {
        let tenant = self.tenants.get(tenant).ok_or(Refusal::UnknownTenant)?;
        let entry = tenant.journals.get(name);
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
        Description::new(booking.clone(), sockets.collect(), self.limits)
            .expect("the cell knows each machine of a booking")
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
        let mut used = self.tenants.values().map(|tenant| tenant.id);
        let bad = id == TenantId(0) || id == self.control.tenant || used.any(|one| one == id);
        if bad { Err(Refusal::UsedId) } else { Ok(()) }
    }

    /// Whether `id` can name a new journal. The id is unique in the cell, not
    /// only in the tenant.
    fn new_journal_id(&self, id: JournalId) -> Result<(), Refusal> {
        let used = self.bookings().any(|booking| booking.journal == id);
        if used || id == JournalId(0) {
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
        id: TenantId,
    ) -> Result<Done, Refusal> {
        if let Some(known) = self.tenants.get(&name) {
            return repeated(known.request, request, known.id, known.at).map(Done::CreatedTenant);
        }
        self.new_tenant_id(id)?;
        let tenant = Tenant {
            id,
            request,
            at,
            journals: BTreeMap::new(),
        };
        self.tenants.insert(name, tenant);
        Ok(Done::CreatedTenant(Created { id, at }))
    }

    fn book(
        &mut self,
        at: Seq,
        name: JournalName,
        request: RequestId,
        booking: Booking,
    ) -> Result<Done, Refusal> {
        let journal = booking.journal;
        let mut tenants = self.tenants.values();
        let tenant = tenants.find(|tenant| tenant.id == booking.tenant);
        if let Some(known) = tenant.ok_or(Refusal::UnknownTenant)?.journals.get(&name) {
            let journal = known.booking.journal;
            return repeated(known.request, request, journal, known.at).map(Done::Created);
        }
        self.new_journal_id(journal)?;
        booking
            .check(|machine| self.in_service(machine).is_ok())
            .map_err(Refusal::BadBooking)?;
        self.next_id = booking
            .ids_from(self.next_id)
            .map_err(Refusal::BadBooking)?;
        let mut tenants = self.tenants.values_mut();
        let tenant = tenants.find(|tenant| tenant.id == booking.tenant);
        let journals = &mut tenant.ok_or(Refusal::UnknownTenant)?.journals;
        let entry = JournalEntry {
            request,
            at,
            booking,
        };
        journals.insert(name, entry);
        Ok(Done::Created(Created { id: journal, at }))
    }

    /// Whether a state read from bytes keeps the rules of the fold.
    fn check(&self) -> Result<(), Fault> {
        // A machine leaves the service only for its replacement, so a cell
        // never has fewer machines in service than its plan names.
        let in_service = self.machines.values().filter(|one| one.in_service);
        let sockets: BTreeSet<SocketAddr> = in_service.clone().map(|one| one.socket).collect();
        if sockets.len() < MEMBERS {
            return Err(Fault::WrongCount);
        }
        if sockets.len() < in_service.count() {
            return Err(Fault::SharedMachine);
        }
        let writers = (self.control.writers, self.election.writers);
        if writers != (WriterMode::Single, WriterMode::Multi) {
            return Err(Fault::WrongWriters);
        }
        let entries = self.tenants.values().flat_map(|one| one.journals.values());
        let written = self.tenants.values().map(|one| one.at);
        let mut written = written.chain(entries.map(|entry| entry.at));
        if self.next_id > LAST_ID + 1 || written.any(|at| !self.read(at)) {
            return Err(Fault::UsedId);
        }
        if self.control.tenant == TenantId(0) || self.election.tenant != self.control.tenant {
            return Err(Fault::UsedId);
        }
        let mut tenants = BTreeSet::from([TenantId(0), self.control.tenant]);
        for tenant in self.tenants.values() {
            let mut journals = tenant.journals.values();
            if !tenants.insert(tenant.id) || journals.any(|entry| entry.booking.tenant != tenant.id)
            {
                return Err(Fault::UsedId);
            }
        }
        let mut journals = BTreeSet::from([JournalId(0)]);
        let mut tasks = BTreeSet::new();
        for booking in self.bookings() {
            booking.check(|machine| self.machines.contains_key(&machine))?;
            let new = journals.insert(booking.journal) && booking.ids().all(|id| tasks.insert(id));
            if !new || booking.ids_from(FIRST_ID)? > self.next_id {
                return Err(Fault::UsedId);
            }
        }
        Ok(())
    }
}

/// The answer to `request` for a name that `first` took at the position `at`:
/// the same answer when it is the same request.
fn repeated<I>(
    first: RequestId,
    request: RequestId,
    id: I,
    at: Seq,
) -> Result<Created<I>, Refusal> {
    let created = Created { id, at };
    (first == request)
        .then_some(created)
        .ok_or(Refusal::NameTaken)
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
            } => self.found(at, name, request, tenant),
            Command::Create {
                name,
                request,
                booking,
            } => self.book(at, name, request, booking),
        }?;
        self.last = Some(at);
        Ok(done)
    }

    fn checkpoint(&self) -> Vec<u8> {
        let mut out = Writer::new();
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
        out.booking(&self.control);
        out.booking(&self.election);
        out.count(self.tenants.len());
        for (name, tenant) in &self.tenants {
            out.text(name.as_str());
            out.u64(tenant.id.0);
            out.u128(tenant.request.0);
            out.u64(tenant.at.0);
            out.count(tenant.journals.len());
            for (name, entry) in &tenant.journals {
                out.text(name.as_str());
                out.u128(entry.request.0);
                out.u64(entry.at.0);
                out.booking(&entry.booking);
            }
        }
        out.finish()
    }

    fn restore(bytes: &[u8]) -> Option<Self> {
        let mut input = Reader::new(bytes)?;
        let cell = Self {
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
            control: input.booking()?,
            election: input.booking()?,
            tenants: input.map(|input| {
                let name = TenantName::new(input.text()?)?;
                let tenant = Tenant {
                    id: TenantId(input.u64()?),
                    request: RequestId(input.u128()?),
                    at: Seq(input.u64()?),
                    journals: input.map(|input| {
                        let name = JournalName::new(input.text()?)?;
                        let entry = JournalEntry {
                            request: RequestId(input.u128()?),
                            at: Seq(input.u64()?),
                            booking: input.booking()?,
                        };
                        Some((name, entry))
                    })?,
                };
                Some((name, tenant))
            })?,
        };
        input.end()?;
        cell.check().ok()?;
        Some(cell)
    }
}
