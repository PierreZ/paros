//! The state of a cell: the fold of the control journal.
//!
//! Each command is judged at its place in the journal, so every machine
//! holds the same cell at the same position. An id is never used again,
//! and a booking is never withdrawn.

use std::collections::BTreeMap;
use std::net::SocketAddr;

use paros_consensus::journal::{JournalId, Seq};
use paros_replicated_state_machine::StateMachine;

use super::bytes::{Reader, Writer};
use super::command::{Command, Done, Refusal};
use super::description::Description;
use super::id::{JournalName, MachineId, RequestId, Service};
use super::placement::{self, Booking, Fault, MEMBERS};
use super::plan::{Plan, WriteLimits};

/// The first id that a cell gives. Zero is no id.
const FIRST_ID: u64 = 1;

/// A machine of the cell.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Machine {
    /// The address of its one network runtime. It never changes.
    pub socket: SocketAddr,
    /// `false` once another machine registered at the same address: this
    /// one lost its disk. It keeps its bookings and gets no new one.
    pub in_service: bool,
}

/// A journal of the cell.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JournalEntry {
    /// The request that created it.
    pub request: RequestId,
    /// Its ids and its machines.
    pub booking: Booking,
}

/// The last renewal of the controller.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Renewal {
    /// Its position in the control journal. A machine that sees the
    /// position move knows that a controller is alive.
    pub at: Seq,
    /// The machine that the controller runs on.
    pub machine: MachineId,
    /// Where the controller answers calls.
    pub service: Service,
}

/// What the controller does with a request to create a journal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Creation {
    /// The journal exists already, by this request: answer its id.
    Done(JournalId),
    /// Write this command, then answer its outcome.
    Write(Command),
}

/// The state of a cell.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cell {
    limits: WriteLimits,
    next_id: u64,
    machines: BTreeMap<MachineId, Machine>,
    control: Booking,
    journals: BTreeMap<JournalName, JournalEntry>,
    renewal: Option<Renewal>,
}

impl Cell {
    /// The cell before the first record of the control journal: the
    /// machines of `plan`, and the control journal booked on them. Each
    /// machine computes the same one.
    ///
    /// # Panics
    ///
    /// Never: a [`Plan`] names enough machines for one journal.
    #[must_use]
    pub fn formed(plan: &Plan) -> Self {
        let machines = plan.machines().keys().copied();
        let control = placement::place(machines, std::iter::empty(), FIRST_ID);
        let next_id = control.ids_from(FIRST_ID).expect("the first ids are new");
        let machines = plan.machines().iter().map(|(id, socket)| {
            let machine = Machine {
                socket: *socket,
                in_service: true,
            };
            (*id, machine)
        });
        Self {
            limits: plan.limits(),
            next_id,
            machines: machines.collect(),
            control,
            journals: BTreeMap::new(),
            renewal: None,
        }
    }

    /// The machines, lost ones included.
    #[must_use]
    pub fn machines(&self) -> &BTreeMap<MachineId, Machine> {
        &self.machines
    }

    /// The journals by name. The control journal is not one of them.
    #[must_use]
    pub fn journals(&self) -> &BTreeMap<JournalName, JournalEntry> {
        &self.journals
    }

    /// The last renewal of the controller, or `None` before the first one.
    #[must_use]
    pub fn renewal(&self) -> Option<&Renewal> {
        self.renewal.as_ref()
    }

    /// The booking of the control journal.
    #[must_use]
    pub fn control(&self) -> &Booking {
        &self.control
    }

    /// Every booking, the one of the control journal first.
    pub fn bookings(&self) -> impl Iterator<Item = &Booking> + Clone {
        let journals = self.journals.values().map(|entry| &entry.booking);
        std::iter::once(&self.control).chain(journals)
    }

    /// What `create(name)` under `request` asks the controller to do.
    ///
    /// # Errors
    ///
    /// [`Refusal::NameTaken`]: another request created the journal.
    pub fn create(&self, name: &JournalName, request: RequestId) -> Result<Creation, Refusal> {
        if let Some(created) = self.created(name, request) {
            return created.map(Creation::Done);
        }
        let in_service = self.machines.iter().filter(|(_, one)| one.in_service);
        let machines = in_service.map(|(id, _)| *id);
        let booking = placement::place(machines, self.bookings(), self.next_id);
        Ok(Creation::Write(Command::Create {
            name: name.clone(),
            request,
            booking,
        }))
    }

    /// The answer to `request` when a journal already has this name.
    fn created(
        &self,
        name: &JournalName,
        request: RequestId,
    ) -> Option<Result<JournalId, Refusal>> {
        let entry = self.journals.get(name)?;
        let same = entry.request == request;
        Some(
            same.then_some(entry.booking.journal)
                .ok_or(Refusal::NameTaken),
        )
    }

    /// What a client needs to reach the journal `name`, or `None` when the
    /// cell has no such journal.
    #[must_use]
    pub fn open(&self, name: &JournalName) -> Option<Description> {
        let entry = self.journals.get(name)?;
        Some(self.describe(&entry.booking))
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

    /// Whether `machine` can get a booking or carry the controller.
    fn in_service(&self, machine: MachineId) -> Result<(), Refusal> {
        match self.machines.get(&machine) {
            None => Err(Refusal::UnknownMachine(machine)),
            Some(known) if known.in_service => Ok(()),
            Some(_) => Err(Refusal::Replaced),
        }
    }

    fn register(&mut self, machine: MachineId, socket: SocketAddr) -> Result<Done, Refusal> {
        if let Some(known) = self.machines.get(&machine) {
            if known.socket != socket {
                return Err(Refusal::Moved);
            }
            return self.in_service(machine).map(|()| Done::Registered);
        }
        for other in self.machines.values_mut() {
            if other.socket == socket {
                other.in_service = false;
            }
        }
        let new = Machine {
            socket,
            in_service: true,
        };
        self.machines.insert(machine, new);
        Ok(Done::Registered)
    }

    fn book(
        &mut self,
        name: JournalName,
        request: RequestId,
        booking: Booking,
    ) -> Result<Done, Refusal> {
        let journal = booking.journal;
        if let Some(created) = self.created(&name, request) {
            return created.map(Done::Created);
        }
        booking
            .check(|machine| self.in_service(machine).is_ok())
            .map_err(Refusal::BadBooking)?;
        self.next_id = booking
            .ids_from(self.next_id)
            .map_err(Refusal::BadBooking)?;
        self.journals
            .insert(name, JournalEntry { request, booking });
        Ok(Done::Created(journal))
    }

    /// Whether a state read from bytes keeps the rules of the fold.
    fn check(&self) -> Result<(), Fault> {
        // A machine leaves the service only for its replacement, so a cell
        // never has fewer machines in service than its plan names.
        let in_service = self.machines.values().filter(|one| one.in_service);
        if in_service.count() < MEMBERS {
            return Err(Fault::WrongCount);
        }
        for booking in self.bookings() {
            booking.check(|machine| self.machines.contains_key(&machine))?;
            if booking.ids_from(FIRST_ID)? > self.next_id {
                return Err(Fault::UsedId);
            }
        }
        Ok(())
    }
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
        match command {
            Command::Register { machine, socket } => self.register(machine, socket),
            Command::Create {
                name,
                request,
                booking,
            } => self.book(name, request, booking),
            Command::Renew { machine, service } => {
                self.in_service(machine)?;
                self.renewal = Some(Renewal {
                    at,
                    machine,
                    service,
                });
                Ok(Done::Renewed)
            }
        }
    }

    fn checkpoint(&self) -> Vec<u8> {
        let mut out = Writer::new();
        out.limits(self.limits);
        out.u64(self.next_id);
        out.count(self.machines.len());
        for (id, machine) in &self.machines {
            out.u64(id.0);
            out.socket(machine.socket);
            out.u8(u8::from(machine.in_service));
        }
        out.booking(&self.control);
        out.count(self.journals.len());
        for (name, entry) in &self.journals {
            out.name(name);
            out.u128(entry.request.0);
            out.booking(&entry.booking);
        }
        out.u8(u8::from(self.renewal.is_some()));
        if let Some(renewal) = &self.renewal {
            out.u64(renewal.at.0);
            out.u64(renewal.machine.0);
            out.bytes(&renewal.service.0);
        }
        out.finish()
    }

    fn restore(bytes: &[u8]) -> Option<Self> {
        let mut input = Reader::new(bytes)?;
        let cell = Self {
            limits: input.limits()?,
            next_id: input.u64()?,
            machines: input.map(|input| {
                let id = MachineId(input.u64()?);
                let machine = Machine {
                    socket: input.socket()?,
                    in_service: input.flag()?,
                };
                Some((id, machine))
            })?,
            control: input.booking()?,
            journals: input.map(|input| {
                let name = input.name()?;
                let entry = JournalEntry {
                    request: RequestId(input.u128()?),
                    booking: input.booking()?,
                };
                Some((name, entry))
            })?,
            renewal: if input.flag()? {
                Some(Renewal {
                    at: Seq(input.u64()?),
                    machine: MachineId(input.u64()?),
                    service: Service(input.bytes()?.to_vec()),
                })
            } else {
                None
            },
        };
        input.end()?;
        cell.check().ok()?;
        Some(cell)
    }
}
