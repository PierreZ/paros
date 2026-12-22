//! The controller of the cell in a run, until parosd has one (#1898, the
//! cell controller): the one writer of the control journal.
//!
//! It creates tenants, and a few journals. The rules are the ones of
//! `paros-control`; this file only carries them to the journal:
//!
//! 1. It asks each machine for its id. A new journal goes to machines that
//!    answer.
//! 2. It declares what the journal needs, then asks the machines of the
//!    booking again. When one that answered before does not answer with the
//!    same id, it books nothing.
//! 3. It writes the booking. The machines read it and start its tasks.
//!
//! Each tenant has at most one journal, always with the same name: so two
//! tenants use one name for two journals.

use std::collections::BTreeMap;
use std::time::Duration;

use futures::channel::mpsc::UnboundedSender;
use futures::future;
use moonpool_sim::{RandomProvider, SimContext, SimulationError, SimulationResult, TimeProvider};
use paros_client::{Calls, forming};
use paros_consensus::journal::{JournalId, LeaderUuid, Seq, WriterMode};
use paros_control::cell::{
    Cell, Command, Creation, JournalEntry, JournalName, MachineId, Plan, Refusal, RequestId,
    TenantId, TenantName,
};
use paros_replicated_state_machine::journal::CallError;
use paros_replicated_state_machine::record::Record as Written;
use paros_replicated_state_machine::{Error, Member, StateMachine, Tunables};

use crate::failed;
use crate::ledger::Ledger;
use crate::program::SimHandle;
use crate::record::Record;

/// The most journals that a run creates.
pub(crate) const JOURNALS: usize = 2;

/// The name of each created journal.
pub(crate) fn journal_name() -> JournalName {
    JournalName::new("orders").expect("a good name")
}

/// The controller of the cell.
pub(crate) struct Controller<'a> {
    ctx: SimContext,
    record: Record,
    ledger: Ledger,
    calls: Calls<moonpool_sim::SimProviders>,
    member: Member<&'a SimHandle, Cell>,
    /// The command of the last write, and its record, while the state does
    /// not show it.
    pending: Option<(Command, Vec<u8>)>,
}

impl<'a> Controller<'a> {
    /// Takes the control journal `journal` of `plan` and reads it. `None`
    /// when that did not end before `end`.
    pub(crate) async fn lead(
        ctx: &SimContext,
        calls: Calls<moonpool_sim::SimProviders>,
        plan: &Plan,
        journal: &'a SimHandle,
        end: Duration,
    ) -> SimulationResult<Option<Self>> {
        let record = Record::of(ctx);
        let initial = Cell::formed(plan);
        let mut member = Member::new(journal, WriterMode::Single, initial, Tunables::DEFAULT);
        let me = LeaderUuid(u128::from(ctx.random().random::<u64>()) + 1);
        while let Err(error) = member.lead(me).await {
            match error {
                // A late call of the controller before this one can win first.
                Error::Journal(CallError::Unknown | CallError::LeaderRefused(_)) => {}
                error => return Err(failed(format!("take the control journal: {error:?}"))),
            }
            if ctx.time().now() >= end {
                return Ok(None);
            }
        }
        let controller = Self {
            ctx: ctx.clone(),
            ledger: record.ledger(plan.control().journal),
            record,
            calls,
            member,
            pending: None,
        };
        // The controller before this one writes nothing more. A booking that
        // is not in the journal now never will be.
        for journal in controller.record.booked() {
            let cell = controller.cell();
            if !cell.bookings().any(|booking| booking.journal == journal) {
                controller.unbook(journal);
            }
        }
        Ok(Some(controller))
    }

    /// The state of the cell, as this controller read it.
    pub(crate) fn cell(&self) -> &Cell {
        self.member.state().expect("nobody truncates the journal")
    }

    fn over(&self, end: Duration) -> bool {
        self.ctx.time().now() >= end
    }

    /// Creates tenants and journals until `end`, and gives `created` each
    /// journal of the cell.
    pub(crate) async fn work(
        &mut self,
        created: UnboundedSender<Created>,
        end: Duration,
    ) -> SimulationResult<()> {
        for journal in journals(self.cell()) {
            let _ = created.unbounded_send(journal);
        }
        while !self.over(end) {
            if journals(self.cell()).count() < JOURNALS && self.ctx.random().random_bool(0.6) {
                if let Some(journal) = self.create_journal(end).await? {
                    let _ = created.unbounded_send(journal);
                }
            } else if !self.create_tenant(end).await? {
                return Ok(());
            }
            let pause = self.ctx.random().random_ratio() * 0.3;
            let slept = self.ctx.time().sleep(Duration::from_secs_f64(pause)).await;
            slept.map_err(failed)?;
        }
        Ok(())
    }

    /// Creates a tenant. `false` when that did not end before `end`.
    pub(crate) async fn create_tenant(&mut self, end: Duration) -> SimulationResult<bool> {
        if !self.is_current(end).await? {
            return Ok(false);
        }
        let name = format!("tenant-{}", self.cell().tenants().len());
        let name = TenantName::new(&name).expect("a good name");
        let (request, id) = (self.request(), TenantId(self.ctx.random().random()));
        match self.cell().create_tenant(&name, request, id) {
            Ok(Creation::Write(command)) => self.write(command, end).await,
            // The same id two times.
            Err(Refusal::UsedId) => Ok(true),
            other => Err(failed(format!("create a tenant: {other:?}"))),
        }
    }

    /// Creates a journal in a tenant that has none, and answers it.
    /// `None` when it created nothing.
    pub(crate) async fn create_journal(
        &mut self,
        end: Duration,
    ) -> SimulationResult<Option<Created>> {
        if !self.is_current(end).await? {
            return Ok(None);
        }
        let tenants = self.cell().tenants().iter();
        let mut free = tenants.filter(|(_, tenant)| tenant.journals.is_empty());
        let Some(tenant) = free.next().map(|(name, _)| name.clone()) else {
            return Ok(None);
        };
        let ids = self.ids().await;
        let (request, id) = (self.request(), JournalId(self.ctx.random().random()));
        let answers = |machine| ids.get(&machine) == Some(&true);
        let creation = self
            .cell()
            .create(&tenant, &journal_name(), request, id, answers);
        let command = match creation {
            Ok(Creation::Write(command)) => command,
            Err(Refusal::TooFewMachines) => {
                self.record.count("too few machines for a journal");
                return Ok(None);
            }
            Err(Refusal::UsedId) => return Ok(None),
            other => return Err(failed(format!("create a journal: {other:?}"))),
        };
        let Command::Create { booking, .. } = &command else {
            return Err(failed(format!("create a journal: {command:?}")));
        };
        let description = self.cell().describe(booking);
        let sockets = self.cell().machines().iter();
        let with_id: Vec<String> = sockets
            .filter(|(machine, _)| answers(**machine))
            .map(|(_, machine)| machine.socket.to_string())
            .collect();
        forming::book(&description.config(), |host| {
            with_id.iter().any(|one| one == host)
        });
        self.record.books(description);
        let now = self.ids().await;
        let changed = |machine| answers(machine) && now.get(&machine) != Some(&true);
        if booking.tasks().any(|(_, machine)| changed(machine)) {
            self.record.count("a machine changed before its booking");
            self.unbook(id);
            return Ok(None);
        }
        if !self.write(command, end).await? {
            return Ok(None);
        }
        self.record.count("journal created");
        let what = format_args!("creates {:x} of {tenant}", id.0);
        self.record.note(&self.ctx, what);
        let created = journals(self.cell()).find(|one| one.entry.booking.journal == id);
        created
            .map(Some)
            .ok_or_else(|| failed(format!("the state does not book {id:?}")))
    }

    /// The booking of `journal` is not in the control journal, and never will
    /// be.
    fn unbook(&self, journal: JournalId) {
        forming::unbook(journal);
        self.record.unbooks(journal);
    }

    /// Each machine in service: does the machine at its address answer with
    /// its id?
    async fn ids(&self) -> BTreeMap<MachineId, bool> {
        let machines = self.cell().machines().iter();
        let machines = machines.filter(|(_, machine)| machine.in_service);
        let asked = machines.map(|(id, machine)| async move {
            (*id, self.calls.machine(machine.socket).await == Some(*id))
        });
        future::join_all(asked).await.into_iter().collect()
    }

    fn request(&self) -> RequestId {
        RequestId(self.ctx.random().random())
    }

    /// Writes `command`, which the current state asks for, until the state
    /// shows it. `false` when that did not end before `end`.
    async fn write(&mut self, command: Command, end: Duration) -> SimulationResult<bool> {
        let record = Written::Command(Cell::encode(&command)).encode();
        let record = record.as_bytes().to_vec();
        self.ledger.sends(&record);
        let proposed = self.member.propose(&command).await;
        self.pending = Some((command, record));
        match proposed {
            Ok(applied) => self.landed(applied.seq)?,
            // The write has no answer, or the read after it.
            Err(Error::Unsettled { .. } | Error::Journal(CallError::Unknown)) => {}
            Err(error) => return Err(refused(&error)),
        }
        self.is_current(end).await
    }

    /// Ends the last write and reads the journal to its end, so that the
    /// state shows every command. `false` when that did not end before
    /// `end`: the next call goes on.
    pub(crate) async fn is_current(&mut self, end: Duration) -> SimulationResult<bool> {
        loop {
            match self.catch_up().await {
                Ok(()) => break,
                Err(Error::Unsettled { .. } | Error::Journal(CallError::Unknown)) => {}
                Err(error) => return Err(refused(&error)),
            }
            if self.over(end) {
                return Ok(false);
            }
        }
        if let Some((command, _)) = &self.pending {
            // The one writer read every record before it wrote this command,
            // so the state never refuses it.
            let at = position(self.cell(), command)
                .ok_or_else(|| failed(format!("the state does not show {command:?}")))?;
            self.landed(at)?;
            self.pending = None;
            self.record.count("control write");
        }
        Ok(true)
    }

    /// Sends the write that has no answer again, if there is one, then reads.
    async fn catch_up(&mut self) -> Result<(), Error> {
        self.member.settle().await?;
        self.member.sync().await?;
        Ok(())
    }

    /// The journal took the last write at `at`.
    fn landed(&self, at: Seq) -> SimulationResult<()> {
        let (_, record) = self.pending.as_ref().expect("a write");
        self.ledger.acknowledge(at.0, record).map_err(failed)
    }
}

/// A refusal that a correct journal never gives to its one writer.
fn refused(error: &Error) -> SimulationError {
    failed(format!("the control journal: {error:?}"))
}

/// Where the creation of `command` is in the control journal, as `cell` read
/// it.
fn position(cell: &Cell, command: &Command) -> Option<Seq> {
    match command {
        Command::CreateTenant { request, .. } => {
            let mut tenants = cell.tenants().values();
            Some(tenants.find(|tenant| tenant.request == *request)?.at)
        }
        Command::Create { request, .. } => {
            let tenants = cell.tenants().values();
            let mut entries = tenants.flat_map(|tenant| tenant.journals.values());
            Some(entries.find(|entry| entry.request == *request)?.at)
        }
        Command::Register { .. } | Command::Seat { .. } => None,
    }
}

/// A journal of a tenant.
#[derive(Clone, Debug)]
pub(crate) struct Created {
    pub(crate) tenant: TenantName,
    pub(crate) entry: JournalEntry,
}

/// Every journal of the tenants of `cell`.
pub(crate) fn journals(cell: &Cell) -> impl Iterator<Item = Created> {
    cell.tenants().iter().flat_map(|(name, tenant)| {
        let journals = tenant.journals.values();
        journals.map(move |entry| Created {
            tenant: name.clone(),
            entry: entry.clone(),
        })
    })
}
