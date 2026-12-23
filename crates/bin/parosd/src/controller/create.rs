//! The requests that end in a record of the control journal, one at a time:
//! the creation of a tenant, the creation of a journal, and the registration
//! of a machine (`register.rs` says what that one checks). For a creation:
//!
//! 1. The controller reads the journal to its end, and looks for the request
//!    in the state. A request that was served before gets the same answer.
//! 2. For a new journal it asks each machine for its report. The journal goes
//!    to machines that answer.
//! 3. It declares the journal to a simulation (`forming`), then asks the
//!    machines of the booking again. When one of them changed, it writes
//!    nothing.
//! 4. It writes the record, and answers once its own copy of the state took
//!    it. When the write has no answer, the request waits: the rules of the
//!    reign settle the write, and step 1 finds what became of it.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;

use futures::future;
use moonpool_buggify::{buggify_named, hint};
use moonpool_core::RandomProvider;
use moonpool_rpc::{IncomingRequest, ReplyHandle, RpcMethod, RpcProviders};
use paros_client::forming;
use paros_consensus::journal::JournalId;
use paros_control::cell::health::SILENT_AFTER;
use paros_control::cell::{
    Answer, Cell, Command, Creation, Done, JournalName, MachineId, Refusal, Report, RequestId,
    Step, TenantId, TenantName, View,
};
use paros_protocol::{CreateReply, CreateRequest, CreateTenantRequest, Status};
use paros_replicated_state_machine::journal::Journal;

use super::Reigning;
use crate::answer;
use crate::machine::MachineError;
use crate::watch::Watch;

/// How many random ids the controller draws for one request. Two equal ones
/// are a sign of a bad source: the caller then asks again.
const DRAWS: usize = 3;

/// Gives its answer to the caller of a request: the outcome of a command, or
/// `None` for "not ready".
pub(super) type Reply = Box<dyn FnOnce(Option<Outcome>) + Send + Sync>;

/// What became of a command.
pub(super) type Outcome = Result<Done, Refusal>;

/// A request that the controller took.
pub(super) struct Asked {
    what: What,
    reply: Reply,
}

/// What a request asks.
pub(super) enum What {
    Tenant {
        name: TenantName,
        request: RequestId,
    },
    Journal {
        tenant: TenantName,
        name: JournalName,
        request: RequestId,
        /// The controller must have read this record.
        position: Option<u64>,
    },
    Machine {
        machine: MachineId,
        socket: SocketAddr,
    },
}

fn replies<M: RpcMethod<Reply = CreateReply>>(reply: ReplyHandle<M>) -> Reply {
    Box::new(move |outcome| {
        // A caller that left does not read its answer.
        let _ = reply.send(&outcome.map_or_default(answer::created));
    })
}

/// Tells the caller that its request has no meaning.
fn refuse<M: RpcMethod<Reply = CreateReply>>(reply: ReplyHandle<M>) {
    let _ = reply.send(&CreateReply {
        status: Status::BadRequest.into(),
        ..CreateReply::default()
    });
}

impl Asked {
    /// The request to create a journal. A bad one gets its answer here.
    pub(super) fn journal<M>(asked: IncomingRequest<M>) -> Option<Self>
    where
        M: RpcMethod<Request = CreateRequest, Reply = CreateReply>,
    {
        let IncomingRequest { request, reply } = asked;
        let Some((tenant, name, id)) = answer::creation(&request) else {
            refuse(reply);
            return None;
        };
        let what = What::Journal {
            tenant,
            name,
            request: id,
            position: request.position,
        };
        Some(Self::new(what, replies(reply)))
    }

    /// The request to create a tenant. A bad one gets its answer here.
    pub(super) fn tenant<M>(asked: IncomingRequest<M>) -> Option<Self>
    where
        M: RpcMethod<Request = CreateTenantRequest, Reply = CreateReply>,
    {
        let IncomingRequest { request, reply } = asked;
        let Some((name, request)) = answer::tenant_creation(&request) else {
            refuse(reply);
            return None;
        };
        let what = What::Tenant { name, request };
        Some(Self::new(what, replies(reply)))
    }

    pub(super) fn new(what: What, reply: Reply) -> Self {
        Self { what, reply }
    }

    /// Gives the caller the outcome of its command.
    fn answer(self, outcome: Outcome) {
        (self.reply)(Some(outcome));
    }

    /// The caller asks again.
    pub(super) fn not_ready(self) {
        (self.reply)(None);
    }
}

/// A new journal that the controller declared to a simulation. The
/// declaration goes away with this value, unless a write may have booked the
/// journal.
pub(super) struct Declared {
    pub(super) journal: JournalId,
    /// The record that books it was sent.
    pub(super) sent: bool,
}

impl Drop for Declared {
    fn drop(&mut self) {
        if !self.sent {
            forming::unbook(self.journal);
        }
    }
}

/// What the controller does about a request.
pub(super) enum Next {
    /// The state has the answer.
    Answer(Outcome),
    /// The caller asks again.
    NotReady,
    /// It writes this record first.
    Write(Box<Command>),
}

/// Creates with random ids until one is free.
fn draw<I>(
    mut create: impl FnMut() -> Result<Creation<I>, Refusal>,
) -> Result<Creation<I>, Refusal> {
    let mut created = create();
    for _ in 1..DRAWS {
        if !matches!(created, Err(Refusal::UsedId)) {
            break;
        }
        created = create();
    }
    created
}

impl<P: RpcProviders, W: Watch, J: Journal> Reigning<'_, P, W, J> {
    /// Does what `asked` asks, and answers it. The request waits when its
    /// write has no answer.
    pub(super) async fn carry_out(&mut self, asked: Asked) -> Result<(), MachineError> {
        // The lease can run out while no request comes.
        if self.step() != Step::Serve {
            asked.not_ready();
            return Ok(());
        }
        let read = self.member.sync().await;
        let view = self.member.view();
        if read.is_ok() && view.and_then(|view| view.leader) != self.member.writer() {
            // Another machine took the journal, and no write told it yet.
            self.rules.ended(Answer::Refused, self.now());
            asked.not_ready();
            return self.take_back().await;
        }
        if self.ended(&read).await? != Answer::Done {
            asked.not_ready();
            return Ok(());
        }
        let command = match self.next(&asked.what).await? {
            Next::Answer(outcome) => {
                asked.answer(outcome);
                return Ok(());
            }
            Next::NotReady => {
                asked.not_ready();
                return Ok(());
            }
            Next::Write(command) => *command,
        };
        // Time passed since the last step.
        if self.step() != Step::Serve {
            self.declared = None;
            asked.not_ready();
            return Ok(());
        }
        if let Some(declared) = &mut self.declared {
            declared.sent = true;
        }
        let written = self.member.propose(&command).await;
        hint!(
            "parosd: the cell controller wrote a record and did not answer",
            0.5
        )
        .await;
        match self.ended(&written).await? {
            Answer::Refused => asked.not_ready(),
            Answer::Unknown => self.asked = Some(asked),
            Answer::Done => {
                let outcome = written.map(|applied| applied.outcome);
                let outcome = outcome.expect("the write is done");
                if let Some(mut declared) = self.declared.take() {
                    declared.sent = outcome.is_ok();
                }
                // The answer can be lost on its way.
                if !buggify_named!("parosd: the answer of the cell controller is lost", 0.2) {
                    asked.answer(outcome);
                }
            }
        }
        Ok(())
    }

    /// The state of the cell, which the controller read to its end.
    pub(super) fn cell(&self) -> Option<&Cell> {
        self.member.state()
    }

    /// What to do about a request for `what`.
    async fn next(&mut self, what: &What) -> Result<Next, MachineError> {
        let random = self.on.providers.random();
        match what {
            What::Tenant { name, request } => {
                let Some(cell) = self.cell() else {
                    return Ok(Next::NotReady);
                };
                let created =
                    draw(|| cell.create_tenant(name, *request, TenantId(random.random())));
                Ok(match created {
                    Ok(Creation::Done(known)) => Next::Answer(Ok(Done::CreatedTenant(known))),
                    Ok(Creation::Write(command)) => Next::Write(Box::new(command)),
                    Err(refusal) => Next::Answer(Err(refusal)),
                })
            }
            What::Machine { machine, socket } => Ok(self.registration(*machine, *socket).await),
            What::Journal {
                tenant,
                name,
                request,
                position,
            } => {
                let Some(cell) = answer::current(self.cell(), *position) else {
                    return Ok(Next::NotReady);
                };
                let place = |answers: &dyn Fn(MachineId) -> bool| {
                    draw(|| {
                        let id = JournalId(random.random());
                        cell.create(tenant, name, *request, id, answers)
                    })
                };
                // A name that is taken needs no machine.
                match place(&|_| false) {
                    Ok(Creation::Done(known)) => {
                        return Ok(Next::Answer(Ok(Done::Created(known))));
                    }
                    Err(Refusal::TooFewMachines) => {}
                    Err(refusal) => return Ok(Next::Answer(Err(refusal))),
                    Ok(Creation::Write(_)) => unreachable!("no machine answers"),
                }
                let view = self.look(cell).await;
                if !view.ready() {
                    return Ok(Next::NotReady);
                }
                match place(&|machine| view.answers(machine)) {
                    Ok(Creation::Write(command)) => self.book(command, &view).await,
                    Ok(Creation::Done(_)) => unreachable!("the state did not change"),
                    Err(refusal) => Ok(Next::Answer(Err(refusal))),
                }
            }
        }
    }

    /// Declares the new journal of `command`, then looks whether each machine
    /// of its booking that answered still has its id.
    async fn book(&mut self, command: Command, view: &View) -> Result<Next, MachineError> {
        let (Some(cell), Command::Create { booking, .. }) = (self.cell(), &command) else {
            return Err(MachineError::Broken(format!("no booking: {command:?}")));
        };
        let journal = booking.journal;
        let machines = cell.machines().iter();
        let with_id: BTreeSet<String> = machines
            .filter(|(id, _)| view.answers(**id))
            .map(|(_, one)| one.socket.to_string())
            .collect();
        forming::book(&cell.describe(booking).config(), |host| {
            with_id.contains(host)
        });
        self.declared = Some(Declared {
            journal,
            sent: false,
        });
        hint!("parosd: the cell controller declared a journal and did not write it").await;
        let now = match self.cell() {
            Some(cell) => self.look(cell).await,
            None => return Ok(Next::NotReady),
        };
        let changed = |machine| view.answers(machine) && !now.answers(machine);
        if booking.tasks().any(|(_, machine)| changed(machine)) {
            self.declared = None;
            return Ok(Next::NotReady);
        }
        Ok(Next::Write(Box::new(command)))
    }

    /// Asks every machine in service for its report, one time.
    async fn look(&self, cell: &Cell) -> View {
        let machines = cell.machines().iter();
        let machines = machines.filter(|(_, machine)| machine.in_service);
        let asked = machines.map(|(id, machine)| async move {
            let within = self.on.settings.health;
            (*id, self.on.calls.report(machine.socket, within).await)
        });
        let round: BTreeMap<MachineId, Option<Report>> =
            future::join_all(asked).await.into_iter().collect();
        let mut view = View::new(cell, SILENT_AFTER);
        view.round(round);
        view
    }
}
