//! The creation of a tenant or of a journal, for one request at a time.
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

/// Gives the answer to the caller of a request.
type Reply = Box<dyn FnOnce(&CreateReply) + Send + Sync>;

/// A request that the controller took.
pub(super) struct Asked {
    what: What,
    reply: Reply,
}

/// What a request creates.
enum What {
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
}

fn replies<M: RpcMethod<Reply = CreateReply>>(reply: ReplyHandle<M>) -> Reply {
    Box::new(move |answer| {
        // A caller that left does not read its answer.
        let _ = reply.send(answer);
    })
}

impl Asked {
    /// The request to create a journal. A bad one gets its answer here.
    pub(super) fn journal<M>(asked: IncomingRequest<M>) -> Option<Self>
    where
        M: RpcMethod<Request = CreateRequest, Reply = CreateReply>,
    {
        let IncomingRequest { request, reply } = asked;
        let what = answer::creation(&request).map(|(tenant, name, id)| What::Journal {
            tenant,
            name,
            request: id,
            position: request.position,
        });
        Self::good(what, replies(reply))
    }

    /// The request to create a tenant. A bad one gets its answer here.
    pub(super) fn tenant<M>(asked: IncomingRequest<M>) -> Option<Self>
    where
        M: RpcMethod<Request = CreateTenantRequest, Reply = CreateReply>,
    {
        let IncomingRequest { request, reply } = asked;
        let what = answer::tenant_creation(&request);
        let what = what.map(|(name, request)| What::Tenant { name, request });
        Self::good(what, replies(reply))
    }

    fn good(what: Option<What>, reply: Reply) -> Option<Self> {
        let Some(what) = what else {
            reply(&CreateReply {
                status: Status::BadRequest.into(),
                ..CreateReply::default()
            });
            return None;
        };
        Some(Self { what, reply })
    }

    pub(super) fn answer(self, reply: &CreateReply) {
        (self.reply)(reply);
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
enum Next {
    /// It answers now.
    Answer(CreateReply),
    /// It writes this record first.
    Write(Box<Command>),
}

impl Next {
    /// The caller asks again.
    fn not_ready() -> Self {
        Self::Answer(CreateReply::default())
    }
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
    pub(super) async fn create(&mut self, asked: Asked) -> Result<(), MachineError> {
        // The lease can run out while no request comes.
        if self.step() != Step::Serve {
            asked.answer(&CreateReply::default());
            return Ok(());
        }
        let read = self.member.sync().await;
        let view = self.member.view();
        if read.is_ok() && view.and_then(|view| view.leader) != self.member.writer() {
            // Another machine took the journal, and no write told it yet.
            self.rules.ended(Answer::Refused, self.now());
            asked.answer(&CreateReply::default());
            return self.take_back().await;
        }
        if self.ended(&read).await? != Answer::Done {
            asked.answer(&CreateReply::default());
            return Ok(());
        }
        let command = match self.next(&asked.what).await? {
            Next::Answer(reply) => {
                asked.answer(&reply);
                return Ok(());
            }
            Next::Write(command) => *command,
        };
        // Time passed since the last step.
        if self.step() != Step::Serve {
            self.declared = None;
            asked.answer(&CreateReply::default());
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
            Answer::Refused => asked.answer(&CreateReply::default()),
            Answer::Unknown => self.asked = Some(asked),
            Answer::Done => {
                let outcome = written.map(|applied| applied.outcome);
                let outcome = outcome.expect("the write is done");
                if let Some(mut declared) = self.declared.take() {
                    declared.sent = outcome.is_ok();
                }
                // The answer can be lost on its way.
                if !buggify_named!("parosd: the answer of the cell controller is lost", 0.4) {
                    asked.answer(&answer::created(outcome));
                }
            }
        }
        Ok(())
    }

    /// The state of the cell, which the controller read to its end.
    fn cell(&self) -> Option<&Cell> {
        self.member.state()
    }

    /// What to do about a request for `what`.
    async fn next(&mut self, what: &What) -> Result<Next, MachineError> {
        let random = self.on.providers.random();
        match what {
            What::Tenant { name, request } => {
                let Some(cell) = self.cell() else {
                    return Ok(Next::not_ready());
                };
                let created =
                    draw(|| cell.create_tenant(name, *request, TenantId(random.random())));
                Ok(match created {
                    Ok(Creation::Done(known)) => {
                        Next::Answer(answer::created(Ok(Done::CreatedTenant(known))))
                    }
                    Ok(Creation::Write(command)) => Next::Write(Box::new(command)),
                    Err(refusal) => Next::Answer(answer::created(Err(refusal))),
                })
            }
            What::Journal {
                tenant,
                name,
                request,
                position,
            } => {
                let Some(cell) = answer::current(self.cell(), *position) else {
                    return Ok(Next::not_ready());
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
                        let known = answer::created(Ok(Done::Created(known)));
                        return Ok(Next::Answer(known));
                    }
                    Err(Refusal::TooFewMachines) => {}
                    Err(refusal) => return Ok(Next::Answer(answer::created(Err(refusal)))),
                    Ok(Creation::Write(_)) => unreachable!("no machine answers"),
                }
                let view = self.look(cell).await;
                if !view.ready() {
                    return Ok(Next::not_ready());
                }
                match place(&|machine| view.answers(machine)) {
                    Ok(Creation::Write(command)) => self.book(command, &view).await,
                    Ok(Creation::Done(_)) => unreachable!("the state did not change"),
                    Err(refusal) => Ok(Next::Answer(answer::created(Err(refusal)))),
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
            None => return Ok(Next::not_ready()),
        };
        let changed = |machine| view.answers(machine) && !now.answers(machine);
        if booking.tasks().any(|(_, machine)| changed(machine)) {
            self.declared = None;
            return Ok(Next::not_ready());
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
