//! The requests that end in a record of the control journal, one at a time:
//! the creation of a tenant, of a namespace or of a journal, and the registration
//! of a machine (`register.rs` says what that one checks). For a creation:
//!
//! 1. The controller reads the journal to its end, and looks for the request
//!    in the state. A request that was served before gets the same answer.
//! 2. A new journal goes to machines that answer, as the health check saw it.
//! 3. It declares the journal to a simulation (`forming`), then asks the
//!    machines again. When one of them changed, it writes
//!    nothing.
//! 4. It writes the record, and answers once its own copy of the state took
//!    it. When the write has no answer, the request waits: the rules of the
//!    reign settle the write, and step 1 finds what became of it.

use std::collections::BTreeSet;
use std::net::SocketAddr;

use moonpool_buggify::{buggify_named, hint};
use moonpool_core::{LocalTimeProvider, RandomProvider};
use moonpool_rpc::{IncomingRequest, ReplyHandle, RpcMethod, RpcProviders};
use paros_client::forming;
use paros_consensus::journal::JournalId;
use paros_control::cell::{
    Answer, Cell, Command, Creation, Done, JournalName, MachineId, NamespacePath, Refusal, Report,
    RequestId, Step, TenantId, TenantName, View,
};
use paros_metrics::Metrics;
use paros_protocol::{
    CreateNamespaceRequest, CreateReply, CreateRequest, CreateTenantRequest, Status,
};
use paros_replicated_state_machine::journal::Journal;

use super::health::ask;
use super::{CallerOf, Reigning};
use crate::answer;
use crate::machine::MachineError;
use crate::metrics::Caller;
use crate::watch::Watch;

/// How many random ids the controller draws for one request. Two equal ones
/// are a sign of a bad source: the caller then asks again.
const DRAWS: usize = 3;

/// Gives its answer to the caller of a request: the outcome of a command, or
/// `None` for "not ready".
pub(super) type Reply<C> = Box<dyn FnOnce(C, Option<Outcome>) + Send + Sync>;

/// What became of a command.
pub(super) type Outcome = Result<Done, Refusal>;

/// A request that the controller took.
pub(super) struct Asked<C> {
    what: What,
    /// Who asked.
    caller: C,
    reply: Reply<C>,
}

/// What a request asks.
pub(super) enum What {
    Tenant {
        name: TenantName,
        request: RequestId,
    },
    Namespace {
        path: NamespacePath,
        request: RequestId,
        /// The controller must have read this record.
        position: Option<u64>,
    },
    Journal {
        namespace: NamespacePath,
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

fn replies<'a, T: LocalTimeProvider, N: Metrics, M: RpcMethod<Reply = CreateReply>>(
    reply: ReplyHandle<M>,
) -> Reply<Caller<'a, T, N>> {
    Box::new(move |caller, outcome| caller.gets(reply, &outcome.map_or_default(answer::created)))
}

/// Tells the caller that its request has no meaning.
fn refuse<T: LocalTimeProvider, N: Metrics, M: RpcMethod<Reply = CreateReply>>(
    caller: Caller<'_, T, N>,
    reply: ReplyHandle<M>,
) {
    let answer = CreateReply {
        status: Status::BadRequest.into(),
        ..CreateReply::default()
    };
    caller.gets(reply, &answer);
}

impl<'a, T: LocalTimeProvider, N: Metrics> Asked<Caller<'a, T, N>> {
    /// The request to create a journal. A bad one gets its answer here.
    pub(super) fn journal<M>(caller: Caller<'a, T, N>, asked: IncomingRequest<M>) -> Option<Self>
    where
        M: RpcMethod<Request = CreateRequest, Reply = CreateReply>,
    {
        let IncomingRequest { request, reply } = asked;
        let Some((namespace, name, id)) = answer::creation(&request) else {
            refuse(caller, reply);
            return None;
        };
        let what = What::Journal {
            namespace,
            name,
            request: id,
            position: request.position,
        };
        Some(Self::new(what, caller, replies(reply)))
    }

    /// The request to create a namespace. A bad one gets its answer here.
    pub(super) fn namespace<M>(caller: Caller<'a, T, N>, asked: IncomingRequest<M>) -> Option<Self>
    where
        M: RpcMethod<Request = CreateNamespaceRequest, Reply = CreateReply>,
    {
        let IncomingRequest { request, reply } = asked;
        let Some((path, id)) = answer::namespace_creation(&request) else {
            refuse(caller, reply);
            return None;
        };
        let what = What::Namespace {
            path,
            request: id,
            position: request.position,
        };
        Some(Self::new(what, caller, replies(reply)))
    }

    /// The request to create a tenant. A bad one gets its answer here.
    pub(super) fn tenant<M>(caller: Caller<'a, T, N>, asked: IncomingRequest<M>) -> Option<Self>
    where
        M: RpcMethod<Request = CreateTenantRequest, Reply = CreateReply>,
    {
        let IncomingRequest { request, reply } = asked;
        let Some((name, request)) = answer::tenant_creation(&request) else {
            refuse(caller, reply);
            return None;
        };
        let what = What::Tenant { name, request };
        Some(Self::new(what, caller, replies(reply)))
    }

    pub(super) fn new(
        what: What,
        caller: Caller<'a, T, N>,
        reply: Reply<Caller<'a, T, N>>,
    ) -> Self {
        Self {
            what,
            caller,
            reply,
        }
    }

    /// Gives the caller the outcome of its command.
    fn answer(self, outcome: Outcome) {
        (self.reply)(self.caller, Some(outcome));
    }

    /// The caller asks again.
    pub(super) fn not_ready(self) {
        (self.reply)(self.caller, None);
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

/// How a write of the controller ended.
pub(super) enum Wrote {
    /// Another writer has the journal, or the controller did not write.
    Nothing,
    /// The write has no answer: the rules of the reign settle it.
    Unknown,
    /// The state took the record.
    Record(Outcome),
}

/// Creates with random ids until one is free.
pub(super) fn draw<T>(mut create: impl FnMut() -> Result<T, Refusal>) -> Result<T, Refusal> {
    let mut created = create();
    for _ in 1..DRAWS {
        if !matches!(created, Err(Refusal::UsedId)) {
            break;
        }
        created = create();
    }
    created
}

impl<'a, P: RpcProviders, W: Watch, J: Journal> Reigning<'a, P, W, J> {
    /// Reads the control journal to its end, before a write. `false` when the
    /// controller may not write now.
    pub(super) async fn reads(&mut self) -> Result<bool, MachineError> {
        // The lease can run out while the controller waits.
        if self.step() != Step::Serve {
            return Ok(false);
        }
        let read = self.member.sync().await;
        let view = self.member.view();
        if read.is_ok() && view.and_then(|view| view.leader) != self.member.writer() {
            // Another machine took the journal, and no write told it yet.
            self.rules.ended(Answer::Refused, self.now());
            self.take_back().await?;
            return Ok(false);
        }
        Ok(self.ended(&read).await? == Answer::Done)
    }

    /// Does what `asked` asks, and answers it. The request waits when its
    /// write has no answer.
    pub(super) async fn carry_out(
        &mut self,
        asked: Asked<CallerOf<'a, P, W>>,
    ) -> Result<(), MachineError> {
        if !self.reads().await? {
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
        match self.write(&command).await? {
            Wrote::Nothing => asked.not_ready(),
            Wrote::Unknown => self.asked = Some(asked),
            // The answer can be lost on its way.
            Wrote::Record(outcome) => {
                if !buggify_named!("parosd: the answer of the cell controller is lost", 0.4) {
                    asked.answer(outcome);
                }
            }
        }
        Ok(())
    }

    /// Writes `command`, which [`Reigning::book`] declared when it books a journal.
    pub(super) async fn write(&mut self, command: &Command) -> Result<Wrote, MachineError> {
        // Time passed since the last step.
        if self.step() != Step::Serve {
            self.declared = None;
            return Ok(Wrote::Nothing);
        }
        if let Some(declared) = &mut self.declared {
            declared.sent = true;
        }
        let written = self.member.propose(command).await;
        hint!(
            "parosd: the cell controller wrote a record and did not answer",
            0.5
        )
        .await;
        Ok(match self.ended(&written).await? {
            Answer::Refused => Wrote::Nothing,
            Answer::Unknown => Wrote::Unknown,
            Answer::Done => {
                let outcome = written.map(|applied| applied.outcome);
                let outcome = outcome.expect("the write is done");
                if let Some(mut declared) = self.declared.take() {
                    declared.sent = outcome.is_ok();
                }
                Wrote::Record(outcome)
            }
        })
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
                let created = draw(|| {
                    let ids = (TenantId(random.random()), JournalId(random.random()));
                    cell.create_tenant(name, *request, ids)
                });
                Ok(match created {
                    Ok(Creation::Done(known)) => Next::Answer(Ok(Done::CreatedTenant(known))),
                    Ok(Creation::Write(command)) => Next::Write(Box::new(command)),
                    Err(refusal) => Next::Answer(Err(refusal)),
                })
            }
            What::Namespace {
                path,
                request,
                position,
            } => {
                let Some(cell) = answer::current(self.cell(), *position) else {
                    return Ok(Next::NotReady);
                };
                let created =
                    draw(|| cell.create_namespace(path, *request, JournalId(random.random())));
                Ok(match created {
                    Ok(Creation::Done(known)) => Next::Answer(Ok(Done::CreatedNamespace(known))),
                    Ok(Creation::Write(command)) => Next::Write(Box::new(command)),
                    Err(refusal) => Next::Answer(Err(refusal)),
                })
            }
            What::Machine { machine, socket } => Ok(self.registration(*machine, *socket).await),
            What::Journal {
                namespace,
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
                        cell.create(namespace, name, *request, id, answers)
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
                let view = self.checks.view().filter(View::ready);
                let Some(view) = view else {
                    return Ok(Next::NotReady);
                };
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
    pub(super) async fn book(
        &mut self,
        command: Command,
        view: &View,
    ) -> Result<Next, MachineError> {
        let (Some(cell), Command::Create { booking, .. }) = (self.cell(), &command) else {
            return Err(MachineError::Broken(format!("no booking: {command:?}")));
        };
        let journal = booking.journal;
        let machines = cell.machines().iter();
        let with_id: BTreeSet<String> = machines
            .filter(|(id, _)| view.answers(**id))
            .map(|(_, one)| one.socket.to_string())
            .collect();
        forming::book(cell, &cell.describe(booking).config(), |host| {
            with_id.contains(host)
        });
        let machines = booking.tasks().map(|(_, machine)| machine);
        let machines = machines.filter(|machine| view.answers(*machine));
        let machines = machines
            .map(|machine| (machine, cell.machines()[&machine].socket))
            .collect();
        self.declared = Some(Declared {
            journal,
            sent: false,
        });
        hint!("parosd: the cell controller declared a journal and did not write it").await;
        let now = ask(self.on, machines).await;
        let is_there = |(id, report): (&MachineId, &Option<Report>)| {
            report.as_ref().is_some_and(|report| report.machine == *id)
        };
        if !now.iter().all(is_there) {
            self.declared = None;
            return Ok(Next::NotReady);
        }
        Ok(Next::Write(Box::new(command)))
    }
}
