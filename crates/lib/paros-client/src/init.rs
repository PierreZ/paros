//! `cell init`: forms a cell from machines that belong to no cell.
//!
//! It gives one plan to each machine, in rounds. A round does this, one
//! machine after the other, in the order of the addresses:
//!
//! 1. Ask each machine who it is. Every one must answer.
//! 2. Pick the plan. One that a machine holds already goes on. When no
//!    machine holds one, draw one for the ids of the answers, and start a
//!    round again: a plan goes out only when a whole round after its draw
//!    found the same ids.
//! 3. Give the plan to each machine that it names, with the ticket of the
//!    answer.
//!
//! **One plan.** Two runs can overlap, and a run can die while its calls
//! are on their way. No two machines then keep different plans, because the
//! first machine of the order settles which plan goes out:
//!
//! - A new answer to "who are you" ends the ticket of the one before. So
//!   when the first machine takes a plan, no other run asked it since this
//!   run did, and this run asked the other machines after that.
//! - Every other machine gets a plan only once the first one holds it. A
//!   later run finds the plan at the first machine.
//! - When the first machine lost its disk since, the later run asks every
//!   machine. Either one holds the plan, or the answers ended each ticket
//!   under which the plan could still come.
//!
//! So each run must name the same machines. A run that finds a plan for
//! other machines is refused.

use std::collections::BTreeSet;
use std::fmt;
use std::net::SocketAddr;

use moonpool_core::RandomProvider;
use moonpool_rpc::RpcProviders;
use paros_consensus::journal::JournalId;
use paros_control::cell::plan::PlanError;
use paros_control::cell::{CellIds, MachineId, Plan, TenantId, WriteLimits};
use paros_protocol::{FormRequest, IdentifyRequest, Status};

use crate::calls::Calls;
use crate::forming;

/// What `cell init` found at a machine of the plan.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Formed {
    /// The machine holds the plan, formatted its stores and runs its tasks.
    Ready,
    /// The machine lost its disk after the plan named it. It is a new
    /// machine, which the plan does not name.
    LostItsDisk,
}

/// Why a cell is not formed. A run that stopped can have given the plan to
/// some machines: the next run goes on with it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InitError {
    /// The machine did not answer in time.
    NoAnswer(SocketAddr),
    /// Two machines belong to two cells.
    TwoCells(SocketAddr, SocketAddr),
    /// A machine belongs to a cell that has other first machines.
    OtherMachines(SocketAddr),
    /// The machines give no plan.
    Plan(PlanError),
    /// The machine refused the plan: it runs with other write limits.
    Refused(SocketAddr),
    /// Too many first machines lost their disks after they took the plan: a
    /// journal of the cell lost more of its first nodes, or of its first
    /// matchmakers, than its quorum system tolerates. It works only if it moved to its spares before that,
    /// and this run cannot tell.
    LostQuorum,
    /// The machines changed in each round, or another run is active.
    Busy,
    /// An answer has no meaning: the two sides have different versions.
    Version,
}

impl fmt::Display for InitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoAnswer(machine) => write!(f, "{machine} did not answer in time"),
            Self::TwoCells(a, b) => write!(f, "{a} and {b} belong to two cells"),
            Self::OtherMachines(machine) => {
                write!(f, "{machine} belongs to a cell of other machines")
            }
            Self::Plan(error) => error.fmt(f),
            Self::Refused(machine) => write!(f, "{machine} runs with other write limits"),
            Self::LostQuorum => f.write_str(
                "too many first machines of a journal lost their disks: the cell works only if the \
                 journal moved to other machines before",
            ),
            Self::Busy => f.write_str("the machines changed meanwhile, try again"),
            Self::Version => f.write_str("this program and the cell have different versions"),
        }
    }
}

impl std::error::Error for InitError {}

/// What a machine answered in a round.
struct Known {
    socket: SocketAddr,
    machine: MachineId,
    ticket: u64,
    plan: Option<Plan>,
}

/// Forms the cell of the machines of `calls`, or finishes a run that
/// stopped in the middle. Answers each machine with what it found there, in
/// the order of the addresses.
///
/// # Errors
///
/// [`InitError`]
pub(crate) async fn init<P: RpcProviders>(
    calls: &Calls<P>,
    limits: WriteLimits,
) -> Result<Vec<(SocketAddr, Formed)>, InitError> {
    let mut drawn: Option<Plan> = None;
    let end = calls.end();
    loop {
        let known = identify(calls).await?;
        let plan = if let Some(held) = held(&known)? {
            held
        } else {
            let first = || known.iter().map(|one| (one.machine, one.socket));
            let fits = |plan: &Plan| {
                plan.machines()
                    .iter()
                    .map(|(id, at)| (*id, *at))
                    .eq(sorted(first()))
            };
            match &drawn {
                Some(plan) if fits(plan) => {
                    forming::give(plan);
                    plan.clone()
                }
                _ => {
                    if let Some(old) = &drawn {
                        forming::drop_draft(old);
                    }
                    let plan = draw(calls, first(), limits)?;
                    // The round that comes finds each machine that lost its
                    // id before this.
                    forming::draw(&plan);
                    drawn = Some(plan);
                    continue;
                }
            }
        };
        if let Some(formed) = give(calls, &known, &plan).await? {
            forming::formed();
            let kept: BTreeSet<SocketAddr> = formed
                .iter()
                .filter(|(_, state)| *state == Formed::Ready)
                .map(|(socket, _)| *socket)
                .collect();
            let keeps = |id| kept.contains(&plan.machines()[&id]);
            if !plan.keeps_quorums(keeps) {
                return Err(InitError::LostQuorum);
            }
            return Ok(formed);
        }
        // Another run asked the machines, or one of them started again.
        if !calls.pause(end).await {
            return Err(InitError::Busy);
        }
    }
}

/// `machines` in the order of the ids, as a plan keeps them.
fn sorted(
    machines: impl Iterator<Item = (MachineId, SocketAddr)>,
) -> impl Iterator<Item = (MachineId, SocketAddr)> {
    machines
        .collect::<std::collections::BTreeMap<_, _>>()
        .into_iter()
}

/// Asks each machine who it is, in the order of the addresses.
async fn identify<P: RpcProviders>(calls: &Calls<P>) -> Result<Vec<Known>, InitError> {
    let machines: BTreeSet<SocketAddr> = calls.machines().iter().copied().collect();
    let mut known = Vec::new();
    for socket in machines {
        let asked = calls.formation(socket, |at| at.identify(), &IdentifyRequest {});
        let reply = asked.await.ok_or(InitError::NoAnswer(socket))?;
        let plan = match reply.plan {
            Some(bytes) => Some(Plan::from_bytes(&bytes).ok_or(InitError::Version)?),
            None => None,
        };
        known.push(Known {
            socket,
            machine: MachineId(reply.machine),
            ticket: reply.ticket,
            plan,
        });
    }
    Ok(known)
}

/// The plan that the machines hold already, if one does.
fn held(known: &[Known]) -> Result<Option<Plan>, InitError> {
    let mut held: Option<(SocketAddr, &Plan)> = None;
    for one in known {
        match (held, &one.plan) {
            (Some((first, plan)), Some(other)) if plan != other => {
                return Err(InitError::TwoCells(first, one.socket));
            }
            (None, Some(plan)) => held = Some((one.socket, plan)),
            _ => {}
        }
    }
    let Some((at, plan)) = held else {
        return Ok(None);
    };
    let named: BTreeSet<&SocketAddr> = plan.machines().values().collect();
    if !named.into_iter().eq(known.iter().map(|one| &one.socket)) {
        return Err(InitError::OtherMachines(at));
    }
    Ok(Some(plan.clone()))
}

/// Draws the plan of a new cell.
fn draw<P: RpcProviders>(
    calls: &Calls<P>,
    machines: impl Iterator<Item = (MachineId, SocketAddr)>,
    limits: WriteLimits,
) -> Result<Plan, InitError> {
    let random = calls.providers().random();
    let ids = CellIds {
        tenant: TenantId(random.random()),
        control: JournalId(random.random()),
        election: JournalId(random.random()),
    };
    Plan::new(ids, machines, limits).map_err(InitError::Plan)
}

/// Gives `plan` to each machine that it names. `None` when a machine did not
/// take it now, so a new round must look again.
async fn give<P: RpcProviders>(
    calls: &Calls<P>,
    known: &[Known],
    plan: &Plan,
) -> Result<Option<Vec<(SocketAddr, Formed)>>, InitError> {
    let mut formed = Vec::new();
    for one in known {
        if !plan.machines().contains_key(&one.machine) {
            formed.push((one.socket, Formed::LostItsDisk));
            continue;
        }
        let request = FormRequest {
            ticket: one.ticket,
            plan: plan.to_bytes(),
        };
        let asked = calls.formation(one.socket, |at| at.form(), &request).await;
        let reply = asked.ok_or(InitError::NoAnswer(one.socket))?;
        match Status::try_from(reply.status) {
            Ok(Status::Done) => formed.push((one.socket, Formed::Ready)),
            // It holds another plan since the round asked it, or the
            // ticket ended.
            Ok(Status::OtherCell | Status::NotReady) => return Ok(None),
            Ok(Status::BadRequest) => return Err(InitError::Refused(one.socket)),
            _ => return Err(InitError::Version),
        }
    }
    Ok(Some(formed))
}
