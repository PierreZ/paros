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
//! **The ids.** The plan holds the random ids of the cell and of its universe, so
//! a run that goes on with a plan gives the same ones. A new machine that waits
//! for one cell takes no plan of another one: the run then gives the plan to no
//! machine.
//!
//! So each run must name the same machines. A run that finds a plan for
//! other machines is refused.

use std::collections::BTreeSet;
use std::fmt;
use std::net::SocketAddr;
use std::pin::pin;
use std::time::Duration;

use futures::future::{Either, join_all, pending, select};
use moonpool_core::{LocalTimeProvider, RandomProvider};
use moonpool_rpc::RpcProviders;
use paros_consensus::journal::{JournalId, Seq};
use paros_control::cell::plan::PlanError;
use paros_control::cell::{
    CellId, CellIds, Description, MachineId, Plan, TenantId, UniverseId, WriteLimits,
};
use paros_journal::handle::CallError;
use paros_protocol::{FormRequest, IdentifyRequest, Status};

use crate::calls::{self, Calls};
use crate::client::Client;
use crate::forming;
use crate::known::known;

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
    /// The machines are in this cell, and the caller named another one.
    OtherCell(CellId),
    /// The machines are new ones, and the caller named a cell. A new cell draws
    /// its id.
    NoSuchCell(CellId),
    /// This machine is a new one that waits for this cell, and the plan is for
    /// another one.
    WaitsFor(SocketAddr, CellId),
    /// The machines give no plan.
    Plan(PlanError),
    /// The machine refused the plan: it runs with other write limits.
    Refused(SocketAddr),
    /// A machine lost its disk after it took the plan, and the journals of the
    /// cell did not show in time that they go on without this disk. It is no
    /// proof that they never will.
    NotHealed,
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
                write!(f, "{machine} belongs to a cell of other nodes")
            }
            Self::OtherCell(cell) => write!(f, "the nodes are in the cell {cell} already"),
            Self::NoSuchCell(cell) => write!(
                f,
                "the nodes are not in the cell {cell}: they are in no cell, and a new cell \
                 draws its own id"
            ),
            Self::WaitsFor(machine, cell) => write!(
                f,
                "{machine} waits for the cell {cell} (`parosd --cell-id'), and takes no other one"
            ),
            Self::Plan(error) => error.fmt(f),
            Self::Refused(machine) => write!(f, "{machine} runs with other write limits"),
            Self::NotHealed => f.write_str(
                "nodes lost their disks, and the cell did not show in time that it healed: try \
                 again, and only if it stays so, empty the nodes and start again",
            ),
            Self::Busy => f.write_str("the nodes changed meanwhile, try again"),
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
    waits_for: Option<CellId>,
}

/// Forms the cell of the machines of `calls`, or finishes a run that
/// stopped in the middle. Answers each machine with what it found there, in
/// the order of the addresses.
///
/// # Errors
///
/// [`InitError`]
pub(crate) async fn init<P: RpcProviders>(
    client: &Client<P>,
    limits: WriteLimits,
) -> Result<Vec<(SocketAddr, Formed)>, InitError> {
    let calls = client.calls();
    let mut drawn: Option<Plan> = None;
    let end = calls.end();
    loop {
        let known = identify(calls).await?;
        let plan = if let Some(held) = held(&known)? {
            if calls.cell().is_some_and(|cell| cell != held.cell()) {
                return Err(InitError::OtherCell(held.cell()));
            }
            held
        } else if let Some(cell) = calls.cell() {
            return Err(InitError::NoSuchCell(cell));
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
        let waits = known.iter().find_map(|one| {
            let cell = one.waits_for.filter(|cell| *cell != plan.cell())?;
            one.plan.is_none().then_some((one.socket, cell))
        });
        if let Some((socket, cell)) = waits {
            return Err(InitError::WaitsFor(socket, cell));
        }
        if let Some(formed) = give(calls, &known, &plan).await? {
            forming::formed(&plan);
            // The plan names the first members only. A journal can have moved to
            // its spares since, so only the journals know what a loss took.
            let lost = |(_, state): &(SocketAddr, Formed)| *state == Formed::LostItsDisk;
            if formed.iter().any(lost) && !healed(client, end).await? {
                return Err(InitError::NotHealed);
            }
            return match calls.keep_to(plan.cell()) {
                Ok(()) => Ok(formed),
                // Another call of the same client learned it meanwhile.
                Err(_) => Err(InitError::OtherCell(plan.cell())),
            };
        }
        // Another run asked the machines, or one of them started again.
        if !calls.pause(end).await {
            return Err(InitError::Busy);
        }
    }
}

/// Whether the two journals of the cell go on without the lost disks, as they
/// show before `end`: they moved to their spares in time.
async fn healed<P: RpcProviders>(
    client: &Client<P>,
    end: Option<Duration>,
) -> Result<bool, InitError> {
    let calls = client.calls();
    let rounds = async {
        loop {
            match known(calls).await {
                Ok(known) => {
                    let journals = known.journals.iter();
                    let go_on = join_all(journals.map(|one| goes_on(client, one))).await;
                    if go_on.iter().all(|goes_on| *goes_on) {
                        return Ok(true);
                    }
                }
                Err(calls::CallError::Version) => return Err(InitError::Version),
                Err(_) => {}
            }
            if !calls.pause(end).await {
                return Ok(false);
            }
        }
    };
    let time = calls.providers().time();
    let over = async {
        let Some(end) = end else {
            return pending().await;
        };
        time.sleep(end.saturating_sub(time.now())).await
    };
    match select(pin!(rounds), pin!(over)).await {
        Either::Left((healed, _)) => healed,
        Either::Right(_) => Ok(false),
    }
}

/// Whether `journal` has what it needs to go on: it answers a read, which needs
/// a quorum of the nodes in force, and it healed ([`Booking::healed`]).
///
/// [`Booking::healed`]: paros_control::cell::Booking::healed
async fn goes_on<P: RpcProviders>(client: &Client<P>, journal: &Description) -> bool {
    let Ok((handle, receiver)) = client.handle(journal.config()) else {
        return false;
    };
    let asked = async {
        let read = handle.read(Seq(0), 1).await;
        if !matches!(read, Ok(_) | Err(CallError::Truncated(_))) {
            return false;
        }
        let Ok(members) = handle.members().await else {
            return false;
        };
        let calls = client.calls();
        let reports = calls.machines().iter().map(|at| calls.report(*at));
        let reports: Vec<_> = join_all(reports).await.into_iter().flatten().collect();
        journal.booking().healed(&members, &reports)
    };
    match select(pin!(asked), pin!(receiver.run())).await {
        Either::Left((goes_on, _)) => goes_on,
        Either::Right(_) => false,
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
            waits_for: reply.waits_for.map(CellId),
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
        universe: UniverseId(random.random()),
        cell: CellId(random.random()),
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
            // It holds another plan since the round asked it, it started again
            // to wait for a cell, or the ticket ended.
            Ok(Status::OtherCell | Status::NotReady) => return Ok(None),
            Ok(Status::BadRequest) => return Err(InitError::Refused(one.socket)),
            _ => return Err(InitError::Version),
        }
    }
    Ok(Some(formed))
}
