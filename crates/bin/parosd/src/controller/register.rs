//! The registration of a machine: the call `register`.
//!
//! A machine that lost its disk comes back with a new id, and registers it.
//! The new id then replaces the old one of the same address. The first call of
//! an id can land late, after its machine lost the disk again. So before the
//! controller writes, it asks the address for its id. It writes only when the
//! process there has the id of the request. It asks beside the reign ([`visits`]), so a
//! machine that it cannot reach holds up nobody.
//!
//! The machine can lose its disk between that question and the record. The
//! record names the machine that it replaces, so the state refuses it when a
//! newer one registered first. When it lands first, the newer one replaces it.

use std::convert::Infallible;
use std::net::SocketAddr;

use futures::channel::mpsc::{UnboundedReceiver, UnboundedSender};
use futures::future::pending;
use futures::stream::{FuturesUnordered, StreamExt};
use moonpool_core::LocalTimeProvider;
use moonpool_rpc::{IncomingRequest, RpcMethod, RpcProviders};
use paros_control::cell::{Done, MachineId};
use paros_metrics::Metrics;
use paros_protocol::{RegisterReply, RegisterRequest, Status};
use paros_replicated_state_machine::journal::Journal;

use super::create::{Asked, Next, What};
use super::{CallerOf, Machinery, Reigning};
use crate::metrics::Caller;
use crate::watch::Watch;
use crate::{answer, events};

impl<'a, T: LocalTimeProvider, N: Metrics> Asked<Caller<'a, T, N>> {
    /// The request to register a machine. A bad one gets its answer here.
    pub(super) fn machine<M>(caller: Caller<'a, T, N>, asked: IncomingRequest<M>) -> Option<Self>
    where
        M: RpcMethod<Request = RegisterRequest, Reply = RegisterReply>,
    {
        let IncomingRequest { request, reply } = asked;
        let Some((machine, socket)) = answer::registration(&request) else {
            let status = Status::BadRequest.into();
            caller.gets(reply, &RegisterReply { status });
            return None;
        };
        let what = What::Machine {
            machine,
            socket,
            there: None,
        };
        let reply = move |caller: Caller<'a, T, N>, outcome: Option<_>| {
            if matches!(outcome, Some(Ok(Done::Registered))) {
                events::took(socket);
            }
            caller.gets(reply, &outcome.map_or_default(answer::registered));
        };
        Some(Self::new(what, caller, Box::new(reply)))
    }
}

/// Asks the address of each registration of `asking` which machine is there, and gives
/// the registration to `visited` with the answer. It never ends.
pub(super) async fn visits<'a, P: RpcProviders, W: Watch>(
    on: &Machinery<'a, P, W>,
    asking: &mut UnboundedReceiver<Asked<CallerOf<'a, P, W>>>,
    visited: &UnboundedSender<Asked<CallerOf<'a, P, W>>>,
) -> Infallible {
    let mut open = FuturesUnordered::new();
    loop {
        futures::select_biased! {
            mut asked = asking.select_next_some() => open.push(async move {
                if let What::Machine { socket, there, .. } = &mut asked.what {
                    *there = on.calls.report(*socket).await.map(|report| report.machine);
                }
                asked
            }),
            // The reign ends before this.
            asked = open.select_next_some() => drop(visited.unbounded_send(asked)),
            complete => pending::<()>().await,
        }
    }
}

impl<P: RpcProviders, W: Watch, J: Journal> Reigning<'_, P, W, J> {
    /// What to do about the call of `machine` at `socket`, where the machine `there`
    /// answered.
    pub(super) fn registration(
        &self,
        machine: MachineId,
        socket: SocketAddr,
        there: Option<MachineId>,
    ) -> Next {
        let Some(cell) = self.cell() else {
            return Next::NotReady;
        };
        let command = match cell.join(machine, socket) {
            Ok(Some(command)) => command,
            Ok(None) => return Next::Answer(Ok(Done::Registered)),
            Err(refusal) => return Next::Answer(Err(refusal)),
        };
        match there {
            Some(there) if there == machine => Next::Write(Box::new(command)),
            Some(_) => {
                self.on.watch.late(machine);
                Next::NotReady
            }
            None => Next::NotReady,
        }
    }
}
