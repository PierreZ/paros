//! The registration of a machine: the call `register`.
//!
//! A machine that lost its disk comes back with a new id, and registers it.
//! The new id then replaces the old one of the same address. The first call of
//! an id can land late, after its machine lost the disk again. So before the
//! controller writes, it asks the address for its id. It writes only when the
//! process there has the id of the request.
//!
//! The machine can lose its disk between that question and the record. The
//! record names the machine that it replaces, so the state refuses it when a
//! newer one registered first. When it lands first, the newer one replaces it.

use std::net::SocketAddr;

use moonpool_rpc::{IncomingRequest, RpcMethod, RpcProviders};
use paros_control::cell::{Done, MachineId};
use paros_protocol::{RegisterReply, RegisterRequest, Status};
use paros_replicated_state_machine::journal::Journal;

use super::Reigning;
use super::create::{Asked, Next, What};
use crate::watch::Watch;
use crate::{answer, events};

impl Asked {
    /// The request to register a machine. A bad one gets its answer here.
    pub(super) fn machine<M>(asked: IncomingRequest<M>) -> Option<Self>
    where
        M: RpcMethod<Request = RegisterRequest, Reply = RegisterReply>,
    {
        let IncomingRequest { request, reply } = asked;
        // A caller that left does not read its answer.
        let Some((machine, socket)) = answer::registration(&request) else {
            let _ = reply.send(&RegisterReply {
                status: Status::BadRequest.into(),
            });
            return None;
        };
        let what = What::Machine { machine, socket };
        let reply = move |outcome: Option<_>| {
            if matches!(outcome, Some(Ok(Done::Registered))) {
                events::took(socket);
            }
            let _ = reply.send(&outcome.map_or_default(answer::registered));
        };
        Some(Self::new(what, Box::new(reply)))
    }
}

impl<P: RpcProviders, W: Watch, J: Journal> Reigning<'_, P, W, J> {
    /// What to do about the call of `machine` at `socket`.
    pub(super) async fn registration(&self, machine: MachineId, socket: SocketAddr) -> Next {
        let Some(cell) = self.cell() else {
            return Next::NotReady;
        };
        let command = match cell.join(machine, socket) {
            Ok(Some(command)) => command,
            Ok(None) => return Next::Answer(Ok(Done::Registered)),
            Err(refusal) => return Next::Answer(Err(refusal)),
        };
        let within = self.on.settings.health;
        match self.on.calls.report(socket, within).await {
            Some(there) if there.machine == machine => Next::Write(Box::new(command)),
            Some(_) => {
                self.on.watch.late(machine);
                Next::NotReady
            }
            None => Next::NotReady,
        }
    }
}
