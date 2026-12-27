//! How a candidate calls the registers of its election.

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::time::Duration;

use moonpool_rpc::{AccessClass, BootstrapAddress, RpcHandle, RpcProviders, WellKnownRef};
use paros_consensus::journal::JournalId;
use paros_control::cell::CellId;
use paros_protocol::{Beat, BeatReply, BeatRequest, REGISTER, ToCell};

/// The registers of one election ([`super::register`]). Every candidate has the same
/// ones for the life of the election, at the same places, and each is on a machine of
/// its own: two places of one machine would make a majority of one. The journal says
/// which of them are in force ([`State::registers`](super::State::registers)).
#[expect(
    async_fn_in_trait,
    reason = "a candidate runs its calls itself and spawns none"
)]
pub trait Registers: Clone {
    /// How many there are. Floor: one.
    fn count(&self) -> usize;

    /// Sends `request` to the register at the place `register`, below
    /// [`Registers::count`], one time. `None` when no answer came in time.
    async fn beat(&self, register: usize, request: BeatRequest) -> Option<BeatReply>;
}

/// The registers of a cell, one on each machine with a node of the journal of the
/// election, as calls of moonpool-rpc.
#[derive(Clone)]
pub struct RpcRegisters<P: RpcProviders> {
    rpc: RpcHandle<P>,
    cell: CellId,
    election: JournalId,
    machines: Vec<SocketAddr>,
    /// How long a call waits for its answer.
    patience: Duration,
}

impl<P: RpcProviders> RpcRegisters<P> {
    /// The registers of the election on the journal `election` of `cell`, at the
    /// addresses `machines`: the ones of [`Description::team`] of that journal. A call waits for
    /// `patience` at most.
    ///
    /// The nodes of the journal heal on spares at their own addresses, and a new
    /// machine takes the place of a lost one at the same address. So each description of the journal, an
    /// old one too, gives the same registers. A machine that lost its disk has a new
    /// id at its old address, and the address counts once.
    ///
    /// [`Description::team`]: paros_control::cell::Description::team
    #[must_use]
    pub fn new(
        rpc: RpcHandle<P>,
        (cell, election): (CellId, JournalId),
        machines: impl IntoIterator<Item = SocketAddr>,
        patience: Duration,
    ) -> Self {
        let machines: BTreeSet<_> = machines.into_iter().collect();
        let machines = machines.into_iter().collect();
        Self {
            rpc,
            cell,
            election,
            machines,
            patience,
        }
    }
}

impl<P: RpcProviders> Registers for RpcRegisters<P> {
    fn count(&self) -> usize {
        self.machines.len()
    }

    async fn beat(&self, register: usize, mut request: BeatRequest) -> Option<BeatReply> {
        request.election = self.election.0;
        let machine = self.machines[register];
        let known = BootstrapAddress::Resolved(machine);
        let target = WellKnownRef::<Beat>::new(known, REGISTER, AccessClass::Public);
        let calls = target.at(machine).bind(&self.rpc);
        let request = request.to_cell(self.cell.0);
        calls
            .try_get_reply_within(&request, self.patience)
            .await
            .ok()
    }
}
