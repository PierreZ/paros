//! What a machine says of itself, also while it waits for its disk.
//!
//! The loop of the machine (`src/machine.rs`) owns the manifest and waits for the disk.
//! `WhereIs` and `Report` get their answers beside it, from what the loop showed
//! last: a machine with a slow disk is not silent, and its callers do not wait for that
//! disk. Every other request goes to the loop. The limits of the network bound how many wait
//! for it. A task that is not on the disk yet is not in the report.

use std::collections::BTreeMap;
use std::io;
use std::sync::{Mutex, MutexGuard, PoisonError};

use futures::channel::mpsc::{UnboundedReceiver, UnboundedSender};
use futures::{FutureExt, StreamExt};
use moonpool_core::LocalTimeProvider;
use moonpool_health::Health;
use moonpool_rpc::{
    AccessClass, IncomingRequest, RequestStream, RpcError, RpcHandle, RpcProviders,
};
use paros_client::election::Leader;
use paros_consensus::journal::Seq;
use paros_control::cell::health::TaskHealth;
use paros_control::cell::{CellId, MachineId, Task};
use paros_protocol::{
    CatalogRequest, CatalogServer, CellControllerRef, FormationRef, FormationServer, ReportReply,
    Status, WHERE_IS, WhereIs,
};
use prost::Message;

use crate::answer;
use crate::controller::{CallerOf, Machinery};
use crate::copied::Copied;
use crate::decisions::Decisions;
use crate::load::Window;
use crate::machine::MachineError;
use crate::watch::Watch;

/// The state of the loop of the machine, when it last waited for something to do.
#[derive(Clone, Debug, Default)]
pub(crate) struct State {
    /// The cell of the machine, once it has a plan.
    pub(crate) cell: Option<CellId>,
    /// The next position of the control journal that it reads.
    pub(crate) position: Option<Seq>,
    /// The tasks that run, and the lost nodes that it answers for.
    pub(crate) tasks: BTreeMap<Task, TaskHealth>,
}

/// The last [`State`] that the loop showed.
#[derive(Default)]
pub(crate) struct Shown(Mutex<State>);

impl Shown {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The state is `state` now.
    pub(crate) fn show(&self, state: State) {
        *self.lock() = state;
    }
}

/// What the report of the machine `machine` comes from.
pub(crate) struct Sources<'a> {
    pub(crate) machine: MachineId,
    pub(crate) shown: &'a Shown,
    /// The controllers of the journals fill it.
    pub(crate) decisions: &'a Decisions,
    /// The replicas fill it.
    pub(crate) copied: &'a Copied,
    /// The reader of the counters of the host fills it.
    pub(crate) load: &'a Window,
    /// The top of the health of the machine.
    pub(crate) health: &'a Health,
}

/// The calls that come to the machine.
pub(crate) struct Doors {
    asked: RequestStream<WhereIs>,
    catalog: CatalogServer,
    formation: FormationRef,
    /// Each change of the leader that the candidate learns.
    leaders: UnboundedReceiver<Option<Leader>>,
}

impl Doors {
    /// The machine takes calls on `rpc` from now on. The server of the formation is for
    /// the loop.
    pub(crate) fn open<P: RpcProviders>(
        rpc: &RpcHandle<P>,
        leaders: UnboundedReceiver<Option<Leader>>,
    ) -> Result<(Self, FormationServer), RpcError> {
        let public = AccessClass::Public;
        let (_, asked) = rpc.register_well_known::<WhereIs>(WHERE_IS, public)?;
        let formation = FormationServer::register(rpc, public)?;
        let doors = Self {
            asked,
            catalog: CatalogServer::register(rpc, public)?,
            formation: formation.interface_ref(),
            leaders,
        };
        Ok((doors, formation))
    }
}

/// Answers `WhereIs` and `Report` until the network stops, and gives each other request
/// of the catalog to `others`.
pub(crate) async fn run<'a, P: RpcProviders, W: Watch>(
    on: &Machinery<'a, P, W>,
    from: &Sources<'_>,
    doors: Doors,
    others: UnboundedSender<(CallerOf<'a, P, W>, CatalogRequest)>,
) -> MachineError {
    let gone = || MachineError::Failed(io::Error::other("the network stopped"));
    let Doors {
        mut asked,
        mut catalog,
        formation,
        mut leaders,
    } = doors;
    let catalog_ref = catalog.interface_ref();
    let mut controller = None;
    // The machine keeps its id as long as this runs.
    let started = on.providers.time().now();
    loop {
        futures::select_biased! {
            request = asked.recv().fuse() => {
                let Some(request) = request else {
                    return gone();
                };
                let cell = from.shown.lock().cell;
                let here = answer::where_is(&catalog_ref, &formation, controller.as_ref(), cell);
                on.caller_of(&request).gets(request.reply, &here);
            }
            request = catalog.next().fuse() => {
                let Some(request) = request else {
                    return gone();
                };
                let caller = on.caller_of(&request);
                match request {
                    CatalogRequest::Report(IncomingRequest { request, reply, .. }) => {
                        let state = from.shown.lock().clone();
                        let now = on.providers.time().now();
                        let (runs, decided) = (now.saturating_sub(started), from.decisions.at(now));
                        let (copied, load) = (from.copied.now(), from.load.load());
                        let report = if answer::is_for(state.cell, &request) {
                            answer::report(
                                from.machine,
                                runs,
                                state.position,
                                answer::Tasks {
                                    health: &state.tasks,
                                    decided: &decided,
                                    copied: &copied,
                                },
                                &load,
                                &from.health.report(),
                            )
                        } else {
                            ReportReply {
                                status: Status::OtherCell.into(),
                                ..ReportReply::default()
                            }
                        };
                        caller.gets(reply, &report);
                    }
                    // The loop runs as long as the machine.
                    request => drop(others.unbounded_send((caller, request))),
                }
            }
            leader = leaders.select_next_some() => {
                controller = leader.and_then(|leader| CellControllerRef::decode(leader.data.as_slice()).ok());
            }
        }
    }
}
