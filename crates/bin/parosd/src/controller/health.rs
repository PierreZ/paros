//! The health check: which machines answer the controller.
//!
//! While a controller reigns, it asks every machine in service for its report,
//! in rounds. The rounds run beside the reign, and only change the [`View`] in
//! memory. A new reign starts with a new view, which knows nothing.
//!
//! The view is for two things: a new journal goes to machines that answer, and
//! a person sees the cell. Nothing heals because of it.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use futures::future;
use moonpool_core::LocalTimeProvider;
use moonpool_rpc::RpcProviders;
use paros_control::cell::{Cell, MachineId, Report, View};
use paros_protocol::HealthReply;

use super::{Machinery, gone};
use crate::machine::MachineError;
use crate::watch::Watch;
use crate::{answer, metrics};

/// The view of one reign.
#[derive(Default)]
pub(super) struct Checks {
    seen: Mutex<Option<Seen>>,
}

/// What the rounds found, and whom the next one asks.
struct Seen {
    view: View,
    in_service: BTreeMap<MachineId, SocketAddr>,
}

impl Checks {
    fn lock(&self) -> MutexGuard<'_, Option<Seen>> {
        self.seen.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The machines of `cell` are the ones to ask from now on. A machine is
    /// silent after `silent_after` misses.
    pub(super) fn follow(&self, cell: &Cell, silent_after: u32) {
        let machines = cell.machines().iter();
        let in_service = machines
            .filter(|(_, machine)| machine.in_service)
            .map(|(id, machine)| (*id, machine.socket))
            .collect();
        let mut seen = self.lock();
        match &mut *seen {
            Some(seen) => {
                seen.view.follow(cell);
                seen.in_service = in_service;
            }
            None => {
                *seen = Some(Seen {
                    view: View::new(cell, silent_after),
                    in_service,
                });
            }
        }
    }

    /// The view now. `None` before the controller read the cell.
    pub(super) fn view(&self) -> Option<View> {
        self.lock().as_ref().map(|seen| seen.view.clone())
    }

    /// The answer to `health`.
    pub(super) fn reply(&self) -> HealthReply {
        let seen = self.lock();
        answer::health(seen.as_ref().map(|seen| (&seen.view, &seen.in_service)))
    }

    /// Asks the machines, round after round, until the clock stops.
    pub(super) async fn run<P: RpcProviders, W: Watch>(
        &self,
        on: &Machinery<'_, P, W>,
    ) -> MachineError {
        let time = on.providers.time();
        let counts = metrics::Seen(on.watch.metrics());
        loop {
            let began = time.timer();
            let in_service = self.lock().as_ref().map(|seen| seen.in_service.clone());
            // Before the reign read the cell, there is nobody to ask.
            let pace = match in_service {
                Some(machines) => {
                    let round = ask(on, machines).await;
                    if let Some(seen) = &mut *self.lock() {
                        seen.view.round(round);
                        on.watch.round(&seen.view);
                        counts.round(&seen.view);
                    }
                    on.settings.health
                }
                None => on.settings.election.poll,
            };
            let left = pace.saturating_sub(time.timer().saturating_sub(began));
            // A round that took the whole time still gives way to the others.
            if time
                .sleep(left.max(Duration::from_millis(1)))
                .await
                .is_err()
            {
                return gone();
            }
        }
    }
}

/// Asks each of `machines` for its report, all at the same time, one time.
pub(super) async fn ask<P: RpcProviders, W>(
    on: &Machinery<'_, P, W>,
    machines: BTreeMap<MachineId, SocketAddr>,
) -> BTreeMap<MachineId, Option<Report>> {
    let asked = machines
        .into_iter()
        .map(async |(id, socket)| (id, on.calls.report(socket, on.settings.health).await));
    future::join_all(asked).await.into_iter().collect()
}
