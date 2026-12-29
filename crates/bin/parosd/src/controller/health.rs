//! The health check: which machines answer the controller.
//!
//! While a controller reigns, it asks every machine in service for its report,
//! in rounds. The rounds run beside the reign, and only change the [`View`] in
//! memory. A new reign starts with a new view, which knows nothing.
//!
//! The view is for three things: a new journal goes to machines that answer, the
//! helpers and the controllers of a journal leave a machine that does not
//! (`controller/replace.rs`), and a person sees the cell.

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
    /// How many rounds ended.
    rounds: u64,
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
                    rounds: 0,
                    in_service,
                });
            }
        }
    }

    /// The view now. `None` before the controller read the cell.
    pub(super) fn view(&self) -> Option<View> {
        self.look(View::clone)
    }

    /// What `at` gives for the view now. `None` before the controller read the
    /// cell.
    pub(super) fn look<T>(&self, at: impl FnOnce(&View) -> T) -> Option<T> {
        self.lock().as_ref().map(|seen| at(&seen.view))
    }

    /// How many rounds ended. The view changes with a round, or with the cell.
    pub(super) fn rounds(&self) -> u64 {
        self.lock().as_ref().map_or(0, |seen| seen.rounds)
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
                        seen.rounds += 1;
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

/// Asks the machine at `socket` for its report, one time.
pub(super) async fn report<P: RpcProviders, W>(
    on: &Machinery<'_, P, W>,
    socket: SocketAddr,
) -> Option<Report> {
    let asked = on.calls.report(socket);
    let answer = on.providers.time().timeout(on.settings.health, asked).await;
    answer.ok().flatten()
}

/// Asks each of `machines` for its report, all at the same time, one time.
pub(super) async fn ask<P: RpcProviders, W>(
    on: &Machinery<'_, P, W>,
    machines: BTreeMap<MachineId, SocketAddr>,
) -> BTreeMap<MachineId, Option<Report>> {
    let asked = machines
        .into_iter()
        .map(async |(id, socket)| (id, report(on, socket).await));
    future::join_all(asked).await.into_iter().collect()
}
