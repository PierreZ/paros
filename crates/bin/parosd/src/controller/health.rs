//! The health check: which machines answer the controller.
//!
//! While a controller reigns, it asks every machine in service for its report, again and
//! again. Each machine has its own asks, so a slow one holds up nobody. An ask has no
//! clock: the failure detector of the transport says that a machine is dead. The asks run
//! beside the reign, and only change the [`View`] in memory. A new reign starts with a new
//! view, which knows nothing.
//!
//! The view is for three things: a new journal goes to machines that answer, the
//! helpers and the controllers of a journal leave a machine that does not
//! (`controller/replace.rs`), and a person sees the cell.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::pin::pin;
use std::sync::{Mutex, MutexGuard, PoisonError};

use futures::future::{self, Either};
use futures::stream::{FuturesUnordered, StreamExt};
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

/// What the asks heard, and whom the next ones ask.
struct Seen {
    view: View,
    in_service: BTreeMap<MachineId, SocketAddr>,
}

impl Checks {
    fn lock(&self) -> MutexGuard<'_, Option<Seen>> {
        self.seen.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The machines of `cell` are the ones to ask from now on.
    pub(super) fn follow(&self, cell: &Cell) {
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
                    view: View::new(cell),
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

    /// The answer to `health`.
    pub(super) fn reply(&self) -> HealthReply {
        let seen = self.lock();
        answer::health(seen.as_ref().map(|seen| (&seen.view, &seen.in_service)))
    }

    /// Asks the machines, again and again, until the clock stops. A machine has one
    /// ask at a time, and at most one new one for each [`Settings::health`].
    ///
    /// [`Settings::health`]: crate::machine::Settings::health
    pub(super) async fn run<P: RpcProviders, W: Watch>(
        &self,
        on: &Machinery<'_, P, W>,
    ) -> MachineError {
        let time = on.providers.time();
        let counts = metrics::Seen(on.watch.metrics());
        // Nobody asked since the last run.
        if let Some(seen) = &mut *self.lock() {
            seen.view.resumes(time.now());
        }
        let (mut asks, mut open) = (FuturesUnordered::new(), BTreeSet::new());
        loop {
            // Before the reign read the cell, there is nobody to ask.
            let machines = self.lock().as_ref().map(|seen| seen.in_service.clone());
            let pace = match machines {
                Some(machines) => {
                    let new = machines.into_iter().filter(|machine| open.insert(*machine));
                    asks.extend(new.map(async |(id, socket)| {
                        let heard = on.calls.hears(socket).await;
                        ((id, socket), heard)
                    }));
                    on.settings.health
                }
                None => on.settings.election.poll,
            };
            let mut pause = pin!(time.sleep(pace));
            // An ask gives its answer to the view as soon as it ends.
            loop {
                let ended = future::select(asks.next(), pause.as_mut()).await;
                let (machine, heard) = match ended {
                    Either::Left((Some(ended), _)) => ended,
                    // No ask is open.
                    Either::Left((None, _)) => match pause.as_mut().await {
                        Ok(()) => break,
                        Err(_) => return gone(),
                    },
                    Either::Right((Ok(()), _)) => break,
                    Either::Right((Err(_), _)) => return gone(),
                };
                open.remove(&machine);
                if let Some(seen) = &mut *self.lock() {
                    seen.view.hears(machine.0, heard.clone(), time.now());
                    on.watch.hears(machine.0, &heard, &seen.view);
                    counts.sees(&seen.view);
                }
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
        .map(async |(id, socket)| (id, on.calls.report(socket).await));
    future::join_all(asked).await.into_iter().collect()
}
