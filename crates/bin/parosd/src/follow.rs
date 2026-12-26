//! The reader of the control journal in a machine.
//!
//! It reads the journal again and again, and gives the state of the cell to
//! the machine after each whole read that found something new. The first
//! whole read always gives one: before it, the machine does not know the
//! state of the cell and says "not ready".
//!
//! It also answers the requests that an old state cannot answer. Each one
//! waits for a read that begins after it: at once, or when the read that runs
//! now ends. When a read takes longer than `Settings::slow_read`, they get
//! "not ready", so the client asks another machine before its own call ends.

use std::io;
use std::pin::pin;

use futures::channel::mpsc::{UnboundedReceiver, UnboundedSender};
use futures::future::{self, Either, FusedFuture, FutureExt};
use futures::stream::StreamExt;
use moonpool_core::LocalTimeProvider;
use moonpool_rpc::RpcProviders;
use paros_control::cell::{Cell, Description};
use paros_protocol::CatalogRequest;
use paros_replicated_state_machine::{Member, Tunables, WriterMode};

use crate::answer;
use crate::controller::Machinery;
use crate::journal;
use crate::machine::MachineError;
use crate::watch::{CellJournal, Watch};

/// Follows the control journal of `cell`, a cell that read nothing yet, from
/// `control`, the newest description that this machine has. It ends only when
/// the network stopped.
///
/// A read that fails gives no state. The next one goes on from the records
/// that the earlier ones took. A request of `asked` that waits for a slow or
/// failed read is answered "not ready". The slow read itself goes on.
pub(crate) async fn follow<P: RpcProviders, W: Watch>(
    on: &Machinery<'_, P, W>,
    cell: Cell,
    control: Description,
    cells: UnboundedSender<Cell>,
    mut asked: UnboundedReceiver<CatalogRequest>,
) -> MachineError {
    let (providers, settings) = (on.providers, on.settings);
    let opened = journal::open(on, CellJournal::Control, &control, "reader");
    let (handle, receiver) = match opened {
        Ok(opened) => opened,
        Err(error) => return MachineError::Failed(error),
    };
    let id = cell.id();
    let mut member = Member::new(handle, WriterMode::Single, cell, Tunables::DEFAULT);
    let reads = async {
        let mut given = None;
        let mut waiting = Vec::new();
        loop {
            while let Some(Some(request)) = asked.next().now_or_never() {
                waiting.push(request);
            }
            // The requests that came after the read began.
            let mut later = Vec::new();
            let read = {
                let mut reading = pin!(member.sync().fuse());
                let mut slow = pin!(providers.time().sleep(settings.slow_read).fuse());
                loop {
                    futures::select_biased! {
                        read = reading => break read.is_ok(),
                        request = asked.next() => later.extend(request),
                        slept = slow => if slept.is_err() {
                            return io::Error::other("the clock stopped");
                        },
                    }
                    if slow.is_terminated() {
                        refuse(&mut waiting);
                        refuse(&mut later);
                    }
                }
            };
            let cell = member.state().filter(|_| read);
            if given != Some(member.position())
                && let Some(cell) = cell
            {
                given = Some(member.position());
                tracing::debug!(
                    "read the control journal up to position {}",
                    cell.position().0
                );
                // The machine reads the states as long as it runs.
                let _ = cells.unbounded_send(cell.clone());
            }
            for request in waiting.drain(..) {
                // The machine can have a newer map since the request came.
                let newest = on.maps.newest();
                let request = answer::catalog_of(Some(id), newest.as_deref(), request);
                let Some(request) = request else { continue };
                answer::catalog(cell, None, request);
            }
            if !read {
                refuse(&mut later);
            }
            if !later.is_empty() {
                waiting = later;
                continue;
            }
            let slept = pin!(providers.time().sleep(settings.follow));
            match future::select(asked.next(), slept).await {
                // The machine asks as long as it runs.
                Either::Left((request, _)) => waiting.extend(request),
                Either::Right((Ok(()), _)) => {}
                Either::Right((Err(_), _)) => return io::Error::other("the clock stopped"),
            }
        }
    };
    match future::select(pin!(reads), pin!(receiver.run())).await {
        Either::Left((error, _)) | Either::Right((error, _)) => MachineError::Failed(error),
    }
}

/// Answers "not ready" to each of `requests`.
fn refuse(requests: &mut Vec<CatalogRequest>) {
    for request in requests.drain(..) {
        answer::catalog(None, None, request);
    }
}
