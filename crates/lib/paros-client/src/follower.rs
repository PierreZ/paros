//! Beside an open journal: where its batchers, unbatchers and proxy leaders are
//! now.
//!
//! When a machine is silent for long, the cell gives its helpers to another one. A
//! handle that knows only the old machines loses time at each call, and stops when
//! every machine that it knows is gone. So the follower asks the cell for a newer
//! description (`OpenRequest::known`). A machine keeps that call until it has one, for
//! about two seconds, so an open journal asks seldom. A machine that is cut from the cell
//! has nothing new for ever, so the follower asks another one each time. Then the handle goes on with the
//! new places, with the calls that wait.

use std::convert::Infallible;

use futures::future::pending;
use moonpool_core::LocalTimeProvider;
use moonpool_rpc::RpcProviders;
use paros_control::cell::Description;
use paros_journal::config::JournalConfig;
use paros_protocol::OpenRequest;

use crate::calls::Calls;

pub(crate) struct Follower<P: RpcProviders> {
    pub(crate) calls: Calls<P>,
    /// The request that opened the journal.
    pub(crate) request: OpenRequest,
    /// The newest description that it knows.
    pub(crate) known: Description,
    /// The configuration of the handle: they share the places.
    pub(crate) config: JournalConfig,
}

impl<P: RpcProviders> Follower<P> {
    pub(crate) async fn run(mut self) -> Infallible {
        let time = self.calls.providers().time().clone();
        let patience = self.calls.patience();
        loop {
            self.request.known = Some(self.known.booking().version());
            let reply = self.calls.catalog(|at| at.open(), &self.request).await;
            let newest = reply.map(|reply| Description::from_bytes(&reply.description));
            // After an error the cell can need some time.
            let is_answer = matches!(newest, Ok(Some(_)));
            let pause = if is_answer {
                patience.pause
            } else {
                patience.call
            };
            match newest {
                Ok(Some(newest)) if newest.is_newer(&self.known) => {
                    newest.tell(&self.config);
                    self.known = newest;
                }
                _ => self.calls.turns(),
            }
            if time.sleep(pause).await.is_err() {
                // The clock stopped, and the network with it.
                pending::<()>().await;
            }
        }
    }
}
