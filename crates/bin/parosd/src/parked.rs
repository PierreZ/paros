//! The requests that wait for a newer description of their journal
//! ([`answer::waits_for_news`]).

use std::collections::BTreeMap;
use std::future::Future;

use futures::future::{Join, Ready, join, pending, ready};
use futures::stream::{FuturesUnordered, StreamExt};
use moonpool_core::LocalTimeProvider;
use paros_control::cell::Cell;
use paros_metrics::Metrics;

use crate::answer;
use crate::follow::Asked;

/// The requests that wait, each one until its description changes or its limit, an
/// `L`, ends.
pub(crate) struct Parked<'a, T: LocalTimeProvider, M: Metrics, L: Future> {
    waiting: BTreeMap<u64, Asked<'a, T, M>>,
    /// Each limit is beside the number of its request.
    limits: FuturesUnordered<Join<Ready<u64>, L>>,
    /// How many requests waited so far.
    count: u64,
}

impl<'a, T, M, L, E> Parked<'a, T, M, L>
where
    T: LocalTimeProvider,
    M: Metrics,
    L: Future<Output = Result<(), E>>,
{
    pub(crate) fn new() -> Self {
        Self {
            waiting: BTreeMap::new(),
            limits: FuturesUnordered::new(),
            count: 0,
        }
    }

    /// Holds `asked` until `limit` ends at the latest.
    pub(crate) fn hold(&mut self, asked: Asked<'a, T, M>, limit: L) {
        self.count += 1;
        self.waiting.insert(self.count, asked);
        self.limits.push(join(ready(self.count), limit));
    }

    /// Takes out the next request that waited until its limit.
    pub(crate) async fn over(&mut self) -> Asked<'a, T, M> {
        loop {
            let Some((id, limit)) = self.limits.next().await else {
                return pending().await;
            };
            // A clock that stopped ends the machine elsewhere. A request that has its
            // answer is not here.
            if limit.is_ok()
                && let Some(asked) = self.waiting.remove(&id)
            {
                return asked;
            }
        }
    }

    /// Takes out the requests that `cell` has news for.
    pub(crate) fn ready(&mut self, cell: Option<&Cell>) -> Vec<Asked<'a, T, M>> {
        let done =
            |_: &u64, (_, request): &mut Asked<'a, T, M>| !answer::waits_for_news(cell, request);
        self.waiting
            .extract_if(.., done)
            .map(|(_, asked)| asked)
            .collect()
    }
}
