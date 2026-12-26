//! The client of a universe: it finds the cell of a namespace, and calls that cell.
//!
//! ```text
//! let universe = Universe::new(providers, rpc, journals, me, machines, Patience::DEFAULT);
//! let orders = universe.call(&path, |cell| async move {
//!     cell.namespace(path.clone()).describe(&orders).await
//! });
//! ```
//!
//! It holds the [`Map`], and no list of the namespaces. No proxy is on the path of a
//! call: each one goes to a machine of the cell that has the namespace.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard};

use moonpool_core::LocalTimeProvider;
use moonpool_rpc::{RpcHandle, RpcProviders};
use paros_control::cell::{CellId, NamespacePath};
use paros_control::universe::Map;
use paros_journal_moonpool::JournalRpc;

use crate::calls::{Calls, Patience};
use crate::client::{Client, ClientError};

/// A client of every cell of one universe.
pub struct Universe<P: RpcProviders> {
    /// Asks the machines that the program named, of any cell.
    first: Calls<P>,
    rpc: RpcHandle<P>,
    journals: JournalRpc<P>,
    me: SocketAddr,
    held: Mutex<Held<P>>,
}

struct Held<P: RpcProviders> {
    map: Option<Arc<Map>>,
    cells: BTreeMap<CellId, Arc<Client<P>>>,
}

impl<P: RpcProviders> Universe<P> {
    /// A client that reads the map from any of `machines`, which can be of any cell. The
    /// other arguments are the ones of [`Client::new`].
    #[must_use]
    pub fn new(
        providers: P,
        rpc: RpcHandle<P>,
        journals: JournalRpc<P>,
        me: SocketAddr,
        machines: Vec<SocketAddr>,
        patience: Patience,
    ) -> Self {
        Self {
            first: Calls::new(providers, rpc.clone(), machines, patience),
            rpc,
            journals,
            me,
            held: Mutex::new(Held {
                map: None,
                cells: BTreeMap::new(),
            }),
        }
    }

    /// The same client, which starts with `map`: one that the program kept from before. It
    /// can be old.
    #[must_use]
    pub fn with_map(self, map: Map) -> Self {
        self.held().map = Some(Arc::new(map));
        self
    }

    fn held(&self) -> MutexGuard<'_, Held<P>> {
        self.held
            .lock()
            .expect("Mutex poisoned: prior task panicked")
    }

    /// The map that the client uses now. The first call reads it.
    ///
    /// # Errors
    ///
    /// An error of the call.
    pub async fn map(&self) -> Result<Arc<Map>, ClientError> {
        let held = self.held().map.clone();
        match held {
            Some(map) => Ok(map),
            None => self.read_map(None, self.first.patience()).await,
        }
    }

    /// Reads the map again, and keeps it when it is newer. It asks the machines that the
    /// program named and those of the map: all of the first ones can be gone. With `above`, it
    /// takes only a map of the same universe.
    async fn read_map(
        &self,
        above: Option<&Map>,
        patience: Patience,
    ) -> Result<Arc<Map>, ClientError> {
        let mut machines = self.first.machines().to_vec();
        if let Some(map) = &self.held().map {
            machines.extend(map.cells().values().flatten());
        }
        machines.sort_unstable();
        machines.dedup();
        let calls = self.first.reaching(machines, patience);
        let map = calls.map(above).await?;
        let mut held = self.held();
        let kept = match held.map.take() {
            Some(held) if held.version() > map.version() => held,
            _ => Arc::new(map),
        };
        held.map = Some(kept.clone());
        Ok(kept)
    }

    /// The client of the cell that has the namespace `path`, as the map says now.
    ///
    /// A call through it ends with [`ClientError::NotHere`] when the map is too old.
    /// [`Universe::call`] then goes on.
    ///
    /// # Errors
    ///
    /// An error of the call that reads the map.
    pub async fn client_of(&self, path: &NamespacePath) -> Result<Arc<Client<P>>, ClientError> {
        let map = self.map().await?;
        Ok(self.client_in(&map, map.cell_of(path)))
    }

    /// The client of `cell`. It lives as long as this one: it knows what it created.
    fn client_in(&self, map: &Map, cell: CellId) -> Arc<Client<P>> {
        let machines: Vec<SocketAddr> = map.cells()[&cell].iter().copied().collect();
        let mut held = self.held();
        let known = held.cells.get(&cell);
        if let Some(known) = known.filter(|known| known.calls().machines() == machines) {
            return known.clone();
        }
        let client = if let Some(known) = known {
            known.reaching(machines, self.first.patience())
        } else {
            let providers = self.first.providers().clone();
            let (rpc, journals) = (self.rpc.clone(), self.journals.clone());
            let patience = self.first.patience();
            let new = Client::new(providers, rpc, journals, self.me, machines, patience);
            let kept = new.calls().keep_to(cell);
            kept.expect("new calls have no cell yet");
            new
        };
        let client = Arc::new(client);
        held.cells.insert(cell, client.clone());
        client
    }

    /// Runs `call` with the client of the cell that has the namespace `path`.
    ///
    /// When a machine says that the namespace is not in its cell, one of the two maps is
    /// old. When it is the one of this client, it reads the map and runs `call` again. When
    /// it is the one of the machine, the machine is not ready, and `call` runs again after a
    /// pause. No run starts after the end of the patience.
    ///
    /// A run that a machine refused so did nothing there. But a creation whose first answer was
    /// lost can be in the cell that had the namespace before: whoever gives a namespace to
    /// another cell must rule that out (`docs/design/universe.md`).
    ///
    /// # Errors
    ///
    /// The error of `call`, or of the call that reads the map. [`ClientError::NotReady`] when
    /// the two maps still differ at the end of the patience.
    pub async fn call<T, F>(
        &self,
        path: &NamespacePath,
        call: impl Fn(Arc<Client<P>>) -> F,
    ) -> Result<T, ClientError>
    where
        F: Future<Output = Result<T, ClientError>>,
    {
        let end = self.first.providers().time().now() + self.first.patience().total;
        let mut map = self.map().await?;
        loop {
            let client = self.client_in(&map, map.cell_of(path));
            let theirs = match call(client).await {
                Err(ClientError::NotHere(theirs)) => theirs,
                done => return done,
            };
            if theirs > map.version() {
                let left = end.saturating_sub(self.first.providers().time().now());
                let patience = Patience {
                    total: left,
                    ..self.first.patience()
                };
                let read = self.read_map(Some(&map), patience).await?;
                if read.version() > map.version() {
                    map = read;
                    continue;
                }
            }
            // The machine has the old map, or nobody else has its newer one yet.
            if !self.first.pause(end).await {
                return Err(ClientError::NotReady);
            }
        }
    }
}
