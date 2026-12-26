//! The state of a universe: the fold of the directory journal.
//!
//! It holds the [`Map`], and each tenant with its namespaces. It says which cell
//! has a namespace, never which machines carry a journal: that is a fact of the
//! cell.
//!
//! The first record makes the universe. Before it, the directory knows nothing,
//! and no reader can say "no such tenant".

use std::collections::{BTreeMap, BTreeSet};

use paros_consensus::journal::{JournalId, Seq};
use paros_replicated_state_machine::StateMachine;

use super::Map;
use super::command::{Command, Origin, Refusal};
use crate::cell::bytes::{Reader, Writer};
use crate::cell::{
    CellId, NamespaceName, NamespacePath, Owner, RequestId, TenantId, TenantName, UniverseId,
};
use crate::creation::{self, Entry, Next, State, read_request, write_request};

/// A tenant of the universe.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Tenant {
    /// Its id.
    pub id: TenantId,
    /// Whom it belongs to.
    pub owner: Owner,
    /// The request that created it. `None` for the tenant `paros`.
    pub request: Option<RequestId>,
    /// Its namespaces by name. The tenant of a person is born with `default`.
    pub namespaces: BTreeMap<NamespaceName, Namespace>,
}

/// A namespace of a tenant. The [`Map`] says which cell has it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Namespace {
    /// Its catalog journal, and how far its creation is. The id of the catalog is
    /// the identity of the namespace: another birth of the same name has another one.
    pub catalog: Entry,
    /// Whether it stays in its cell for ever.
    pub pinned: bool,
    /// How many times it moved to another cell.
    pub incarnation: u64,
}

impl Namespace {
    fn new(catalog: Entry, pinned: bool) -> Self {
        Self {
            catalog,
            pinned,
            incarnation: 0,
        }
    }
}

/// A universe that is born.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Universe {
    map: Map,
    tenants: BTreeMap<TenantName, Tenant>,
    /// The name of each tenant, so a record never looks at every tenant.
    names: BTreeMap<TenantId, TenantName>,
    /// The id of each catalog, for the same reason.
    catalogs: BTreeSet<JournalId>,
}

/// The state of a universe.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Directory {
    last: Option<Seq>,
    universe: Option<Universe>,
}

impl Universe {
    /// The universe of `origin`, from the record at `at`.
    fn born(origin: &Origin, at: Seq) -> Option<Self> {
        let Origin {
            universe,
            cell,
            addresses,
            paros,
            of_cell,
            of_universe,
        } = origin;
        if *universe == UniverseId(0) || *cell == CellId(0) || addresses.is_empty() {
            return None;
        }
        let map = Map::of_one(*universe, *cell, addresses.iter().copied()).with_universe(*cell)?;
        let live = |catalog: JournalId, pinned| {
            Namespace::new(Entry::born_live(catalog, Some(at)), pinned)
        };
        let paros = Tenant {
            id: *paros,
            owner: Owner::Paros,
            request: None,
            namespaces: BTreeMap::from([
                (NamespaceName::of_cell(*cell), live(*of_cell, true)),
                (NamespaceName::universe(), live(*of_universe, false)),
            ]),
        };
        let tenants = BTreeMap::from([(TenantName::paros(), paros)]);
        Self::of(map, tenants, Some(at))
    }

    /// The universe of these parts, or `None` when no record builds them. `last` is the
    /// last record that the copy took.
    fn of(map: Map, tenants: BTreeMap<TenantName, Tenant>, last: Option<Seq>) -> Option<Self> {
        let (mut names, mut catalogs) = (BTreeMap::new(), BTreeSet::new());
        for (name, tenant) in &tenants {
            let of_paros = *name == TenantName::paros();
            let needed = if of_paros {
                NamespaceName::universe()
            } else {
                NamespaceName::default()
            };
            let owner_fits =
                (tenant.owner == Owner::Paros) == of_paros && tenant.request.is_none() == of_paros;
            let new = names.insert(tenant.id, name.clone()).is_none();
            let is_whole =
                name.is_reserved() == of_paros && tenant.namespaces.contains_key(&needed);
            if !owner_fits || !new || !is_whole || tenant.id == TenantId(0) {
                return None;
            }
            for one in tenant.namespaces.values() {
                let of_a_client = one.catalog.request().is_some();
                if of_a_client == of_paros
                    || !one.catalog.fits(last)
                    || !catalogs.insert(one.catalog.id())
                {
                    return None;
                }
            }
        }
        // Each cell has its own namespace, and only these are pinned.
        let paros = &tenants.get(&TenantName::paros())?.namespaces;
        let pinned = |one: &NamespacePath| {
            let there = tenants.get(&one.tenant)?.namespaces.get(&one.namespace)?;
            Some(there.pinned)
        };
        let mut cells = map.cells().keys();
        let own = cells.all(|cell| pinned(&NamespacePath::of_cell(*cell)) == Some(true));
        let all = tenants.values().flat_map(|one| one.namespaces.values());
        let count = all.filter(|one| one.pinned).count();
        let placed = map.override_of(&NamespacePath::of_universe()).is_some();
        let fits = own && placed && count == map.cells().len() && paros.len() == count + 1;
        fits.then_some(Self {
            map,
            tenants,
            names,
            catalogs,
        })
    }

    /// Whether `id` can name the catalog of a new namespace.
    fn new_catalog(&self, id: JournalId) -> Result<(), Refusal> {
        if id == JournalId(0) || self.catalogs.contains(&id) {
            Err(creation::Refusal::UsedId.into())
        } else {
            Ok(())
        }
    }

    /// Whether `id` can name a new tenant.
    fn new_tenant(&self, id: TenantId) -> Result<(), Refusal> {
        if id == TenantId(0) || self.names.contains_key(&id) {
            Err(creation::Refusal::UsedId.into())
        } else {
            Ok(())
        }
    }

    fn tenant_mut(&mut self, id: TenantId) -> Result<&mut Tenant, Refusal> {
        let tenant = self.names.get(&id);
        let tenant = tenant.and_then(|name| self.tenants.get_mut(name));
        tenant.ok_or(Refusal::UnknownTenant)
    }

    /// The catalog of the namespace `name` of `tenant`.
    fn catalog(&mut self, tenant: TenantId, name: &NamespaceName) -> Result<&mut Entry, Refusal> {
        let namespace = self.tenant_mut(tenant)?.namespaces.get_mut(name);
        let namespace = namespace.ok_or(creation::Refusal::Stale)?;
        Ok(&mut namespace.catalog)
    }

    fn create_tenant(
        &mut self,
        name: TenantName,
        request: RequestId,
        id: TenantId,
        catalog: JournalId,
    ) -> Result<(), Refusal> {
        if name.is_reserved() {
            return Err(Refusal::ReservedName);
        }
        if let Some(known) = self.tenants.get(&name) {
            return Ok(known.is_of(request)?);
        }
        self.new_tenant(id)?;
        self.new_catalog(catalog)?;
        self.catalogs.insert(catalog);
        self.names.insert(id, name.clone());
        let default = Namespace::new(Entry::creating(request, catalog), false);
        let tenant = Tenant {
            id,
            owner: Owner::Person,
            request: Some(request),
            namespaces: BTreeMap::from([(NamespaceName::default(), default)]),
        };
        self.tenants.insert(name, tenant);
        Ok(())
    }

    fn create_namespace(
        &mut self,
        tenant: TenantId,
        name: NamespaceName,
        request: RequestId,
        catalog: JournalId,
    ) -> Result<(), Refusal> {
        let fresh = self.new_catalog(catalog);
        let tenant = self.tenant_mut(tenant)?;
        if tenant.owner == Owner::Paros {
            return Err(Refusal::OfParos);
        }
        if let Some(known) = tenant.namespaces.get(&name) {
            return Ok(known.catalog.is_of(request)?);
        }
        fresh?;
        let namespace = Namespace::new(Entry::creating(request, catalog), false);
        tenant.namespaces.insert(name, namespace);
        self.catalogs.insert(catalog);
        Ok(())
    }

    fn apply(&mut self, at: Seq, command: Command) -> Result<(), Refusal> {
        match command {
            Command::Begin(_) => Err(Refusal::Born),
            Command::CreateTenant {
                name,
                request,
                tenant,
                catalog,
            } => self.create_tenant(name, request, tenant, catalog),
            Command::CreateNamespace {
                tenant,
                namespace,
                request,
                catalog,
            } => self.create_namespace(tenant, namespace, request, catalog),
            Command::Change {
                tenant,
                namespace,
                from,
                to,
            } => {
                self.new_catalog(to)?;
                self.catalog(tenant, &namespace)?.change(from, to)?;
                self.catalogs.remove(&from);
                self.catalogs.insert(to);
                Ok(())
            }
            Command::Finish {
                tenant,
                namespace,
                catalog,
            } => Ok(self.catalog(tenant, &namespace)?.finish(catalog, at)?),
            Command::SetAddresses { cell, from, to } => {
                if self.map.cells().get(&cell) != Some(&from) {
                    return Err(creation::Refusal::Stale.into());
                }
                let map = self.map.with_addresses(cell, to);
                self.map = map.ok_or(Refusal::SamePlace)?;
                Ok(())
            }
        }
    }
}

impl Tenant {
    /// Whether `request` created the tenant.
    fn is_of(&self, request: RequestId) -> Result<(), creation::Refusal> {
        if self.request == Some(request) {
            Ok(())
        } else {
            Err(creation::Refusal::NameTaken)
        }
    }

    /// The entry of the namespace `default`, which the same request created.
    fn default_entry(&self) -> Result<&Entry, Refusal> {
        let default = self.namespaces.get(&NamespaceName::default());
        Ok(&default.ok_or(creation::Refusal::Stale)?.catalog)
    }

    fn write(&self, out: &mut Writer) {
        out.u64(self.id.0);
        out.u8(u8::from(self.owner == Owner::Paros));
        write_request(out, self.request);
        out.count(self.namespaces.len());
        for (name, one) in &self.namespaces {
            out.text(name.as_str());
            one.catalog.write(out);
            out.u8(u8::from(one.pinned));
            out.u64(one.incarnation);
        }
    }

    fn read(input: &mut Reader<'_>) -> Option<Self> {
        Some(Self {
            id: TenantId(input.u64()?),
            owner: if input.flag()? {
                Owner::Paros
            } else {
                Owner::Person
            },
            request: read_request(input)?,
            namespaces: input.map(|input| {
                let name = NamespaceName::new(input.text()?)?;
                let one = Namespace {
                    catalog: Entry::read(input)?,
                    pinned: input.flag()?,
                    incarnation: input.u64()?,
                };
                Some((name, one))
            })?,
        })
    }
}

impl Directory {
    /// The directory before its first record.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn universe(&self) -> Result<&Universe, Refusal> {
        self.universe.as_ref().ok_or(Refusal::Unborn)
    }

    /// The map.
    ///
    /// # Errors
    ///
    /// [`Refusal::Unborn`].
    pub fn map(&self) -> Result<&Map, Refusal> {
        Ok(&self.universe()?.map)
    }

    /// The tenants by name. The tenant `paros` is one of them, and so is each tenant
    /// whose creation is not finished.
    ///
    /// # Errors
    ///
    /// [`Refusal::Unborn`].
    pub fn tenants(&self) -> Result<&BTreeMap<TenantName, Tenant>, Refusal> {
        Ok(&self.universe()?.tenants)
    }

    /// The namespaces whose creation is not finished. A new controller finishes them.
    pub fn unfinished(&self) -> impl Iterator<Item = (NamespacePath, &Namespace)> {
        let tenants = self.universe.iter().flat_map(|one| &one.tenants);
        let all = tenants.flat_map(|(tenant, one)| {
            one.namespaces.iter().map(move |(namespace, one)| {
                let path = NamespacePath {
                    tenant: tenant.clone(),
                    namespace: namespace.clone(),
                };
                (path, one)
            })
        });
        all.filter(|(_, one)| one.catalog.state() == State::Creating)
    }

    /// The position after the last command that this copy took.
    #[must_use]
    pub fn position(&self) -> Seq {
        Seq(self.last.map_or(0, |last| last.0 + 1))
    }

    /// The record that the directory misses about the cell that holds it, or `None`.
    /// `cell` is what the cell says now ([`Origin::of`]).
    ///
    /// The first record of all is the last step of the birth of the universe. Later
    /// ones keep the addresses of the cell in the map.
    #[must_use]
    pub fn follow(&self, cell: &Origin) -> Option<Command> {
        let Some(universe) = &self.universe else {
            return Some(Command::Begin(cell.clone()));
        };
        let from = universe.map.cells().get(&cell.cell)?;
        (*from != cell.addresses).then(|| Command::SetAddresses {
            cell: cell.cell,
            from: from.clone(),
            to: cell.addresses.clone(),
        })
    }

    /// What the controller does next to create the tenant `name` for `request`. `tenant`
    /// and `catalog` are random ids for a new tenant.
    ///
    /// # Errors
    ///
    /// - [`Refusal::Unborn`]: ask again later.
    /// - [`Refusal::ReservedName`]: the name is for Paros alone.
    /// - [`Refusal::Creation`]: another request took the name, or an id is not new.
    pub fn create_tenant(
        &self,
        name: &TenantName,
        request: RequestId,
        (tenant, catalog): (TenantId, JournalId),
    ) -> Result<Next<Command>, Refusal> {
        let universe = self.universe()?;
        if name.is_reserved() {
            return Err(Refusal::ReservedName);
        }
        if let Some(known) = universe.tenants.get(name) {
            known.is_of(request)?;
            return Ok(known.default_entry()?.repeated(request)?);
        }
        universe.new_tenant(tenant)?;
        universe.new_catalog(catalog)?;
        Ok(Next::Write(Command::CreateTenant {
            name: name.clone(),
            request,
            tenant,
            catalog,
        }))
    }

    /// What the controller does next to create the namespace `path` for `request`.
    /// `catalog` is a random id for a new catalog.
    ///
    /// # Errors
    ///
    /// The ones of [`Directory::create_tenant`], and:
    ///
    /// - [`Refusal::UnknownTenant`]: the universe has no such tenant.
    /// - [`Refusal::OfParos`]: the tenant belongs to Paros.
    pub fn create_namespace(
        &self,
        path: &NamespacePath,
        request: RequestId,
        catalog: JournalId,
    ) -> Result<Next<Command>, Refusal> {
        let universe = self.universe()?;
        let tenant = universe.tenants.get(&path.tenant);
        let tenant = tenant.ok_or(Refusal::UnknownTenant)?;
        if tenant.owner == Owner::Paros {
            return Err(Refusal::OfParos);
        }
        if let Some(known) = tenant.namespaces.get(&path.namespace) {
            return Ok(known.catalog.repeated(request)?);
        }
        universe.new_catalog(catalog)?;
        Ok(Next::Write(Command::CreateNamespace {
            tenant: tenant.id,
            namespace: path.namespace.clone(),
            request,
            catalog,
        }))
    }
}

impl StateMachine for Directory {
    type Command = Command;
    type Outcome = Result<(), Refusal>;

    fn encode(command: &Command) -> Vec<u8> {
        command.to_bytes()
    }

    fn decode(bytes: &[u8]) -> Option<Command> {
        Command::from_bytes(bytes)
    }

    fn apply(&mut self, at: Seq, command: Command) -> Self::Outcome {
        match (&mut self.universe, command) {
            (Some(universe), command) => universe.apply(at, command)?,
            (none, Command::Begin(origin)) => {
                *none = Some(Universe::born(&origin, at).ok_or(Refusal::BadOrigin)?);
            }
            (None, _) => return Err(Refusal::Unborn),
        }
        self.last = Some(at);
        Ok(())
    }

    fn checkpoint(&self) -> Vec<u8> {
        let mut out = Writer::new();
        out.optional(self.last.map(|last| last.0));
        if let Some(universe) = &self.universe {
            out.bytes(&universe.map.to_bytes());
            out.count(universe.tenants.len());
            for (name, tenant) in &universe.tenants {
                out.text(name.as_str());
                tenant.write(&mut out);
            }
        }
        out.finish()
    }

    fn restore(bytes: &[u8]) -> Option<Self> {
        let mut input = Reader::new(bytes)?;
        let last = input.optional(Seq)?;
        // The first record that a copy takes makes the universe.
        let universe = if last.is_some() {
            let map = Map::from_bytes(input.bytes()?)?;
            let tenants = input.map(|input| {
                let name = TenantName::new(input.text()?)?;
                Some((name, Tenant::read(input)?))
            })?;
            Some(Universe::of(map, tenants, last)?)
        } else {
            None
        };
        input.end()?;
        Some(Self { last, universe })
    }
}

#[cfg(test)]
mod tests;
