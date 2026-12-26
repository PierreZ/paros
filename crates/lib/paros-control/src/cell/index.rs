//! Where a tenant and a journal are in the state of a cell, by id. The state
//! holds them by name, and a record names them by id. A new controller folds
//! the control journal, so a record must not look at every journal.

use std::collections::{BTreeMap, BTreeSet};

use paros_consensus::journal::JournalId;

use super::id::{JournalName, NamespacePath, TenantId, TenantName};
use super::tenant::Tenant;

/// The names of each id of the tenants and of their journals. It is made
/// from the tenants alone, and no checkpoint has it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Index {
    tenants: BTreeMap<TenantId, TenantName>,
    journals: BTreeMap<JournalId, (NamespacePath, JournalName)>,
    catalogs: BTreeSet<JournalId>,
}

impl Index {
    /// The index of `tenants`. When two of them have one id, it holds one.
    pub(super) fn of(tenants: &BTreeMap<TenantName, Tenant>) -> Self {
        let mut index = Self::default();
        for (name, tenant) in tenants {
            index.add_tenant(tenant.id, name.clone());
            index
                .catalogs
                .extend(tenant.namespaces.values().map(|one| one.catalog));
            for (namespace, journal, entry) in tenant.journals() {
                let path = NamespacePath {
                    tenant: name.clone(),
                    namespace: namespace.clone(),
                };
                index.add_journal(entry.booking.journal, path, journal.clone());
            }
        }
        index
    }

    pub(super) fn add_tenant(&mut self, id: TenantId, name: TenantName) {
        self.tenants.insert(id, name);
    }

    pub(super) fn add_journal(&mut self, id: JournalId, path: NamespacePath, name: JournalName) {
        self.journals.insert(id, (path, name));
    }

    pub(super) fn add_catalog(&mut self, id: JournalId) {
        self.catalogs.insert(id);
    }

    /// Whether a journal or a catalog has the id `id`.
    pub(super) fn uses(&self, id: JournalId) -> bool {
        self.journals.contains_key(&id) || self.catalogs.contains(&id)
    }

    /// The name of the tenant `id`.
    pub(super) fn tenant(&self, id: TenantId) -> Option<&TenantName> {
        self.tenants.get(&id)
    }

    /// The names of the namespace and of the journal `id`.
    pub(super) fn journal(&self, id: JournalId) -> Option<&(NamespacePath, JournalName)> {
        self.journals.get(&id)
    }
}
