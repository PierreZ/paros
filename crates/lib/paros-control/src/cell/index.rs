//! Where a tenant and a journal are in the state of a cell, by id. The state
//! holds them by name, and a record names them by id. A new controller folds
//! the control journal, so a record must not look at every journal.

use std::collections::BTreeMap;

use paros_consensus::journal::JournalId;

use super::id::{JournalName, TenantId, TenantName};
use super::state::Tenant;

/// The names of each id of the tenants and of their journals. It is made
/// from the tenants alone, and no checkpoint has it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Index {
    tenants: BTreeMap<TenantId, TenantName>,
    journals: BTreeMap<JournalId, (TenantName, JournalName)>,
}

impl Index {
    /// The index of `tenants`. When two of them have one id, it holds one.
    pub(super) fn of(tenants: &BTreeMap<TenantName, Tenant>) -> Self {
        let mut index = Self::default();
        for (name, tenant) in tenants {
            index.add_tenant(tenant.id, name.clone());
            for (journal, entry) in &tenant.journals {
                index.add_journal(entry.booking.journal, name.clone(), journal.clone());
            }
        }
        index
    }

    pub(super) fn add_tenant(&mut self, id: TenantId, name: TenantName) {
        self.tenants.insert(id, name);
    }

    pub(super) fn add_journal(&mut self, id: JournalId, tenant: TenantName, name: JournalName) {
        self.journals.insert(id, (tenant, name));
    }

    /// The name of the tenant `id`.
    pub(super) fn tenant(&self, id: TenantId) -> Option<&TenantName> {
        self.tenants.get(&id)
    }

    /// The names of the tenant and of the journal `id`.
    pub(super) fn journal(&self, id: JournalId) -> Option<&(TenantName, JournalName)> {
        self.journals.get(&id)
    }
}
