//! A tenant of a cell, with its namespaces and their journals.

use std::collections::BTreeMap;

use paros_consensus::journal::Seq;

use super::bytes::{Reader, Writer};
use super::id::{JournalName, NamespaceName, RequestId, TenantId};
use super::placement::Booking;

/// A tenant of the cell: its own namespaces.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Tenant {
    /// Its id.
    pub id: TenantId,
    /// The request that created it.
    pub request: RequestId,
    /// The position of the record that created it.
    pub at: Seq,
    /// Its namespaces by name. It is born with `default`.
    pub namespaces: BTreeMap<NamespaceName, Namespace>,
}

impl Tenant {
    /// The journals of all its namespaces, each with the name of its namespace
    /// and its own.
    pub fn journals(
        &self,
    ) -> impl Iterator<Item = (&NamespaceName, &JournalName, &JournalEntry)> + Clone {
        self.namespaces.iter().flat_map(|(namespace, one)| {
            let journals = one.journals.iter();
            journals.map(move |(name, entry)| (namespace, name, entry))
        })
    }

    /// Adds the tenant to `out`, a checkpoint.
    pub(super) fn write(&self, out: &mut Writer) {
        out.u64(self.id.0);
        out.u128(self.request.0);
        out.u64(self.at.0);
        out.count(self.namespaces.len());
        for (name, namespace) in &self.namespaces {
            out.text(name.as_str());
            namespace.write(out);
        }
    }

    /// The tenant that [`Tenant::write`] added. `None` when its namespace
    /// `default` is not there, or is not of the record of the tenant: no record
    /// builds that.
    pub(super) fn read(input: &mut Reader<'_>) -> Option<Self> {
        let tenant = Self {
            id: TenantId(input.u64()?),
            request: RequestId(input.u128()?),
            at: Seq(input.u64()?),
            namespaces: input.map(|input| {
                let name = NamespaceName::new(input.text()?)?;
                Some((name, Namespace::read(input)?))
            })?,
        };
        let default = tenant.namespaces.get(&NamespaceName::default())?;
        let born = default.request == tenant.request && default.at == tenant.at;
        born.then_some(tenant)
    }
}

/// A namespace of a tenant: its own names for its journals.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Namespace {
    /// The request that created it: the one of the tenant for `default`.
    pub request: RequestId,
    /// The position of the record that created it.
    pub at: Seq,
    /// Its journals by name.
    pub journals: BTreeMap<JournalName, JournalEntry>,
}

impl Namespace {
    /// The namespace that the record of `request` at the position `at`
    /// created. It has no journal yet.
    pub(super) fn born(request: RequestId, at: Seq) -> Self {
        Self {
            request,
            at,
            journals: BTreeMap::new(),
        }
    }

    fn write(&self, out: &mut Writer) {
        out.u128(self.request.0);
        out.u64(self.at.0);
        out.count(self.journals.len());
        for (name, entry) in &self.journals {
            out.text(name.as_str());
            out.u128(entry.request.0);
            out.u64(entry.at.0);
            out.booking(&entry.booking);
        }
    }

    fn read(input: &mut Reader<'_>) -> Option<Self> {
        Some(Self {
            request: RequestId(input.u128()?),
            at: Seq(input.u64()?),
            journals: input.map(|input| {
                let name = JournalName::new(input.text()?)?;
                let entry = JournalEntry {
                    request: RequestId(input.u128()?),
                    at: Seq(input.u64()?),
                    booking: input.booking()?,
                };
                Some((name, entry))
            })?,
        })
    }
}

/// A journal of a namespace.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JournalEntry {
    /// The request that created it.
    pub request: RequestId,
    /// The position of the record that created it.
    pub at: Seq,
    /// Its ids and its machines.
    pub booking: Booking,
}
