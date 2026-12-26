//! A tenant of a cell, with its namespaces and their journals.

use std::collections::BTreeMap;

use paros_consensus::journal::{JournalId, Seq};

use super::bytes::{Reader, Writer};
use super::id::{JournalName, NamespaceName, RequestId, TenantId};
use super::placement::Booking;

/// Whom a tenant belongs to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Owner {
    /// Paros itself: it creates the tenant and writes to its journals. A person
    /// only reads them.
    Paros,
    /// A person.
    Person,
}

/// The record that created a tenant, a namespace or a journal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Birth {
    /// The request that asked for it.
    pub request: RequestId,
    /// The position of the record.
    pub at: Seq,
}

/// Adds `born` to `out`.
fn write_birth(out: &mut Writer, born: Option<Birth>) {
    out.u8(u8::from(born.is_some()));
    if let Some(Birth { request, at }) = born {
        out.u128(request.0);
        out.u64(at.0);
    }
}

/// What [`write_birth`] added.
#[expect(
    clippy::option_option,
    reason = "as in every reader, the outer option says whether the bytes hold a value"
)]
fn read_birth(input: &mut Reader<'_>) -> Option<Option<Birth>> {
    if !input.flag()? {
        return Some(None);
    }
    let request = RequestId(input.u128()?);
    let at = Seq(input.u64()?);
    Some(Some(Birth { request, at }))
}

/// A tenant of the cell: its own namespaces.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Tenant {
    /// Its id.
    pub id: TenantId,
    /// Whom it belongs to.
    pub owner: Owner,
    /// The record that created it. `None` for the tenant `paros`: the plan of
    /// the cell has it.
    pub born: Option<Birth>,
    /// Its namespaces by name. The tenant of a person is born with `default`.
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
        out.u8(u8::from(self.owner == Owner::Paros));
        write_birth(out, self.born);
        out.count(self.namespaces.len());
        for (name, namespace) in &self.namespaces {
            out.text(name.as_str());
            namespace.write(out);
        }
    }

    /// The tenant that [`Tenant::write`] added. `None` when it is the one of a
    /// person, and its namespace `default` is not there or is not of the record of
    /// the tenant: no record builds that.
    pub(super) fn read(input: &mut Reader<'_>) -> Option<Self> {
        let tenant = Self {
            id: TenantId(input.u64()?),
            owner: if input.flag()? {
                Owner::Paros
            } else {
                Owner::Person
            },
            born: read_birth(input)?,
            namespaces: input.map(|input| {
                let name = NamespaceName::new(input.text()?)?;
                Some((name, Namespace::read(input)?))
            })?,
        };
        if tenant.owner == Owner::Person {
            let default = tenant.namespaces.get(&NamespaceName::default())?;
            if default.born != tenant.born {
                return None;
            }
        }
        Some(tenant)
    }
}

/// A namespace of a tenant: its own names for its journals.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Namespace {
    /// The record that created it: the one of the tenant for `default`. `None`
    /// for the namespace of the cell itself: the plan has it.
    pub born: Option<Birth>,
    /// Whether it stays in its cell for ever.
    pub pinned: bool,
    /// The id of its catalog journal, which is its identity: another namespace never
    /// has the same one. Nothing books this journal yet.
    pub catalog: JournalId,
    /// Its journals by name.
    pub journals: BTreeMap<JournalName, JournalEntry>,
}

impl Namespace {
    /// The namespace that the record of `born` created. It has no journal yet.
    pub(super) fn new(born: Birth, catalog: JournalId) -> Self {
        Self {
            born: Some(born),
            pinned: false,
            catalog,
            journals: BTreeMap::new(),
        }
    }

    fn write(&self, out: &mut Writer) {
        write_birth(out, self.born);
        out.u8(u8::from(self.pinned));
        out.u64(self.catalog.0);
        out.count(self.journals.len());
        for (name, entry) in &self.journals {
            out.text(name.as_str());
            write_birth(out, entry.born);
            out.booking(&entry.booking);
        }
    }

    fn read(input: &mut Reader<'_>) -> Option<Self> {
        Some(Self {
            born: read_birth(input)?,
            pinned: input.flag()?,
            catalog: JournalId(input.u64()?),
            journals: input.map(|input| {
                let name = JournalName::new(input.text()?)?;
                let entry = JournalEntry {
                    born: read_birth(input)?,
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
    /// The record that created it. `None` for the two journals of the cell
    /// itself: the plan has them.
    pub born: Option<Birth>,
    /// Its ids and its machines.
    pub booking: Booking,
}
