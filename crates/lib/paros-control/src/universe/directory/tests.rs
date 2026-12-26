//! What `restore` refuses: each state here breaks one rule that every record
//! keeps.

use std::net::SocketAddr;

use super::*;

const CELL: CellId = CellId(3);

fn name(text: &str) -> NamespaceName {
    NamespaceName::new(text).expect("a name")
}

fn acme() -> TenantName {
    TenantName::new("acme").expect("a name")
}

/// A universe with the tenant `acme`, whose creation is not finished.
fn directory() -> Directory {
    let mut directory = Directory::new();
    let origin = Origin {
        universe: UniverseId(9),
        cell: CELL,
        addresses: BTreeSet::from([SocketAddr::from(([10, 0, 0, 1], 4500))]),
        paros: TenantId(4),
        of_cell: JournalId(100),
        of_universe: JournalId(101),
    };
    let create = Command::CreateTenant {
        name: acme(),
        request: RequestId(1),
        tenant: TenantId(40),
        catalog: JournalId(200),
    };
    for (at, command) in (0..).zip([Command::Begin(origin), create]) {
        directory.apply(Seq(at), command).expect("a good record");
    }
    directory
}

/// Whether a copy takes the checkpoint of the directory after `change`.
fn is_taken(change: impl FnOnce(&mut Universe)) -> bool {
    let mut directory = directory();
    change(directory.universe.as_mut().expect("a universe"));
    Directory::restore(&directory.checkpoint()).is_some()
}

/// [`is_taken`], after a change of the tenant `of`.
fn takes(of: &TenantName, change: impl FnOnce(&mut Tenant)) -> bool {
    is_taken(|universe| change(universe.tenants.get_mut(of).expect("a tenant")))
}

#[test]
fn a_tenant_has_its_owner_its_request_and_its_first_namespace() {
    let paros = TenantName::paros();
    assert!(is_taken(|_| ()));
    for of in [&acme(), &paros] {
        assert!(!takes(of, |one| one.owner = match one.owner {
            Owner::Paros => Owner::Person,
            Owner::Person => Owner::Paros,
        }));
        assert!(!takes(of, |one| one.request = match one.request {
            Some(_) => None,
            None => Some(RequestId(1)),
        }));
        assert!(!takes(of, |one| one.id = TenantId(0)));
    }
    assert!(!takes(&acme(), |one| one.id = TenantId(4)));
    assert!(!takes(&acme(), |one| one.namespaces.clear()));
    let reserved = TenantName::new("paros-x").expect("a name");
    assert!(!is_taken(|universe| {
        let acme = universe.tenants.remove(&acme()).expect("a tenant");
        universe.tenants.insert(reserved, acme);
    }));
    assert!(!is_taken(|universe| {
        universe.tenants.remove(&paros);
    }));
}

#[test]
fn a_namespace_has_its_catalog_and_its_request() {
    let live = Entry::born_live(JournalId(300), Some(Seq(1)));
    let creating = |id| Entry::creating(RequestId(2), JournalId(id));
    let add = |of: &TenantName, entry: Entry| {
        let namespace = Namespace::new(entry, false);
        takes(of, |one| {
            one.namespaces.insert(name("eu"), namespace);
        })
    };
    assert!(add(&acme(), creating(300)));
    assert!(!add(&acme(), creating(200)), "an id twice");
    assert!(!add(&acme(), creating(0)));
    assert!(!add(&acme(), live), "no request");
    assert!(
        !add(&TenantName::paros(), live),
        "one more namespace of paros"
    );
    // The copy read two records, 0 and 1.
    let finished = |at| {
        let mut entry = creating(300);
        entry.finish(JournalId(300), Seq(at)).expect("it waits");
        entry
    };
    assert!(add(&acme(), finished(1)));
    assert!(
        !add(&acme(), finished(2)),
        "a record that the copy did not read"
    );
}

#[test]
fn only_the_namespace_of_a_cell_is_pinned() {
    let paros = TenantName::paros();
    let pin = |of: &TenantName, namespace: NamespaceName, pinned| {
        takes(of, |one| {
            let namespace = one.namespaces.get_mut(&namespace);
            namespace.expect("a namespace").pinned = pinned;
        })
    };
    assert!(!pin(&paros, NamespaceName::of_cell(CELL), false));
    assert!(!pin(&paros, NamespaceName::universe(), true));
    assert!(!pin(&acme(), NamespaceName::default(), true));
    // The namespace of a cell that the map does not have.
    assert!(!takes(&paros, |one| {
        let entry = Entry::born_live(JournalId(300), Some(Seq(1)));
        let other = Namespace::new(entry, true);
        one.namespaces
            .insert(NamespaceName::of_cell(CellId(8)), other);
    }));
    assert!(!takes(&paros, |one| {
        let own = one.namespaces.remove(&NamespaceName::of_cell(CELL));
        let other = NamespaceName::of_cell(CellId(8));
        one.namespaces.insert(other, own.expect("a namespace"));
    }));
}

#[test]
fn the_map_places_the_namespace_of_the_universe() {
    let at = SocketAddr::from(([10, 0, 0, 1], 4500));
    // The map of a plan has no row for it.
    let of_plan = Map::of_one(UniverseId(9), CELL, [at]);
    assert!(!is_taken(|universe| universe.map = of_plan));
}
