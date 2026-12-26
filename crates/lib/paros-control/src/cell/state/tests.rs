//! The states that no plan and no record build.

use super::*;
use crate::cell::{CellIds, UniverseId};

const CELL: CellId = CellId(0xCE);
const ACME: TenantId = TenantId(0xACE);

/// A cell of five machines with the journal `orders` in `acme/default`.
fn cell() -> Cell {
    let ids = CellIds {
        universe: UniverseId(0x0A11),
        cell: CELL,
        tenant: TenantId(0xCE11),
        control: JournalId(0xC0),
        election: JournalId(0xE1),
        catalog: JournalId(0xCA),
    };
    let machines = (1..=5).map(|n| {
        (
            MachineId(u64::from(n)),
            SocketAddr::from(([10, 0, 1, n], 1)),
        )
    });
    let plan = Plan::new(ids, machines, WriteLimits::DEFAULT).expect("a plan");
    let mut cell = Cell::formed(&plan);
    let created = cell.create_tenant(&acme(), RequestId(1), (ACME, JournalId(0xACA)));
    let Ok(Creation::Write(tenant)) = created else {
        panic!("a new tenant");
    };
    assert!(cell.apply(Seq(0), tenant).is_ok());
    let path = NamespacePath::default_of(acme());
    let created = cell.create(&path, &orders(), RequestId(2), JournalId(7), |_| true);
    let Ok(Creation::Write(journal)) = created else {
        panic!("a new journal");
    };
    assert!(cell.apply(Seq(1), journal).is_ok());
    cell
}

fn acme() -> TenantName {
    TenantName::new("acme").expect("a name")
}

fn orders() -> JournalName {
    JournalName::new("orders").expect("a name")
}

fn tenant<'a>(cell: &'a mut Cell, name: &TenantName) -> &'a mut Tenant {
    cell.tenants.get_mut(name).expect("the tenant")
}

/// The namespace `default` of `acme`.
fn default(cell: &mut Cell) -> &mut Namespace {
    let namespaces = &mut tenant(cell, &acme()).namespaces;
    let namespace = namespaces.get_mut(&NamespaceName::default());
    namespace.expect("the namespace")
}

/// The namespace of the cell itself.
fn own(cell: &mut Cell) -> &mut Namespace {
    let namespaces = &mut tenant(cell, &TenantName::paros()).namespaces;
    let namespace = namespaces.get_mut(&NamespaceName::of_cell(CELL));
    namespace.expect("the namespace")
}

/// Each change breaks one rule of [`Cell::births_fit`], and the state is then
/// refused.
#[test]
fn a_state_that_mixes_the_owners_is_refused() {
    type Change = fn(&mut Cell);
    const BORN: Birth = Birth {
        request: RequestId(9),
        at: Seq(0),
    };
    let changes: [(&str, Change); 17] = [
        ("a person owns `paros`", |cell| {
            tenant(cell, &TenantName::paros()).owner = Owner::Person;
        }),
        ("Paros owns `acme`", |cell| {
            tenant(cell, &acme()).owner = Owner::Paros;
        }),
        ("a person has a name of Paros", |cell| {
            let acme = cell.tenants.remove(&acme()).expect("the tenant");
            let name = TenantName::new("paros-tools").expect("a name");
            cell.tenants.insert(name, acme);
        }),
        ("a record made `paros`", |cell| {
            tenant(cell, &TenantName::paros()).born = Some(BORN);
        }),
        ("no record made `acme`", |cell| {
            tenant(cell, &acme()).born = None;
            default(cell).born = None;
        }),
        ("no `paros`", |cell| {
            cell.tenants.remove(&TenantName::paros());
        }),
        ("a record made the namespace of the cell", |cell| {
            own(cell).born = Some(BORN);
        }),
        ("the namespace of the cell can move", |cell| {
            own(cell).pinned = false;
        }),
        ("the namespace of a person is pinned", |cell| {
            default(cell).pinned = true;
        }),
        ("the namespace of another cell", |cell| {
            cell.id = CellId(CELL.0 + 1);
        }),
        ("a record made the control journal", |cell| {
            let journal = own(cell).journals.get_mut(&JournalName::control());
            journal.expect("the journal").born = Some(BORN);
        }),
        ("no journal of the election", |cell| {
            own(cell).journals.remove(&JournalName::election());
        }),
        ("no record made a third journal of the cell", |cell| {
            let mut orders = default(cell).journals.remove(&orders()).expect("one");
            orders.born = None;
            orders.booking.tenant = TenantId(0xCE11);
            let name = JournalName::new("third").expect("a name");
            own(cell).journals.insert(name, orders);
        }),
        ("one more namespace of `paros`", |cell| {
            let eu = Namespace::new(BORN, JournalId(0x0C));
            let namespaces = &mut tenant(cell, &TenantName::paros()).namespaces;
            namespaces.insert(NamespaceName::new("eu").expect("a name"), eu);
        }),
        ("a universe that no record began", |cell| {
            let universe = Namespace::new(BORN, JournalId(0x0C));
            let namespaces = &mut tenant(cell, &TenantName::paros()).namespaces;
            namespaces.insert(NamespaceName::universe(), universe);
        }),
        ("two catalogs with one id", |cell| {
            default(cell).catalog = JournalId(0xCA);
        }),
        ("no record made the journal of a person", |cell| {
            let journal = default(cell).journals.get_mut(&orders());
            journal.expect("the journal").born = None;
        }),
    ];
    let cell = cell();
    assert_eq!(Cell::restore(&cell.checkpoint()), Some(cell.clone()));
    for (what, change) in changes {
        let mut other = cell.clone();
        change(&mut other);
        assert_eq!(Cell::restore(&other.checkpoint()), None, "{what}");
    }
}
