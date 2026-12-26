//! What `restore` refuses, and the catalog of the namespace of a cell.

use std::net::SocketAddr;

use super::*;
use crate::cell::{CellId, CellIds, MachineId, TenantId, UniverseId, WriteLimits};

fn orders() -> JournalName {
    JournalName::new("orders").expect("a name")
}

/// The catalog of the namespace of a cell, with one record: the name `orders` is
/// taken.
fn catalog() -> Catalog {
    let ids = CellIds {
        universe: UniverseId(9),
        cell: CellId(3),
        tenant: TenantId(4),
        control: JournalId(5),
        election: JournalId(6),
        catalog: JournalId(0xCA),
    };
    let machines = (1..=5).map(|n| {
        let socket = SocketAddr::from(([10, 0, 0, n], 4500));
        (MachineId(u64::from(n)), socket)
    });
    let plan = Plan::new(ids, machines, WriteLimits::DEFAULT).expect("a plan");
    let mut catalog = Catalog::of_cell(&plan);
    let create = Command::Create {
        name: orders(),
        request: RequestId(1),
        journal: JournalId(7),
    };
    catalog.apply(Seq(0), create).expect("a new name");
    catalog
}

/// Whether a copy takes the checkpoint of the catalog after `change` of `orders`.
fn takes(change: impl FnOnce(&mut Entry)) -> bool {
    let mut catalog = catalog();
    change(catalog.entry(&orders()).expect("the name"));
    Catalog::restore(&catalog.checkpoint()).is_some()
}

#[test]
fn the_plan_of_a_cell_makes_the_names_of_its_own_journals() {
    let catalog = catalog();
    let mut held = catalog.journals().iter();
    let mut next = || held.next().map(|(name, one)| (name.as_str(), one.id().0));
    assert_eq!(next(), Some(("control", 5)));
    assert_eq!(next(), Some(("election", 6)));
    assert_eq!(next(), Some(("orders", 7)));
    assert_eq!(next(), None);
    assert_eq!(catalog.unfinished().count(), 1);
    let taken = catalog.create(&orders(), RequestId(2), JournalId(8));
    assert_eq!(taken, Err(Refusal::NameTaken));
    // A name has an id that is not one of the plan.
    let bills = JournalName::new("bills").expect("a name");
    let used = catalog.create(&bills, RequestId(2), JournalId(6));
    assert_eq!(used, Err(Refusal::UsedId));
}

#[test]
fn a_name_that_no_record_builds_is_refused() {
    let live = |id, at| Entry::born_live(JournalId(id), at);
    assert!(takes(|_| ()));
    assert!(takes(|one| one
        .finish(JournalId(7), Seq(0))
        .expect("it waits")));
    assert!(!takes(|one| one
        .finish(JournalId(7), Seq(1))
        .expect("it waits")));
    assert!(!takes(
        |one| *one = Entry::creating(RequestId(1), JournalId(5))
    ));
    assert!(!takes(
        |one| *one = Entry::creating(RequestId(1), JournalId(0))
    ));
    assert!(!takes(|one| *one = live(7, Some(Seq(1)))));
}

#[test]
fn a_name_waits_for_a_request_only() {
    // The last bytes are the ones of `orders`: its id, a request, not live.
    let bytes = catalog().checkpoint();
    let request = bytes.len() - 1 - 16 - 1;
    assert_eq!((bytes[request], bytes[bytes.len() - 1]), (1, 0));
    let mut without = bytes[..request].to_vec();
    without.extend([0, 0]);
    assert_eq!(Catalog::restore(&without), None);
    // Live with a request, and at no position.
    let mut nowhere = bytes[..bytes.len() - 1].to_vec();
    nowhere.extend([1, 0]);
    assert_eq!(Catalog::restore(&nowhere), None);
    let mut longer = bytes;
    longer.push(0);
    assert_eq!(Catalog::restore(&longer), None);
}
