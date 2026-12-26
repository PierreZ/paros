//! The map of a universe: which cell has a namespace.

use std::net::SocketAddr;

use paros_control::cell::{CellId, NamespaceName, NamespacePath, TenantName, UniverseId};
use paros_control::universe::{Bucket, Map, Reason};

const ONE: CellId = CellId(1);
const TWO: CellId = CellId(2);

fn at(host: u8) -> [SocketAddr; 1] {
    [SocketAddr::from(([10, 0, 0, host], 4500))]
}

fn path(tenant: &str, namespace: &str) -> NamespacePath {
    NamespacePath {
        tenant: TenantName::new(tenant).expect("a name"),
        namespace: NamespaceName::new(namespace).expect("a name"),
    }
}

fn bucket(number: u16) -> Bucket {
    Bucket::new(number).expect("a bucket")
}

/// A map of two cells. The second one has no bucket.
fn two() -> Map {
    let one = Map::of_one(UniverseId(9), ONE, at(1));
    one.with_cell(TWO, at(2)).expect("a new cell")
}

/// The cell that `map` gives to a namespace of the bucket `number`.
fn cell_of_number(map: &Map, number: u16) -> CellId {
    let names = (0..200_000).map(|n| path("t", &n.to_string()));
    let mut in_it = names.filter(|path| Bucket::of(path).number() == number);
    map.cell_of(&in_it.next().expect("a name for each bucket"))
}

#[test]
fn the_bucket_of_a_name_never_changes() {
    let of = |tenant, namespace| Bucket::of(&path(tenant, namespace)).number();
    let found = [of("acme", "default"), of("acme", "eu"), of("a", "b")];
    // From another program: `binascii.crc_hqx(b"acme/default", 0) % 16384` in Python.
    assert_eq!(found, [7929, 14_248, 13_927]);
}

#[test]
fn one_cell_has_every_namespace() {
    let map = Map::of_one(UniverseId(9), ONE, at(1));
    assert_eq!(map.version(), 0);
    for tenant in ["acme", "globex", "paros"] {
        assert_eq!(map.cell_of(&path(tenant, "default")), ONE);
    }
}

#[test]
fn a_new_cell_has_only_its_own_namespace_of_paros() {
    let map = two();
    assert_eq!(map.cell_of(&NamespacePath::of_cell(TWO)), TWO);
    assert_eq!(map.cell_of(&NamespacePath::of_cell(ONE)), ONE);
    assert_eq!(map.cell_of(&path("acme", "default")), ONE);
    assert!(map.version() > 0);
    assert_eq!(map.with_cell(TWO, at(3)), None);
    assert_eq!(map.with_cell(CellId(3), []), None);
}

#[test]
fn a_range_of_buckets_goes_to_a_cell() {
    let map = two();
    let map = map
        .with_buckets(bucket(10), bucket(20), TWO)
        .expect("moved");
    let cells = [9, 10, 20, 21].map(|number| cell_of_number(&map, number));
    assert_eq!(cells, [ONE, TWO, TWO, ONE]);

    let last = bucket(Bucket::COUNT - 1);
    let map = map.with_buckets(bucket(15), last, TWO).expect("moved");
    let cells = [9, 10, 21].map(|number| cell_of_number(&map, number));
    assert_eq!(cells, [ONE, TWO, TWO]);
    assert_eq!(cell_of_number(&map, Bucket::COUNT - 1), TWO);

    // A map with one run again is the same as before, but for its version.
    let map = map.with_buckets(Bucket::FIRST, last, ONE).expect("moved");
    assert_eq!(map.to_bytes().len(), two().to_bytes().len());

    assert_eq!(map.with_buckets(bucket(2), bucket(1), ONE), None);
    assert_eq!(map.with_buckets(bucket(1), bucket(2), CellId(3)), None);
    assert_eq!(Bucket::new(Bucket::COUNT), None);
}

#[test]
fn an_override_wins_over_the_bucket_for_one_namespace() {
    let (eu, us) = (path("acme", "eu"), path("acme", "us"));
    let map = two();
    let map = map.with_override(eu.clone(), TWO, Reason::Dedicated);
    let map = map.expect("a known cell");
    assert_eq!((map.cell_of(&eu), map.cell_of(&us)), (TWO, ONE));
    // Also when the bucket moves.
    let own = Bucket::of(&eu);
    let map = map.with_buckets(own, own, ONE).expect("moved");
    assert_eq!(map.cell_of(&eu), TWO);
    assert_eq!(map.with_override(eu, CellId(3), Reason::Canary), None);
}

#[test]
fn the_namespaces_of_paros_take_no_override_of_a_person() {
    let own = NamespacePath::of_cell(ONE);
    assert_eq!(two().with_override(own, TWO, Reason::Canary), None);
}

#[test]
fn the_bytes_of_a_map_give_it_back() {
    let map = two();
    let map = map.with_buckets(bucket(7), bucket(9), TWO).expect("moved");
    let map = map.with_override(path("acme", "eu"), TWO, Reason::Quarantine);
    let map = map.expect("a known cell");
    let bytes = map.to_bytes();
    assert_eq!(Map::from_bytes(&bytes), Some(map));
    // A part of the bytes, or more than them, is no map.
    for end in 0..bytes.len() {
        assert_eq!(Map::from_bytes(&bytes[..end]), None, "{end}");
    }
    assert_eq!(Map::from_bytes(&[&bytes[..], &[0]].concat()), None);
}
