//! What a machine knows of the universe: its own cell, and the map.

use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

use paros_control::cell::{CellId, Machine, MachineId, NamespacePath, Plan};
use paros_control::universe::Map;
use paros_protocol::Status;

/// The newest map that a machine has. Every part of the machine shares it.
#[derive(Clone, Debug, Default)]
pub struct Maps(Arc<RwLock<Option<Arc<Map>>>>);

const POISONED: &str = "RwLock poisoned: prior task panicked";

impl Maps {
    /// The newest map, or `None` before the machine is in a cell.
    ///
    /// # Panics
    ///
    /// When another holder of the map panicked.
    #[must_use]
    pub fn newest(&self) -> Option<Arc<Map>> {
        self.0.read().expect(POISONED).clone()
    }

    /// Takes the map of the cell of `plan` alone. No machine reads the map of a
    /// universe with more cells yet: that is the directory of
    /// `docs/design/universe.md`.
    ///
    /// # Panics
    ///
    /// When another holder of the map panicked.
    pub fn begin(&self, plan: &Plan) {
        let first = plan.machines().values().copied();
        self.learn(Map::of_one(plan.universe(), plan.cell(), first));
    }

    /// Keeps `map`, when the machine has no newer one. A map with the same version
    /// has the same cells and perhaps other addresses, so the last one stays.
    ///
    /// # Panics
    ///
    /// When another holder of the map panicked.
    pub fn learn(&self, map: Map) {
        let mut held = self.0.write().expect(POISONED);
        if held
            .as_ref()
            .is_none_or(|held| held.version() <= map.version())
        {
            *held = Some(Arc::new(map));
        }
    }
}

impl Maps {
    /// The machines of `cell` are now these ones: the map names those in service.
    ///
    /// # Panics
    ///
    /// When another holder of the map panicked.
    pub fn moved(&self, cell: CellId, machines: &BTreeMap<MachineId, Machine>) {
        let machines = machines.values().filter(|machine| machine.in_service);
        let now = machines.map(|machine| machine.socket).collect();
        let mut held = self.0.write().expect(POISONED);
        let map = held
            .as_ref()
            .and_then(|held| held.with_addresses(cell, now));
        if let Some(map) = map {
            *held = Some(Arc::new(map));
        }
    }
}

/// Why a machine of `cell` does not serve a call on `path`, or `None` when it does.
///
/// The cell of the namespace `default` knows the other namespaces of the tenant. So a
/// machine of another cell cannot say that the tenant does not exist: it says
/// [`Status::NotReady`].
///
/// An override places each namespace of the tenant `paros`, and no person creates one or
/// takes a reserved name. So every cell can say what is wrong with any other path of them.
#[must_use]
pub fn refusal(map: &Map, cell: CellId, path: &NamespacePath) -> Option<Status> {
    if path.tenant.is_reserved() {
        let elsewhere = map.override_of(path).is_some_and(|place| place != cell);
        return elsewhere.then_some(Status::NotHere);
    }
    let is_here = |path: &NamespacePath| map.cell_of(path) == cell;
    if !is_here(path) {
        return Some(Status::NotHere);
    }
    let knows = is_here(&NamespacePath::default_of(path.tenant.clone()));
    (!knows).then_some(Status::NotReady)
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use paros_control::cell::{NamespaceName, TenantName, UniverseId};
    use paros_control::universe::Reason;

    use super::*;

    const ONE: CellId = CellId(1);
    const TWO: CellId = CellId(2);

    fn path(namespace: &str) -> NamespacePath {
        NamespacePath {
            tenant: TenantName::new("acme").expect("a name"),
            namespace: NamespaceName::new(namespace).expect("a name"),
        }
    }

    /// Two cells. The second one has `acme/eu` only.
    fn map() -> Map {
        let at = [SocketAddr::from(([10, 0, 0, 1], 4500))];
        let map = Map::of_one(UniverseId(9), ONE, at).with_cell(TWO, at);
        let map = map.expect("a new cell");
        map.with_override(path("eu"), TWO, Reason::Dedicated)
            .expect("a known cell")
    }

    #[test]
    fn a_machine_serves_the_namespaces_of_its_cell() {
        let map = map();
        assert_eq!(refusal(&map, ONE, &path("default")), None);
        assert_eq!(refusal(&map, ONE, &path("eu")), Some(Status::NotHere));
        assert_eq!(refusal(&map, TWO, &path("default")), Some(Status::NotHere));
        for cell in [ONE, TWO] {
            let own = NamespacePath::of_cell(cell);
            assert_eq!(refusal(&map, cell, &own), None);
            // The bucket of these names is in one of the two cells.
            for name in ["paros", "paros-tools"] {
                let name = TenantName::new(name).expect("a name");
                let path = NamespacePath::default_of(name);
                assert_eq!(refusal(&map, cell, &path), None);
            }
        }
        let own = NamespacePath::of_cell(TWO);
        assert_eq!(refusal(&map, ONE, &own), Some(Status::NotHere));
    }

    #[test]
    fn a_machine_that_does_not_know_the_tenant_says_not_ready() {
        assert_eq!(refusal(&map(), TWO, &path("eu")), Some(Status::NotReady));
    }

    #[test]
    fn an_older_map_never_takes_the_place_of_a_newer_one() {
        let maps = Maps::default();
        let (new, old) = (
            map(),
            Map::of_one(UniverseId(9), ONE, [SocketAddr::from(([10, 0, 0, 1], 1))]),
        );
        maps.learn(old.clone());
        maps.learn(new.clone());
        maps.learn(old);
        assert_eq!(maps.newest().as_deref(), Some(&new));
    }
}
