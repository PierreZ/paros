//! What the client needs from the rules of a cell and from the network of a
//! journal. The calls themselves run in the example `client`.

use std::net::SocketAddr;

use moonpool_rpc::{RpcConfig, RpcInterface, WellKnownId};
use paros_client::{
    Description, JournalName, MachineId, RequestId, TenantId, TenantName, WriteLimits, rpc_config,
};
use paros_consensus::journal::{JournalId, Seq};
use paros_control::cell::{Cell, CellId, CellIds, Creation, NamespacePath, Plan, Task, UniverseId};
use paros_journal_moonpool::methods::Kind;
use paros_journal_moonpool::{address, frame_bytes};
use paros_protocol::{CatalogInterface, CellControllerInterface, REGISTER, WHERE_IS};
use paros_replicated_state_machine::StateMachine;

fn socket(n: u8) -> SocketAddr {
    SocketAddr::from(([10, 0, 1, n], 4500))
}

/// The two journals of a cell of five machines, and a new one, after each
/// machine lost its disk `lost` times.
fn journals(limits: WriteLimits, lost: u8) -> [Description; 3] {
    let machines = (1..=5).map(|n| (MachineId(u64::from(n)), socket(n)));
    let ids = CellIds {
        universe: UniverseId(0x0A11),
        cell: CellId(0xCE),
        tenant: TenantId(u64::MAX),
        control: JournalId(2),
        election: JournalId(3),
    };
    let plan = Plan::new(ids, machines, limits).expect("a plan");
    let mut cell = Cell::formed(&plan);
    let (acme, orders) = (TenantName::new("acme"), JournalName::new("orders"));
    let (acme, orders) = (acme.expect("a name"), orders.expect("a name"));
    let Ok(Creation::Write(tenant)) = cell.create_tenant(&acme, RequestId(1), TenantId(7)) else {
        panic!("a new name");
    };
    assert!(cell.apply(Seq(0), tenant).is_ok());
    let drawn = JournalId(u64::MAX);
    let acme = NamespacePath::default_of(acme);
    let written = cell.create(&acme, &orders, RequestId(1), drawn, |_| true);
    let Ok(Creation::Write(journal)) = written else {
        panic!("a new name");
    };
    assert!(cell.apply(Seq(1), journal).is_ok());
    for (round, n) in (1..=lost).flat_map(|round| (1..=5).map(move |n| (round, n))) {
        let new = MachineId(u64::from(round) * 10 + u64::from(n));
        let join = cell.join(new, socket(n)).expect("a new id");
        assert!(cell.apply(Seq(2), join.expect("a record")).is_ok());
        while let Some(missing) = cell.missing().first().cloned() {
            let seat = cell.seat(&missing);
            assert!(cell.apply(Seq(2), seat).is_ok());
        }
    }
    let opened = cell.open(&acme, &orders);
    let opened = opened.expect("a tenant").expect("a journal");
    let own = [cell.control(), cell.election()].map(|booking| cell.describe(booking));
    let [control, election] = own;
    [control, election, opened]
}

#[test]
fn an_address_of_the_cell_is_an_address_of_the_network() {
    for journal in journals(WriteLimits::DEFAULT, 0) {
        let config = journal.config();
        for (role, machine) in journal.booking().tasks() {
            let task = Task {
                tenant: journal.booking().tenant,
                journal: journal.booking().journal,
                role,
            };
            let expected = address(journal.machines()[&machine], &task.name());
            assert_eq!(config.address(role), Some(&expected));
        }
    }
}

#[test]
fn one_runtime_carries_every_journal_of_the_cell() {
    for limits in [WriteLimits::DEFAULT, WriteLimits::MOST] {
        let frame = rpc_config(limits, RpcConfig::default()).max_frame_bytes;
        for lost in [0, 1, 4] {
            for journal in journals(limits, lost) {
                assert!(frame_bytes(&journal.config()) <= frame, "{lost} losses");
            }
        }
    }
}

#[test]
fn the_fixed_endpoints_are_not_ones_of_the_journal() {
    let journal: Vec<WellKnownId> = Kind::ALL.into_iter().map(Kind::well_known).collect();
    assert!(![WHERE_IS, REGISTER].iter().any(|one| journal.contains(one)));
    assert_ne!(WHERE_IS, REGISTER);
    assert_ne!(
        CatalogInterface::INTERFACE,
        CellControllerInterface::INTERFACE
    );
}
