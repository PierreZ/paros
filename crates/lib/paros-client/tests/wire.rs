//! What the client needs from the rules of a cell and from the network of a
//! journal. The calls themselves run in the example `client`.

use std::net::SocketAddr;

use moonpool_rpc::{RpcConfig, RpcInterface, WellKnownId};
use paros_client::{Description, JournalName, MachineId, RequestId, WriteLimits, rpc_config};
use paros_control::cell::{Cell, Command, Creation, Plan};
use paros_journal::config::Role;
use paros_journal_moonpool::methods::Kind;
use paros_journal_moonpool::{address, frame_bytes};
use paros_protocol::{CatalogInterface, CellControllerInterface, WHERE_IS};

fn socket(n: u8) -> SocketAddr {
    SocketAddr::from(([10, 0, 1, n], 4500))
}

/// The control journal and a new journal of a cell of five machines.
fn journals(limits: WriteLimits) -> [Description; 2] {
    let machines = (1..=5).map(|n| (MachineId(u64::from(n)), socket(n)));
    let cell = Cell::formed(&Plan::new(machines, limits).expect("a plan"));
    let name = JournalName::new("orders").expect("a name");
    let Ok(Creation::Write(Command::Create { booking, .. })) = cell.create(&name, RequestId(1))
    else {
        panic!("a new name");
    };
    [cell.describe(cell.control()), cell.describe(&booking)]
}

#[test]
fn an_address_of_the_cell_is_an_address_of_the_network() {
    for journal in journals(WriteLimits::DEFAULT) {
        let config = journal.config();
        for (role, machine) in journal.booking().tasks() {
            let id = match role {
                Role::Node(id) | Role::Controller(id) => id.0,
                Role::Matchmaker(id) => id.0,
                Role::Batcher(_) | Role::Unbatcher(_) => panic!("not booked"),
            };
            let at = journal.machines()[&machine];
            let expected = address(at, &format!("{}-{id}", role.name()));
            assert_eq!(config.address(role), Some(&expected));
        }
    }
}

#[test]
fn one_runtime_carries_every_journal_of_the_cell() {
    for limits in [WriteLimits::DEFAULT, WriteLimits::MOST] {
        let frame = rpc_config(limits, RpcConfig::default()).max_frame_bytes;
        for journal in journals(limits) {
            assert!(frame_bytes(&journal.config()) <= frame);
        }
    }
}

#[test]
fn the_fixed_endpoint_is_not_one_of_the_journal() {
    let journal: Vec<WellKnownId> = Kind::ALL.into_iter().map(Kind::well_known).collect();
    assert!(!journal.contains(&WHERE_IS));
    assert_ne!(
        CatalogInterface::INTERFACE,
        CellControllerInterface::INTERFACE
    );
}
