//! What `cell history` prints, from records made by hand.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;

use paros_client::{JournalName, NamespaceName};
use paros_client::{Seq, Value};
use paros_consensus::NodeId;
use paros_consensus::journal::JournalId;
use paros_consensus::membership::MatchmakerId;
use paros_control::cell::{
    Booking, Command, IndexRole, IndexSeat, MachineId, Move, RequestId, Seats, Shape, TenantId,
    TenantName,
};
use paros_journal::config::Role;
use paros_replicated_state_machine::record::Record;
use parosctl::history::{Names, commands, report};
use serde_json::json;

fn socket(n: u8) -> SocketAddr {
    SocketAddr::from(([10, 0, 1, n], 4500))
}

fn record(command: &Command) -> Value {
    Record::Command(command.to_bytes()).encode()
}

/// The batcher 0 of the journal 7 goes from machine 1 to machine 2.
fn a_move() -> Move {
    let batcher = IndexSeat {
        role: IndexRole::Batcher,
        index: 0,
    };
    Move {
        tenant: TenantId(3),
        journal: JournalId(7),
        from: MachineId(1),
        places: BTreeMap::from([(batcher, MachineId(2))]),
        node: None,
        matchmaker: None,
        controller: None,
    }
}

#[test]
fn the_history_says_each_move_and_its_reason() {
    let heal = Move {
        node: Some((NodeId(40), MachineId(2))),
        ..a_move()
    };
    let records = [
        record(&Command::CreateTenant {
            name: TenantName::new("acme").expect("a name"),
            request: RequestId(1),
            tenant: TenantId(3),
        }),
        // A checkpoint is no decision.
        Record::Begin {
            covers_up_to: Seq(5),
        }
        .encode(),
        record(&Command::Replace { moves: vec![heal] }),
        record(&Command::Register {
            machine: MachineId(9),
            socket: socket(1),
            replaces: Some(MachineId(1)),
        }),
        record(&Command::Seat {
            tenant: TenantId(3),
            journal: JournalId(8),
            on: MachineId(9),
            node: Some(NodeId(41)),
            matchmaker: None,
            controller: None,
            places: BTreeSet::new(),
        }),
        Value::from(&b"of a newer version"[..]),
        record(&Command::Withdraw {
            tenant: TenantId(3),
            journal: JournalId(7),
            role: Role::Node(NodeId(1)),
            on: MachineId(1),
        }),
        record(&Command::Withdraw {
            tenant: TenantId(3),
            journal: JournalId(7),
            role: Role::Matchmaker(MatchmakerId(2)),
            on: MachineId(2),
        }),
        record(&Command::Balance {
            moves: vec![a_move()],
        }),
    ];
    let commands = commands(Seq(4), &records);
    let mut names = Names {
        nodes: BTreeMap::from([(MachineId(1), socket(1)), (MachineId(2), socket(2))]),
        journals: BTreeMap::from([(JournalId(7), "acme/default/orders".to_owned())]),
        ..Names::default()
    };
    names.learn(&commands);
    let answer = report(Seq(4), &commands, &names);
    let expected = "\
POSITION  DECISION
4         Tenant acme is created
6         Journal acme/default/orders: batcher goes from 10.0.1.1:4500 to 10.0.1.2:4500, because 10.0.1.1:4500 was lost
6         Journal acme/default/orders: 10.0.1.2:4500 gets a spare acceptor in place of the one on 10.0.1.1:4500, because 10.0.1.1:4500 was lost
7         Node 10.0.1.1:4500 joins with an empty disk, in place of the old one
8         Journal unknown: 10.0.1.1:4500 gets the roles that it lost with its disk: spare acceptor
9         This version of parosctl does not know this decision
10        Journal acme/default/orders: the old acceptor on 10.0.1.1:4500 is gone, because another node has its place
11        Journal acme/default/orders: the old matchmaker on 10.0.1.2:4500 is gone, because another node has its place
12        Journal acme/default/orders: batcher goes from 10.0.1.1:4500 to 10.0.1.2:4500, to even out the nodes

The cell keeps no decision before position 4: a checkpoint has their result.
";
    assert_eq!(answer.text, expected);
    assert_eq!(answer.json["first_position"], 4);
    let moved = |position: u64, reason: &str| {
        json!({
            "position": position,
            "what": "role_moved",
            "reason": reason,
            "journal": "acme/default/orders",
            "role": "batcher",
            "from": "10.0.1.1:4500",
            "to": "10.0.1.2:4500",
        })
    };
    let decisions = answer.json["decisions"].as_array().expect("a list");
    assert_eq!(decisions.len(), 9);
    assert_eq!(decisions[1], moved(6, "node_lost"));
    assert_eq!(decisions[7]["what"], "matchmaker_left");
    assert_eq!(decisions[8], moved(12, "even_out"));
    assert_eq!(
        decisions[4]["journal"],
        json!(null),
        "a name that nobody knows"
    );
}

/// A name comes from the record that created the thing, and the first record is at 0.
#[test]
fn the_history_names_what_its_records_create() {
    let seats = Seats {
        members: BTreeMap::from([(NodeId(1), MachineId(1))]),
        spares: BTreeMap::new(),
        left: BTreeSet::new(),
        withdrawn: BTreeSet::new(),
    };
    let booking = Booking {
        tenant: TenantId(3),
        journal: JournalId(7),
        shape: Shape::CELL,
        nodes: seats,
        matchmakers: Seats {
            members: BTreeMap::new(),
            spares: BTreeMap::new(),
            left: BTreeSet::new(),
            withdrawn: BTreeSet::new(),
        },
        controllers: BTreeMap::from([(NodeId(20), MachineId(2))]),
        places: BTreeMap::new(),
        withdrawals: 0,
    };
    let billing = NamespaceName::new("billing").expect("a name");
    let records = [
        record(&Command::Register {
            machine: MachineId(1),
            socket: socket(1),
            replaces: None,
        }),
        record(&Command::CreateTenant {
            name: TenantName::new("acme").expect("a name"),
            request: RequestId(1),
            tenant: TenantId(3),
        }),
        record(&Command::CreateNamespace {
            name: billing.clone(),
            request: RequestId(2),
            tenant: TenantId(3),
        }),
        record(&Command::Create {
            namespace: billing,
            name: JournalName::new("orders").expect("a name"),
            request: RequestId(3),
            booking,
        }),
    ];
    let commands = commands(Seq(0), &records);
    let mut names = Names {
        nodes: BTreeMap::from([(MachineId(1), socket(1))]),
        ..Names::default()
    };
    names.learn(&commands);
    let expected = "\
POSITION  DECISION
0         Node 10.0.1.1:4500 joins the cell
1         Tenant acme is created
2         Namespace acme/billing is created
3         Journal acme/billing/orders is created on 10.0.1.1:4500, unknown
";
    assert_eq!(report(Seq(0), &commands, &names).text, expected);
}
