//! The answers of a machine and the values on the wire. The calls
//! themselves run in the example `cell_sim`.

use std::net::SocketAddr;

use moonpool_rpc::{
    AccessClass, Endpoint, EndpointToken, Incarnation, RpcConfig, RpcInterface, WellKnownId,
};
use paros_consensus::journal::{JournalId, Seq};
use paros_control::cell::{
    Cell, Command, Creation, Description, JournalName, MachineId, Plan, Refusal, RequestId,
    Service, WriteLimits,
};
use paros_control_moonpool::service::{
    CatalogInterface, CatalogRef, ControllerInterface, ControllerRef, CreateRequest, ListRequest,
    OpenRequest, RegisterRequest, Status, service,
};
use paros_control_moonpool::{WHERE_IS, answer, rpc_config};
use paros_journal::config::Role;
use paros_journal_moonpool::methods::Kind;
use paros_journal_moonpool::{address, frame_bytes};
use paros_replicated_state_machine::StateMachine;

fn socket(n: u8) -> SocketAddr {
    SocketAddr::from(([10, 0, 1, n], 4500))
}

fn plan(limits: WriteLimits) -> Plan {
    let machines = (1..=5).map(|n| (MachineId(u64::from(n)), socket(n)));
    Plan::new(machines, limits).expect("a plan")
}

fn name(text: &str) -> JournalName {
    JournalName::new(text).expect("a name")
}

/// A cell with `journals`.
fn cell(limits: WriteLimits, journals: impl IntoIterator<Item = String>) -> Cell {
    let mut cell = Cell::formed(&plan(limits));
    for journal in journals {
        let Ok(Creation::Write(create)) = cell.create(&name(&journal), RequestId(1)) else {
            panic!("a new name");
        };
        assert!(cell.apply(Seq(0), create).is_ok());
    }
    cell
}

fn endpoint(token: u64) -> Endpoint {
    let token = EndpointToken::from_parts(token, 0);
    Endpoint::new(socket(1), Incarnation::from_raw(7), token)
}

#[test]
fn an_address_of_the_cell_is_an_address_of_the_network() {
    let cell = cell(WriteLimits::DEFAULT, ["orders".to_owned()]);
    let opened = cell.open(&name("orders")).expect("a known journal");
    let config = opened.config();
    for (role, machine) in opened.booking().tasks() {
        let id = match role {
            Role::Node(id) | Role::Controller(id) => id.0,
            Role::Matchmaker(id) => id.0,
            Role::Batcher(_) | Role::Unbatcher(_) => panic!("not booked"),
        };
        let at = cell.machines()[&machine].socket;
        let expected = address(at, &format!("{}-{id}", role.name()));
        assert_eq!(config.address(role), Some(&expected));
    }
}

#[test]
fn one_runtime_carries_every_journal_of_the_cell() {
    for limits in [WriteLimits::DEFAULT, WriteLimits::MOST] {
        let frame = rpc_config(limits, RpcConfig::default()).max_frame_bytes;
        let cell = cell(limits, ["orders".to_owned()]);
        for booking in cell.bookings() {
            assert!(frame_bytes(&cell.describe(booking).config()) <= frame);
        }
    }
}

#[test]
fn the_fixed_endpoint_is_not_one_of_the_journal() {
    let journal: Vec<WellKnownId> = Kind::ALL.into_iter().map(Kind::well_known).collect();
    assert!(!journal.contains(&WHERE_IS));
    assert_ne!(CatalogInterface::INTERFACE, ControllerInterface::INTERFACE);
}

#[test]
fn a_machine_that_read_nothing_never_says_not_found() {
    let open = OpenRequest {
        name: "orders".to_owned(),
    };
    assert_eq!(answer::open(None, &open).status(), Status::NotReady);
    let list = answer::list(None, &ListRequest::default());
    assert_eq!(list.status(), Status::NotReady);

    let empty = cell(WriteLimits::DEFAULT, []);
    let missing = answer::open(Some(&empty), &open);
    assert_eq!(missing.status(), Status::NotFound);
}

#[test]
fn open_answers_the_journal() {
    let cell = cell(WriteLimits::DEFAULT, ["orders".to_owned()]);
    let ask = |name: &str| OpenRequest {
        name: name.to_owned(),
    };
    let reply = answer::open(Some(&cell), &ask("orders"));
    assert_eq!(reply.status(), Status::Done);
    let described = Description::from_bytes(&reply.description);
    assert_eq!(described, cell.open(&name("orders")));
    let bad = answer::open(Some(&cell), &ask("no name"));
    assert_eq!(bad.status(), Status::BadRequest);
}

#[test]
fn a_long_list_comes_in_pages() {
    let journals = answer::PAGE + 1;
    let cell = cell(
        WriteLimits::DEFAULT,
        (0..journals).map(|n| format!("j-{n}")),
    );
    let first = answer::list(Some(&cell), &ListRequest::default());
    assert_eq!((first.journals.len(), first.more), (answer::PAGE, true));
    let after = first.journals.last().expect("a full page").name.clone();
    let second = answer::list(Some(&cell), &ListRequest { after });
    assert_eq!((second.journals.len(), second.more), (1, false));
    let mut names: Vec<&str> = first.journals.iter().map(|one| one.name.as_str()).collect();
    names.extend(second.journals.iter().map(|one| one.name.as_str()));
    let known: Vec<&str> = cell.journals().keys().map(JournalName::as_str).collect();
    assert_eq!(names, known);
}

#[test]
fn a_bad_request_is_refused() {
    let create = |name: &str, bytes: usize| CreateRequest {
        name: name.to_owned(),
        request: vec![1; bytes],
    };
    let id = RequestId(u128::from_le_bytes([1; 16]));
    let good = answer::creation(&create("orders", 16));
    assert_eq!(good, Some((name("orders"), id)));
    assert_eq!(answer::creation(&create("orders", 15)), None);
    assert_eq!(answer::creation(&create("", 16)), None);
    let register = |socket: &str| RegisterRequest {
        machine: 9,
        socket: socket.to_owned(),
    };
    let good = answer::registration(&register("10.0.1.9:4500"));
    assert_eq!(good, Some((MachineId(9), socket(9))));
    assert_eq!(answer::registration(&register("machine-9")), None);
}

#[test]
fn an_outcome_becomes_an_answer() {
    let taken = answer::created(Err(Refusal::NameTaken));
    assert_eq!((taken.status(), taken.journal), (Status::NameTaken, 0));
    let done = paros_control::cell::Done::Created(JournalId(15));
    let created = answer::created(Ok(done));
    assert_eq!((created.status(), created.journal), (Status::Done, 15));

    let plan = plan(WriteLimits::DEFAULT);
    let joined = answer::registered(Ok(paros_control::cell::Done::Registered), &plan);
    assert_eq!(Plan::from_bytes(&joined.plan), Some(plan.clone()));
    for (refusal, status) in [
        (Refusal::Moved, Status::Moved),
        (Refusal::Replaced, Status::Replaced),
    ] {
        let refused = answer::registered(Err(refusal), &plan);
        assert_eq!((refused.status(), refused.plan.len()), (status, 0));
    }
}

#[test]
fn a_renewal_carries_the_reference_of_the_controller() {
    let catalog = CatalogRef::new(endpoint(1), AccessClass::Public);
    let controller = ControllerRef::new(endpoint(2), AccessClass::Public);
    let mut cell = cell(WriteLimits::DEFAULT, []);
    let known = |cell: Option<&Cell>| answer::where_is(&catalog, cell).controller;
    assert_eq!(known(None), None);
    assert_eq!(known(Some(&cell)), None);
    let mut renew = |service: Service| {
        let machine = MachineId(1);
        assert!(
            cell.apply(Seq(3), Command::Renew { machine, service })
                .is_ok()
        );
        known(Some(&cell))
    };
    assert_eq!(renew(service(&controller)), Some(controller));
    assert_eq!(renew(Service(vec![0xFF; 5])), None);
}
