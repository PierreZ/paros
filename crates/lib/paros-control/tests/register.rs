//! The rules of `Command::Register`: which machine is in service at an
//! address.

use std::net::SocketAddr;

use paros_consensus::journal::{JournalId, Seq};
use paros_control::cell::{
    Cell, CellId, CellIds, Command, Done, MachineId, Plan, Refusal, TenantId, UniverseId,
    WriteLimits,
};
use paros_replicated_state_machine::StateMachine;

fn socket(n: u8) -> SocketAddr {
    SocketAddr::from(([10, 0, 1, n], 4500))
}

/// A cell of the machines 1 to 5.
fn cell() -> Cell {
    let machines = (1..=5).map(|n| (MachineId(u64::from(n)), socket(n)));
    let ids = CellIds {
        universe: UniverseId(0x0A11),
        cell: CellId(0xCE),
        tenant: TenantId(0xCE11),
        control: JournalId(0xC0),
        election: JournalId(0xE1),
        catalog: JournalId(0xCA),
    };
    Cell::formed(&Plan::new(ids, machines, WriteLimits::DEFAULT).expect("a plan"))
}

/// The record that a controller writes for `machine` at the address of `n`.
fn record(cell: &Cell, machine: u64, n: u8) -> Command {
    let command = cell.join(MachineId(machine), socket(n));
    command.expect("a new id").expect("a record to write")
}

fn in_service(cell: &Cell, n: u8) -> Vec<u64> {
    let machines = cell.machines().iter();
    let there = machines.filter(|(_, one)| one.in_service && one.socket == socket(n));
    there.map(|(id, _)| id.0).collect()
}

/// Folds `command`, which the cell refuses as stale.
fn stale(cell: &mut Cell, command: Command) {
    let before = cell.clone();
    assert_eq!(cell.apply(Seq(9), command), Err(Refusal::Stale));
    assert_eq!(*cell, before, "a refused command changes nothing");
}

#[test]
fn a_record_names_the_machine_that_it_replaces() {
    let mut cell = cell();
    let replaces = |command: &Command| match command {
        Command::Register { replaces, .. } => *replaces,
        other => panic!("not a registration: {other:?}"),
    };
    let (sixth, fifty) = (record(&cell, 6, 6), record(&cell, 50, 5));
    assert_eq!(replaces(&sixth), None);
    assert_eq!(replaces(&fifty), Some(MachineId(5)));
    for command in [sixth, fifty] {
        assert_eq!(cell.apply(Seq(0), command), Ok(Done::Registered));
    }
    assert_eq!(
        (in_service(&cell, 5), in_service(&cell, 6)),
        (vec![50], vec![6])
    );
    // The next one replaces the machine in service, not the first one.
    assert_eq!(replaces(&record(&cell, 51, 5)), Some(MachineId(50)));
}

#[test]
fn a_late_record_of_a_lost_machine_is_stale() {
    let mut cell = cell();
    // Machine 50 took the address of 5, and lost its disk before its record
    // landed. Machine 51 is there now.
    let (late, new) = (record(&cell, 50, 5), record(&cell, 51, 5));
    assert_eq!(cell.apply(Seq(0), new), Ok(Done::Registered));
    stale(&mut cell, late);
    assert_eq!(in_service(&cell, 5), [51]);
    // The same at an address that was free.
    let (late, new) = (record(&cell, 6, 6), record(&cell, 7, 6));
    assert_eq!(cell.apply(Seq(1), new), Ok(Done::Registered));
    stale(&mut cell, late);
    assert_eq!(in_service(&cell, 6), [7]);
}

#[test]
fn a_record_that_replaces_nobody_there_is_stale() {
    let mut cell = cell();
    for wrong in [MachineId(4), MachineId(99)] {
        for n in [5, 6] {
            let command = Command::Register {
                machine: MachineId(50),
                socket: socket(n),
                replaces: Some(wrong),
            };
            stale(&mut cell, command);
        }
    }
}

#[test]
fn a_registration_is_safe_to_repeat() {
    let mut cell = cell();
    let command = record(&cell, 50, 5);
    assert_eq!(cell.apply(Seq(0), command.clone()), Ok(Done::Registered));
    let after = cell.clone();
    // The record again, then the call again: nothing to write.
    assert_eq!(cell.apply(Seq(0), command), Ok(Done::Registered));
    assert_eq!(cell, after);
    assert_eq!(cell.join(MachineId(50), socket(5)), Ok(None));
    // The lost machine never comes back, and no machine moves.
    assert_eq!(cell.join(MachineId(5), socket(5)), Err(Refusal::Replaced));
    assert_eq!(cell.join(MachineId(4), socket(6)), Err(Refusal::Moved));
}
