//! The rules of the health of the machines, one test for each.

use std::collections::BTreeMap;
use std::net::SocketAddr;

use paros_consensus::journal::{JournalId, Seq};
use paros_control::cell::health::{Health, Report, SILENT_AFTER, View};
use paros_control::cell::{
    Cell, CellId, CellIds, Load, MachineId, Plan, TenantId, UniverseId, WriteLimits,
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
    };
    Cell::formed(&Plan::new(ids, machines, WriteLimits::DEFAULT).expect("a plan"))
}

/// The machine `id` joins `cell` at the address of `n`.
fn join(cell: &mut Cell, id: u64, n: u8) {
    let command = cell.join(MachineId(id), socket(n)).expect("a new id");
    let outcome = cell.apply(Seq(0), command.expect("a record"));
    assert!(outcome.is_ok());
}

fn report(machine: u64, position: u64) -> Report {
    Report {
        machine: MachineId(machine),
        position: Some(Seq(position)),
        tasks: BTreeMap::new(),
        holds: BTreeMap::new(),
        decided: BTreeMap::new(),
        load: Load::default(),
    }
}

/// A round that asks each machine of `asked`; the ones of `answer` give
/// their id.
fn round(view: &mut View, asked: &[u64], answer: &[u64]) {
    let one = |id: &u64| {
        let report = answer.contains(id).then(|| report(*id, 1));
        (MachineId(*id), report)
    };
    view.round(asked.iter().map(one).collect());
}

const ALL: [u64; 5] = [1, 2, 3, 4, 5];

fn health(view: &View, machine: u64) -> Option<Health> {
    let seen = view.machines().get(&MachineId(machine))?;
    Some(seen.health())
}

#[test]
fn a_new_view_knows_nothing() {
    let mut view = View::new(&cell(), SILENT_AFTER);
    assert!(
        ALL.iter()
            .all(|id| health(&view, *id) == Some(Health::Unknown))
    );
    assert!(!view.ready() && !view.answers(MachineId(1)));
    round(&mut view, &ALL, &ALL);
    assert!(view.ready() && view.answers(MachineId(1)));
}

#[test]
fn a_view_is_ready_after_a_whole_round() {
    let mut view = View::new(&cell(), SILENT_AFTER);
    // Four machines answer, but nobody asked the fifth one.
    round(&mut view, &ALL[..4], &ALL);
    assert!(!view.ready());
    round(&mut view, &ALL, &ALL);
    assert!(view.ready());
}

#[test]
fn a_view_is_ready_with_four_machines_that_answer() {
    let mut view = View::new(&cell(), SILENT_AFTER);
    assert!(!view.whole());
    round(&mut view, &ALL, &[1, 2, 3]);
    assert!(view.whole() && !view.ready());
    round(&mut view, &ALL, &[1, 2, 3, 4]);
    assert!(view.ready());
    // And no longer when they stop.
    for _ in 0..SILENT_AFTER {
        round(&mut view, &ALL, &[1, 2, 3]);
    }
    assert!(!view.ready());
}

#[test]
fn a_machine_is_silent_after_two_misses_in_a_row() {
    let mut view = View::new(&cell(), SILENT_AFTER);
    round(&mut view, &ALL, &ALL);
    let four = &ALL[..4];
    // One miss, two times, with an answer between them.
    for answer in [four, &ALL, four] {
        round(&mut view, &ALL, answer);
        assert_eq!(health(&view, 5), Some(Health::Answers));
    }
    round(&mut view, &ALL, four);
    assert_eq!(health(&view, 5), Some(Health::Silent));
    assert!(!view.answers(MachineId(5)));
    // The last report stays. The first good round brings the machine back.
    let seen = &view.machines()[&MachineId(5)];
    assert_eq!((seen.missed(), seen.last()), (2, Some(&report(5, 1))));
    round(&mut view, &ALL, &ALL);
    assert_eq!(health(&view, 5), Some(Health::Answers));
    assert_eq!(view.machines()[&MachineId(5)].missed(), 0);
}

#[test]
fn a_machine_that_never_answered_is_unknown_then_silent() {
    let mut view = View::new(&cell(), SILENT_AFTER);
    round(&mut view, &ALL, &[]);
    assert_eq!(health(&view, 1), Some(Health::Unknown));
    round(&mut view, &ALL, &[]);
    assert_eq!(health(&view, 1), Some(Health::Silent));
}

#[test]
fn another_id_at_the_address_is_a_miss() {
    let mut view = View::new(&cell(), SILENT_AFTER);
    for _ in 0..SILENT_AFTER {
        let asked = BTreeMap::from([(MachineId(5), Some(report(50, 1)))]);
        view.round(asked);
    }
    assert_eq!(health(&view, 5), Some(Health::Silent));
    assert_eq!(view.machines()[&MachineId(5)].last(), None);
}

#[test]
fn the_view_holds_the_machines_in_service() {
    let mut cell = cell();
    let mut view = View::new(&cell, SILENT_AFTER);
    round(&mut view, &ALL, &ALL);
    join(&mut cell, 50, 5);
    join(&mut cell, 6, 6);
    view.follow(&cell);
    assert_eq!(health(&view, 5), None);
    assert_eq!(health(&view, 50), Some(Health::Unknown));
    assert_eq!(health(&view, 6), Some(Health::Unknown));
    // The others keep what the rounds found. A round that began before the
    // two came says nothing about them.
    assert_eq!(health(&view, 1), Some(Health::Answers));
    for _ in 0..SILENT_AFTER {
        round(&mut view, &ALL, &ALL);
        assert!(view.ready(), "four machines answer");
    }
    assert_eq!(health(&view, 50), Some(Health::Unknown));
    assert_eq!(health(&view, 5), None);
}
