//! The rules of the health of the machines, one test for each.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::time::Duration;

use paros_consensus::journal::{JournalId, Seq};
use paros_control::cell::health::{Health, Heard, Report, View};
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
        runs: Duration::ZERO,
        position: Some(Seq(position)),
        tasks: BTreeMap::new(),
        holds: BTreeMap::new(),
        decided: BTreeMap::new(),
        load: Load::default(),
    }
}

/// An ask of `machine` ended, and heard this.
fn hears(view: &mut View, machine: u64, heard: Heard) {
    hears_at(view, machine, heard, 0);
}

fn hears_at(view: &mut View, machine: u64, heard: Heard, second: u64) {
    view.hears(MachineId(machine), heard, Duration::from_secs(second));
}

fn says(machine: u64) -> Heard {
    Heard::Report(Box::new(report(machine, 1)))
}

/// Each machine of `ids` gives its report.
fn answer(view: &mut View, ids: &[u64]) {
    for id in ids {
        hears(view, *id, says(*id));
    }
}

const ALL: [u64; 5] = [1, 2, 3, 4, 5];

fn health(view: &View, machine: u64) -> Option<Health> {
    let seen = view.machines().get(&MachineId(machine))?;
    Some(seen.health())
}

#[test]
fn a_new_view_knows_nothing() {
    let mut view = View::new(&cell());
    assert!(
        ALL.iter()
            .all(|id| health(&view, *id) == Some(Health::Unknown))
    );
    assert!(!view.ready() && !view.answers(MachineId(1)));
    answer(&mut view, &ALL);
    assert!(view.ready() && view.answers(MachineId(1)));
}

#[test]
fn a_view_is_ready_when_it_asked_every_machine_and_four_answer() {
    let mut view = View::new(&cell());
    answer(&mut view, &ALL[..4]);
    assert!(!view.whole() && !view.ready(), "nobody asked the last one");
    hears(&mut view, 5, Heard::Nothing);
    assert!(view.whole() && view.ready());
    // And no longer when one of the four dies.
    hears(&mut view, 1, Heard::Dead);
    assert!(view.whole() && !view.ready());
}

#[test]
fn a_connection_that_ends_says_nothing_of_the_machine() {
    let mut view = View::new(&cell());
    for _ in 0..100 {
        hears(&mut view, 5, Heard::Nothing);
        assert_eq!(health(&view, 5), Some(Health::Unknown));
    }
    hears(&mut view, 5, says(5));
    for _ in 0..100 {
        hears(&mut view, 5, Heard::Nothing);
        assert_eq!(health(&view, 5), Some(Health::Answers));
    }
    // The report is an old one now.
    let seen = &view.machines()[&MachineId(5)];
    assert_eq!(
        (seen.fresh(Duration::ZERO), seen.last()),
        (None, Some(&report(5, 1)))
    );
    // Nor does it bring back a dead one.
    hears(&mut view, 5, Heard::Dead);
    hears(&mut view, 5, Heard::Nothing);
    assert_eq!(health(&view, 5), Some(Health::Silent));
}

#[test]
fn a_dead_machine_is_silent_until_it_answers() {
    let mut view = View::new(&cell());
    hears(&mut view, 1, Heard::Dead);
    assert_eq!(health(&view, 1), Some(Health::Silent), "it never answered");
    answer(&mut view, &ALL);
    hears_at(&mut view, 5, Heard::Dead, 10);
    hears_at(&mut view, 5, Heard::Dead, 14);
    assert_eq!(health(&view, 5), Some(Health::Silent));
    assert!(!view.answers(MachineId(5)));
    // The last report stays, and the silence counts from the first word of it.
    let seen = &view.machines()[&MachineId(5)];
    assert_eq!(
        (seen.fresh(Duration::ZERO), seen.last()),
        (None, Some(&report(5, 1)))
    );
    let second = Duration::from_secs;
    assert_eq!(seen.silent_since(), Some(second(10)));
    // A time with no ask does not count.
    let mut later = view.clone();
    later.resumes(second(50));
    // What was silent before the pause still shows, and moves nothing yet. An ask that says
    // nothing does not change that.
    hears_at(&mut later, 5, Heard::Nothing, 51);
    let seen = &later.machines()[&MachineId(5)];
    assert_eq!((seen.health(), seen.found_silent()), (Health::Silent, None));
    hears_at(&mut later, 5, Heard::Dead, 52);
    let seen = &later.machines()[&MachineId(5)];
    assert_eq!(seen.found_silent(), Some(second(50)));
    // The first answer brings the machine back.
    answer(&mut view, &ALL);
    let seen = &view.machines()[&MachineId(5)];
    assert_eq!(health(&view, 5), Some(Health::Answers));
    assert!(seen.fresh(Duration::ZERO).is_some() && seen.fresh(second(1)).is_none());
    assert_eq!(seen.silent_since(), None);
}

#[test]
fn another_id_at_the_address_makes_a_machine_silent_at_once() {
    for heard in [says(50), Heard::OtherCell] {
        let mut view = View::new(&cell());
        answer(&mut view, &ALL);
        hears(&mut view, 5, heard);
        assert_eq!(health(&view, 5), Some(Health::Silent));
        assert_eq!(
            view.machines()[&MachineId(5)].last(),
            Some(&report(5, 1)),
            "the report of another machine is not its own"
        );
    }
}

#[test]
fn the_view_holds_the_machines_in_service() {
    let mut cell = cell();
    let mut view = View::new(&cell);
    answer(&mut view, &ALL);
    join(&mut cell, 50, 5);
    join(&mut cell, 6, 6);
    view.follow(&cell);
    assert_eq!(health(&view, 5), None);
    assert_eq!(health(&view, 50), Some(Health::Unknown));
    assert_eq!(health(&view, 6), Some(Health::Unknown));
    // The others keep what the asks found. An ask of a machine that left says
    // nothing.
    assert_eq!(health(&view, 1), Some(Health::Answers));
    hears(&mut view, 5, says(5));
    assert_eq!(health(&view, 5), None);
    assert!(view.ready(), "four machines answer");
}

#[test]
fn the_time_of_another_machine_ends_only_when_the_old_one_answers() {
    let mut view = View::new(&cell());
    let taken = |view: &View| view.machines()[&MachineId(5)].taken_for();
    let second = Duration::from_secs;
    for (heard, at, lasts) in [
        (says(50), 10, Some(0)),
        (Heard::Nothing, 20, Some(0)),
        (Heard::OtherCell, 30, Some(20)),
        // The new process stops and starts again. The old machine is still gone.
        (Heard::Dead, 40, Some(30)),
        (says(50), 50, Some(40)),
        (says(5), 60, None),
        // A dead address alone says nothing of another machine.
        (Heard::Dead, 65, None),
        (says(50), 70, Some(0)),
    ] {
        hears_at(&mut view, 5, heard, at);
        assert_eq!(taken(&view), lasts.map(second), "at {at} s");
    }
    view.resumes(second(200));
    assert_eq!(taken(&view), None, "nobody asked for that time");
}
