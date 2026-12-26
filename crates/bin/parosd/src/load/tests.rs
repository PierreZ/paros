use moonpool_core::{DiskCounters, DiskSpace, MachineMemory};

use super::*;

fn seconds(n: u64) -> Duration {
    Duration::from_secs(n)
}

/// A reading at `at` seconds, on a machine of two cores.
fn reading(at: u64, cpu: u64, machine: u64, disk: u64) -> SystemSample {
    SystemSample {
        at: seconds(at),
        process_cpu: seconds(cpu),
        cores: 2,
        machine_busy: seconds(machine),
        machine_total: seconds(2 * at),
        // Half of the CPU time of the process.
        run_loop_busy: Some(seconds(cpu) / 2),
        process_resident_bytes: Some(11),
        machine_memory: Some(MachineMemory {
            total_bytes: 40,
            available_bytes: 30,
        }),
        disk: Some(DiskCounters {
            io_ticks: seconds(disk),
            in_flight: 3,
            device: String::new(),
            reads: 0,
            writes: 0,
            read_bytes: 0,
            write_bytes: 0,
            read_time: Duration::ZERO,
            write_time: Duration::ZERO,
        }),
        space: Some(DiskSpace {
            total_bytes: 200,
            free_bytes: 100,
        }),
    }
}

#[test]
fn a_share_is_the_one_of_the_last_window() {
    let window = Window::default();
    window.read(Some(&reading(100, 50, 60, 70)));
    let first = window.load();
    assert_eq!((first.process_cpu, first.disk_busy), (None, None));
    assert_eq!(
        first.disk,
        Some(Room {
            free: 100,
            total: 200
        })
    );

    window.read(Some(&reading(108, 52, 68, 73)));
    let load = Load {
        process_cpu: Some(250),
        run_loop: Some(125),
        // Eight seconds of the sixteen of two cores.
        machine_cpu: Some(500),
        disk_busy: Some(375),
        disk_active: Some(3),
        disk: Some(Room {
            free: 100,
            total: 200,
        }),
        process_memory: Some(11),
        memory: Some(Room {
            free: 30,
            total: 40,
        }),
    };
    assert_eq!(window.load(), load);
}

#[test]
fn a_number_that_the_host_does_not_tell_is_never_zero() {
    let silent = |at| SystemSample {
        run_loop_busy: None,
        process_resident_bytes: None,
        machine_memory: None,
        disk: None,
        space: None,
        ..reading(at, 0, 0, 0)
    };
    assert_eq!(between(Some(&silent(1)), &silent(6)), Load::default());
    // An idle disk is known, and its share is zero.
    let idle = between(Some(&reading(1, 1, 1, 1)), &reading(6, 1, 1, 1));
    assert_eq!((idle.disk_busy, idle.process_cpu), (Some(0), Some(0)));
}

#[test]
fn a_counter_that_goes_back_gives_no_number() {
    let load = between(Some(&reading(10, 5, 5, 5)), &reading(15, 4, 6, 4));
    assert_eq!((load.process_cpu, load.run_loop), (None, None));
    assert_eq!((load.machine_cpu, load.disk_busy), (Some(100), None));
    let back = between(Some(&reading(10, 1, 1, 1)), &reading(9, 2, 2, 2));
    assert_eq!((back.process_cpu, back.machine_cpu), (None, None));
    let still = between(Some(&reading(10, 1, 1, 1)), &reading(10, 1, 1, 1));
    assert_eq!((still.disk_busy, still.machine_cpu), (None, None));
}

#[test]
fn after_a_reading_that_failed_the_load_is_unknown() {
    let window = Window::default();
    window.read(Some(&reading(1, 1, 1, 1)));
    window.read(Some(&reading(6, 2, 2, 2)));
    assert!(window.load().process_cpu.is_some());
    window.read(None);
    assert_eq!(window.load(), Load::default());
    window.read(Some(&reading(16, 3, 3, 3)));
    assert_eq!(window.load().process_cpu, None);
}

#[test]
fn a_share_of_one_thing_stops_at_its_whole() {
    // The disk was read a little later than the clock.
    let load = between(Some(&reading(0, 1, 1, 0)), &reading(5, 15, 2, 6));
    assert_eq!(load.disk_busy, Some(1000));
    // The process can use more than one core.
    assert_eq!(load.process_cpu, Some(2800));
}

#[test]
fn a_small_share_is_not_zero() {
    let mut now = reading(5, 1, 1, 1);
    now.process_cpu += Duration::from_micros(1);
    assert_eq!(
        between(Some(&reading(0, 1, 1, 1)), &now).process_cpu,
        Some(1)
    );
}

#[test]
fn another_disk_has_another_counter() {
    let mut now = reading(5, 1, 1, 3);
    now.disk.as_mut().expect("a disk").device = "another".to_owned();
    assert_eq!(between(Some(&reading(0, 1, 1, 1)), &now).disk_busy, None);
}
