//! The [`Load`] of a machine, to and from the wire.

use paros_control::cell::{Load, Room};
use paros_protocol::{LoadReport, RoomReport};

/// `load`, for the wire.
#[must_use]
pub fn to_wire(load: &Load) -> LoadReport {
    let room = |room: Room| RoomReport {
        free: room.free,
        total: room.total,
    };
    LoadReport {
        process_cpu: load.process_cpu,
        run_loop: load.run_loop,
        machine_cpu: load.machine_cpu,
        disk_busy: load.disk_busy,
        disk_active: load.disk_active,
        disk: load.disk.map(room),
        process_memory: load.process_memory,
        memory: load.memory.map(room),
    }
}

/// The load of `wire`. A machine that sent none tells nothing.
#[must_use]
pub fn from_wire(wire: Option<&LoadReport>) -> Load {
    let room = |room: RoomReport| Room {
        free: room.free,
        total: room.total,
    };
    wire.map_or_else(Load::default, |wire| Load {
        process_cpu: wire.process_cpu,
        run_loop: wire.run_loop,
        machine_cpu: wire.machine_cpu,
        disk_busy: wire.disk_busy,
        disk_active: wire.disk_active,
        disk: wire.disk.map(room),
        process_memory: wire.process_memory,
        memory: wire.memory.map(room),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each number has its own value, so two that are exchanged show.
    #[test]
    fn each_number_arrives_and_an_unknown_one_stays_unknown() {
        let whole = Load {
            process_cpu: Some(1),
            run_loop: Some(2),
            machine_cpu: Some(3),
            disk_busy: Some(0),
            disk_active: Some(5),
            disk: Some(Room { free: 6, total: 7 }),
            process_memory: Some(8),
            memory: Some(Room { free: 9, total: 10 }),
        };
        for load in [whole, Load::default()] {
            assert_eq!(from_wire(Some(&to_wire(&load))), load);
        }
        assert_eq!(from_wire(None), Load::default());
    }
}
