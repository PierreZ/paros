//! How `status` prints the load of a node: in the line of a node of the cell, in the
//! section of one node, and in the JSON. A number that the node did not
//! measure is absent, `not measured` or `null`, and never zero. It is not `unknown`: that
//! word says that a longer `--timeout` can help.

use paros_control::cell::{Load, Room};
use serde_json::{Value as Json, json};

use super::{MachineLine, MachineState};

/// Whether the numbers of `line` are from before the controller stopped hearing the
/// node: they come from its health check.
fn is_old(line: &MachineLine) -> bool {
    line.state != MachineState::Answers || line.is_unheard()
}

/// What the line of a node that is up says of its load. The numbers of another one
/// are old, and only the section of the node gives them.
pub(super) fn facts(line: &MachineLine) -> Vec<String> {
    let Some(load) = line.load.as_ref().filter(|_| !is_old(line)) else {
        return Vec::new();
    };
    let share = |name, share: Option<u32>| share.map(|share| format!("{name} {}", percent(share)));
    let free = load.disk.map(|disk| format!("{} free", bytes(disk.free)));
    let all = [
        share("cpu", load.process_cpu),
        share("disk", load.disk_busy),
        free,
    ];
    all.into_iter().flatten().collect()
}

/// The section of the load of one node: its title, and a value for each name.
pub(super) fn section(line: &MachineLine) -> Option<(&'static str, [(&'static str, String); 8])> {
    let load = line.load.as_ref()?;
    let title = if is_old(line) {
        "Load, when the controller last heard the node"
    } else {
        "Load"
    };
    let share = |share: Option<u32>| share.map_or_else(not_measured, percent);
    let room = |room: Option<Room>| {
        room.map_or_else(not_measured, |room| {
            format!("{} free of {}", bytes(room.free), bytes(room.total))
        })
    };
    let of_one_core = |share| format!("{} of one core", percent(share));
    let lines = [
        (
            "CPU of parosd",
            load.process_cpu.map_or_else(not_measured, of_one_core),
        ),
        ("Run loop of parosd", share(load.run_loop)),
        ("CPU of the machine", share(load.machine_cpu)),
        ("Disk busy", share(load.disk_busy)),
        (
            "Disk operations",
            load.disk_active
                .map_or_else(not_measured, |count| format!("{count} at this time")),
        ),
        ("Disk space", room(load.disk)),
        (
            "Memory of parosd",
            load.process_memory.map_or_else(not_measured, bytes),
        ),
        ("Memory of the machine", room(load.memory)),
    ];
    Some((title, lines))
}

/// The load of `line`. `null` when no controller gave one.
pub(super) fn json(line: &MachineLine) -> Json {
    let Some(load) = &line.load else {
        return Json::Null;
    };
    let Load {
        process_cpu,
        run_loop,
        machine_cpu,
        disk_busy,
        disk_active,
        disk,
        process_memory,
        memory,
    } = load;
    let percent = |share: &Option<u32>| share.map(|share| f64::from(share) / 10.0);
    let room = |room: &Option<Room>| {
        room.map(|room| json!({ "free_bytes": room.free, "total_bytes": room.total }))
    };
    json!({
        "is_old": is_old(line),
        "parosd_cpu_percent": percent(process_cpu),
        "parosd_run_loop_percent": percent(run_loop),
        "machine_cpu_percent": percent(machine_cpu),
        "disk_busy_percent": percent(disk_busy),
        "disk_operations": disk_active,
        "disk": room(disk),
        "parosd_memory_bytes": process_memory,
        "memory": room(memory),
    })
}

fn not_measured() -> String {
    "not measured".to_owned()
}

/// A share in thousandths, as a person reads it. Some work is never `0%`.
fn percent(share: u32) -> String {
    match share {
        0 => "0%".to_owned(),
        1..10 => "<1%".to_owned(),
        share => format!("{}%", share / 10),
    }
}

/// `count` bytes, in the unit of `df -H`: a disk is sold in these.
fn bytes(count: u64) -> String {
    let units = ["kB", "MB", "GB", "TB"];
    let mut unit = "B";
    let (mut whole, mut tenths) = (count, 0);
    for next in units {
        if whole < 1000 {
            break;
        }
        (whole, tenths, unit) = (whole / 1000, whole % 1000 / 100, next);
    }
    // Three digits are enough for a person.
    if unit == "B" || whole >= 100 {
        return format!("{whole} {unit}");
    }
    format!("{whole}.{tenths} {unit}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_number_has_a_short_form() {
        let sizes = [
            0,
            999,
            1000,
            28_991_029_248,
            270_553_174_016,
            9_999_999_999_999,
        ];
        let sizes = sizes.map(bytes);
        assert_eq!(
            sizes,
            ["0 B", "999 B", "1.0 kB", "28.9 GB", "270 GB", "9.9 TB"]
        );
        let shares = [0, 1, 9, 10, 999, 2800].map(percent);
        assert_eq!(shares, ["0%", "<1%", "<1%", "1%", "99%", "280%"]);
    }
}
