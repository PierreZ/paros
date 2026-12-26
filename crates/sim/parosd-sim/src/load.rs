//! The judge of the load that a machine reports: how busy its disk is, and so on.
//!
//! The world keeps the last readings that it gave to each machine
//! (`SimContext::system_samples`), and the judge never believes the machine. In each
//! round of the health check, the load of each machine that answered must be the one
//! between two of its readings, one after the other, in one life:
//!
//! - **A share is true.** The part times the window gives it, to one thousandth.
//! - **An unknown number is unknown.** The simulator models no memory and, at most
//!   levels, no CPU. A disk has a size on half of the seeds ([`DiskSizes`]). These numbers must be absent: a zero would be a lie.
//! - **The load is new.** Once the faults stopped, it is the one of the last
//!   readings. While they run, a controller can stop for a long time in a round.
//!
//! `parosctl status` must give one of these loads too, and once the cell is whole, one
//! for each machine that answers. The load is in the memory of the controller only: a whole
//! cell that nobody uses writes nothing in the control journal ([`IDLE`]).

use std::collections::{BTreeMap, BTreeSet};
use std::net::IpAddr;
use std::time::Duration;

use async_trait::async_trait;
use moonpool_sim::{
    DiskCapacity, FaultContext, FaultInjector, RandomProvider, SimContext, SimulationResult,
    SystemSample,
};
use paros_control::cell::{Load, MachineId, View};
use parosctl::status::{MachineLine, MachineState};

use crate::planted::Break;
use crate::record::Record;

/// A machine told how busy its disk was in its last window.
pub(crate) const OF_A_WINDOW: &str = "load: the truth of the last window";

/// A machine told how busy its CPU was.
pub(crate) const OF_THE_CPU: &str = "load: the truth of a CPU";

/// A machine told how much space its disk has.
pub(crate) const OF_THE_SPACE: &str = "load: the truth of the space of a disk";

/// The whole cell did nothing for [`IDLE_FOR`], and the control journal did not grow.
pub(crate) const IDLE: &str = "load: an idle cell wrote nothing";

/// Many rounds of the health check.
pub(crate) const IDLE_FOR: Duration = Duration::from_secs(10);

/// A machine started a short time before, and has no window.
pub(crate) const NO_WINDOW: &str = "load: no share before two readings";

/// Gives a size to each disk, far above what a run writes: with no size, the
/// simulator tells no space.
pub(crate) struct DiskSizes;

#[async_trait]
impl FaultInjector for DiskSizes {
    fn name(&self) -> &'static str {
        "disk sizes"
    }

    async fn inject(&mut self, ctx: &FaultContext) -> SimulationResult<()> {
        // Swarm: on the other seeds the space is unknown.
        if !ctx.random().random_bool(0.5) {
            return Ok(());
        }
        for ip in ctx.process_ips() {
            // In waves, each window comes here.
            if ctx.disk_space(&ip)?.is_none() {
                let size = ctx.random().random_range(1..100) * 1_000_000_000;
                ctx.set_disk_capacity(&ip, Some(DiskCapacity::new(size)))?;
            }
        }
        Ok(())
    }
}

/// How many of the last loads of a machine are new. A machine that starts again
/// in a round has two of them before its first window.
const NEW: usize = 4;

/// When each life of each machine began: the time of the last reading before it.
#[derive(Default)]
pub(crate) struct Lives(BTreeMap<String, BTreeSet<Option<Duration>>>);

impl Lives {
    /// A life begins on the machine of `ctx`.
    pub(crate) fn begins(&mut self, ctx: &SimContext) {
        let last = readings(ctx, ctx.my_ip()).last().map(|last| last.at);
        let lives = self.0.entry(ctx.my_ip().to_owned()).or_default();
        lives.insert(last);
    }

    /// What the machine at `ip` knew after each reading of `kept`, the oldest first.
    fn states<'a>(&self, ip: &str, kept: &'a [SystemSample]) -> Vec<State<'a>> {
        let empty = BTreeSet::new();
        let lives = self.0.get(ip).unwrap_or(&empty);
        let mut states = Vec::new();
        if lives.contains(&None) {
            states.push(State::Nothing);
        }
        let mut before = states.last().copied();
        for now in kept {
            let state = match before {
                Some(State::One(last) | State::Window(_, last)) => State::Window(last, now),
                // The world forgot what came before the first one that it keeps.
                Some(State::Nothing) | None => State::One(now),
            };
            states.extend(before.map(|_| state));
            before = Some(state);
            if lives.contains(&Some(now.at)) {
                states.push(State::Nothing);
                before = Some(State::Nothing);
            }
        }
        states
    }
}

/// What a machine read when it gave a load.
#[derive(Clone, Copy, Debug)]
enum State<'a> {
    /// Nothing yet.
    Nothing,
    /// Its first reading.
    One(&'a SystemSample),
    /// Two, one after the other. The second one is the new one.
    Window(&'a SystemSample, &'a SystemSample),
}

impl State<'_> {
    /// Whether `load` is the truth of this state.
    fn is_told_by(self, load: &Load) -> bool {
        let (last, now) = match self {
            Self::Nothing => return *load == Load::default(),
            Self::One(now) => (None, now),
            Self::Window(last, now) => (Some(last), now),
        };
        // Whether `said` is what `sum` grew by, in thousandths of what `whole` grew by.
        let is_share = |said: Option<u32>, sum: Sum, whole: Sum| {
            let grew = |of: Sum| Some(of(now)?.as_nanos() - of(last?)?.as_nanos());
            match (said, grew(sum).zip(grew(whole))) {
                (Some(said), Some((part, whole))) => {
                    (u128::from(said) * whole).abs_diff(part * 1000) <= whole
                }
                (said, there) => said.is_none() && there.is_none(),
            }
        };
        let at: Sum = |one| Some(one.at);
        is_share(load.disk_busy, |one| Some(one.disk.as_ref()?.io_ticks), at)
            && is_share(load.process_cpu, |one| cpu(one.process_cpu), at)
            && is_share(load.run_loop, |one| cpu(one.run_loop_busy?), at)
            && is_share(
                load.machine_cpu,
                |one| cpu(one.machine_busy),
                |one| Some(one.machine_total),
            )
            && load.disk_active == now.disk.as_ref().map(|disk| disk.in_flight)
            && load.process_memory == now.process_resident_bytes
            && load.disk.map(|disk| (disk.free, disk.total))
                == now.space.map(|space| (space.free_bytes, space.total_bytes))
            && load.memory.map(|memory| (memory.free, memory.total))
                == (now.machine_memory).map(|memory| (memory.available_bytes, memory.total_bytes))
    }
}

/// A counter of a reading, or `None` when the host does not tell it.
type Sum = fn(&SystemSample) -> Option<Duration>;

/// A CPU time. A host that does not tell it gives zero.
fn cpu(sum: Duration) -> Option<Duration> {
    (sum > Duration::ZERO).then_some(sum)
}

/// The readings that the world gave to the machine at `ip`, the oldest first.
fn readings(ctx: &SimContext, ip: &str) -> Vec<SystemSample> {
    let ip: IpAddr = ip.parse().expect("the address of a machine");
    ctx.system_samples(ip)
}

/// What a wrong machine would say in the place of `load`.
fn planted(planted: Option<Break>, load: &Load) -> Load {
    let mut load = load.clone();
    match planted {
        // It divides by the time of two windows.
        Some(Break::LoadOfTwoWindows) => load.disk_busy = load.disk_busy.map(|share| share / 2),
        Some(Break::LoadSaysZero) => load.process_cpu = load.process_cpu.or(Some(0)),
        _ => {}
    }
    load
}

/// Why `load`, which the machine `id` gave a short time before, is not the truth.
/// `is_new` asks for one of its last loads.
fn lie(
    ctx: &SimContext,
    record: &Record,
    id: MachineId,
    load: &Load,
    is_new: bool,
) -> Option<String> {
    let Some(ip) = record.home_of(id) else {
        return Some(format!("load: no machine ever was {:x}", id.0));
    };
    let kept = readings(ctx, &ip);
    let is_told = record.with_lives(|lives| {
        let states = lives.states(&ip, &kept);
        let new = if is_new { NEW } else { states.len() };
        let mut new = states.iter().rev().take(new);
        new.any(|state| state.is_told_by(load))
    });
    (!is_told).then(|| format!("load: {ip} says {load:?}, and its readings do not"))
}

/// Judges the loads of a round of the health check that ended with `view`.
pub(crate) fn judge(ctx: &SimContext, record: &Record, view: &View, wrong: Option<Break>) {
    let is_new = record.is_quiet();
    for (id, seen) in view.machines() {
        // The report of a machine that missed this round is an older one.
        let Some(report) = seen.last().filter(|_| seen.missed() == 0) else {
            continue;
        };
        let load = planted(wrong, &report.load);
        if let Some(why) = lie(ctx, record, *id, &load, is_new) {
            record.red(why);
            continue;
        }
        record.count(match load.disk_busy {
            None => NO_WINDOW,
            Some(_) => OF_A_WINDOW,
        });
        if load.process_cpu.is_some() {
            record.count(OF_THE_CPU);
        }
        if load.disk.is_some() {
            record.count(OF_THE_SPACE);
        }
    }
}

/// Judges the loads that a `status` gives of the machines that the controller hears.
/// `is_new` when the last fault ended before the `status`: then they are new too.
pub(crate) fn judge_status(ctx: &SimContext, record: &Record, said: &[MachineLine], is_new: bool) {
    for line in said {
        let load = line.load.as_ref();
        // The numbers of another one are old, and the world can have forgotten them.
        let Some(load) =
            load.filter(|_| line.state == MachineState::Answers && line.heard != Some(false))
        else {
            continue;
        };
        if let Some(why) = lie(ctx, record, line.id, load, is_new) {
            record.red(format!("status: {why}"));
        }
    }
}

/// Takes the loads out of `said`, and gives the first machine that answers with no
/// share of its disk. Each one of a whole cell has it.
pub(crate) fn take(said: &mut [MachineLine]) -> Option<String> {
    let mut missing = None;
    for line in said {
        let load = line.load.take();
        let knows = load.is_some_and(|load| load.disk_busy.is_some());
        if line.state == MachineState::Answers && !knows {
            missing.get_or_insert(line.socket);
        }
    }
    missing.map(|at| format!("status gives no load of {at}"))
}

#[cfg(test)]
mod tests {
    use moonpool_sim::DiskCounters;

    use super::*;

    fn reading(at: u64, worked: u64) -> SystemSample {
        SystemSample {
            at: Duration::from_secs(at),
            process_cpu: Duration::ZERO,
            cores: 1,
            machine_busy: Duration::ZERO,
            machine_total: Duration::from_secs(at),
            run_loop_busy: Some(Duration::ZERO),
            process_resident_bytes: None,
            machine_memory: None,
            disk: Some(DiskCounters {
                device: String::new(),
                io_ticks: Duration::from_millis(worked),
                in_flight: 0,
                reads: 0,
                writes: 0,
                read_bytes: 0,
                write_bytes: 0,
                read_time: Duration::ZERO,
                write_time: Duration::ZERO,
            }),
            space: None,
        }
    }

    fn says(share: Option<u32>) -> Load {
        Load {
            disk_busy: share,
            disk_active: Some(0),
            ..Load::default()
        }
    }

    #[test]
    fn a_window_never_crosses_a_life() {
        // The second life begins after the reading at 10.
        let begun = BTreeSet::from([None, Some(Duration::from_secs(10))]);
        let lives = Lives(BTreeMap::from([("m".to_owned(), begun)]));
        let kept = [
            reading(5, 0),
            reading(10, 500),
            reading(20, 5500),
            reading(25, 5500),
        ];
        let states = lives.states("m", &kept);
        let told = |load: &Load| {
            let states = states.iter().enumerate();
            let told = states.filter(|(_, state)| state.is_told_by(load));
            told.map(|(n, _)| n).collect::<Vec<_>>()
        };
        assert_eq!(told(&Load::default()), [0, 3]);
        assert_eq!(told(&says(None)), [1, 4]);
        assert_eq!(told(&says(Some(100))), [2]);
        assert_eq!(told(&says(Some(0))), [5]);
        assert_eq!(
            told(&says(Some(500))),
            [0; 0],
            "half of the time between two lives"
        );
    }

    #[test]
    fn the_first_reading_that_the_world_keeps_has_no_window() {
        let kept = [reading(5, 0), reading(10, 500)];
        let lives = Lives::default();
        let states = lives.states("m", &kept);
        assert_eq!(states.len(), 1);
        assert!(states[0].is_told_by(&says(Some(100))));
        let zero = Load {
            process_cpu: Some(0),
            ..says(Some(100))
        };
        assert!(!states[0].is_told_by(&zero), "nobody knows the CPU");
    }
}
