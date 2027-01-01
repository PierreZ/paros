//! The judge of the load that a machine reports: how busy its disk is, and so on.
//!
//! The world keeps the last readings that it gave to each machine
//! (`SimContext::system_samples`), and the judge never believes the machine. The
//! load in each report that the health check gets must be the one
//! between two of its readings, one after the other, in one life:
//!
//! - **A share is true.** The part times the window gives it, to one thousandth.
//! - **An unknown number is unknown.** The simulator models no memory and, at most
//!   levels, no CPU. A disk has a size on half of the seeds ([`DiskSizes`]). These numbers must be absent: a zero would be a lie.
//! - **The load is new.** Once the faults stopped, the machine had it at some time since
//!   the controller ended its ask before this one, or since the start of its reign or of the
//!   machine when there is none ([`HeardLoads`]). It is also one of the last [`NEW`] loads of
//!   the machine: no value of the run bounds the time between two asks. While the faults run,
//!   a report can be late.
//!
//! `parosctl <thing> status` must give one of these loads too. After the last fault, it is one
//! that a controller had while `status` ran, and one of the last [`NEW`] of the machine. Once
//! the cell is whole, `status` gives one for each machine that answers. The load is in the memory of the controller only: a whole
//! cell that nobody uses writes nothing in the control journal ([`IDLE`]).

use std::collections::BTreeMap;
use std::net::IpAddr;
use std::time::Duration;

use async_trait::async_trait;
use election_sim::event::Life;
use moonpool_sim::{
    DiskCapacity, FaultContext, FaultInjector, RandomProvider, SimContext, SimulationResult,
    SystemSample,
};
use paros_control::cell::{Load, MachineId, Report};
use parosctl::status::{MachineLine, MachineState};

use crate::planted::Break;
use crate::record::Record;

/// A machine told how busy its disk was in its last window.
pub(crate) const OF_A_WINDOW: &str = "load: the truth of the last window";

/// A machine told how busy its CPU was.
pub(crate) const OF_THE_CPU: &str = "load: the truth of a CPU";

/// A machine told how much space its disk has.
pub(crate) const OF_THE_SPACE: &str = "load: the truth of the space of a disk";

/// Nobody used the whole cell between the looks that prove it settled, and the control
/// journal did not grow.
pub(crate) const IDLE: &str = "load: an idle cell wrote nothing";

/// A machine started a short time before, and has no window.
pub(crate) const NO_WINDOW: &str = "load: no share before two readings";

/// How many of the last loads of a machine are new. A machine that starts again
/// in a round has two of them before its first window.
///
/// It is a fixed bound on the age of a load: a controller may keep the last report, or wait for
/// an answer, for any time.
const NEW: usize = 4;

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

/// The loads that the controllers of the cell heard. A controller has one ask at a time for
/// a machine, and keeps the load of the last report.
#[derive(Default)]
pub(crate) struct HeardLoads {
    /// When the last ask of each machine by each controller ended, in its reign now.
    ended: BTreeMap<(Life, MachineId), Duration>,
    /// The term of the last reign of each controller, and when it did its first step: it asks
    /// nobody before.
    began: BTreeMap<Life, (u64, Duration)>,
    /// When each machine first ran with its id: it gave no report before.
    born: BTreeMap<MachineId, Duration>,
    /// The load of each report of a machine, and when a controller took it. The oldest is
    /// first.
    taken: BTreeMap<MachineId, Vec<(Duration, Load)>>,
}

impl HeardLoads {
    /// A machine starts with the id `machine` at `now`.
    pub(crate) fn runs(&mut self, machine: MachineId, now: Duration) {
        self.born.entry(machine).or_insert(now);
    }

    /// The controller of `life` does a step at `now`, and has the turn of `term`. The asks of
    /// an earlier reign ended with it.
    pub(crate) fn steps(&mut self, life: Life, term: u64, now: Duration) {
        if self.began.get(&life).is_none_or(|(last, _)| *last != term) {
            self.began.insert(life, (term, now));
            self.ended.retain(|(of, _), _| *of != life);
        }
    }

    /// An ask of `machine` by the controller of `life` ends at `now`, with `load` when it
    /// brought a report. Returns a time at or before the start of the ask.
    pub(crate) fn hears(
        &mut self,
        life: Life,
        machine: MachineId,
        now: Duration,
        load: Option<&Load>,
    ) -> Duration {
        let taken = load.map(|load| (now, load.clone()));
        self.taken.entry(machine).or_default().extend(taken);
        let before = self.ended.insert((life, machine), now);
        let began = self.began.get(&life).map(|(_, at)| *at);
        let born = self.born.get(&machine).copied();
        before.or(began.max(born)).unwrap_or_default()
    }

    /// Whether a controller had `load` of `machine` at some time since `asked`: it took the
    /// report since then, or it was the last one before.
    fn had(&self, machine: MachineId, load: &Load, asked: Duration) -> bool {
        let taken = self.taken.get(&machine).map_or(&[][..], Vec::as_slice);
        let first = taken.partition_point(|(at, _)| *at <= asked);
        let had = &taken[first.saturating_sub(1)..];
        had.iter().any(|(_, one)| one == load)
    }
}

/// When each life of each machine began, by the time of the last reading before it.
#[derive(Default)]
pub(crate) struct Lives(BTreeMap<String, BTreeMap<Option<Duration>, Duration>>);

impl Lives {
    /// A life begins on the machine of `ctx` at `now`.
    pub(crate) fn begins(&mut self, ctx: &SimContext, now: Duration) {
        let last = readings(ctx, ctx.my_ip()).last().map(|last| last.at);
        let lives = self.0.entry(ctx.my_ip().to_owned()).or_default();
        lives.entry(last).or_insert(now);
    }

    /// What the machine at `ip` knew after each reading of `kept`, the oldest first, and
    /// since when.
    fn states<'a>(&self, ip: &str, kept: &'a [SystemSample]) -> Vec<(Duration, State<'a>)> {
        let empty = BTreeMap::new();
        let lives = self.0.get(ip).unwrap_or(&empty);
        let mut states = Vec::new();
        if let Some(began) = lives.get(&None) {
            states.push((*began, State::Nothing));
        }
        let mut before = states.last().map(|(_, state)| *state);
        for now in kept {
            let state = match before {
                Some(State::One(last) | State::Window(_, last)) => State::Window(last, now),
                // The world forgot what came before the first one that it keeps.
                Some(State::Nothing) | None => State::One(now),
            };
            states.extend(before.map(|_| (now.at, state)));
            before = Some(state);
            if let Some(began) = lives.get(&Some(now.at)) {
                states.push((*began, State::Nothing));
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

/// Why `load`, which the machine `id` gave, is not the truth: it is no load that is new since
/// `asked` ([`new_since`]), or the machine never had it when that is `None`.
fn lie(
    ctx: &SimContext,
    record: &Record,
    id: MachineId,
    load: &Load,
    asked: Option<Duration>,
) -> Option<String> {
    let Some(ip) = record.home_of(id) else {
        return Some(format!("load: no machine ever was {:x}", id.0));
    };
    let kept = readings(ctx, &ip);
    let is_told = record.with_lives(|lives| {
        let states = lives.states(&ip, &kept);
        let new = asked.map_or(0, |asked| new_since(&states, asked));
        let mut new = states[new..].iter();
        new.any(|(_, state)| state.is_told_by(load))
    });
    (!is_told).then(|| format!("load: {ip} says {load:?}, and its readings do not"))
}

/// The first of `states` that is new for an ask after `asked`: the machine still had it then,
/// and it is one of the last [`NEW`].
fn new_since(states: &[(Duration, State<'_>)], asked: Duration) -> usize {
    had_since(states, asked).max(states.len().saturating_sub(NEW))
}

/// The first of `states` that the machine still had at `asked`, or after it.
fn had_since(states: &[(Duration, State<'_>)], asked: Duration) -> usize {
    // A life that begins has two of them at one time: nothing, until its first reading.
    let before = states.partition_point(|(since, _)| *since < asked);
    before.saturating_sub(1)
}

/// Judges the load in a report that the controller took. It asked for it after `asked`.
pub(crate) fn judge(
    ctx: &SimContext,
    record: &Record,
    report: &Report,
    asked: Duration,
    wrong: Option<Break>,
) {
    let load = planted(wrong, &report.load);
    let asked = record.is_quiet().then_some(asked);
    if let Some(why) = lie(ctx, record, report.machine, &load, asked) {
        record.red(why);
        return;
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

/// Judges the loads that a `status` gives of the machines that the controller hears.
/// `asked` is the start of the `status`, when the last fault ended before it: then each load is
/// one that a controller had since, and one of the last [`NEW`] of its machine.
pub(crate) fn judge_status(
    ctx: &SimContext,
    record: &Record,
    said: &[MachineLine],
    asked: Option<Duration>,
) {
    for line in said {
        let load = line.load.as_ref();
        // The numbers of another one are old, and the world can have forgotten them.
        let Some(load) = load.filter(|_| line.heard == Some(true)) else {
            continue;
        };
        let had =
            asked.is_none_or(|asked| record.with_heard(|heard| heard.had(line.id, load, asked)));
        let unheard = (!had).then(|| {
            let at = line.socket;
            format!("load: {at} has {load:?}, and the controller had no such load")
        });
        // The controller can have taken it at any time before the start, so only its age counts.
        let new = asked.map(|_| Duration::ZERO);
        if let Some(why) = unheard.or_else(|| lie(ctx, record, line.id, load, new)) {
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
    use moonpool_sim::{DiskCounters, Providers as _, SystemProvider as _, TimeProvider as _};
    use parosd::Found;

    use super::*;
    use crate::program::tests::in_a_run;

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

    fn secs(seconds: u64) -> Duration {
        Duration::from_secs(seconds)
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
        let begun = BTreeMap::from([(None, secs(1)), (Some(secs(10)), secs(18))]);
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
            let told = states.filter(|(_, (_, state))| state.is_told_by(load));
            told.map(|(n, _)| n).collect::<Vec<_>>()
        };
        // The old life had its last load until the new one began.
        assert_eq!(had_since(&states, secs(17)), 2);
        assert_eq!(had_since(&states, secs(19)), 3);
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
    fn a_report_has_a_load_of_the_time_of_its_ask() {
        let kept = [
            reading(5, 0),
            reading(10, 500),
            reading(15, 2500),
            reading(20, 2500),
        ];
        let lives = Lives(BTreeMap::from([(
            "m".to_owned(),
            BTreeMap::from([(None, secs(1))]),
        )]));
        let states = lives.states("m", &kept);
        let told = |share, asked| {
            let mut new = states[had_since(&states, secs(asked))..].iter();
            new.any(|(_, state)| state.is_told_by(&says(Some(share))))
        };
        // The machine had 400 thousandths from 15 to 20.
        assert!(told(400, 16) && told(400, 20));
        assert!(!told(400, 21), "a reading came before the ask");
        assert!(!told(100, 16), "two readings came before the ask");
        assert!(told(0, 16) && told(0, 21));
    }

    #[test]
    fn a_new_load_is_one_of_the_last_four() {
        let states: Vec<_> = (0..6).map(|n| (secs(n), State::Nothing)).collect();
        assert_eq!(new_since(&states, secs(5)), 4, "the ask bounds it");
        assert_eq!(new_since(&states, Duration::ZERO), 2, "the count bounds it");
        assert_eq!(new_since(&states[..3], Duration::ZERO), 0);
    }

    /// A machine that read its counters at each second from 1 to `last`, after the faults. It
    /// still says what it knew after the first one: no share. Gives what the judges say of a
    /// report whose ask began at `asked`, and of a `status` that ran after `asked`.
    async fn old_load(ctx: &SimContext, last: u64, asked: u64) -> [Vec<String>; 2] {
        let (record, id) = (Record::of(ctx), MachineId(1));
        record.quiet(ctx);
        let found = Found::New {
            damaged: false,
            stores: 0,
        };
        record.finds(ctx, id, found);
        let began = ctx.time().now();
        record.with_lives(|lives| lives.begins(ctx, began));
        let mut first = None;
        for _ in 1..=last {
            ctx.time().sleep(secs(1)).await.expect("the run goes on");
            let now = ctx.providers().system().sample("").expect("a reading");
            first.get_or_insert(now);
        }
        let first = first.expect("one reading");
        let load = Load {
            disk_active: first.disk.map(|disk| disk.in_flight),
            ..Load::default()
        };
        let asked = began + secs(asked) + Duration::from_millis(500);
        let report = Report {
            machine: id,
            position: None,
            runs: Duration::ZERO,
            tasks: BTreeMap::new(),
            decided: BTreeMap::new(),
            holds: BTreeMap::new(),
            load: load.clone(),
        };
        judge(ctx, &record, &report, asked, None);
        let of_report = record.reds();
        // The controller took it after the start of the `status`.
        let now = ctx.time().now();
        record.with_heard(|heard| heard.hears(Life::default(), id, now, Some(&load)));
        let line = MachineLine {
            id,
            socket: "10.0.0.1:1".parse().expect("an address"),
            state: MachineState::Answers,
            heard: Some(true),
            journals: None,
            controller: false,
            load: Some(load),
        };
        judge_status(ctx, &record, &[line], Some(asked));
        let of_status = record.reds().split_off(of_report.len());
        [of_report, of_status]
    }

    #[test]
    fn the_judges_accept_the_load_that_the_machine_still_had_at_the_ask() {
        in_a_run(|ctx| {
            Box::pin(async move {
                let told = old_load(&ctx, 3, 1).await;
                assert_eq!(told, [const { Vec::<String>::new() }; 2]);
                Ok(())
            })
        });
    }

    #[test]
    fn the_judge_of_the_reports_refuses_a_load_from_before_the_ask() {
        in_a_run(|ctx| {
            Box::pin(async move {
                // It is one of the last four, and another reading came before the ask.
                let [report, status] = old_load(&ctx, 3, 2).await;
                assert!(report[0].contains("its readings do not"), "{report:?}");
                assert_eq!(status, Vec::<String>::new(), "the controller took it now");
                Ok(())
            })
        });
    }

    #[test]
    fn the_judges_refuse_a_load_of_too_many_readings_ago_after_a_long_ask() {
        in_a_run(|ctx| {
            Box::pin(async move {
                let [report, status] = old_load(&ctx, 5, 1).await;
                assert!(report[0].contains("its readings do not"), "{report:?}");
                assert!(status[0].contains("status: load:"), "{status:?}");
                Ok(())
            })
        });
    }

    #[test]
    fn a_status_gives_a_load_that_the_controller_had_while_it_ran() {
        let (one, other, m) = (Life::default(), says(Some(2)), MachineId(7));
        let mut heard = HeardLoads::default();
        heard.runs(m, Duration::ZERO);
        heard.steps(one, 1, secs(1));
        assert_eq!(heard.hears(one, m, secs(2), Some(&says(Some(1)))), secs(1));
        assert_eq!(heard.hears(one, m, secs(3), Some(&other)), secs(2));
        assert_eq!(heard.hears(one, m, secs(4), None), secs(3));
        assert_eq!(heard.hears(one, m, secs(6), Some(&says(Some(3)))), secs(4));
        // A new reign of the same life, and a machine that is younger than the reign.
        let mut again = HeardLoads::default();
        again.steps(one, 1, secs(1));
        again.hears(one, m, secs(2), None);
        again.steps(one, 2, secs(9));
        again.steps(one, 2, secs(10));
        assert_eq!(again.hears(one, m, secs(11), None), secs(9));
        again.runs(MachineId(8), secs(20));
        assert_eq!(again.hears(one, MachineId(8), secs(21), None), secs(20));
        let had = |share, asked| heard.had(m, &says(Some(share)), secs(asked));
        // The last one before the start, and each one after it.
        assert!(had(2, 5) && had(3, 5));
        assert!(!had(1, 5), "a newer one came before the start");
        assert!(!had(2, 7));
        assert!(!heard.had(MachineId(8), &other, secs(5)), "nobody heard it");
    }

    #[test]
    fn the_first_reading_that_the_world_keeps_has_no_window() {
        let kept = [reading(5, 0), reading(10, 500)];
        let lives = Lives::default();
        let states = lives.states("m", &kept);
        assert_eq!(states.len(), 1);
        assert!(states[0].1.is_told_by(&says(Some(100))));
        let zero = Load {
            process_cpu: Some(0),
            ..says(Some(100))
        };
        assert!(!states[0].1.is_told_by(&zero), "nobody knows the CPU");
    }
}
