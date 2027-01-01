use std::cell::Cell;

use moonpool_core::{DiskSpace, TimeError};
use paros_journal::task::Kind;
use paros_metrics::{MemoryMetrics, check_definitions};

use super::*;

#[test]
fn the_definitions_are_sound() {
    let all: Vec<_> = definitions().collect();
    assert_eq!(check_definitions(&all), Ok(()));
}

/// promtool cannot see an alert that waits for a number which no machine has.
#[test]
fn the_alerts_read_the_numbers_of_a_machine() {
    let known: Vec<_> = definitions().map(paros_metrics_prometheus::name).collect();
    let alerts = include_str!("../../../../../monitoring/alerts.yml");
    let read: Vec<_> = alerts
        .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .filter(|word| word.starts_with("paros_"))
        .collect();
    assert_ne!(read.len(), 0);
    for name in read {
        assert!(known.iter().any(|one| one == name), "{name}");
    }
}

/// Each wait of a controller that can stay is in an alert. A new kind of wait has to
/// say here if it can.
#[test]
fn the_alerts_name_each_wait_that_can_stay() {
    let can_stay = |kind: &Kind| match kind {
        Kind::NoLeader
        | Kind::Matchmakers
        | Kind::LeaderBehind
        | Kind::Phase1Lost
        | Kind::NewConfigurationLost
        | Kind::NoSpare
        | Kind::NoSpareMatchmaker => true,
        // The election, the leader or the announcement of a spare mostly ends the first four soon.
        // The others are no waits.
        Kind::LeadershipMoves
        | Kind::Unsettled
        | Kind::GcNotEffective
        | Kind::SpareNotAdmitted
        | Kind::Steady
        | Kind::Configure
        | Kind::Retire
        | Kind::StepDown
        | Kind::RunHandover
        | Kind::Publish
        | Kind::Adopt
        | Kind::Release => false,
    };
    let alerts = include_str!("../../../../../monitoring/alerts.yml");
    let read = alerts.split("paros_journal_holding{reason=~\"").skip(1);
    let read = read.filter_map(|rest| rest.split('"').next());
    let mut read: Vec<_> = read.flat_map(|reasons| reasons.split('|')).collect();
    read.sort_unstable();
    let kinds = Kind::ALL.iter().filter(|kind| can_stay(kind));
    let mut stay: Vec<_> = kinds.map(|kind| kind.name()).collect();
    stay.sort_unstable();
    assert_eq!(read, stay);
}

/// A clock that a test moves.
#[derive(Clone, Default)]
struct Hand(std::rc::Rc<Cell<Duration>>);

impl LocalTimeProvider for Hand {
    async fn sleep(&self, _: Duration) -> Result<(), TimeError> {
        pending().await
    }

    fn now(&self) -> Duration {
        self.0.get()
    }

    fn timer(&self) -> Duration {
        self.now()
    }

    fn wall_clock(&self) -> Duration {
        self.now()
    }

    async fn timeout<F, T>(&self, _: Duration, future: F) -> Result<T, TimeError>
    where
        F: Future<Output = T>,
    {
        Ok(future.await)
    }
}

struct Open;

impl Called for Open {
    fn call(&self) -> &'static str {
        "Catalog.open"
    }
}

#[test]
fn a_caller_that_nobody_answers_is_a_dropped_one() {
    let (metrics, hand) = (MemoryMetrics::new(), Hand::default());
    let caller = Caller::of(&Open, &hand, &metrics);
    assert_eq!(metrics.total(CALLS_ACTIVE.definition()), 1);
    // Each outcome is there from the first call on, so that a rate of it starts
    // from zero.
    let ended = |outcome| metrics.value(CALLS.definition(), &["Catalog.open", outcome]);
    assert_eq!([OK, REFUSED, AGAIN, DROPPED].map(ended), [Some(0); 4]);
    hand.0.set(Duration::from_millis(7));
    drop(caller);
    assert_eq!(
        [OK, REFUSED, AGAIN, DROPPED].map(ended),
        [0, 0, 0, 1].map(Some)
    );
    assert_eq!(metrics.total(CALL_TIME.definition()), 7_000_000);
    assert_eq!(metrics.total(CALLS_ACTIVE.definition()), 0);
}

fn sample_of(process: u64, disk_free: Option<u64>) -> SystemSample {
    SystemSample {
        at: Duration::ZERO,
        process_cpu: Duration::from_nanos(process),
        cores: 4,
        machine_busy: Duration::ZERO,
        machine_total: Duration::from_nanos(50),
        run_loop_busy: None,
        process_resident_bytes: disk_free.map(|_| 30),
        machine_memory: None,
        disk: None,
        space: disk_free.map(|free_bytes| DiskSpace {
            total_bytes: 100,
            free_bytes,
        }),
    }
}

#[test]
fn a_counter_of_the_host_takes_what_came_since_the_last_reading() {
    let (metrics, mut host) = (MemoryMetrics::new(), Host::default());
    for (process, free) in [(5, 90), (12, 80)] {
        host.says(&metrics, &sample_of(process, Some(free)));
    }
    assert_eq!(metrics.value(PROCESS_CPU.definition(), &[]), Some(12));
    assert_eq!(metrics.value(DISK_FREE.definition(), &[]), Some(80));
    assert_eq!(metrics.value(PROCESS_MEMORY.definition(), &[]), Some(30));
    // A host that gives a smaller sum does not take the counter back.
    host.says(&metrics, &sample_of(3, None));
    assert_eq!(metrics.value(PROCESS_CPU.definition(), &[]), Some(12));
}

#[test]
fn the_traffic_takes_what_came_since_the_last_reading() {
    let (metrics, mut last) = (MemoryMetrics::new(), Traffic::default());
    for (sent, received) in [(5, 100), (12, 300)] {
        carried(&metrics, &mut last, Traffic { sent, received });
    }
    let of = |direction| metrics.value(NETWORK_TRAFFIC.definition(), &[direction]);
    assert_eq!((of("sent"), of("received")), (Some(12), Some(300)));
}

#[test]
fn what_the_host_does_not_know_has_no_series() {
    let metrics = MemoryMetrics::new();
    Host::default().says(&metrics, &sample_of(0, None));
    assert_eq!(metrics.families(), []);
}
