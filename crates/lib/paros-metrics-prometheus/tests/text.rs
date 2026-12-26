//! The names and the text of Prometheus.

use paros_metrics::{
    Counter, Definition, Gauge, MemoryMetrics, Unit, UpDown, check_definitions, contract,
};
use paros_metrics_prometheus::{name, text};

/// Reads one series back from the text, as a person would.
fn read(text: &str, metric: &'static Definition, labels: &[&'static str]) -> Option<i128> {
    let mut series = name(metric);
    if !labels.is_empty() {
        let pairs = metric.labels.iter().zip(labels);
        let pairs: Vec<_> = pairs.map(|(l, v)| format!("{l}=\"{v}\"")).collect();
        series = format!("{series}{{{}}}", pairs.join(","));
    }
    let line = text
        .lines()
        .find_map(|line| line.strip_prefix(&series)?.strip_prefix(' '))?;
    let digits = match metric.unit {
        // Nine decimals of a second are nanoseconds.
        Unit::Nanoseconds => {
            let (_, decimals) = line.split_once('.').expect("a time has decimals");
            assert_eq!(decimals.len(), 9, "{line}");
            line.replace('.', "")
        }
        Unit::Count | Unit::Bytes => line.to_owned(),
    };
    Some(digits.parse().expect("a number"))
}

#[test]
fn the_text_keeps_the_contract() {
    contract::check(MemoryMetrics::new, |metrics, definition, labels| {
        read(&text(&metrics.families()), definition, labels)
    });
}

static WRITES: Counter<2> = Counter::new(
    "a.store.writes",
    "Writes.\nBy \\ outcome.",
    Unit::Count,
    &["store", "outcome"],
);
static TIME: Counter = Counter::new("a.store.write.time", "Time.", Unit::Nanoseconds, &[]);
static HELD: UpDown = UpDown::new("a.calls.held", "Calls.", Unit::Count, &[]);
static DRIFT: UpDown = UpDown::new("a.drift", "Drift.", Unit::Nanoseconds, &[]);
static IDLE: Gauge = Gauge::new("a.idle", "Idle.", Unit::Nanoseconds, &[]);
static FREE: Gauge<1> = Gauge::new("a.disk.free", "Free.", Unit::Bytes, &["disk"]);
static DISK: Gauge<1> = Gauge::new("a.disk", "Disk.", Unit::Count, &["disk"]);

#[test]
fn the_text_is_the_format_of_prometheus() {
    let all = [
        WRITES.definition(),
        TIME.definition(),
        HELD.definition(),
        DRIFT.definition(),
        IDLE.definition(),
        FREE.definition(),
        DISK.definition(),
    ];
    assert_eq!(check_definitions(&all), Ok(()));

    let metrics = MemoryMetrics::new();
    WRITES.add(&metrics, ["node", "ok"], 3);
    WRITES.add(&metrics, ["node", "failed"], 0);
    TIME.add(&metrics, [], 1_050_000_007);
    HELD.change(&metrics, [], -2);
    DRIFT.change(&metrics, [], -1_500_000_000);
    IDLE.set(&metrics, [], 0);
    FREE.set(&metrics, ["C:\\ \"x\"\n"], u64::MAX);
    assert_eq!(
        text(&metrics.families()),
        r#"# HELP a_calls_held Calls.
# TYPE a_calls_held gauge
a_calls_held -2
# HELP a_disk_free_bytes Free.
# TYPE a_disk_free_bytes gauge
a_disk_free_bytes{disk="C:\\ \"x\"\n"} 18446744073709551615
# HELP a_drift_seconds Drift.
# TYPE a_drift_seconds gauge
a_drift_seconds -1.500000000
# HELP a_idle_seconds Idle.
# TYPE a_idle_seconds gauge
a_idle_seconds 0.000000000
# HELP a_store_write_time_seconds_total Time.
# TYPE a_store_write_time_seconds_total counter
a_store_write_time_seconds_total 1.050000007
# HELP a_store_writes_total Writes.\nBy \\ outcome.
# TYPE a_store_writes_total counter
a_store_writes_total{store="node",outcome="failed"} 0
a_store_writes_total{store="node",outcome="ok"} 3
"#
    );
    assert_eq!(text(&[]), "");
}
