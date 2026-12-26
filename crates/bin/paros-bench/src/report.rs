//! What a run measured, as text for a person and as JSON for a program.
//!
//! The JSON keeps the count of each latency, so [`Report::add`] merges the
//! reports of several programs with no loss: a percentile of the sum is the one of
//! every record of every program.

use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

use hdrhistogram::Histogram;
use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};

use crate::float;
use crate::host::Host;

/// A latency that a report names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Quantile {
    /// Half of the records are faster.
    P50,
    /// 90 % of them are.
    P90,
    /// 99 % of them are.
    P99,
    /// 99.9 % of them are.
    P999,
    /// The slowest record.
    Max,
}

impl Quantile {
    /// Each one, the fastest first.
    pub const ALL: [Self; 5] = [Self::P50, Self::P90, Self::P99, Self::P999, Self::Max];

    /// Its name in a report and in a limit.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::P50 => "p50",
            Self::P90 => "p90",
            Self::P99 => "p99",
            Self::P999 => "p99.9",
            Self::Max => "max",
        }
    }

    fn part(self) -> f64 {
        match self {
            Self::P50 => 0.5,
            Self::P90 => 0.9,
            Self::P99 => 0.99,
            Self::P999 => 0.999,
            Self::Max => 1.0,
        }
    }
}

/// The longest latency that a report tells from a longer one.
const LONGEST: Duration = Duration::from_hours(1);

/// The latencies of the records, with three figures.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "Vec<(u64, u64)>", into = "Vec<(u64, u64)>")]
struct Latencies(Histogram<u64>);

impl Default for Latencies {
    fn default() -> Self {
        let most = u64::try_from(LONGEST.as_nanos()).unwrap_or(u64::MAX);
        Self(Histogram::new_with_bounds(1, most, 3).expect("the bounds are valid"))
    }
}

/// Each latency in nanoseconds with its count, in the order of the latencies.
impl From<Latencies> for Vec<(u64, u64)> {
    fn from(Latencies(all): Latencies) -> Self {
        let counts = all.iter_recorded();
        counts
            .map(|one| (one.value_iterated_to(), one.count_at_value()))
            .collect()
    }
}

impl TryFrom<Vec<(u64, u64)>> for Latencies {
    type Error = String;

    fn try_from(counts: Vec<(u64, u64)>) -> Result<Self, String> {
        let mut latencies = Self::default();
        for (nanos, count) in counts {
            let recorded = latencies.0.record_n(nanos, count);
            recorded.map_err(|_| format!("{nanos} ns is no latency of a report"))?;
        }
        Ok(latencies)
    }
}

/// The records of one kind of call. A record counts here when its planned time is
/// after the warm-up.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Numbers {
    /// The answers that are not `Ok`, by their kind, and as
    /// [`Numbers::NOT_WRITTEN`] the records that no answer said are written. They
    /// count from the start of the run, also in the warm-up.
    pub errors: BTreeMap<String, u64>,
    /// The records that no answer said are written.
    lost: u64,
    /// The records whose answer came between the end of the warm-up and the end of
    /// the plan, whenever they were planned. They give the rate.
    in_time: u64,
    /// The records that are written.
    latencies: Latencies,
}

impl Numbers {
    /// The kind of error of a planned record that is not known to be in the journal.
    pub const NOT_WRITTEN: &'static str = "NotWritten";

    /// Counts a record that took `latency`.
    pub fn record(&mut self, latency: Duration) {
        let nanos = u64::try_from(latency.as_nanos()).unwrap_or(u64::MAX);
        self.latencies.0.saturating_record(nanos.max(1));
    }

    /// Counts `count` records that never had an answer. They are slower than every
    /// other one.
    pub fn lose(&mut self, count: u64) {
        self.lost += count;
    }

    /// Counts `count` records whose answer came in the time that gives the rate.
    pub fn answer_in_time(&mut self, count: u64) {
        self.in_time += count;
    }

    /// Counts `count` errors of `kind`.
    pub fn error(&mut self, kind: &str, count: u64) {
        if count > 0 {
            *self.errors.entry(kind.to_owned()).or_default() += count;
        }
    }

    /// The records that are written.
    #[must_use]
    pub fn records(&self) -> u64 {
        self.latencies.0.len()
    }

    /// The errors of every kind.
    #[must_use]
    pub fn errors(&self) -> u64 {
        self.errors.values().sum()
    }

    /// The latency `quantile` in milliseconds, or `None` with no record. It has no
    /// end when so many records are not written.
    #[must_use]
    pub fn latency(&self, quantile: Quantile) -> Option<f64> {
        let (written, all) = (self.records(), self.records() + self.lost);
        // The record that `quantile` names, from 1, among all of them.
        let place = (quantile.part() * float(all)).ceil().max(1.0);
        if all == 0 {
            return None;
        }
        if place > float(written) {
            return Some(f64::INFINITY);
        }
        let nanos = self.latencies.0.value_at_quantile(place / float(written));
        Some(float(nanos) / 1e6)
    }

    /// How many records took longer than `latency`. One that is not written did.
    #[must_use]
    pub fn above(&self, latency: Duration) -> u64 {
        let limit = latency.as_nanos();
        let slower = self.latencies.0.iter_recorded();
        let slower = slower.filter(|one| u128::from(one.value_iterated_to()) > limit);
        slower.map(|one| one.count_at_value()).sum::<u64>() + self.lost
    }

    /// Adds the records and the errors of `other`.
    pub fn add(&mut self, other: &Self) {
        for (kind, count) in &other.errors {
            self.error(kind, *count);
        }
        self.lost += other.lost;
        self.in_time += other.in_time;
        // It fails only for a value past the bounds, and the bounds are equal.
        let _ = self.latencies.0.add(&other.latencies.0);
    }
}

/// What a run does. Only the reports of equal ones add.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Shape {
    /// The name of the load.
    pub load: String,
    /// The writers, each one on a journal of its own.
    pub writers: u32,
    /// The bytes of a record.
    pub record_bytes: usize,
    /// The planned records of each second, of all the writers.
    pub rate: u32,
    /// The time before the first record that counts, in milliseconds.
    pub warmup_ms: u64,
    /// The time in which a planned record counts, in milliseconds.
    pub duration_ms: u64,
}

/// What names one run, and where it ran.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Source {
    /// The seed of the records and of their times.
    pub seed: u64,
    /// The journals that it wrote.
    pub journals: Vec<String>,
    /// The nodes of the cell that the program asked.
    pub nodes: Vec<String>,
    /// The commit of `paros-bench`, when it is known.
    pub commit: Option<String>,
    /// The host of `paros-bench`, when it is known.
    pub host: Option<Host>,
}

/// What a run read back.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Check {
    /// The records that are right.
    pub records: u64,
    /// What is wrong with the journals, or why nobody could read them.
    pub wrong: Vec<String>,
}

/// The result of a run, or of several that ran at the same time.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Report {
    /// The run of each program.
    pub runs: Vec<Source>,
    /// What each one did.
    pub shape: Shape,
    /// The writes.
    pub write: Numbers,
    /// Why a writer stopped before the end of its plan.
    pub stopped: Vec<String>,
    /// The read of every record after the writes.
    pub check: Check,
}

impl Report {
    /// The written records of each second, by the time of their answers: from the
    /// end of the warm-up to the end of the plan.
    #[must_use]
    pub fn records_per_second(&self) -> f64 {
        float(self.write.in_time) * 1000.0 / float(self.shape.duration_ms.max(1))
    }

    /// Whether no writer had to stop and every record that was read back is right.
    /// A run with errors can be good, also one that had no time for all its records.
    #[must_use]
    pub fn good(&self) -> bool {
        self.stopped.is_empty() && self.check.wrong.is_empty()
    }

    /// The written bytes of each second.
    #[must_use]
    pub fn bytes_per_second(&self) -> f64 {
        self.records_per_second() * float(self.shape.record_bytes as u64)
    }

    /// Adds the report of a program that ran at the same time.
    ///
    /// # Errors
    ///
    /// The other program did something else, or it is the same run: a sum has no
    /// meaning.
    pub fn add(&mut self, other: Self) -> Result<(), String> {
        if self.shape != other.shape {
            let (one, two) = (&self.shape, &other.shape);
            return Err(format!("the runs are not equal: {one}, and {two}"));
        }
        let mut journals = self.runs.iter().flat_map(|run| &run.journals);
        let twice = |name: &&String| other.runs.iter().any(|run| run.journals.contains(name));
        if let Some(name) = journals.find(twice) {
            return Err(format!("this run is there two times: it wrote {name}"));
        }
        self.runs.extend(other.runs);
        self.write.add(&other.write);
        self.stopped.extend(other.stopped);
        self.check.records += other.check.records;
        self.check.wrong.extend(other.check.wrong);
        Ok(())
    }

    /// The JSON of the report: its parts, and under `summary` the numbers that
    /// follow from them. A latency with no end is `null`. [`Report::parse`] reads it.
    ///
    /// # Errors
    ///
    /// Never for a report: its keys are text.
    pub fn json(&self) -> serde_json::Result<Json> {
        let latency = |one: Quantile| (one.name().to_owned(), json!(self.write.latency(one)));
        let latencies: serde_json::Map<_, _> = Quantile::ALL.into_iter().map(latency).collect();
        let mut report = serde_json::to_value(self)?;
        report["summary"] = json!({
            "write": {
                "records": self.write.records(),
                "errors": self.write.errors(),
                "records_per_second": self.records_per_second(),
                "bytes_per_second": self.bytes_per_second(),
                "latency_ms": latencies,
            },
        });
        Ok(report)
    }

    /// Reads the text of a [`Report::json`].
    ///
    /// # Errors
    ///
    /// It is no such text.
    pub fn parse(text: &str) -> serde_json::Result<Self> {
        serde_json::from_str(text)
    }
}

impl fmt::Display for Shape {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            load,
            writers,
            record_bytes,
            rate,
            ..
        } = self;
        let seconds = |ms: u64| Duration::from_millis(ms);
        let s = if *writers == 1 { "" } else { "s" };
        write!(
            f,
            "{load}, {writers} writer{s}, {rate} records/s of {record_bytes} bytes, {:?} after {:?} of warm-up",
            seconds(self.duration_ms),
            seconds(self.warmup_ms)
        )
    }
}

impl fmt::Display for Report {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let several @ 2.. = self.runs.len() {
            write!(f, "{several} programs, each one: ")?;
        }
        writeln!(f, "{}", self.shape)?;
        for run in &self.runs {
            writeln!(f, "Run with seed {}:", run.seed)?;
            writeln!(f, "  journals  {}", run.journals.join(", "))?;
            writeln!(f, "  nodes     {}", run.nodes.join(", "))?;
            let commit = run.commit.as_deref().unwrap_or("unknown");
            writeln!(f, "  commit    {commit}")?;
            match &run.host {
                Some(host) => writeln!(f, "  host      {host}")?,
                None => writeln!(f, "  host      unknown")?,
            }
        }
        writeln!(f)?;
        write!(f, "{:>12} {:>12} {:>10}", "records", "records/s", "MB/s")?;
        for quantile in Quantile::ALL {
            write!(f, " {:>10}", format!("{} ms", quantile.name()))?;
        }
        write!(f, "\n{:>12}", self.write.records())?;
        write!(f, " {:>12.1}", self.records_per_second())?;
        write!(f, " {:>10.3}", self.bytes_per_second() / 1e6)?;
        for quantile in Quantile::ALL {
            match self.write.latency(quantile) {
                Some(latency) if latency.is_infinite() => write!(f, " {:>10}", "never")?,
                Some(latency) => write!(f, " {latency:>10.3}")?,
                None => write!(f, " {:>10}", "-")?,
            }
        }
        writeln!(f, "\n")?;
        if self.write.errors.is_empty() {
            writeln!(f, "No errors.")?;
        }
        for (kind, count) in &self.write.errors {
            write!(f, "Errors: {count} {kind}")?;
            if kind == Numbers::NOT_WRITTEN {
                f.write_str(" (planned records that no answer said are written)")?;
            }
            writeln!(f)?;
        }
        if self.check.wrong.is_empty() {
            writeln!(f, "Read back: {} records, all right.", self.check.records)?;
        }
        for stopped in &self.stopped {
            writeln!(f, "STOPPED: {stopped}")?;
        }
        for wrong in &self.check.wrong {
            writeln!(f, "WRONG: {wrong}")?;
        }
        Ok(())
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// 100 records of 100 bytes in 10 seconds, which took 1 to 100 ms, and 2
    /// errors.
    pub(crate) fn report() -> Report {
        let mut write = Numbers::default();
        for ms in 1..=100 {
            write.record(Duration::from_millis(ms));
        }
        write.answer_in_time(100);
        write.error("NoAnswer", 2);
        Report {
            runs: vec![Source {
                seed: 7,
                journals: vec!["bench/default/one".to_owned()],
                nodes: vec!["10.0.1.1:4500".to_owned()],
                commit: None,
                host: None,
            }],
            shape: Shape {
                load: "append-only".to_owned(),
                writers: 1,
                record_bytes: 100,
                rate: 10,
                warmup_ms: 5_000,
                duration_ms: 10_000,
            },
            write,
            stopped: Vec::new(),
            check: Check {
                records: 150,
                wrong: Vec::new(),
            },
        }
    }

    #[test]
    fn the_json_of_a_report_reads_back_whole() {
        let one = report();
        let json = one.json().expect("the keys are text");
        assert_eq!(json["summary"]["write"]["records"], 100);
        let back = Report::parse(&json.to_string()).expect("it is a report");
        assert_eq!(back, one);
    }

    #[test]
    fn two_reports_add_with_no_loss() {
        let mut slow = report();
        slow.write = Numbers::default();
        for _ in 0..100 {
            slow.write.record(Duration::from_secs(5));
        }
        slow.write.answer_in_time(50);
        slow.runs[0].journals = vec!["bench/default/two".to_owned()];
        slow.check.wrong.push("one".to_owned());
        let mut sum = report();
        sum.add(slow).expect("the runs are equal");
        assert_eq!((sum.runs.len(), sum.write.records()), (2, 200));
        assert_eq!((sum.write.errors(), sum.check.records), (2, 300));
        assert!((sum.records_per_second() - 15.0).abs() < 1e-9);
        assert!(
            sum.to_string()
                .starts_with("2 programs, each one: append-only")
        );
        assert_eq!(sum.check.wrong, ["one"]);
        assert_eq!(sum.write.above(Duration::from_secs(1)), 100);
        let p50 = sum.write.latency(Quantile::P50).expect("records");
        let p90 = sum.write.latency(Quantile::P90).expect("records");
        assert!((99.0..101.0).contains(&p50), "{p50}");
        assert!((4990.0..5010.0).contains(&p90), "{p90}");
    }

    #[test]
    fn two_different_runs_do_not_add() {
        let mut other = report();
        other.shape.record_bytes = 200;
        let error = report().add(other).expect_err("the records differ");
        assert!(error.contains("of 100 bytes") && error.contains("of 200 bytes"));
    }

    #[test]
    fn one_run_does_not_add_to_itself() {
        let error = report().add(report()).expect_err("it is the same run");
        assert!(error.contains("bench/default/one"), "{error}");
    }

    #[test]
    fn a_record_that_is_not_written_is_the_slowest_one() {
        let mut one = report();
        let limit = |text: &str| text.parse::<crate::expect::Limit>().expect("a limit");
        for (lost, p50, p90) in [(0, 50.0, 90.0), (5, 53.0, 95.0), (20, 60.0, f64::INFINITY)] {
            one.write.lost = lost;
            let near = |quantile, wanted: f64| {
                let latency = one.write.latency(quantile).expect("records");
                let near = latency.total_cmp(&wanted).is_eq() || (latency - wanted).abs() < 0.2;
                assert!(near, "{lost} lost: {latency} and not {wanted}");
            };
            near(Quantile::P50, p50);
            near(Quantile::P90, p90);
            let max = limit("write.max < 1s").judge(&one);
            assert_eq!(max.holds(), lost == 0, "{max}");
        }
        assert_eq!(one.write.above(Duration::from_micros(90_500)), 30);
        let json = one.json().expect("the keys are text");
        assert!(json["summary"]["write"]["latency_ms"]["max"].is_null());
        assert!(one.to_string().contains(" never\n"));
    }

    #[test]
    fn a_writer_that_stopped_makes_a_bad_run() {
        let mut one = report();
        assert!(one.good());
        one.stopped.push("bench/default/one: gone".to_owned());
        assert!(!one.good() && one.to_string().contains("STOPPED: bench/default/one: gone"));
    }

    #[test]
    fn the_text_has_the_numbers_and_what_is_wrong() {
        let mut one = report();
        let text = one.to_string();
        for part in [
            "append-only, 1 writer, 10 records/s of 100 bytes, 10s after 5s of warm-up",
            "bench/default/one",
            "10.0.1.1:4500",
            "Errors: 2 NoAnswer",
            "Read back: 150 records, all right.",
        ] {
            assert!(text.contains(part), "{part} is not in:\n{text}");
        }
        one.write = Numbers::default();
        one.check.wrong.push("record 3 is missing".to_owned());
        let text = one.to_string();
        assert!(text.contains("No errors.") && text.contains("WRONG: record 3 is missing"));
        assert!(!text.contains("all right"));
    }
}
