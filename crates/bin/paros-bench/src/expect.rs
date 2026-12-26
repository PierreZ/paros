//! The limits of a run: `--expect 'write.p99 < 200ms'`.

use std::fmt;
use std::str::FromStr;

use crate::report::{Quantile, Report};

/// How a limit compares.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Operator {
    Below,
    AtMost,
    Above,
    AtLeast,
    Equal,
}

impl Operator {
    /// Each one with its text. A text comes before the one that it starts with.
    const ALL: [(&'static str, Self); 5] = [
        ("<=", Self::AtMost),
        (">=", Self::AtLeast),
        ("==", Self::Equal),
        ("<", Self::Below),
        (">", Self::Above),
    ];

    fn holds(self, value: f64, limit: f64) -> bool {
        match self {
            Self::Below => value < limit,
            Self::AtMost => value <= limit,
            Self::Above => value > limit,
            Self::AtLeast => value >= limit,
            Self::Equal => value.total_cmp(&limit).is_eq(),
        }
    }
}

/// A number of a report.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Name {
    /// `errors`: the answers that are not `Ok`, and the records that were not
    /// sent.
    Errors,
    /// `write.rate`: the records of each second.
    Rate,
    /// `write.throughput`: the bytes of each second.
    Throughput,
    /// `write.p99` and the others: a latency.
    Latency(Quantile),
}

impl Name {
    fn parse(text: &str) -> Option<Self> {
        match text {
            "errors" => Some(Self::Errors),
            "write.rate" => Some(Self::Rate),
            "write.throughput" => Some(Self::Throughput),
            _ => {
                let quantile = text.strip_prefix("write.")?;
                let all = Quantile::ALL.into_iter();
                let mut named = all.filter(|one| one.name() == quantile);
                named.next().map(Self::Latency)
            }
        }
    }

    /// Its value in `report`, a latency in milliseconds. `None` when no record
    /// was measured.
    fn value(self, report: &Report) -> Option<f64> {
        match self {
            Self::Errors => Some(crate::float(report.write.errors())),
            Self::Rate => Some(report.records_per_second()),
            Self::Throughput => Some(report.bytes_per_second()),
            Self::Latency(quantile) => report.write.latency(quantile),
        }
    }
}

/// One limit of a run.
#[derive(Clone, Debug, PartialEq)]
pub struct Limit {
    text: String,
    name: Name,
    operator: Operator,
    value: f64,
}

/// The forms that a limit takes.
const FORM: &str = "a limit is NAME OPERATOR VALUE, for example `errors == 0', \
    `write.p99 < 200ms', `write.rate > 950' or `write.throughput > 5MB'";

impl FromStr for Limit {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        let found = Operator::ALL.into_iter().find_map(|(sign, operator)| {
            let (name, value) = text.split_once(sign)?;
            Some((name.trim(), operator, value.trim()))
        });
        let (name, operator, value) = found.ok_or(FORM)?;
        let name =
            Name::parse(name).ok_or_else(|| format!("no number is named {name:?}: {FORM}"))?;
        let units: &[(&str, f64)] = match name {
            // The longest first: `ms` also ends with `s`.
            Name::Latency(_) => &[("us", 0.001), ("ms", 1.0), ("s", 1000.0)],
            Name::Throughput => &[("KB", 1e3), ("MB", 1e6), ("GB", 1e9), ("B", 1.0)],
            Name::Errors | Name::Rate => &[("", 1.0)],
        };
        let mut limits = units.iter().filter_map(|(unit, one)| {
            let number: f64 = value.strip_suffix(unit)?.trim().parse().ok()?;
            Some(number * one).filter(|limit| limit.is_finite() && *limit >= 0.0)
        });
        let limit = limits.next().ok_or_else(|| {
            let units: Vec<_> = units.iter().map(|(unit, _)| *unit).collect();
            match units.as_slice() {
                [""] => format!("{value:?} is not a number"),
                units => format!("{value:?} is not a number with one of {}", units.join(", ")),
            }
        })?;
        Ok(Self {
            text: text.trim().to_owned(),
            name,
            operator,
            value: limit,
        })
    }
}

/// A limit, and what a run gave.
#[derive(Clone, Debug, PartialEq)]
pub struct Verdict {
    limit: Limit,
    value: Option<f64>,
}

impl Limit {
    /// Holds `report` to this limit.
    #[must_use]
    pub fn judge(&self, report: &Report) -> Verdict {
        Verdict {
            limit: self.clone(),
            value: self.name.value(report),
        }
    }
}

impl Verdict {
    /// Whether the limit holds. A run with no measured record has no latency, so
    /// no limit on one holds.
    #[must_use]
    pub fn holds(&self) -> bool {
        let limit = &self.limit;
        self.value
            .is_some_and(|value| limit.operator.holds(value, limit.value))
    }
}

impl fmt::Display for Verdict {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let word = if self.holds() { "holds" } else { "FAILS" };
        write!(f, "{}: {word}, ", self.limit.text)?;
        match (self.limit.name, self.value) {
            (_, None) => f.write_str("no record was measured"),
            (Name::Errors, Some(value)) => write!(f, "{value}"),
            (Name::Rate, Some(value)) => write!(f, "{value:.1}"),
            (Name::Throughput, Some(value)) => write!(f, "{:.3}MB", value / 1e6),
            (_, Some(f64::INFINITY)) => f.write_str("records are not written"),
            (Name::Latency(_), Some(value)) => write!(f, "{value:.3}ms"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::report::tests::report;

    fn holds(limit: &str) -> bool {
        limit
            .parse::<Limit>()
            .expect(limit)
            .judge(&report())
            .holds()
    }

    /// The report has 100 records of 1 to 100 ms and 2 errors, in 10 seconds.
    #[test]
    fn each_operator_compares() {
        for (limit, holds_there) in [
            ("errors == 2", true),
            ("errors == 0", false),
            ("errors < 3", true),
            ("errors < 2", false),
            ("errors <= 2", true),
            ("errors <= 1", false),
            ("errors > 1", true),
            ("errors > 2", false),
            ("errors >= 2", true),
            ("errors >= 3", false),
        ] {
            assert_eq!(holds(limit), holds_there, "{limit}");
        }
    }

    #[test]
    fn each_number_has_a_name_and_a_unit() {
        for limit in [
            "write.p50 < 51ms",
            "write.p50>49ms",
            "write.p90 < 0.091s",
            "write.p99 > 98000us",
            "write.p99.9 <= 101 ms",
            "write.max >= 99ms",
            "write.rate == 10",
            "write.throughput == 1KB",
            "write.throughput == 1000B",
            "write.throughput < 1MB",
        ] {
            assert!(holds(limit), "{limit}");
        }
    }

    #[test]
    fn a_wrong_limit_is_refused() {
        for limit in [
            "",
            "errors",
            "errors = 0",
            "errors == none",
            "errors == 0ms",
            "write.p99 < 200",
            "write.p98 < 200ms",
            "read.p99 < 200ms",
            "write.p99 < -1ms",
            "write.p99 < infs",
            "write.throughput > 5",
        ] {
            assert!(limit.parse::<Limit>().is_err(), "{limit:?}");
        }
    }

    #[test]
    fn no_limit_on_a_latency_holds_with_no_record() {
        let mut empty = report();
        empty.write = crate::report::Numbers::default();
        let limit: Limit = "write.p99 < 1s".parse().expect("a limit");
        let verdict = limit.judge(&empty);
        assert!(!verdict.holds());
        assert_eq!(
            verdict.to_string(),
            "write.p99 < 1s: FAILS, no record was measured"
        );
    }
}
