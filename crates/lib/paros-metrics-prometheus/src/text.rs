//! The text of Prometheus (exposition format 0.0.4).

use std::fmt::{self, Write as _};

use paros_metrics::{Definition, Family, Kind, Unit};

/// The type of [`text`], as a scraper asks for it.
pub const CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// The name of a metric in Prometheus: `_` for each dot, then the base unit,
/// then `total` for a counter. `paros.store.write.time` in nanoseconds is
/// `paros_store_write_time_seconds_total`.
///
/// Two definitions that pass [`paros_metrics::check_definitions`] never get
/// one name.
#[must_use]
pub fn name(metric: &Definition) -> String {
    let unit = match metric.unit {
        Unit::Count => "",
        Unit::Bytes => "_bytes",
        Unit::Nanoseconds => "_seconds",
    };
    let total = match metric.kind {
        Kind::Counter => "_total",
        Kind::UpDown | Kind::Gauge => "",
    };
    format!("{}{unit}{total}", metric.name.replace('.', "_"))
}

/// The text that a scraper reads.
#[must_use]
pub fn text(families: &[Family]) -> String {
    let mut out = String::new();
    for family in families {
        // A write to a `String` does not fail.
        let _ = write_family(&mut out, family);
    }
    out
}

fn write_family(out: &mut String, family: &Family) -> fmt::Result {
    let metric = family.definition;
    let name = name(metric);
    let kind = match metric.kind {
        Kind::Counter => "counter",
        Kind::UpDown | Kind::Gauge => "gauge",
    };
    let help = metric.help.replace('\\', "\\\\").replace('\n', "\\n");
    writeln!(out, "# HELP {name} {help}")?;
    writeln!(out, "# TYPE {name} {kind}")?;
    for (labels, value) in &family.series {
        out.push_str(&name);
        for (at, (label, value)) in metric.labels.iter().zip(labels).enumerate() {
            let value = value
                .replace('\\', "\\\\")
                .replace('"', "\\\"")
                .replace('\n', "\\n");
            let before = if at == 0 { '{' } else { ',' };
            write!(out, "{before}{label}=\"{value}\"")?;
        }
        if !labels.is_empty() {
            out.push('}');
        }
        out.push(' ');
        write_value(out, metric.unit, *value)?;
        out.push('\n');
    }
    Ok(())
}

/// Writes a value in the base unit of Prometheus, with every digit: a time in
/// nanoseconds is seconds with nine decimals.
fn write_value(out: &mut String, unit: Unit, value: i128) -> fmt::Result {
    const SECOND: u128 = 1_000_000_000;
    match unit {
        Unit::Count | Unit::Bytes => write!(out, "{value}"),
        Unit::Nanoseconds => {
            let sign = if value < 0 { "-" } else { "" };
            let value = value.unsigned_abs();
            write!(out, "{sign}{}.{:09}", value / SECOND, value % SECOND)
        }
    }
}
