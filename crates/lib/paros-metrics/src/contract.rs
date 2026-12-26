//! The contract of [`Metrics`] as one test, for each output to run.
//!
//! An output calls [`check`] from a test of its own crate, and says how to
//! read a series back from what a person would see: the text of an endpoint,
//! not a field. [`NoMetrics`](crate::NoMetrics) keeps nothing, so there is
//! nothing to read back from it.

use crate::{Counter, Definition, Gauge, Metrics, Unit, UpDown};

static EVENTS: Counter<2> = Counter::new(
    "contract.events",
    "Events of the contract.",
    Unit::Count,
    &["role", "outcome"],
);
/// `EVENTS` again, as another part of a program can define it.
static SAME_EVENTS: Counter<2> = Counter::new(
    "contract.events",
    "Events of the contract.",
    Unit::Count,
    &["role", "outcome"],
);
static BYTES: Counter = Counter::new("contract.size", "Bytes of the contract.", Unit::Bytes, &[]);
static TIME: Counter = Counter::new(
    "contract.time",
    "Time of the contract.",
    Unit::Nanoseconds,
    &[],
);
static LEVEL: UpDown<1> = UpDown::new(
    "contract.level",
    "Level of the contract.",
    Unit::Count,
    &["role"],
);
static VALUE: Gauge<1> = Gauge::new(
    "contract.value",
    "Value of the contract.",
    Unit::Bytes,
    &["role"],
);

/// Every definition that [`check`] records, for an output that must know its
/// metrics before the first call.
#[must_use]
pub fn definitions() -> [&'static Definition; 5] {
    [
        EVENTS.definition(),
        BYTES.definition(),
        TIME.definition(),
        LEVEL.definition(),
        VALUE.definition(),
    ]
}

/// Checks an output against the contract of [`Metrics`].
///
/// `new` makes an output with no series. `read` gives the value of a series in
/// the unit of its definition, or `None` when the output does not show it.
///
/// # Panics
///
/// When the output breaks a rule. The message names the rule.
pub fn check<M: Metrics>(
    new: impl Fn() -> M,
    read: impl Fn(&M, &'static Definition, &[&'static str]) -> Option<i128>,
) {
    let events = |metrics: &M, labels| read(metrics, EVENTS.definition(), labels);
    let level = |metrics: &M, role| read(metrics, LEVEL.definition(), &[role]);
    let value = |metrics: &M, role| read(metrics, VALUE.definition(), &[role]);

    let metrics = new();
    assert_eq!(
        events(&metrics, &["node", "ok"]),
        None,
        "a series that nothing recorded is not shown"
    );
    EVENTS.add(&metrics, ["node", "ok"], 0);
    LEVEL.change(&metrics, ["node"], 0);
    VALUE.set(&metrics, ["node"], 0);
    assert_eq!(
        (
            events(&metrics, &["node", "ok"]),
            level(&metrics, "node"),
            value(&metrics, "node")
        ),
        (Some(0), Some(0), Some(0)),
        "a zero shows the series"
    );

    EVENTS.add(&metrics, ["node", "ok"], 2);
    EVENTS.add(&metrics, ["node", "ok"], 3);
    assert_eq!(
        events(&metrics, &["node", "ok"]),
        Some(5),
        "a counter is the sum of what was added"
    );

    SAME_EVENTS.add(&metrics, ["node", "ok"], 1);
    assert_eq!(
        (
            events(&metrics, &["node", "ok"]),
            read(&metrics, SAME_EVENTS.definition(), &["node", "ok"])
        ),
        (Some(6), Some(6)),
        "one name is one metric, wherever it is defined"
    );

    // The same two words in the other order are another series.
    EVENTS.add(&metrics, ["ok", "node"], 7);
    EVENTS.add(&metrics, ["node", "failed"], 11);
    assert_eq!(
        (
            events(&metrics, &["node", "ok"]),
            events(&metrics, &["ok", "node"]),
            events(&metrics, &["node", "failed"])
        ),
        (Some(6), Some(7), Some(11)),
        "each set of label values is its own series"
    );

    // A sum of small steps, and values that 32 bits, or a float of 64 bits,
    // cannot hold.
    BYTES.add(&metrics, [], 5_000_000_000);
    BYTES.add(&metrics, [], 1);
    LEVEL.change(&metrics, ["large"], 5_000_000_000);
    VALUE.set(&metrics, ["large"], 9_007_199_254_740_993);
    for _ in 0..1_000 {
        TIME.add(&metrics, [], 1_500_000);
    }
    assert_eq!(
        (
            read(&metrics, BYTES.definition(), &[]),
            read(&metrics, TIME.definition(), &[]),
            level(&metrics, "large"),
            value(&metrics, "large")
        ),
        (
            Some(5_000_000_001),
            Some(1_500_000_000),
            Some(5_000_000_000),
            Some(9_007_199_254_740_993)
        ),
        "a value keeps its unit and its size"
    );

    check_holds_and_gauges(&metrics, level, value);

    assert_eq!(
        events(&new(), &["node", "ok"]),
        None,
        "two outputs share nothing"
    );
}

fn check_holds_and_gauges<M: Metrics>(
    metrics: &M,
    level: impl Fn(&M, &'static str) -> Option<i128>,
    value: impl Fn(&M, &'static str) -> Option<i128>,
) {
    // Two tasks hold a part of one level, and the first one ends first.
    let first = LEVEL.hold(metrics, ["node"], 2);
    let second = LEVEL.hold(metrics, ["node"], 3);
    LEVEL.change(metrics, ["replica"], -1);
    assert_eq!(
        (level(metrics, "node"), level(metrics, "replica")),
        (Some(5), Some(-1)),
        "a level is the sum of its changes, and it can be below zero"
    );
    drop(first);
    assert_eq!(
        level(metrics, "node"),
        Some(3),
        "what a task held is given back when it ends"
    );
    drop(second);
    assert_eq!(
        level(metrics, "node"),
        Some(0),
        "a level with no holder is zero, and it stays shown"
    );

    VALUE.set(metrics, ["node"], 9);
    VALUE.set(metrics, ["node"], 4);
    VALUE.set(metrics, ["replica"], 6);
    assert_eq!(
        (value(metrics, "node"), value(metrics, "replica")),
        (Some(4), Some(6)),
        "a gauge is the last value that was set"
    );
}
