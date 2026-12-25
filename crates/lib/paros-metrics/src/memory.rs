//! The numbers in memory, for the judges of a simulation and for tests.

use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard, PoisonError};

use crate::{Definition, Metrics};

/// One series: the name of its metric, and its label values in order.
pub type Series = (&'static str, Vec<&'static str>);

/// Keeps the value of each series. It is for a test: it holds one lock for all
/// series, and it makes the key of a series again at each call.
#[derive(Debug, Default)]
pub struct MemoryMetrics {
    // An `i128` holds each `u64` and each `i64`.
    values: Mutex<BTreeMap<Series, i128>>,
}

impl MemoryMetrics {
    /// With no series.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The value of one series, or `None` when nothing recorded it.
    #[must_use]
    pub fn value(&self, metric: &Definition, labels: &[&'static str]) -> Option<i128> {
        self.values().get(&(metric.name, labels.to_vec())).copied()
    }

    /// The sum of all series of a metric: zero when nothing recorded it.
    #[must_use]
    pub fn total(&self, metric: &Definition) -> i128 {
        let values = self.values();
        let of_metric = values.iter().filter(|((name, _), _)| *name == metric.name);
        of_metric.map(|(_, value)| value).sum()
    }

    /// Each series with its value, in the order of the names.
    #[must_use]
    pub fn all(&self) -> BTreeMap<Series, i128> {
        self.values().clone()
    }

    /// A panic of another thread leaves a whole map, because no call stops
    /// between two changes of it. So a poisoned lock is still good.
    fn values(&self) -> MutexGuard<'_, BTreeMap<Series, i128>> {
        self.values.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn update(&self, metric: &Definition, labels: &[&'static str], next: impl Fn(i128) -> i128) {
        let mut values = self.values();
        let value = values.entry((metric.name, labels.to_vec())).or_default();
        *value = next(*value);
    }
}

impl Metrics for MemoryMetrics {
    fn add(&self, counter: &'static Definition, labels: &[&'static str], by: u64) {
        self.update(counter, labels, |value| value + i128::from(by));
    }

    fn change(&self, level: &'static Definition, labels: &[&'static str], by: i64) {
        self.update(level, labels, |value| value + i128::from(by));
    }

    fn set(&self, gauge: &'static Definition, labels: &[&'static str], value: u64) {
        self.update(gauge, labels, |_| i128::from(value));
    }
}
