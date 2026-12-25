//! The numbers in memory: the state of an endpoint that is read from outside,
//! and what the judges of a simulation read.

use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard, PoisonError};

use crate::{Definition, Metrics};

/// One metric with the value of each of its series.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Family {
    /// What the metric is.
    pub definition: &'static Definition,
    /// The value of each series, by its label values in the order of
    /// [`Definition::labels`]. An `i128` holds each `u64` and each `i64`.
    pub series: BTreeMap<Vec<&'static str>, i128>,
}

/// Keeps the value of each series.
#[derive(Debug, Default)]
pub struct MemoryMetrics {
    families: Mutex<BTreeMap<&'static str, Family>>,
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
        let families = self.lock();
        families.get(metric.name)?.series.get(labels).copied()
    }

    /// The sum of all series of a metric: zero when nothing recorded it.
    #[must_use]
    pub fn total(&self, metric: &Definition) -> i128 {
        let families = self.lock();
        let family = families.get(metric.name);
        family.map_or(0, |family| family.series.values().sum())
    }

    /// Every metric that has a series, all at one moment, in the order of the
    /// names.
    #[must_use]
    pub fn families(&self) -> Vec<Family> {
        self.lock().values().cloned().collect()
    }

    /// A panic of another thread leaves a whole map, because no call stops
    /// between two changes of it. So a poisoned lock is still good.
    fn lock(&self) -> MutexGuard<'_, BTreeMap<&'static str, Family>> {
        self.families.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn update(
        &self,
        definition: &'static Definition,
        labels: &[&'static str],
        next: impl Fn(i128) -> i128,
    ) {
        let mut families = self.lock();
        let family = families.entry(definition.name).or_insert_with(|| Family {
            definition,
            series: BTreeMap::new(),
        });
        // Only the first call for a series allocates.
        if let Some(value) = family.series.get_mut(labels) {
            *value = next(*value);
        } else {
            family.series.insert(labels.to_vec(), next(0));
        }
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
