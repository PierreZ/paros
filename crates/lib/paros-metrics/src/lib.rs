//! **paros-metrics**: the numbers of a program behind a small interface.
//!
//! The code that does the work records with a [`Counter`], an [`UpDown`] or a
//! [`Gauge`], into any [`Metrics`]. It does not know where the numbers go:
//! [`NoMetrics`] drops them, [`MemoryMetrics`] keeps them, and an adapter crate
//! gives them to Prometheus or to another system.
//!
//! ```
//! use paros_metrics::{Counter, MemoryMetrics, Metrics, Unit};
//!
//! static WRITES: Counter<1> = Counter::new(
//!     "shop.store.writes",
//!     "Writes of the store, by outcome.",
//!     Unit::Count,
//!     &["outcome"],
//! );
//!
//! fn write(metrics: &impl Metrics) {
//!     // The work comes first. What is recorded is its outcome.
//!     WRITES.add(metrics, ["ok"], 1);
//! }
//!
//! let metrics = MemoryMetrics::new();
//! write(&metrics);
//! assert_eq!(metrics.value(WRITES.definition(), &["ok"]), Some(1));
//! ```
//!
//! The rules, and why:
//!
//! - **To record never fails, never waits, answers nothing and draws no
//!   random value.** So the code that records cannot depend on what records.
//! - **A label value is a `&'static str`.** The name of a user, a tenant or
//!   a journal does not fit in one, so a client cannot make a new series.
//! - **The number of labels is in the type.** A call with a label too few does
//!   not compile.
//! - **There is no histogram.** Its buckets are chosen before the data is
//!   known. Record a time as a counter of nanoseconds beside a counter of
//!   events, and count the slow events.
//!
//! The crate is pure: no runtime, no I/O, no clock and no dependency.

mod check;
pub mod contract;
mod memory;

use std::rc::Rc;
use std::sync::Arc;

pub use check::{Mistake, check_definitions};
pub use memory::{Family, MemoryMetrics};

/// What one step of a metric is. It is data, so each output writes it in its
/// own way: Prometheus wants seconds, and the unit in the name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unit {
    /// A number of things.
    Count,
    /// Bytes.
    Bytes,
    /// Nanoseconds: a duration, or a point in time since the Unix epoch.
    Nanoseconds,
}

/// How a metric moves.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// It only grows: a [`Counter`].
    Counter,
    /// Many tasks add to it and give back: an [`UpDown`].
    UpDown,
    /// One owner sets it: a [`Gauge`].
    Gauge,
}

/// What a metric is: all that an output needs to show it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Definition {
    /// `<system>.<component>.<operation>`, for example `paros.store.writes`.
    /// It holds no unit, because an output adds it. One name belongs to one definition
    /// ([`check_definitions`]).
    pub name: &'static str,
    /// One sentence for the person who reads the number.
    pub help: &'static str,
    /// How the metric moves.
    pub kind: Kind,
    /// What one step is.
    pub unit: Unit,
    /// The names of the labels.
    pub labels: &'static [&'static str],
}

/// Where the numbers go. An output implements it, and the code that records
/// calls it through [`Counter`], [`UpDown`] and [`Gauge`], which give each
/// method a definition of the right kind and one value for each label, in the
/// order of [`Definition::labels`].
///
/// # Contract
///
/// - No method fails, waits or panics, and none draws a random value.
/// - Each set of label values is its own series. A series starts at zero, and
///   the first call shows it, also a call with a zero.
/// - A definition is the same metric wherever it is used, and its name says
///   which one it is.
///
/// [`contract::check`] tests all of it but the first rule, on one thread.
pub trait Metrics {
    /// Adds `by` to a counter.
    fn add(&self, counter: &'static Definition, labels: &[&'static str], by: u64);
    /// Moves a level by `by`, up or down.
    fn change(&self, level: &'static Definition, labels: &[&'static str], by: i64);
    /// Replaces the value of a gauge.
    fn set(&self, gauge: &'static Definition, labels: &[&'static str], value: u64);
}

/// A number that only grows, with `N` labels.
#[derive(Debug)]
pub struct Counter<const N: usize = 0>(Definition);

/// A level that many tasks raise and lower, with `N` labels: the calls that
/// wait, the tasks that run.
#[derive(Debug)]
pub struct UpDown<const N: usize = 0>(Definition);

/// A value that one owner sets, with `N` labels: the free bytes of a disk.
#[derive(Debug)]
pub struct Gauge<const N: usize = 0>(Definition);

impl<const N: usize> Counter<N> {
    /// Defines a counter. Make it a `static`, beside the code that records it.
    #[must_use]
    pub const fn new(
        name: &'static str,
        help: &'static str,
        unit: Unit,
        labels: &'static [&'static str; N],
    ) -> Self {
        Self(Definition {
            name,
            help,
            kind: Kind::Counter,
            unit,
            labels,
        })
    }

    /// What this metric is.
    #[must_use]
    pub const fn definition(&'static self) -> &'static Definition {
        &self.0
    }

    /// Adds `by`. A zero shows the series before its first event, so an alert
    /// sees the first one.
    pub fn add(
        &'static self,
        metrics: &(impl Metrics + ?Sized),
        labels: [&'static str; N],
        by: u64,
    ) {
        metrics.add(&self.0, &labels, by);
    }
}

impl<const N: usize> UpDown<N> {
    /// Defines a level. Make it a `static`, beside the code that records it.
    #[must_use]
    pub const fn new(
        name: &'static str,
        help: &'static str,
        unit: Unit,
        labels: &'static [&'static str; N],
    ) -> Self {
        Self(Definition {
            name,
            help,
            kind: Kind::UpDown,
            unit,
            labels,
        })
    }

    /// What this metric is.
    #[must_use]
    pub const fn definition(&'static self) -> &'static Definition {
        &self.0
    }

    /// Moves the level. Prefer [`UpDown::hold`], which cannot forget to give
    /// back.
    pub fn change(
        &'static self,
        metrics: &(impl Metrics + ?Sized),
        labels: [&'static str; N],
        by: i64,
    ) {
        metrics.change(&self.0, &labels, by);
    }

    /// Raises the level by `by` until the answer is dropped. A task that
    /// ends, also in the middle of a wait, drops what it holds.
    pub fn hold<M: Metrics>(
        &'static self,
        metrics: M,
        labels: [&'static str; N],
        by: u32,
    ) -> Held<M, N> {
        let by = i64::from(by);
        self.change(&metrics, labels, by);
        Held {
            level: self,
            metrics,
            labels,
            by,
        }
    }
}

impl<const N: usize> Gauge<N> {
    /// Defines a gauge. Make it a `static`, beside the code that records it.
    #[must_use]
    pub const fn new(
        name: &'static str,
        help: &'static str,
        unit: Unit,
        labels: &'static [&'static str; N],
    ) -> Self {
        Self(Definition {
            name,
            help,
            kind: Kind::Gauge,
            unit,
            labels,
        })
    }

    /// What this metric is.
    #[must_use]
    pub const fn definition(&'static self) -> &'static Definition {
        &self.0
    }

    /// Replaces the value. A value that is not known is not set: a zero would
    /// be a lie.
    pub fn set(
        &'static self,
        metrics: &(impl Metrics + ?Sized),
        labels: [&'static str; N],
        value: u64,
    ) {
        metrics.set(&self.0, &labels, value);
    }
}

/// A part of a level ([`UpDown::hold`]). Its drop gives the part back.
#[derive(Debug)]
#[must_use = "a part that is dropped at once is given back at once"]
pub struct Held<M: Metrics, const N: usize = 0> {
    level: &'static UpDown<N>,
    metrics: M,
    labels: [&'static str; N],
    by: i64,
}

impl<M: Metrics, const N: usize> Drop for Held<M, N> {
    fn drop(&mut self) {
        self.level.change(&self.metrics, self.labels, -self.by);
    }
}

/// Drops every number: for a program that wants none.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoMetrics;

impl Metrics for NoMetrics {
    fn add(&self, _: &'static Definition, _: &[&'static str], _: u64) {}
    fn change(&self, _: &'static Definition, _: &[&'static str], _: i64) {}
    fn set(&self, _: &'static Definition, _: &[&'static str], _: u64) {}
}

/// A pointer to an output is an output, so the tasks of a program share one.
macro_rules! through_a_pointer {
    ($($pointer:ty),*) => {$(
        impl<M: Metrics + ?Sized> Metrics for $pointer {
            fn add(&self, counter: &'static Definition, labels: &[&'static str], by: u64) {
                (**self).add(counter, labels, by);
            }
            fn change(&self, level: &'static Definition, labels: &[&'static str], by: i64) {
                (**self).change(level, labels, by);
            }
            fn set(&self, gauge: &'static Definition, labels: &[&'static str], value: u64) {
                (**self).set(gauge, labels, value);
            }
        }
    )*};
}
through_a_pointer!(&M, Rc<M>, Arc<M>);
