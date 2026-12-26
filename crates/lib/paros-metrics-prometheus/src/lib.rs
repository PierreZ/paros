//! **paros-metrics-prometheus**: the numbers of [`paros_metrics`] for
//! Prometheus.
//!
//! A program records into a [`MemoryMetrics`](paros_metrics::MemoryMetrics),
//! and runs [`serve`] beside its work. A Prometheus server scrapes
//! `GET /metrics` and gets the [`text`] of the numbers.
//!
//! The program does not need the endpoint: when the address is taken or the
//! network fails, [`serve`] logs it and tries again, and the work goes on.
//! The endpoint has no credential, so a program opens it only when a person
//! gives it an address.

mod endpoint;
mod text;

pub use endpoint::{Limits, serve};
pub use text::{CONTENT_TYPE, name, text};
