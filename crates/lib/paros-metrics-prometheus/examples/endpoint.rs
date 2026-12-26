//! A program with its metrics endpoint, and one scrape of it, in a
//! simulation: `cargo run -p paros-metrics-prometheus --example endpoint`.

use async_trait::async_trait;
use futures::future::{Either, select};
use futures::io::{AsyncReadExt as _, AsyncWriteExt as _};
use moonpool_sim::{
    NetworkProvider as _, Process, SimContext, SimulationBuilder, SimulationError,
    SimulationResult, TimeProvider as _, Workload,
};
use paros_metrics::{Counter, MemoryMetrics, Metrics, Unit};
use paros_metrics_prometheus::{Limits, serve};
use std::time::Duration;

static ORDERS: Counter<1> = Counter::new(
    "shop.orders",
    "Orders, by outcome.",
    Unit::Count,
    &["outcome"],
);

fn failed(error: impl std::fmt::Display) -> SimulationError {
    SimulationError::InvalidState(error.to_string())
}

async fn sleep(ctx: &SimContext, duration: Duration) -> SimulationResult<()> {
    ctx.time().sleep(duration).await.map_err(failed)
}

/// The work knows `Metrics`, and nothing of Prometheus.
async fn work(ctx: &SimContext, metrics: &impl Metrics) -> SimulationResult<()> {
    ORDERS.add(metrics, ["refused"], 0);
    loop {
        sleep(ctx, Duration::from_secs(1)).await?;
        ORDERS.add(metrics, ["ok"], 1);
    }
}

struct Shop;

#[async_trait]
impl Process for Shop {
    fn name(&self) -> &'static str {
        "shop"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let metrics = MemoryMetrics::new();
        let address = format!("{}:9100", ctx.my_ip());
        let endpoint = serve(
            &metrics,
            ctx.network(),
            ctx.time(),
            &address,
            Limits::default(),
        );
        let work = std::pin::pin!(work(ctx, &metrics));
        match select(work, std::pin::pin!(endpoint)).await {
            Either::Left((ended, _)) => ended,
            Either::Right((error, _)) => Err(failed(error)),
        }
    }
}

struct Prometheus;

#[async_trait]
impl Workload for Prometheus {
    fn name(&self) -> &'static str {
        "prometheus"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        sleep(ctx, Duration::from_millis(3_500)).await?;
        let shop = ctx.peer("shop").expect("the shop runs");
        let mut stream = ctx.network().connect(&format!("{shop}:9100")).await?;
        stream
            .write_all(b"GET /metrics HTTP/1.1\r\nHost: shop\r\n\r\n")
            .await?;
        let mut answer = String::new();
        stream.read_to_string(&mut answer).await?;
        println!("{answer}");
        assert!(answer.starts_with("HTTP/1.1 200 OK\r\n"));
        assert!(answer.contains("shop_orders_total{outcome=\"ok\"} 3\n"));
        assert!(answer.contains("shop_orders_total{outcome=\"refused\"} 0\n"));
        Ok(())
    }
}

fn main() {
    let report = SimulationBuilder::new()
        .processes(1, || Box::new(Shop))
        .workload(Prometheus)
        .set_iterations(1)
        .run()
        .expect("the simulation is configured");
    assert!(
        report.seeds_failing.is_empty(),
        "{:?}",
        report.failure_causes
    );
}
