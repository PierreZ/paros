//! The endpoint in a simulation: its answers, its limits, and scrapers that do
//! harm while the network fails and the machines restart.

use std::io;
use std::time::Duration;

use async_trait::async_trait;
use futures::future::{Either, join_all, select};
use futures::io::{AsyncReadExt as _, AsyncWriteExt as _};
use moonpool_sim::{
    Attrition, AttritionScope, Chaos, ChaosMode, NetworkProvider as _, Process,
    RandomProvider as _, SimContext, SimNetworkProvider, SimulationBuilder, SimulationError,
    SimulationReport, SimulationResult, TimeProvider as _, Workload,
};
use paros_metrics::{Counter, MemoryMetrics, Unit};
use paros_metrics_prometheus::{Limits, serve, text};

static BEATS: Counter = Counter::new("machine.beats", "Beats.", Unit::Count, &[]);

type Stream = <SimNetworkProvider as moonpool_sim::NetworkProvider>::TcpStream;

const PORT: u16 = 9100;
const BEAT: Duration = Duration::from_millis(100);
const MACHINES: usize = 3;

/// The faults and the bad scrapers run for this time.
const HARM: Duration = Duration::from_secs(60);

/// A good scraper has its answer long before this, once the harm ended. It is
/// a limit for "never", not a time that the endpoint should need: the
/// connections that wait then take three rounds of `Limits::connection`.
const FAR: Duration = Duration::from_secs(180);

/// A machine beats, and has the endpoint beside that.
struct Machine(Limits);

#[async_trait]
impl Process for Machine {
    fn name(&self) -> &'static str {
        "machine"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let metrics = MemoryMetrics::new();
        let address = format!("{}:{PORT}", ctx.my_ip());
        let endpoint = serve(&metrics, ctx.network(), ctx.time(), &address, self.0);
        let beats = async {
            loop {
                BEATS.add(&metrics, [], 1);
                sleep(ctx, BEAT).await?;
            }
        };
        let stopped = std::pin::pin!(ctx.shutdown().cancelled());
        let (beats, endpoint) = (std::pin::pin!(beats), std::pin::pin!(endpoint));
        let work = select(beats, endpoint);
        match select(stopped, work).await {
            Either::Left(((), _)) => Ok(()),
            Either::Right((Either::Left((ended, _)), _)) => ended,
            Either::Right((Either::Right((error, _)), _)) => Err(failed(error)),
        }
    }
}

fn failed(what: impl std::fmt::Display) -> SimulationError {
    SimulationError::InvalidState(what.to_string())
}

async fn sleep(ctx: &SimContext, duration: Duration) -> SimulationResult<()> {
    ctx.time().sleep(duration).await.map_err(failed)
}

/// Sends `request` to a machine and reads until the machine closes.
async fn ask(ctx: &SimContext, machine: &str, request: &[u8]) -> io::Result<String> {
    let mut stream = ctx.network().connect(&format!("{machine}:{PORT}")).await?;
    stream.write_all(request).await?;
    stream.flush().await?;
    let mut answer = Vec::new();
    stream.read_to_end(&mut answer).await?;
    String::from_utf8(answer).map_err(io::Error::other)
}

const SCRAPE: &[u8] = b"GET /metrics HTTP/1.1\r\nHost: machine\r\n\r\n";

/// The beats of a whole, correct answer to a scrape.
fn beats(answer: &str) -> Option<u64> {
    let (head, body) = answer.split_once("\r\n\r\n")?;
    let length = format!("Content-Length: {}", body.len());
    if !head.starts_with("HTTP/1.1 200 OK\r\n") || !head.lines().any(|line| line == length) {
        return None;
    }
    let number = body.strip_prefix(
        "# HELP machine_beats_total Beats.\n# TYPE machine_beats_total counter\nmachine_beats_total ",
    )?;
    number.strip_suffix('\n')?.parse().ok()
}

fn machines(ctx: &SimContext) -> Vec<String> {
    (1..=MACHINES)
        .map(|n| format!("10.0.1.{n}"))
        .inspect(|ip| {
            assert_ne!(ip, ctx.my_ip());
        })
        .collect()
}

/// Ten scrapers for each machine, more than `Limits::connections`, each with
/// one of the harms again and again. At the end they still hold what they
/// opened.
struct Scrapers {
    held: Vec<Stream>,
}

impl Scrapers {
    async fn harm_one(ctx: &SimContext, machine: &str) -> Vec<Stream> {
        let end = ctx.time().now() + HARM;
        let address = format!("{machine}:{PORT}");
        let large = vec![b'x'; 20_000];
        let mut held = Vec::new();
        while ctx.time().now() < end {
            let sent: &[u8] = match ctx.random().random_range(0..5_u32) {
                0 => b"",
                1 => b"GET /metr",
                2 => b"GET /metrics HTTP/1.1\r\nHost: machine\r\n",
                3 => &large,
                // A good request, and no read of the answer.
                _ => SCRAPE,
            };
            let connected = ctx.network().connect(&address);
            let connected = ctx.time().timeout(Duration::from_secs(5), connected).await;
            if let Ok(Ok(mut stream)) = connected {
                let write = async {
                    stream.write_all(sent).await?;
                    stream.flush().await
                };
                // The write of a scraper that does harm may fail.
                let _ = ctx.time().timeout(Duration::from_secs(1), write).await;
                held.push(stream);
            }
            // Some leave in the middle, the others stay to the end of the run.
            if ctx.random().random_bool(0.3) {
                held.pop();
            }
            let pause = ctx.random().random_range(100..4_000_u64);
            let _ = ctx.time().sleep(Duration::from_millis(pause)).await;
        }
        held
    }
}

#[async_trait]
impl Workload for Scrapers {
    fn name(&self) -> &'static str {
        "scrapers"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let machines = machines(ctx);
        let all = machines
            .iter()
            .flat_map(|machine| (0..10).map(move |_| machine));
        let held = join_all(all.map(|machine| Self::harm_one(ctx, machine))).await;
        self.held = held.into_iter().flatten().collect();
        Ok(())
    }

    /// The faults stopped. Every machine answers a good scraper, while the bad
    /// ones still hold their connections.
    async fn check(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        assert!(!self.held.is_empty(), "no scraper did harm");
        for machine in machines(ctx) {
            let scraped = async {
                loop {
                    let answer = ask(ctx, &machine, SCRAPE);
                    // A Prometheus server gives up and comes again.
                    let answer = ctx.time().timeout(Duration::from_secs(30), answer).await;
                    if let Ok(Ok(answer)) = answer
                        && beats(&answer).is_some()
                    {
                        return;
                    }
                    let _ = ctx.time().sleep(Duration::from_secs(1)).await;
                }
            };
            let scraped = ctx.time().timeout(FAR, scraped).await;
            scraped.map_err(|_| failed(format!("{machine} answers no scraper")))?;
        }
        Ok(())
    }
}

fn harm(limits: Limits, seeds: usize) -> SimulationReport {
    SimulationBuilder::new()
        .processes(MACHINES, move || Box::new(Machine(limits)))
        .workload_factory(|| Box::new(Scrapers { held: Vec::new() }))
        .enable_chaos([
            Chaos::Network(ChaosMode::Swarm),
            Chaos::Attrition {
                config: Attrition {
                    prob_graceful: 0.3,
                    prob_crash: 0.7,
                    prob_wipe: 0.0,
                    recovery_delay_ms: Some(100..3_000),
                    grace_period_ms: None,
                    interval_ms: Some(5_000..30_000),
                    scope: AttritionScope::PerProcess,
                },
                mode: ChaosMode::Swarm,
            },
        ])
        .chaos_duration(2 * HARM)
        .chaos_until_run_ends()
        .set_iterations(seeds)
        .run()
        .expect("the simulation is configured")
}

#[test]
fn a_scraper_that_does_harm_never_stops_the_metrics() {
    let report = harm(Limits::default(), 40);
    assert!(
        report.seeds_failing.is_empty() && report.seeds_stalled.is_empty(),
        "{:?}, stalled {:?}",
        report.failure_causes,
        report.seeds_stalled
    );
}

#[test]
fn a_connection_with_no_time_limit_turns_red() {
    let limits = Limits {
        connection: Duration::from_hours(24),
        ..Limits::default()
    };
    let report = harm(limits, 5);
    assert_eq!(report.seeds_failing.len(), 5, "every seed is red");
    for cause in report.failure_causes.values() {
        assert!(cause.contains("answers no scraper"), "{cause}");
    }
}

/// What one run with no fault asks of one machine.
#[derive(Clone, Copy)]
enum Case {
    Answers,
    TheNextOneWaits,
    AnAddressThatIsTaken,
}

struct Asker(Case);

#[async_trait]
impl Workload for Asker {
    fn name(&self) -> &'static str {
        "asker"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        sleep(ctx, Duration::from_secs(1)).await?;
        let machine = "10.0.1.1";
        match self.0 {
            Case::Answers => {
                let large = [b"GET /metrics HTTP/1.1\r\nX: ".as_slice(), &[b'x'; 9_000]].concat();
                for (request, status) in [
                    (SCRAPE, "200 OK"),
                    (b"GET /metrics?a=b HTTP/1.0\r\n\r\n", "200 OK"),
                    (b"GET / HTTP/1.1\r\n\r\n", "404 Not Found"),
                    (b"GET /metricsx HTTP/1.1\r\n\r\n", "404 Not Found"),
                    (b"POST /metrics HTTP/1.1\r\n\r\n", "405 Method Not Allowed"),
                    (b"GET /metrics HTTP/2\r\n\r\n", "400 Bad Request"),
                    (b"GET /metrics\r\n\r\n", "400 Bad Request"),
                    (b"\xff\xfe\r\n\r\n", "400 Bad Request"),
                    (b"\r\n\r\n", "400 Bad Request"),
                    (&large, "400 Bad Request"),
                ] {
                    let before = ctx.time().now();
                    let answer = ask(ctx, machine, request).await?;
                    let line = format!("HTTP/1.1 {status}\r\n");
                    assert!(answer.starts_with(&line), "{status}: {answer}");
                    let allows = answer.contains("\r\nAllow: GET\r\n");
                    assert_eq!(allows, status.starts_with("405"), "{answer}");
                    // It does not wait for the end of a request that is too large.
                    let took = ctx.time().now().saturating_sub(before);
                    assert!(took < Duration::from_secs(5), "{status} after {took:?}");
                }
            }
            Case::TheNextOneWaits => {
                let address = format!("{machine}:{PORT}");
                let mut silent = Vec::new();
                for _ in 0..2 {
                    silent.push(ctx.network().connect(&address).await?);
                    sleep(ctx, Duration::from_secs(1)).await?;
                }
                // The machine takes two, and the first one leaves after 10 s.
                let before = ctx.time().now();
                let answer = ask(ctx, machine, SCRAPE).await?;
                assert!(beats(&answer).is_some(), "{answer}");
                let took = ctx.time().now().saturating_sub(before);
                assert!((7..=9).contains(&took.as_secs()), "after {took:?}");
            }
            Case::AnAddressThatIsTaken => {
                // `Holder` leaves the port after 12 s.
                let end = ctx.time().now() + FAR;
                while !ask(ctx, machine, SCRAPE)
                    .await
                    .is_ok_and(|a| beats(&a).is_some())
                {
                    assert!(ctx.time().now() < end, "the endpoint never came back");
                    sleep(ctx, Duration::from_secs(1)).await?;
                }
            }
        }
        Ok(())
    }
}

/// Another program has the port of the machine, for 12 seconds.
struct Holder(Machine);

#[async_trait]
impl Process for Holder {
    fn name(&self) -> &'static str {
        "machine"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let listener = ctx
            .network()
            .bind(&format!("{}:{PORT}", ctx.my_ip()))
            .await?;
        let holder = async {
            sleep(ctx, Duration::from_secs(12)).await?;
            drop(listener);
            std::future::pending::<SimulationResult<()>>().await
        };
        let machine = self.0.run(ctx);
        let (ended, _) = select(std::pin::pin!(holder), machine).await.factor_first();
        ended
    }
}

fn one(case: Case, limits: Limits) {
    let holds = matches!(case, Case::AnAddressThatIsTaken);
    let report = SimulationBuilder::new()
        .processes(1, move || -> Box<dyn Process> {
            if holds {
                Box::new(Holder(Machine(limits)))
            } else {
                Box::new(Machine(limits))
            }
        })
        .workload(Asker(case))
        .set_iterations(1)
        .run()
        .expect("the simulation is configured");
    assert!(
        report.seeds_failing.is_empty() && report.seeds_stalled.is_empty(),
        "{:?}",
        report.failure_causes
    );
}

#[test]
fn each_request_has_its_answer() {
    one(Case::Answers, Limits::default());
}

#[test]
fn the_next_connection_waits_for_a_place() {
    let limits = Limits {
        connections: 2,
        ..Limits::default()
    };
    one(Case::TheNextOneWaits, limits);
}

#[test]
fn an_address_that_is_taken_is_tried_again() {
    one(Case::AnAddressThatIsTaken, Limits::default());
}

#[test]
fn the_judge_refuses_an_answer_that_is_cut() {
    let metrics = MemoryMetrics::new();
    BEATS.add(&metrics, [], 12);
    let body = text(&metrics.families());
    let answer = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    assert_eq!(beats(&answer), Some(12));
    assert_eq!(beats(&answer[..answer.len() - 2]), None);
}
