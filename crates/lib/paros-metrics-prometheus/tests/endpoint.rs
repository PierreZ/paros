//! The endpoint in a simulation: its answers, its limits, and scrapers that do
//! harm while the network fails and the machines restart.

use std::collections::VecDeque;
use std::io::{self, ErrorKind};
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures::future::{Either, join_all, select};
use futures::io::{AsyncReadExt as _, AsyncWriteExt as _};
use moonpool_sim::{
    Attrition, AttritionScope, Chaos, ChaosMode, NetworkProvider as _, Process,
    RandomProvider as _, SimContext, SimNetworkProvider, SimulationBuilder, SimulationError,
    SimulationReport, SimulationResult, TcpListenerTrait as _, TimeError, TimeProvider as _,
    Workload,
};
use paros_metrics::{Counter, MemoryMetrics, Unit};
use paros_metrics_prometheus::{Limits, serve, text};

static BEATS: Counter = Counter::new("machine.beats", "Beats.", Unit::Count, &[]);

type Stream = <SimNetworkProvider as moonpool_sim::NetworkProvider>::TcpStream;

const PORT: u16 = 9100;
const BEAT: Duration = Duration::from_millis(100);
/// A beat that comes later than this is a stall of the machine.
const LATE: Duration = Duration::from_secs(1);
const MACHINES: usize = 3;

/// The faults and the bad scrapers run for this time.
const HARM: Duration = Duration::from_secs(60);

/// Everything here ends long before this. It is a limit for "never".
const FAR: Duration = Duration::from_secs(180);

/// What is wrong with a machine.
#[derive(Clone, Copy, PartialEq)]
enum Plant {
    /// Its work stops after one beat.
    StopsBeating,
    /// Its work waits for 10 seconds, once.
    Stalls,
    /// Its endpoint takes one connection after the other, with no limit.
    OneAtATime,
}

/// A machine beats, and has the endpoint beside that.
#[derive(Clone, Copy)]
struct Machine(Limits, Option<Plant>);

/// An endpoint such as a person writes first.
async fn one_at_a_time(ctx: &SimContext, address: &str) -> io::Result<TimeError> {
    let listener = ctx.network().bind(address).await?;
    loop {
        let (mut stream, _) = listener.accept().await?;
        let mut request = Vec::new();
        let _ = stream.read_to_end(&mut request).await;
    }
}

#[async_trait]
impl Process for Machine {
    fn name(&self) -> &'static str {
        "machine"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let metrics = MemoryMetrics::new();
        let address = format!("{}:{PORT}", ctx.my_ip());
        let endpoint = async {
            if self.1 == Some(Plant::OneAtATime) {
                return one_at_a_time(ctx, &address).await.map_err(failed);
            }
            Ok(serve(&metrics, ctx.network(), ctx.time(), &address, self.0).await)
        };
        let beats = async {
            loop {
                BEATS.add(&metrics, [], 1);
                let before = ctx.time().now();
                sleep(ctx, BEAT).await?;
                if self.1 == Some(Plant::Stalls) && metrics.total(BEATS.definition()) == 20 {
                    sleep(ctx, Duration::from_secs(10)).await?;
                }
                let took = ctx.time().now().saturating_sub(before);
                assert!(took < LATE, "the work waited for {took:?}");
                if self.1 == Some(Plant::StopsBeating) {
                    std::future::pending::<()>().await;
                }
            }
        };
        let stopped = std::pin::pin!(ctx.shutdown().cancelled());
        let (beats, endpoint) = (std::pin::pin!(beats), std::pin::pin!(endpoint));
        let work = select(beats, endpoint);
        match select(stopped, work).await {
            Either::Left(((), _)) => Ok(()),
            Either::Right((Either::Left((ended, _)), _)) => ended,
            Either::Right((Either::Right((ended, _)), _)) => Err(failed(ended?)),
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

/// Scrapes a machine until it answers, as a Prometheus server does: it gives up
/// after 10 seconds and comes again.
async fn scrape(ctx: &SimContext, machine: &str) -> u64 {
    loop {
        let answer = ask(ctx, machine, SCRAPE);
        let answer = ctx.time().timeout(Duration::from_secs(10), answer).await;
        if let Ok(Ok(answer)) = answer
            && let Some(beats) = beats(&answer)
        {
            return beats;
        }
        let _ = ctx.time().sleep(Duration::from_secs(1)).await;
    }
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
        let large = vec![b'x'; 200_000];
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
    /// ones still hold their connections, and its work goes on.
    async fn check(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        assert!(!self.held.is_empty(), "no scraper did harm");
        for machine in machines(ctx) {
            let answers = ctx.time().timeout(FAR, scrape(ctx, &machine)).await;
            answers.map_err(|_| failed(format!("{machine} answers no scraper")))?;
            // A restart can come between two scrapes, and it starts at zero.
            let works = async {
                loop {
                    let before = scrape(ctx, &machine).await;
                    let _ = ctx.time().sleep(20 * BEAT).await;
                    if scrape(ctx, &machine).await >= before + 19 {
                        return;
                    }
                }
            };
            let works = ctx.time().timeout(FAR, works).await;
            works.map_err(|_| failed(format!("{machine} does not beat")))?;
        }
        Ok(())
    }
}

fn harm(plant: Option<Plant>, seeds: usize) -> SimulationReport {
    SimulationBuilder::new()
        .processes(MACHINES, move || {
            Box::new(Machine(Limits::default(), plant))
        })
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
    let report = harm(None, 40);
    assert!(
        report.seeds_failing.is_empty() && report.seeds_stalled.is_empty(),
        "{:?}, stalled {:?}",
        report.failure_causes,
        report.seeds_stalled
    );
}

fn turns_red(plant: Plant, judge: &str) {
    let report = harm(Some(plant), 5);
    assert_eq!(report.seeds_failing.len(), 5, "every seed is red");
    for cause in report.failure_causes.values() {
        assert!(cause.contains(judge), "{cause}");
    }
}

#[test]
fn an_endpoint_with_no_limit_turns_red() {
    turns_red(Plant::OneAtATime, "answers no scraper");
}

#[test]
fn a_machine_that_stalls_turns_red() {
    turns_red(Plant::Stalls, "the work waited");
}

#[test]
fn a_machine_that_stops_its_work_turns_red() {
    turns_red(Plant::StopsBeating, "does not beat");
}

/// What one run with no fault asks of one machine.
#[derive(Clone, Copy)]
enum Case {
    Answers,
    TheOldestLeaves,
    ASilentOneLeaves,
    HalfARequest,
    NoEnd,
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
        let address = format!("{machine}:{PORT}");
        match self.0 {
            Case::Answers => {
                let posted = [
                    b"POST /metrics HTTP/1.1\r\n\r\n".as_slice(),
                    &[b'x'; 15_000],
                ]
                .concat();
                let large = [b"GET /metrics HTTP/1.1\r\nX: ".as_slice(), &[b'x'; 9_000]].concat();
                for (request, status) in [
                    (SCRAPE, "200 OK"),
                    (b"GET /metrics?a=b HTTP/1.0\r\n\r\n", "200 OK"),
                    (b"GET / HTTP/1.1\r\n\r\n", "404 Not Found"),
                    (b"GET /metricsx HTTP/1.1\r\n\r\n", "404 Not Found"),
                    (b"GET /metrics HTTP/1.1\nHost: a\n\n", "200 OK"),
                    (&posted, "405 Method Not Allowed"),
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
            Case::TheOldestLeaves => {
                let mut silent = Vec::new();
                for _ in 0..2 {
                    silent.push(ctx.network().connect(&address).await?);
                    sleep(ctx, Duration::from_secs(1)).await?;
                }
                // The machine keeps two connections, and both places are taken.
                let before = ctx.time().now();
                let answer = ask(ctx, machine, SCRAPE).await?;
                assert!(beats(&answer).is_some(), "{answer}");
                let took = ctx.time().now().saturating_sub(before);
                assert!(took < Duration::from_secs(1), "after {took:?}");
                // The second one still has its place.
                let mut second = silent.pop().expect("two");
                second.write_all(SCRAPE).await?;
                let mut answer = [0; 15];
                second.read_exact(&mut answer).await?;
                assert_eq!(&answer, b"HTTP/1.1 200 OK");
                let mut first = silent.pop().expect("one");
                let left = first.read(&mut answer).await;
                assert!(matches!(left, Ok(0) | Err(_)), "{left:?}");
            }
            Case::ASilentOneLeaves => {
                let before = ctx.time().now();
                let mut silent = ctx.network().connect(&address).await?;
                let left = silent.read(&mut [0; 1]).await;
                assert!(matches!(left, Ok(0) | Err(_)), "{left:?}");
                let took = ctx.time().now().saturating_sub(before).as_secs();
                assert!((10..12).contains(&took), "after {took} s");
            }
            Case::NoEnd => {
                let mut stream = ctx.network().connect(&address).await?;
                let before = ctx.time().now();
                let mut sent = 0;
                while stream.write_all(&[b'x'; 1024]).await.is_ok() {
                    sent += 1024;
                    assert!(sent < 1_000_000, "the machine reads without end");
                }
                let took = ctx.time().now().saturating_sub(before);
                assert!(took < Limits::default().connection, "after {took:?}");
            }
            Case::HalfARequest => {
                let mut stream = ctx.network().connect(&address).await?;
                stream.write_all(b"GET /metrics HTTP/1.1\r\n").await?;
                stream.close().await?;
                let mut answer = String::new();
                stream.read_to_string(&mut answer).await?;
                assert!(
                    answer.starts_with("HTTP/1.1 400 Bad Request\r\n"),
                    "{answer}"
                );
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
                Box::new(Holder(Machine(limits, None)))
            } else {
                Box::new(Machine(limits, None))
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
fn a_request_with_no_end_is_cut() {
    one(Case::NoEnd, Limits::default());
}

#[test]
fn half_a_request_is_no_request() {
    one(Case::HalfARequest, Limits::default());
}

#[test]
fn a_silent_connection_ends_at_its_limit() {
    one(Case::ASilentOneLeaves, Limits::default());
}

#[test]
fn a_new_connection_takes_the_place_of_the_oldest() {
    let limits = Limits {
        connections: NonZeroUsize::new(2).expect("not zero"),
        ..Limits::default()
    };
    one(Case::TheOldestLeaves, limits);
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

/// A network that fails the accepts after the first one with these errors, and
/// counts its listeners.
#[derive(Clone)]
struct Failing {
    network: SimNetworkProvider,
    errors: Arc<Mutex<VecDeque<ErrorKind>>>,
    binds: Arc<AtomicUsize>,
}

struct FailingListener {
    listener: <SimNetworkProvider as moonpool_sim::NetworkProvider>::TcpListener,
    accepts: AtomicUsize,
    errors: Arc<Mutex<VecDeque<ErrorKind>>>,
}

impl moonpool_sim::NetworkProvider for Failing {
    type TcpStream = Stream;
    type TcpListener = FailingListener;

    async fn bind(&self, address: &str) -> io::Result<FailingListener> {
        self.binds.fetch_add(1, Ordering::Relaxed);
        Ok(FailingListener {
            listener: self.network.bind(address).await?,
            accepts: AtomicUsize::new(0),
            errors: Arc::clone(&self.errors),
        })
    }

    async fn connect(&self, address: &str) -> io::Result<Stream> {
        self.network.connect(address).await
    }
}

impl moonpool_sim::TcpListenerTrait for FailingListener {
    type TcpStream = Stream;

    async fn accept(&self) -> io::Result<(Stream, String)> {
        if self.accepts.fetch_add(1, Ordering::Relaxed) > 0 {
            let error = self.errors.lock().expect("no panic").pop_front();
            if let Some(error) = error {
                return Err(error.into());
            }
        }
        self.listener.accept().await
    }

    fn local_addr(&self) -> io::Result<String> {
        self.listener.local_addr()
    }
}

/// One accept fails while a scraper waits for its answer.
struct AcceptFails(ErrorKind);

#[async_trait]
impl Workload for AcceptFails {
    fn name(&self) -> &'static str {
        "accepts"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let network = Failing {
            network: ctx.network().clone(),
            errors: Arc::new(Mutex::new([self.0].into())),
            binds: Arc::default(),
        };
        let metrics = MemoryMetrics::new();
        BEATS.add(&metrics, [], 7);
        let me = ctx.my_ip().to_owned();
        let address = format!("{me}:{PORT}");
        let endpoint = serve(&metrics, &network, ctx.time(), &address, Limits::default());
        let of_one_peer = self.0 != ErrorKind::Other;
        let scraper = async {
            sleep(ctx, Duration::from_secs(1)).await?;
            let mut stream = ctx.network().connect(&address).await?;
            // The next accept fails now, before the request.
            sleep(ctx, Duration::from_secs(1)).await?;
            let answer = async {
                stream.write_all(SCRAPE).await?;
                stream.read_exact(&mut [0; 15]).await
            };
            let answer = answer.await;
            // An error of another peer changes nothing for this one. Any other
            // error closes the listener, and a later one answers.
            assert_eq!(answer.is_ok(), of_one_peer, "{answer:?}");
            assert_eq!(scrape(ctx, &me).await, 7);
            let binds = network.binds.load(Ordering::Relaxed);
            assert_eq!(binds, if of_one_peer { 1 } else { 2 });
            Ok(())
        };
        match select(std::pin::pin!(scraper), std::pin::pin!(endpoint)).await {
            Either::Left((ended, _)) => ended,
            Either::Right((error, _)) => Err(failed(error)),
        }
    }
}

#[test]
fn an_accept_that_fails_costs_no_more_than_it_must() {
    // `Other` stands for a process with no file left.
    for error in [
        ErrorKind::ConnectionAborted,
        ErrorKind::ConnectionReset,
        ErrorKind::Interrupted,
        ErrorKind::Other,
    ] {
        let report = SimulationBuilder::new()
            .workload(AcceptFails(error))
            .set_iterations(1)
            .run()
            .expect("the simulation is configured");
        assert!(
            report.seeds_failing.is_empty(),
            "{error}: {:?}",
            report.failure_causes
        );
    }
}
