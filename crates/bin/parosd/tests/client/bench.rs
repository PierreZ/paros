//! The load generator `paros-bench` on five real machines.
//!
//! [`judge`] holds the report of a run to what the load must do. Each control
//! puts a broken journal, or a closed loop, in the place of the real one, and
//! the judge must name what is wrong. Every run draws a new seed.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use clap::Parser as _;
use moonpool_sim::{
    SimContext, SimProviders, SimTimeProvider, SimulationResult, TimeProvider, Workload,
};
use paros_bench::plan::Pace;
use paros_bench::program::{TENANT, drive};
use paros_bench::record::{HEADER, Header};
use paros_bench::report::{Numbers, Quantile, Report};
use paros_bench::target::Target;
use paros_bench::{Cli, Command, RunArgs};
use paros_client::{
    Client, Journal, JournalError, JournalName, JournalView, LeaderUuid, NamespacePath, Patience,
    Seq, TenantName, Value, WriteLimits,
};

use crate::cell::{self, Machines, failed, with_client};

/// The records of a second.
const RATE: u32 = 200;

/// The records of a run: 6 seconds of them, of which the first one is the
/// warm-up.
const RECORDS: u64 = 1200;

/// When a write breaks, from the first one on: after the warm-up.
const EARLY: Duration = Duration::from_secs(2);

/// The program that takes the journal in [`Break::Deposes`].
const OTHER: u128 = 9;

/// How long [`Break::Stops`] holds a write.
const STOP: Duration = Duration::from_secs(2);

/// How much longer [`Break::Slows`] makes a write.
const SLOW: Duration = Duration::from_secs(1);

/// The records of a second that are too many for [`Break::Slows`]: one write of the
/// default limits carries 1,024.
const TOO_MANY: u32 = 10_000;

/// What is wrong with the journal that the load calls.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Break {
    Nothing,
    /// One record of a page has another byte.
    Flips,
    /// One record of a page is not there.
    Drops,
    /// One record of a page is there two times.
    Repeats,
    /// Two records of a page have changed places.
    Swaps,
    /// One write waits for [`STOP`].
    Stops,
    /// One write lands, and its answer is lost.
    LosesAnswer,
    /// One write is lost.
    LosesWrite,
    /// Another program takes the journal before one write.
    Deposes,
    /// Each write takes [`SLOW`] more.
    Slows,
    /// No write and no claim has an answer any more, and none lands.
    Dies,
}

/// The writes that had their answer: when, from the first write on, and the records.
type Log = Arc<Mutex<Vec<(Duration, Vec<Value>)>>>;

/// A journal with one [`Break`], one time.
struct Broken<'a> {
    inner: Journal<'a, SimProviders>,
    time: SimTimeProvider,
    /// The break that did not happen yet.
    breaks: Break,
    /// The time of the first write.
    first: Option<Duration>,
    log: Log,
}

impl Broken<'_> {
    /// Whether the warm-up is over.
    fn late(&self) -> bool {
        self.first
            .is_some_and(|first| self.time.now() >= first + EARLY)
    }

    fn dies(&self) -> bool {
        self.breaks == Break::Dies && self.late()
    }

    /// Whether `one` is the break, and it happens now.
    fn now(&mut self, one: Break) -> bool {
        let now = self.breaks == one;
        if now {
            self.breaks = Break::Nothing;
        }
        now
    }
}

impl Target for Broken<'_> {
    async fn take_over(&mut self) -> Result<JournalView, JournalError> {
        if self.dies() {
            return Err(JournalError::NoAnswer);
        }
        self.inner.take_over().await
    }

    async fn write(&mut self, records: Vec<Value>) -> Result<Seq, JournalError> {
        let first = *self.first.get_or_insert_with(|| self.time.now());
        if self.dies() {
            return Err(JournalError::NoAnswer);
        }
        if self.breaks == Break::Slows {
            self.time.sleep(SLOW).await.expect("the simulation runs");
        }
        if self.late() {
            if self.now(Break::Stops) {
                let slept = self.time.sleep(STOP).await;
                slept.expect("the simulation runs");
            }
            if self.now(Break::LosesWrite) {
                return Err(JournalError::NoAnswer);
            }
            if self.now(Break::LosesAnswer) {
                self.inner.write(records).await?;
                return Err(JournalError::NoAnswer);
            }
            if self.now(Break::Deposes) {
                let (other, me) = (Some(LeaderUuid(OTHER)), self.inner.writer());
                let taken = self.inner.handle()?.set_leader(other, me).await;
                taken.expect("this program leads, and the network has no fault");
            }
        }
        let sent = records.clone();
        let written = self.inner.write(records).await?;
        let answered = self.time.now().saturating_sub(first);
        self.log.lock().expect("no panic").push((answered, sent));
        Ok(written)
    }

    async fn read(&mut self, from: Seq) -> Result<Vec<Value>, JournalError> {
        let mut page = Target::read(&mut self.inner, from).await?;
        // The second record of the first page that has another one after it.
        if page.len() > 2 {
            if self.now(Break::Flips) {
                let mut bytes = page[1].as_bytes().to_vec();
                *bytes.last_mut().expect("a record has a header") ^= 1;
                page[1] = Value::from(bytes);
            }
            if self.now(Break::Drops) {
                page.remove(1);
            }
            if self.now(Break::Repeats) {
                page.insert(1, page[1].clone());
            }
            if self.now(Break::Swaps) {
                page.swap(1, 2);
            }
        }
        Ok(page)
    }
}

/// What a test runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Case {
    /// One run, of this many writers.
    Run(u32, Break),
    /// As [`Break::Stops`], with this pace.
    Stop(Pace),
    /// A run that asks for more than the journal takes.
    Overload,
    /// Two runs of one seed, or of two.
    Again { other_seed: bool },
}

/// A program beside a cell that has a journal already.
struct Program(Case);

#[async_trait]
impl Workload for Program {
    fn name(&self) -> &'static str {
        "bench"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let case = self.0;
        with_client(ctx, Patience::DEFAULT, async |client| {
            client.init(WriteLimits::DEFAULT).await.map_err(failed)?;
            match case {
                Case::Run(writers, breaks) => alone(ctx, client, writers, breaks).await,
                Case::Stop(pace) => {
                    let args = args(1, 7)?;
                    let (report, _) = load(ctx, client, &args, pace, Break::Stops).await?;
                    judge_stop(&report).map_err(failed)
                }
                Case::Overload => {
                    let args = RunArgs {
                        max_rate: TOO_MANY,
                        ..args(1, 7)?
                    };
                    let (report, log) = load(ctx, client, &args, Pace::Open, Break::Slows).await?;
                    judge_overload(&report, &log).map_err(failed)
                }
                Case::Again { other_seed } => again(ctx, client, other_seed).await,
            }
        })
        .await
    }
}

/// The options of a run of `writers`.
fn args(writers: u32, seed: u64) -> SimulationResult<RunArgs> {
    let line = format!(
        "paros-bench run --writers {writers} --seed {seed} --max-rate {RATE} --record-bytes 100 \
         --warmup 1s --duration 5s"
    );
    match Cli::try_parse_from(line.split_whitespace())
        .map_err(failed)?
        .command
    {
        Command::Run(args) => Ok(args),
        Command::Report(_) => Err(failed("the line says run")),
    }
}

/// Runs the load of `args`, and gives the report and its [`Log`].
async fn load(
    ctx: &SimContext,
    client: &Client<SimProviders>,
    args: &RunArgs,
    pace: Pace,
    breaks: Break,
) -> SimulationResult<(Report, Vec<(Duration, Vec<Value>)>)> {
    let log = Log::default();
    let wrap = |inner| Broken {
        inner,
        time: ctx.time().clone(),
        breaks,
        first: None,
        log: log.clone(),
    };
    let report = drive(client, args, pace, wrap, |_| {}).await;
    let report = report.map_err(failed)?;
    let log = std::mem::take(&mut *log.lock().expect("no panic"));
    Ok((report, log))
}

/// The journals of `tenant`.
async fn journals(
    client: &Client<SimProviders>,
    tenant: &TenantName,
) -> SimulationResult<Vec<String>> {
    let namespace = client.namespace(NamespacePath::default_of(tenant.clone()));
    let listed = namespace.list().await.map_err(failed)?;
    Ok(listed
        .into_iter()
        .map(|(name, _)| name.to_string())
        .collect())
}

async fn tenants(client: &Client<SimProviders>) -> SimulationResult<Vec<String>> {
    let listed = client.tenants().await.map_err(failed)?;
    Ok(listed.into_iter().map(|one| one.name.to_string()).collect())
}

/// One run, and what it leaves in the cell.
async fn alone(
    ctx: &SimContext,
    client: &Client<SimProviders>,
    writers: u32,
    breaks: Break,
) -> SimulationResult<()> {
    let acme = TenantName::new("acme").expect("a name");
    client.create_tenant(&acme).await.map_err(failed)?;
    let orders = JournalName::new("orders").expect("a name");
    let namespace = client.namespace(NamespacePath::default_of(acme.clone()));
    namespace.create(&orders).await.map_err(failed)?;
    let before = tenants(client).await?;

    let args = args(writers, 7)?;
    let (report, _) = load(ctx, client, &args, Pace::Open, breaks).await?;
    judge(&report, breaks).map_err(failed)?;

    let mut after = tenants(client).await?;
    after.retain(|name| name != TENANT);
    let bench = TenantName::new(TENANT).expect("a name");
    let path = NamespacePath::default_of(bench.clone());
    let of_bench = journals(client, &bench).await?;
    let of_bench: Vec<_> = of_bench
        .iter()
        .map(|name| format!("{path}/{name}"))
        .collect();
    let mut of_run = report.runs[0].journals.clone();
    of_run.sort();
    if after != before || journals(client, &acme).await? != ["orders"] || of_bench != of_run {
        return Err(failed(format!(
            "cell: the tenants were {before:?} and are {after:?}, `bench` has {of_bench:?}"
        )));
    }
    Ok(())
}

/// Two runs, the second one with another seed or not.
async fn again(
    ctx: &SimContext,
    client: &Client<SimProviders>,
    other_seed: bool,
) -> SimulationResult<()> {
    let mut runs = Vec::new();
    for seed in [7, if other_seed { 8 } else { 7 }] {
        let args = args(1, seed)?;
        let (report, log) = load(ctx, client, &args, Pace::Open, Break::Nothing).await?;
        judge(&report, Break::Nothing).map_err(failed)?;
        // Only the id of the run is another one.
        let sent = log.iter().flat_map(|(_, records)| records).map(|record| {
            let header = Header::of(record.as_bytes()).expect("a record has a header");
            let bytes = record.as_bytes()[HEADER..].to_vec();
            (header.writer, header.index, header.planned, bytes)
        });
        runs.push(sent.collect::<Vec<_>>());
    }
    if runs[0] == runs[1] {
        Ok(())
    } else {
        Err(failed("again: the two runs sent other records"))
    }
}

/// Judges the report of a run with one break at most.
fn judge(report: &Report, breaks: Break) -> Result<(), String> {
    if let Some(wrong) = report.check.wrong.first() {
        return Err(format!("records: {wrong}"));
    }
    let not_written = report.write.errors.get(Numbers::NOT_WRITTEN).copied();
    let not_written = not_written.unwrap_or_default();
    let errors: Vec<_> = report.write.errors.iter().collect();
    let right = match breaks {
        Break::LosesAnswer | Break::LosesWrite => errors == [(&"NoAnswer".to_owned(), &1)],
        Break::Deposes => {
            let one = report.write.errors.get("Deposed") == Some(&1);
            one && not_written > 0 && report.write.errors() == not_written + 1
        }
        // It asks again and again until the end of its time.
        Break::Dies => errors.len() == 2 && report.write.errors["NoAnswer"] > 10,
        _ => errors.is_empty(),
    };
    if !right {
        return Err(format!("errors: {errors:?}"));
    }
    if report.good() == (breaks == Break::Deposes) {
        return Err(format!("good: the writers stopped: {:?}", report.stopped));
    }
    let p50 = report.write.latency(Quantile::P50).unwrap_or_default();
    if (not_written > RECORDS / 2) != p50.is_infinite() {
        return Err(format!("never: p50 is {p50} ms, {not_written} not written"));
    }
    // Each record of the plan is in the report one time: read back, or not written.
    let records = report.check.records + not_written;
    if records != RECORDS {
        return Err(format!("count: {records} records of {RECORDS}"));
    }
    let measured = report.write.records();
    if not_written == 0 && measured.abs_diff(5 * u64::from(RATE)) > 1 {
        return Err(format!("measured: {measured} records count"));
    }
    Ok(())
}

/// The latency counts from the planned time: a stop of [`STOP`] shows in each
/// record that waited for it.
fn judge_stop(report: &Report) -> Result<(), String> {
    judge_records(report)?;
    let p99 = report.write.latency(Quantile::P99).unwrap_or_default();
    let slow = report.write.above(Duration::from_secs(1));
    if p99 < 1900.0 || slow < u64::from(RATE) {
        return Err(format!(
            "stop: p99 is {p99} ms, and {slow} records took 1 s"
        ));
    }
    Ok(())
}

/// A run that asks for too much says how much the journal took in its time, ends
/// 30 seconds after its plan, and counts what is left as slower than all.
fn judge_overload(report: &Report, log: &[(Duration, Vec<Value>)]) -> Result<(), String> {
    if !report.good() {
        return Err(format!("records: {:?}", report.check.wrong));
    }
    let not_written = report.write.errors.get(Numbers::NOT_WRITTEN).copied();
    let (left, landed) = (not_written.unwrap_or_default(), report.check.records);
    if left + landed != 6 * u64::from(TOO_MANY) {
        return Err(format!("count: {left} not written and {landed} written"));
    }
    // One write each second at most, from the start to 30 seconds after the end.
    if landed > 37 * 1024 {
        return Err(format!("drain: {landed} records landed"));
    }
    // The answers from the end of the warm-up to the end of the plan. The first write
    // starts less than one millisecond after the plan does.
    let answers = |from: u64, to: u64| -> usize {
        let window = Duration::from_millis(from)..Duration::from_millis(to);
        let answers = log.iter().filter(|(at, _)| window.contains(at));
        answers.map(|(_, records)| records.len()).sum()
    };
    let (sure, most) = (answers(1000, 5999), answers(999, 6000));
    let counted = (report.records_per_second() * 5.0).round();
    let equal = (sure..=most).any(|count| counted.to_string() == count.to_string());
    if sure == 0 || !equal {
        return Err(format!("rate: {counted} records and not {sure} to {most}"));
    }
    match report.write.latency(Quantile::P99) {
        Some(f64::INFINITY) => Ok(()),
        p99 => Err(format!("never: p99 is {p99:?}")),
    }
}

/// Every record that a run wrote is right.
fn judge_records(report: &Report) -> Result<(), String> {
    match report.check.wrong.first() {
        Some(wrong) => Err(format!("records: {wrong}")),
        None if report.write.errors.is_empty() => Ok(()),
        None => Err(format!("errors: {:?}", report.write.errors)),
    }
}

fn red(case: Case) -> Option<(u64, String)> {
    let machines = Machines::default();
    cell::red(&machines, |simulation| simulation.workload(Program(case)))
}

fn holds(case: Case) {
    cell::holds(&format!("{case:?}"), || red(case), 4);
}

fn turns_red(case: Case, rule: &str) {
    cell::turns_red(&format!("{case:?}"), || red(case), rule, &[]);
}

#[test]
fn a_run_writes_each_record_one_time() {
    holds(Case::Run(1, Break::Nothing));
}

#[test]
fn the_writers_of_a_run_share_the_rate() {
    holds(Case::Run(3, Break::Nothing));
}

#[test]
fn a_changed_byte_fails_the_run() {
    let rule = "record 1 of writer 0 has other bytes";
    turns_red(Case::Run(1, Break::Flips), rule);
}

#[test]
fn a_missing_record_fails_the_run() {
    let rule = "record 1 of writer 0 is missing: record 2 is in its place";
    turns_red(Case::Run(1, Break::Drops), rule);
}

#[test]
fn a_repeated_record_fails_the_run() {
    let rule = "record 1 of writer 0 is there two times";
    turns_red(Case::Run(1, Break::Repeats), rule);
}

#[test]
fn two_swapped_records_fail_the_run() {
    let rule = "record 1 of writer 0 is missing: record 2 is in its place";
    turns_red(Case::Run(1, Break::Swaps), rule);
}

#[test]
fn a_write_with_no_answer_lands_one_time() {
    holds(Case::Run(1, Break::LosesAnswer));
    holds(Case::Run(1, Break::LosesWrite));
}

#[test]
fn a_run_that_loses_its_journal_counts_what_is_left() {
    holds(Case::Run(1, Break::Deposes));
}

#[test]
fn a_journal_that_dies_ends_the_run() {
    holds(Case::Run(1, Break::Dies));
}

#[test]
fn an_overload_shows_in_the_report() {
    holds(Case::Overload);
}

#[test]
fn a_stop_shows_in_each_record_that_waited() {
    holds(Case::Stop(Pace::Open));
}

#[test]
fn a_closed_loop_hides_a_stop_and_turns_red() {
    turns_red(Case::Stop(Pace::Closed), "stop: p99 is");
}

#[test]
fn a_seed_gives_the_same_run() {
    holds(Case::Again { other_seed: false });
}

#[test]
fn another_seed_gives_another_run() {
    let rule = "again: the two runs sent other records";
    turns_red(Case::Again { other_seed: true }, rule);
}
