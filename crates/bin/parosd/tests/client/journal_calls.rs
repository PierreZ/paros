//! `parosctl journal write`, `claim`, `release` and `read`, and
//! [`paros_client::Journal`], against five real machines, on the simulated
//! network and disks of moonpool-sim.
//!
//! `parosctl` creates one tenant and one journal first, through the controller
//! that the machines elected.
//!
//! [`Typed::judge`] holds a whole read to what the commands said. Each
//! control is a client that breaks one rule, and the judge must name it.
//! Every run draws a new seed, and a red run prints it.

use std::collections::BTreeSet;
use std::io;
use std::net::SocketAddr;
use std::pin::pin;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::Poll;
use std::time::Duration;

use async_trait::async_trait;
use clap::Parser;
use futures::future::{Either, FutureExt as _, join, select};
use moonpool_sim::{
    RandomProvider, SimContext, SimProviders, SimulationError, SimulationResult, TimeProvider,
    Workload,
};
use paros_client::{
    ClientError, Journal, JournalError, JournalName, JournalView, LeaderUuid, NamespacePath,
    Patience, Seq, TenantName, Value, WriteLimits,
};
use paros_control::cell::health::TaskHealth;
use paros_journal::handle::CallError;
use parosctl::{Cli, CommandError, data, program};

use crate::cell::{
    self, HEALS, Machines, POLL, Person, cut, failed, heal, on_journal, parosctl, types, types_to,
    untimed, with_client, with_runtime,
};

/// The journal of every test.
const ORDERS: &str = "acme/default/orders";

/// Its tenant.
const TENANT: &str = "acme";

/// How many commands each of two clients runs in [`Case::TwoClients`].
const COMMANDS: usize = 8;

/// The most commands that [`Case::CommandWithoutAnswer`] cuts. It stops at the
/// first one that a cut hits after its write left.
const CUT_COMMANDS: usize = 300;

/// The most take overs that [`Case::ReleasedClaim`] cuts. It stops at the
/// first one whose claim won and lost its answer.
const CUT_CLAIMS: usize = 300;

/// The most commands that [`Case::ClaimedCommand`] runs.
const CLAIMED_COMMANDS: usize = 200;

fn acme() -> TenantName {
    TenantName::new(TENANT).expect("a name")
}

fn orders() -> JournalName {
    JournalName::new("orders").expect("a name")
}

fn value(record: &str) -> Value {
    Value::from(record.as_bytes())
}

/// What a command said about the records that it typed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Said {
    /// "Committed", from this position.
    Committed(u64),
    /// "These records are not in it", because of another program.
    Refused,
    /// It failed before the records were sent.
    NotSent,
    /// "They can be in it, now or later".
    MaybeWritten,
}

/// Every command that wrote to the journal.
#[derive(Clone, Debug, Default)]
struct Typed(Vec<(Vec<String>, Said)>);

impl Typed {
    /// Judges `read`, the whole journal, one record on each line.
    fn judge(&self, read: &[String]) -> Result<(), String> {
        let typed: BTreeSet<_> = self.0.iter().flat_map(|(records, _)| records).collect();
        let mut seen = BTreeSet::new();
        for record in read {
            if !typed.contains(record) {
                return Err(format!("typed: nobody typed {record:?}"));
            }
            if !seen.insert(record) {
                return Err(format!("once: {record:?} is there two times"));
            }
        }
        for (records, said) in &self.0 {
            match said {
                Said::Committed(at) => {
                    let at = usize::try_from(*at).expect("a small position");
                    let found = read.get(at..at + records.len());
                    if found != Some(records.as_slice()) {
                        return Err(format!(
                            "committed: {records:?} at {at}, and a read gives {found:?}"
                        ));
                    }
                }
                Said::Refused => {
                    if let Some(found) = records.iter().find(|record| read.contains(record)) {
                        return Err(format!("refused: {found:?} is in the journal"));
                    }
                }
                Said::NotSent => {
                    if let Some(found) = records.iter().find(|record| read.contains(record)) {
                        return Err(format!("unsent: {found:?} is in the journal"));
                    }
                }
                // One write: all of them in a row, or none.
                Said::MaybeWritten => {
                    let at = read.iter().position(|record| records.contains(record));
                    let found = at.map(|at| read.get(at..at + records.len()));
                    if found.is_some_and(|found| found != Some(records.as_slice())) {
                        return Err(format!("whole: {records:?}, and a read gives {found:?}"));
                    }
                }
            }
        }
        Ok(())
    }
}

/// How a client writes. Every one but the first three breaks a rule.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Pen {
    /// `parosctl journal write`.
    Parosctl,
    /// [`Journal::take_over`] and [`Journal::write`], with cuts that aim at
    /// the write, as for the pens below.
    Library,
    /// [`Journal::append`], and [`Journal::settle`] after no answer. The
    /// patience of the client is short, so that some appends need it.
    Append,
    /// After no answer, it appends the records again.
    AppendsAgain,
    /// No answer counts as written.
    NoAnswerIsWritten,
    /// After no answer, it writes again at the end that the journal has then.
    WritesAtANewPosition,
    /// It writes under the id of the writer that it finds, and counts a
    /// refusal as written.
    TakesNoPlace,
}

/// What the clients of a run share.
#[derive(Default)]
struct Shared {
    /// The journal exists: the second client starts.
    created: bool,
    /// The first client ended, also with an error.
    over: bool,
    /// How many clients have no more commands to run.
    ended: usize,
    typed: Typed,
    /// The last writer that the second client of [`Case::ReleasedClaim`]
    /// released.
    released: Option<LeaderUuid>,
}

#[derive(Clone, Default)]
struct Run {
    machines: Machines,
    shared: Arc<Mutex<Shared>>,
}

impl Run {
    fn lock(&self) -> MutexGuard<'_, Shared> {
        self.shared.lock().expect("no test thread panicked")
    }

    async fn until(
        &self,
        ctx: &SimContext,
        holds: impl Fn(&Shared) -> bool,
    ) -> SimulationResult<()> {
        while !holds(&self.lock()) {
            ctx.time().sleep(POLL).await.map_err(failed)?;
        }
        Ok(())
    }
}

/// The time that a reader is at the end of the journal before more comes.
const LATE: Duration = Duration::from_secs(20);

/// The whole journal, as `parosctl journal read` prints it.
async fn read_all(ctx: &SimContext) -> SimulationResult<Vec<String>> {
    let printed = parosctl(ctx, &["journal", "read", ORDERS])
        .await?
        .map_err(failed)?;
    Ok(printed.lines().map(str::to_owned).collect())
}

/// What `parosctl journal write` prints for `count` records from the position
/// `at`, without its time.
fn committed(at: u64, count: u64) -> String {
    let path = ORDERS.parse().expect("a path");
    untimed(&data::committed(&path, Seq(at), count, 0).text)
}

/// The words of `parosctl journal write` with `records`.
fn write_words(records: &[String]) -> Vec<&str> {
    let words = ["journal", "write", ORDERS].into_iter();
    words.chain(records.iter().map(String::as_str)).collect()
}

/// Writes `records` with `parosctl journal write`, on the command line or in the
/// input, and answers what it said.
async fn type_records(ctx: &SimContext, records: &[String]) -> SimulationResult<Said> {
    if ctx.random().random_ratio() < 0.5 {
        return what_it_said(records, parosctl(ctx, &write_words(records)).await?);
    }
    let person = Person::with(records);
    let ended = types(ctx, &person, &["journal", "write", ORDERS]).await?;
    what_it_said(records, ended.map(|()| person.printed()))
}

/// Reads what `parosctl journal write` printed for `records`.
fn what_it_said(records: &[String], printed: Result<String, String>) -> SimulationResult<Said> {
    let error = match printed {
        Ok(printed) => {
            let count = records.len() as u64;
            let (_, place) = printed.split_once(" written, position").expect("a place");
            let digits = place.split(|c: char| !c.is_ascii_digit());
            let mut numbers = digits.filter(|word| !word.is_empty()).map(str::parse);
            let at = numbers.next().expect("a position").map_err(failed)?;
            assert_eq!(untimed(&printed), committed(at, count));
            return Ok(Said::Committed(at));
        }
        Err(error) => error,
    };
    let path = || ORDERS.parse().expect("a path");
    let not_sent = [
        ClientError::NoAnswer.to_string(),
        ClientError::NotReady.to_string(),
    ];
    if error == CommandError::Claimed(path()).to_string() {
        Ok(Said::Refused)
    } else if error == CommandError::MaybeWritten(path()).to_string() {
        Ok(Said::MaybeWritten)
    } else if not_sent.contains(&error) {
        Ok(Said::NotSent)
    } else {
        Err(failed(format!("said: {records:?}: {error}")))
    }
}

/// Writes `records` as `pen` does, on an open journal. On half of the calls
/// the network cuts this client around the write.
async fn write_with(
    ctx: &SimContext,
    run: &Run,
    pen: Pen,
    records: &[String],
) -> SimulationResult<Said> {
    let values: Vec<Value> = records.iter().map(|record| value(record)).collect();
    if matches!(pen, Pen::Append | Pen::AppendsAgain) {
        return append_with(ctx, run, pen, values).await;
    }
    with_client(ctx, Patience::DEFAULT, async |client| {
        on_journal(
            &client.namespace(NamespacePath::default_of(acme())),
            &orders(),
            async |journal| {
                let view = journal.view().await.map_err(failed)?;
                let place = match view.leader {
                    Some(writer) if pen == Pen::TakesNoPlace => (writer, view.next_seq),
                    _ => {
                        let view = journal.take_over().await.map_err(failed)?;
                        (journal.writer().expect("it took over"), view.next_seq)
                    }
                };
                let write = async {
                    if pen == Pen::Library {
                        return match journal.write(values).await {
                            Ok(at) => Ok(Said::Committed(at.0)),
                            Err(JournalError::Deposed) => Ok(Said::Refused),
                            Err(error) => Err(failed(error)),
                        };
                    }
                    break_a_rule(journal, pen, place, &values).await
                };
                let (said, cuts) = join(write, cut_at_random(ctx, run, 0.5, 8)).await;
                cuts?;
                said
            },
        )
        .await
    })
    .await
}

/// Appends `records` as `pen` does, with cuts as for [`write_with`].
async fn append_with(
    ctx: &SimContext,
    run: &Run,
    pen: Pen,
    records: Vec<Value>,
) -> SimulationResult<Said> {
    let once = Patience {
        total: Some(Duration::ZERO),
        ..Patience::DEFAULT
    };
    with_client(ctx, Patience::DEFAULT, async |opens| {
        // The machines can need a moment before the first open.
        opens
            .namespace(NamespacePath::default_of(acme()))
            .describe(&orders())
            .await
            .map_err(failed)
    })
    .await?;
    with_client(ctx, once, async |client| {
        on_journal(
            &client.namespace(NamespacePath::default_of(acme())),
            &orders(),
            async |journal| {
                let append = async {
                    let mut answer = if pen == Pen::Append {
                        journal.append(records.clone()).await
                    } else {
                        append_new(journal, &records).await
                    };
                    while let Err(JournalError::NoAnswer) = answer {
                        answer = if pen == Pen::Append {
                            let next = journal.append(records.clone()).await;
                            assert!(matches!(next, Err(JournalError::Unsettled)), "{next:?}");
                            let settled = journal.settle().await;
                            settled.map(|at| at.expect("its outcome was not known"))
                        } else {
                            append_new(journal, &records).await
                        };
                    }
                    answer.map(|at| Said::Committed(at.0)).map_err(failed)
                };
                let (said, cuts) = join(append, cut_at_random(ctx, run, 0.5, 8)).await;
                cuts?;
                said
            },
        )
        .await
    })
    .await
}

/// A new append of `records`, whatever became of the one before.
async fn append_new(
    journal: &Journal<'_, SimProviders>,
    records: &[Value],
) -> Result<Seq, JournalError> {
    match journal.handle()?.append(records.to_vec()).await {
        Ok(written) => Ok(written.seq),
        Err(CallError::Unknown) => Err(JournalError::NoAnswer),
        Err(error) => Err(JournalError::Unexpected(error)),
    }
}

/// Writes `records` at `place` with the calls of the handle, and breaks the
/// rule of `pen`.
async fn break_a_rule(
    journal: &mut Journal<'_, SimProviders>,
    pen: Pen,
    (uuid, mut at): (LeaderUuid, Seq),
    records: &[Value],
) -> SimulationResult<Said> {
    loop {
        match journal
            .handle()
            .map_err(failed)?
            .write(uuid, at, records.to_vec())
            .await
        {
            Ok(written) => return Ok(Said::Committed(written.seq.0)),
            Err(CallError::Unknown) => match pen {
                Pen::NoAnswerIsWritten => return Ok(Said::Committed(at.0)),
                Pen::WritesAtANewPosition => {
                    at = journal.view().await.map_err(failed)?.next_seq;
                }
                _ => {}
            },
            Err(CallError::Refused(_)) if pen == Pen::TakesNoPlace => {
                return Ok(Said::Committed(at.0));
            }
            Err(CallError::Refused(_)) => return Ok(Said::Refused),
            Err(error) => return Err(failed(format!("{error:?}"))),
        }
    }
}

/// Cuts this client with the probability `share`, at most `within_ms` from
/// now, for longer than a call of a journal waits.
async fn cut_at_random(
    ctx: &SimContext,
    run: &Run,
    share: f64,
    within_ms: u64,
) -> SimulationResult<()> {
    let random = ctx.random();
    if !random.random_bool(share) {
        return Ok(());
    }
    let wait = Duration::from_millis(random.random_range(0..within_ms));
    ctx.time().sleep(wait).await.map_err(failed)?;
    cut(
        ctx,
        &run.machines,
        Duration::from_millis(random.random_range(3_200..5_000)),
    )
    .await
}

/// One of the two clients of [`Case::TwoClients`]: it runs its commands one
/// after the other, and the network cuts it in the middle of some of them.
async fn type_all(ctx: &SimContext, run: &Run, pen: Pen, who: &str) -> SimulationResult<()> {
    let typed = type_commands(ctx, run, pen, who).await;
    // Also after a failure: the other client waits for this one.
    run.lock().ended += 1;
    typed
}

async fn type_commands(ctx: &SimContext, run: &Run, pen: Pen, who: &str) -> SimulationResult<()> {
    let random = ctx.random();
    for n in 0..COMMANDS {
        let count = random.random_range(1..4_usize);
        let records: Vec<String> = (0..count).map(|k| format!("{who}-{n}-{k}")).collect();
        let said = if pen == Pen::Parosctl {
            let command = type_records(ctx, &records);
            let (said, cuts) = join(command, cut_at_random(ctx, run, 0.6, 150)).await;
            cuts?;
            said
        } else {
            write_with(ctx, run, pen, &records).await
        };
        let said = said?;
        // Each cut ends before the patience of a client does. A client that
        // claims the journal for each of its commands can stop the other one.
        let claims = !matches!(pen, Pen::Parosctl | Pen::Append | Pen::AppendsAgain);
        if !(matches!(said, Said::Committed(_)) || claims && said == Said::Refused) {
            return Err(failed(format!("said: {records:?}: {said:?}")));
        }
        run.lock().typed.0.push((records, said));
    }
    Ok(())
}

/// What a run does once the journal exists.
#[derive(Clone, Copy, Debug)]
enum Case {
    TwoClients(Pen),
    ManyPages,
    InputAndFollow,
    Deposed {
        again: bool,
    },
    OneMachineDies,
    NoAnswer,
    CommandWithoutAnswer,
    ClaimedCommand,
    UnsettledAppend,
    SilentMachine,
    TimeLimit,
    /// The first client fails before the journal exists.
    NoJournal,
    ReleasedClaim,
    Namespaces,
}

/// The first client. It forms the cell, and judges at the end.
struct First(Run, Case);

#[async_trait]
impl Workload for First {
    fn name(&self) -> &'static str {
        "first"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let done = Box::pin(self.commands(ctx)).await;
        // Also after a failure: the second client waits for the journal.
        self.0.lock().over = true;
        done
    }
}

impl First {
    async fn commands(&self, ctx: &SimContext) -> SimulationResult<()> {
        let Self(run, case) = self;
        if let Case::NoJournal = case {
            return Err(failed("setup: no journal"));
        }
        form(ctx).await?;
        run.lock().created = true;
        match *case {
            Case::TwoClients(pen) => {
                type_all(ctx, run, pen, "first").await?;
                run.until(ctx, |run| run.ended == 2).await?;
                let typed = run.lock().typed.clone();
                typed.judge(&read_all(ctx).await?).map_err(failed)
            }
            Case::ManyPages => many_pages(ctx).await,
            Case::InputAndFollow => Box::pin(input_and_follow(ctx, run)).await,
            Case::Deposed { again } => deposed(ctx, again).await,
            Case::OneMachineDies => one_machine_dies(ctx, run).await,
            Case::NoAnswer => no_answer(ctx, run).await,
            Case::CommandWithoutAnswer => command_without_answer(ctx, run).await,
            Case::ClaimedCommand => claimed_command(ctx).await,
            Case::UnsettledAppend => unsettled_append(ctx, run).await,
            Case::SilentMachine => silent_machine(ctx, run).await,
            Case::TimeLimit => {
                short_status(ctx, run).await?;
                time_limit(ctx, run).await
            }
            Case::NoJournal => unreachable!("it ended before the journal"),
            Case::ReleasedClaim => released_claim(ctx, run).await,
            Case::Namespaces => {
                two_namespaces(ctx).await?;
                lists(ctx).await
            }
        }
    }
}

/// The second client of [`Case::TwoClients`] and [`Case::ReleasedClaim`],
/// with an address of its own. In every case it waits for the journal, or for
/// the end of the first one.
struct Second(Run, Case);

#[async_trait]
impl Workload for Second {
    fn name(&self) -> &'static str {
        "second"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let Self(run, case) = self;
        run.until(ctx, |run| run.created || run.over).await?;
        let created = run.lock().created;
        if let Case::TwoClients(pen) = *case
            && created
        {
            type_all(ctx, run, pen, "second").await?;
        }
        if matches!(case, Case::ReleasedClaim) && created {
            release_all(ctx, run).await?;
        }
        Ok(())
    }
}

/// Forms the cell, and creates [`ORDERS`], which is empty.
async fn form(ctx: &SimContext) -> SimulationResult<()> {
    for words in [
        &["cell", "init", "--cell", &cell::nodes()][..],
        &["tenant", "create", TENANT],
        &["journal", "create", ORDERS],
    ] {
        parosctl(ctx, words).await?.map_err(failed)?;
    }
    // What is no record is no part of the answer.
    let person = Person::default();
    assert_eq!(
        types(ctx, &person, &["journal", "read", ORDERS]).await?,
        Ok(())
    );
    assert_eq!(person.printed(), "");
    let empty = format!("Journal {ORDERS} has no records\n");
    assert!(person.notes().ends_with(&empty), "{}", person.notes());
    Ok(())
}

/// A person makes a second namespace: a journal of it has the name of one in `default`,
/// and each namespace shows its own.
async fn two_namespaces(ctx: &SimContext) -> SimulationResult<()> {
    let prints = async |words: &[&str]| parosctl(ctx, words).await?.map_err(failed);
    let created = prints(&["namespace", "create", "acme/billing"]).await?;
    assert!(created.starts_with("Namespace acme/billing created ("));
    let list = "NAMESPACE     NOTE\nacme/billing\nacme/default\n";
    assert_eq!(prints(&["namespace", "list", TENANT]).await?, list);
    let empty = prints(&["namespace", "status", "acme/billing"]).await?;
    assert!(empty.contains("  Journals               - 0\n"), "{empty}");
    for journal in ["acme/billing/orders", "acme/billing/bills"] {
        prints(&["journal", "create", journal]).await?;
    }
    let journals = async |words: &[&str]| {
        let shown = prints(&[&["--json"], words].concat()).await?;
        let shown: serde_json::Value = serde_json::from_str(&shown).map_err(failed)?;
        assert_eq!(shown["available"], true, "{shown}");
        let all = shown["journals"].as_array().cloned().unwrap_or_default();
        let names = all.iter().filter_map(|one| one["journal"].as_str());
        Ok::<_, SimulationError>(names.map(str::to_owned).collect::<Vec<_>>())
    };
    let bills = ["acme/billing/bills", "acme/billing/orders"];
    assert_eq!(
        journals(&["namespace", "status", "acme/billing"]).await?,
        bills
    );
    assert_eq!(
        journals(&["namespace", "status", "acme/default"]).await?,
        [ORDERS]
    );
    let tenant = journals(&["tenant", "status", TENANT]).await?;
    assert_eq!(tenant, [&bills[..], &[ORDERS]].concat());
    // A list of one namespace has no journal of the other one.
    let listed = "JOURNAL\nacme/billing/bills\nacme/billing/orders\n";
    assert_eq!(prints(&["journal", "list", "acme/billing"]).await?, listed);
    let listed = format!("JOURNAL\n{}\n{}\n{ORDERS}\n", bills[0], bills[1]);
    assert_eq!(prints(&["journal", "list", TENANT]).await?, listed);

    let own = prints(&["namespace", "list", "paros"]).await?;
    assert!(
        own.contains("  used by paros, stays in its cell\n"),
        "{own}"
    );
    let cell = own
        .split_whitespace()
        .find(|word| word.starts_with("paros/"));
    let own = journals(&["namespace", "status", cell.expect("the namespace")]).await?;
    assert_eq!(own.len(), 2, "{own:?}");

    for (words, says) in [
        (
            ["namespace", "create", "acme/billing"],
            "namespace acme/billing exists already",
        ),
        (
            ["namespace", "create", "bank/billing"],
            "tenant bank does not exist",
        ),
        (
            ["namespace", "create", "paros/mine"],
            "this tenant belongs to paros itself",
        ),
        (["namespace", "list", "bank"], "tenant bank does not exist"),
        (
            ["namespace", "status", "acme/bills"],
            "namespace acme/bills does not exist",
        ),
        (
            ["namespace", "status", "bank/default"],
            "tenant bank does not exist",
        ),
        (["tenant", "status", "bank"], "tenant bank does not exist"),
        (
            ["journal", "list", "acme/bills"],
            "namespace acme/bills does not exist",
        ),
        (["journal", "list", "bank"], "tenant bank does not exist"),
    ] {
        assert_eq!(
            parosctl(ctx, &words).await?,
            Err(says.to_owned()),
            "{words:?}"
        );
    }
    Ok(())
}

/// `node list` and `cell list` name each node of the one cell, in service, in the order of
/// the addresses.
async fn lists(ctx: &SimContext) -> SimulationResult<()> {
    let prints = async |words: &[&str]| parosctl(ctx, words).await?.map_err(failed);
    let mut nodes: Vec<SocketAddr> = cell::nodes()
        .split(',')
        .map(|node| node.parse().map_err(failed))
        .collect::<Result<_, _>>()?;
    nodes.sort_unstable();
    let width = nodes
        .iter()
        .map(|node| node.to_string().len())
        .max()
        .unwrap_or(0);
    let rows = nodes
        .iter()
        .map(|node| format!("{:<width$}  yes\n", node.to_string()));
    let listed = format!(
        "{:<width$}  IN SERVICE\n{}",
        "NODE",
        rows.collect::<String>()
    );
    assert_eq!(prints(&["node", "list"]).await?, listed);
    let cells = prints(&["--json", "cell", "list"]).await?;
    let cells: serde_json::Value = serde_json::from_str(&cells).map_err(failed)?;
    let one = cells["cells"].as_array().cloned().unwrap_or_default();
    assert_eq!(one.len(), 1, "{cells}");
    let addresses = one[0]["addresses"].as_array().cloned().unwrap_or_default();
    let known = |address: &serde_json::Value| {
        let address = address.as_str().and_then(|text| text.parse().ok());
        address.is_some_and(|address: SocketAddr| nodes.contains(&address))
    };
    assert!(
        !addresses.is_empty() && addresses.iter().all(known),
        "{cells}"
    );
    Ok(())
}

/// A read goes on after each full page.
async fn many_pages(ctx: &SimContext) -> SimulationResult<()> {
    // A page holds at most as many records as one write.
    let limit = usize::try_from(WriteLimits::DEFAULT.records).expect("a small limit");
    let mut typed = Typed::default();
    for round in 0..3 {
        let records: Vec<String> = (0..=limit / 2).map(|n| format!("{round}-{n}")).collect();
        let said = type_records(ctx, &records).await?;
        assert!(matches!(said, Said::Committed(_)), "{said:?}");
        typed.0.push((records, said));
    }
    typed.judge(&read_all(ctx).await?).map_err(failed)?;

    // The control: a client that stops at the first page.
    let page = with_client(ctx, Patience::DEFAULT, async |client| {
        on_journal(
            &client.namespace(NamespacePath::default_of(acme())),
            &orders(),
            async |journal| {
                let page = journal
                    .handle()
                    .map_err(failed)?
                    .read(Seq(0), usize::MAX)
                    .await;
                page.map_err(|error| failed(format!("{error:?}")))
            },
        )
        .await
    });
    let page = data::lines(&page.await?.records);
    let page: Vec<String> = page.lines().map(str::to_owned).collect();
    let judged = typed.judge(&page);
    let missed = judged.expect_err("one page does not hold the journal");
    assert!(missed.starts_with("committed:"), "{missed}");

    // `--from`, inside the journal and at its end.
    let last = 3 * (limit / 2 + 1) - 1;
    let from = parosctl(
        ctx,
        &["journal", "read", ORDERS, "--from", &last.to_string()],
    )
    .await?;
    assert_eq!(from, Ok(format!("2-{}\n", limit / 2)));
    let person = Person::default();
    let end = (last + 1).to_string();
    let words = ["journal", "read", ORDERS, "--from", &end];
    assert_eq!(types(ctx, &person, &words).await?, Ok(()));
    let none = format!("Journal {ORDERS} has no records from position {end} on\n");
    assert!(person.notes().ends_with(&none), "{}", person.notes());
    // `--limit`, over the end of a page.
    let many = (limit + 2).to_string();
    let some = parosctl(ctx, &["journal", "read", ORDERS, "--limit", &many]).await?;
    let every = parosctl(ctx, &["journal", "read", ORDERS])
        .await?
        .map_err(failed)?;
    let first: Vec<&str> = every.lines().take(limit + 2).collect();
    assert_eq!(some, Ok(first.join("\n") + "\n"));

    // Records larger than one page in bytes. The last page before them is
    // cut at the records.
    let bytes = usize::try_from(WriteLimits::DEFAULT.bytes).expect("a small limit");
    with_client(ctx, Patience::DEFAULT, async |client| {
        on_journal(
            &client.namespace(NamespacePath::default_of(acme())),
            &orders(),
            async |journal| {
                let start = journal.take_over().await.map_err(failed)?.next_seq;
                let large = |byte: u8| Value::from(vec![byte; bytes / 2 + 1]);
                let refused = journal.write(vec![large(0), large(1)]).await;
                assert!(matches!(refused, Err(JournalError::TooLarge)));
                for byte in 0..3 {
                    let at = journal.write(vec![large(byte)]).await.map_err(failed)?;
                    assert_eq!(at.0, start.0 + u64::from(byte));
                }
                let read = journal.read(start, Seq(u64::MAX)).await.map_err(failed)?;
                assert_eq!(read.len(), 3);
                assert!(
                    (0..3)
                        .zip(&read)
                        .all(|(byte, record)| *record == large(byte))
                );

                // The writer trims the journal: a read below says so.
                let writer = journal.writer().expect("it took over");
                let end = Seq(start.0 + 3);
                let trimmed = journal
                    .handle()
                    .map_err(failed)?
                    .truncate(writer, start, end)
                    .await;
                assert_eq!(trimmed.map(|view| view.first_seq), Ok(start));
                let below = journal.read(Seq(0), end).await;
                assert!(matches!(below, Err(JournalError::Trimmed(first)) if first == start));
                assert_eq!(journal.view().await.map_err(failed)?.next_seq, end);
                Ok(())
            },
        )
        .await
    })
    .await?;
    let gone = parosctl(ctx, &["journal", "read", ORDERS, "--from", "0"]).await?;
    let text = format!(
        "journal {ORDERS}: the records below position {} are gone",
        last + 1
    );
    assert_eq!(gone, Err(text));
    Ok(())
}

/// Waits until `reader` printed `count` records, for [`HEALS`] at most.
async fn prints(ctx: &SimContext, reader: &Person, count: u64) -> SimulationResult<()> {
    let end = ctx.time().now() + HEALS;
    loop {
        let printed = reader.printed().lines().count() as u64;
        if printed >= count {
            return Ok(());
        }
        let more = ctx.time().now() < end;
        assert!(more, "the reader never prints {count} records: {printed}");
        ctx.time().sleep(POLL).await.map_err(failed)?;
    }
}

/// `write` takes its records from the input, and `read --follow` prints each
/// record one time, also when the network was away for some time.
async fn input_and_follow(ctx: &SimContext, run: &Run) -> SimulationResult<()> {
    let nobody = Person::default();
    assert_eq!(
        types(ctx, &nobody, &["journal", "write", ORDERS]).await?,
        Ok(())
    );
    assert_eq!(nobody.printed(), "");
    let nothing = "No record came: nothing is written\n";
    assert_eq!(nobody.notes(), nothing);

    // More than two writes can carry.
    let limit = u64::from(WriteLimits::DEFAULT.records);
    let count = 2 * limit + 10;
    let mut records: Vec<String> = (0..count).map(|n| format!("line {n}")).collect();
    let typist = Person::with(&records);
    assert_eq!(
        types(ctx, &typist, &["journal", "write", ORDERS]).await?,
        Ok(())
    );
    let writes = [(0, limit), (limit, limit), (2 * limit, 10)];
    let writes = writes.map(|(at, count)| committed(at, count));
    assert_eq!(untimed(&typist.printed()), writes.concat());

    // Two records fill one write, the third one waits for the next. A moment
    // with no record ends a write too. Then the input fails.
    let large = usize::try_from(WriteLimits::DEFAULT.bytes / 5 * 2).expect("a small limit");
    let larger = ["a", "b", "c"].map(|letter| letter.repeat(large));
    let typist = Person::with(&larger);
    {
        let mut input = typist.input.lock().expect("no panic");
        input.push_back(Poll::Pending);
        input.push_back(Poll::Ready(Ok(b"after".to_vec())));
        input.push_back(Poll::Pending);
        input.push_back(Poll::Ready(Err(io::Error::other("the disk of the input"))));
    }
    let ended = types(ctx, &typist, &["journal", "write", ORDERS]).await?;
    let error = ended.expect_err("the input failed");
    assert!(error.contains("the disk of the input"), "{error}");
    let writes = [(count, 2), (count + 2, 1), (count + 3, 1)];
    let writes = writes.map(|(at, count)| committed(at, count));
    assert_eq!(untimed(&typist.printed()), writes.concat());
    records.extend(larger);
    records.push("after".to_owned());

    // Two pages of the journal: each one is printed when it is there.
    let reader = Person::default();
    let from = count.to_string();
    let read = types(ctx, &reader, &["journal", "read", ORDERS, "--from", &from]).await?;
    assert_eq!(read, Ok(()));
    let largest = &records[usize::try_from(count).expect("few")..];
    assert_eq!(reader.printed(), largest.join("\n") + "\n");
    assert_eq!(reader.prints.load(Ordering::Relaxed), 2);

    // One line that no write carries.
    let typist = Person::with(["small".to_owned(), "x".repeat(large * 3), "lost".to_owned()]);
    let ended = types(ctx, &typist, &["journal", "write", ORDERS]).await?;
    assert_eq!(ended, Err(CommandError::LineTooLarge(2).to_string()));
    records.push("small".to_owned());
    let count = records.len() as u64;
    assert_eq!(untimed(&typist.printed()), committed(count - 1, 1));

    // A person who stops typing for longer than the time of the cell.
    let typist = Person::with(["first"]).and_more();
    let types_on = async {
        ctx.time().sleep(6 * LATE).await.map_err(failed)?;
        assert_eq!(untimed(&typist.printed()), committed(count, 1));
        typist.types_last("last");
        Ok::<_, SimulationError>(())
    };
    let (ended, typed) = join(types(ctx, &typist, &["journal", "write", ORDERS]), types_on).await;
    typed?;
    assert_eq!(ended?, Ok(()));
    assert_eq!(typist.notes(), "");
    records.extend(["first".to_owned(), "last".to_owned()]);
    let count = count + 2;

    let reader = Person::default();
    let every = (count + 2).to_string();
    let words = ["journal", "read", ORDERS, "--follow", "--limit", &every];
    let late = async {
        prints(ctx, &reader, count).await?;
        ctx.time().sleep(LATE).await.map_err(failed)?;
        assert_eq!(reader.printed().lines().count() as u64, count);
        cut(ctx, &run.machines, Duration::from_hours(1)).await?;
        // Longer than the patience of the reader.
        ctx.time().sleep(6 * LATE).await.map_err(failed)?;
        heal(ctx, &run.machines).await?;
        for n in 0..2 {
            let record = vec![format!("late {n}")];
            let said = type_records(ctx, &record).await?;
            assert!(matches!(said, Said::Committed(_)), "{said:?}");
            records.extend(record);
        }
        Ok::<_, SimulationError>(())
    };
    let (followed, late) = Box::pin(join(types(ctx, &reader, &words), late)).await;
    late?;
    assert_eq!(followed?, Ok(()));
    assert_eq!(reader.printed(), records.join("\n") + "\n");
    let away = format!(
        "Journal {ORDERS} does not answer: the command waits for it\n\
         Journal {ORDERS} answers again\n"
    );
    assert_eq!(reader.notes(), away);
    Ok(())
}

/// A program that lost its place writes nothing more. With `again`, it takes
/// the place again by itself, and the judge must see that.
async fn deposed(ctx: &SimContext, again: bool) -> SimulationResult<()> {
    let mut typed = Typed::default();
    let record = |name: &str| vec![name.to_owned()];
    with_client(ctx, Patience::DEFAULT, async |client| {
        on_journal(
            &client.namespace(NamespacePath::default_of(acme())),
            &orders(),
            async |journal| {
                let early = journal.write(vec![value("early")]).await;
                assert!(matches!(early, Err(JournalError::NotWriter)));
                journal.take_over().await.map_err(failed)?;
                let at = journal.write(vec![value("a-0")]).await.map_err(failed)?;
                typed.0.push((record("a-0"), Said::Committed(at.0)));

                // Nobody appends beside the writer.
                let other = record("b-0");
                let said = type_records(ctx, &other).await?;
                assert_eq!(said, Said::Refused);
                typed.0.push((other, said));

                let other = with_client(ctx, Patience::DEFAULT, async |client| {
                    on_journal(
                        &client.namespace(NamespacePath::default_of(acme())),
                        &orders(),
                        async |journal| {
                            journal.take_over().await.map_err(failed)?;
                            journal.write(vec![value("b-1")]).await.map_err(failed)
                        },
                    )
                    .await
                });
                let at = other.await?;
                assert_eq!(at, Seq(1));
                typed.0.push((record("b-1"), Said::Committed(at.0)));

                let late = journal.write(vec![value("a-1")]).await;
                assert!(matches!(late, Err(JournalError::Deposed)), "{late:?}");
                typed.0.push((record("a-1"), Said::Refused));
                if again {
                    journal.take_over().await.map_err(failed)?;
                    journal.write(vec![value("a-1")]).await.map_err(failed)?;
                }
                let last = journal.write(vec![value("a-2")]).await;
                assert_eq!(matches!(last, Err(JournalError::NotWriter)), !again);
                let said = last.map_or(Said::NotSent, |at| Said::Committed(at.0));
                typed.0.push((record("a-2"), said));
                Ok(())
            },
        )
        .await
    })
    .await?;
    typed.judge(&read_all(ctx).await?).map_err(failed)
}

/// Waits until the loss of one more machine leaves the journal a quorum: the
/// machine `back` runs its tasks again, and no move of the members is on its
/// way.
async fn is_whole(ctx: &SimContext, back: SocketAddr) -> SimulationResult<()> {
    with_client(ctx, Patience::DEFAULT, async |client| {
        on_journal(
            &client.namespace(NamespacePath::default_of(acme())),
            &orders(),
            async |journal| {
                let end = ctx.time().now() + HEALS;
                loop {
                    let report = client.calls().report(back).await;
                    let runs = report.as_ref().is_some_and(|one| {
                        let runs = one.tasks.values().all(|task| *task == TaskHealth::Runs);
                        one.position.is_some() && !one.tasks.is_empty() && runs
                    });
                    let members = journal.handle().map_err(failed)?.members().await;
                    if runs && members.as_ref().is_ok_and(|now| !now.moving) {
                        return Ok(());
                    }
                    if ctx.time().now() >= end {
                        let now = format!("{back} reports {report:?}, the members are {members:?}");
                        return Err(failed(format!("the journal never heals: {now}")));
                    }
                    ctx.time().sleep(POLL).await.map_err(failed)?;
                }
            },
        )
        .await
    })
    .await
}

/// `parosctl --timeout`, by default.
const COMMAND: Duration = Duration::from_secs(30);

/// Each machine with a first node of the journal dies in turn. The commands
/// go on, and each one ends in the time that `parosctl` has by default.
async fn one_machine_dies(ctx: &SimContext, run: &Run) -> SimulationResult<()> {
    let of = with_client(ctx, Patience::DEFAULT, async |client| {
        let tenant = client.namespace(NamespacePath::default_of(acme()));
        tenant.describe(&orders()).await.map_err(failed)
    })
    .await?;
    let mut typed = Typed::default();
    for (n, node) in of.booking().nodes.members.values().enumerate() {
        let at = of.machines()[node];
        let machine = at.ip().to_string();
        let kill = async {
            let wait = Duration::from_millis(ctx.random().random_range(0..300));
            ctx.time().sleep(wait).await.map_err(failed)?;
            run.machines.lock().down.insert(machine.clone());
            Ok::<_, SimulationError>(())
        };
        let commands = async {
            for k in 0..5 {
                let records = vec![format!("{n}-{k}")];
                let began = ctx.time().now();
                let said = type_records(ctx, &records).await?;
                assert!(matches!(said, Said::Committed(_)), "{records:?}: {said:?}");
                typed.0.push((records, said));
                typed.judge(&read_all(ctx).await?).map_err(failed)?;
                let took = ctx.time().now().saturating_sub(began);
                assert!(took < COMMAND, "{took:?}");
            }
            Ok::<_, SimulationError>(())
        };
        let (commands, kill) = join(commands, kill).await;
        commands?;
        kill?;
        run.machines.lock().down.remove(&machine);
        is_whole(ctx, at).await?;
    }
    typed.judge(&read_all(ctx).await?).map_err(failed)
}

/// Cuts this client for a little longer than one call of a journal handle.
async fn cut_one_round(ctx: &SimContext, run: &Run) -> SimulationResult<()> {
    let handle_waits = WriteLimits::DEFAULT.tunables().call_timeout;
    let long = handle_waits + Patience::DEFAULT.pause * 3;
    cut(ctx, &run.machines, long).await
}

/// Takes the journal over once the machines answer again, and gives its end.
async fn takes_over(
    ctx: &SimContext,
    journal: &mut Journal<'_, SimProviders>,
) -> SimulationResult<Seq> {
    let far = ctx.time().now() + HEALS;
    loop {
        match journal.take_over().await {
            Err(error) if is_unanswered(&error) => {
                assert!(ctx.time().now() < far, "nobody leads: {error}");
            }
            taken => return taken.map(|view| view.next_seq).map_err(failed),
        }
    }
}

/// Whether a call says to ask again. One machine can refuse a call while the
/// others are still silent.
fn is_unanswered(error: &JournalError) -> bool {
    matches!(
        error,
        JournalError::NoAnswer | JournalError::Open(ClientError::NotReady)
    )
}

/// What a write does when its answers do not come.
async fn no_answer(ctx: &SimContext, run: &Run) -> SimulationResult<()> {
    let once = Patience {
        total: Some(Duration::ZERO),
        ..Patience::DEFAULT
    };
    with_client(ctx, once, async |client| {
        on_journal(
            &client.namespace(NamespacePath::default_of(acme())),
            &orders(),
            async |journal| {
                let mut end = journal.take_over().await.map_err(failed)?.next_seq;
                assert_eq!(end, Seq(0));
                // The one round ends before the cut does. The journal opens
                // again, and the write goes again.
                let old = journal.handle().map_err(failed)?.clone();
                let far = ctx.time().now() + HEALS;
                let mut lost = 0;
                let first = loop {
                    cut_one_round(ctx, run).await?;
                    match journal.write(vec![value("one")]).await {
                        // The round that opens it also ended before the cut.
                        Err(error) if is_unanswered(&error) => {
                            assert!(ctx.time().now() < far, "it never opens again");
                            lost += 1;
                            end = takes_over(ctx, journal).await?;
                        }
                        written => break written.map_err(failed)?,
                    }
                };
                assert_eq!(first, end);
                // Each lost write is there one time at most.
                assert!(first.0 <= lost, "{first:?} after {lost} lost writes");
                // Nobody receives for the old handle any more.
                let answer = old.read(Seq(0), 1).await;
                assert_eq!(answer, Err(CallError::Unknown), "it did not open again");
                let at = journal.write(vec![value("two")]).await.map_err(failed)?;
                assert_eq!(at, Seq(first.0 + 1));

                // Nothing answers for longer than the patience: the program does
                // not know, and it is no writer.
                let long = Duration::from_mins(1);
                cut(ctx, &run.machines, long).await?;
                let unknown = journal.write(vec![value("three")]).await;
                assert!(matches!(unknown, Err(JournalError::NoAnswer)));
                let next = journal.write(vec![value("four")]).await;
                assert!(matches!(next, Err(JournalError::NotWriter)));
                ctx.time().sleep(long).await.map_err(failed)?;
                takes_over(ctx, journal).await?;
                let before = journal.read(Seq(0), first).await.map_err(failed)?;
                assert!(before.iter().all(|record| *record == value("one")));
                let read = journal.read(first, Seq(u64::MAX)).await.map_err(failed)?;
                // The third record can be there, one time.
                let records = ["one", "two", "three"].map(value);
                assert!(read == records || read == records[..2], "{read:?}");

                // The program drops a write that left: it is no writer, and only
                // a new take over ends the doubt.
                let dropped = journal.write(vec![value("five")]).now_or_never();
                assert!(dropped.is_none(), "{dropped:?}");
                let next = journal.write(vec![value("six")]).await;
                assert!(matches!(next, Err(JournalError::NotWriter)), "{next:?}");
                let end = journal.take_over().await.map_err(failed)?.next_seq;
                let at = journal.write(vec![value("seven")]).await;
                assert_eq!(at.map_err(failed)?, end);
                let after = Seq(first.0 + read.len() as u64);
                let read = journal.read(after, Seq(u64::MAX)).await.map_err(failed)?;
                let records = ["five", "seven"].map(value);
                assert!(read == records || read == records[1..], "{read:?}");
                Ok(())
            },
        )
        .await
    })
    .await
}

/// `parosctl journal write` with no network from a moment of its run until its end.
async fn command_without_answer(ctx: &SimContext, run: &Run) -> SimulationResult<()> {
    // Short, so that a command gives up soon.
    let once = Patience {
        total: Some(Duration::ZERO),
        ..Patience::DEFAULT
    };
    let mut typed = Typed::default();
    let mut whole = Duration::ZERO;
    // The first command also waits for the machines to read the new journal.
    for n in 0..2 {
        let began = ctx.time().now();
        let records = vec![format!("first-{n}")];
        let said = type_records(ctx, &records).await?;
        assert!(matches!(said, Said::Committed(_)), "{said:?}");
        typed.0.push((records, said));
        whole = ctx.time().now().saturating_sub(began);
    }

    for n in 0..CUT_COMMANDS {
        let records: Vec<String> = (0..2).map(|k| format!("cut-{n}-{k}")).collect();
        let command = with_runtime(ctx, once, async |client, universe, _| {
            let words = write_words(&records);
            let cli = Cli::try_parse_from(
                ["parosctl", "--universe", "10.0.1.1:4500"]
                    .iter()
                    .chain(&words),
            );
            let (cli, person) = (cli.map_err(failed)?, Person::default());
            let ended = cli.command.run(client, universe, &person, cli.json).await;
            Ok(ended.map(|()| person.printed()))
        });
        let wait = whole.mul_f64(ctx.random().random_range(0.0..1.0));
        let cuts = async {
            ctx.time().sleep(wait).await.map_err(failed)?;
            cut(ctx, &run.machines, Duration::from_hours(1)).await
        };
        let (printed, cuts) = join(command, cuts).await;
        cuts?;
        heal(ctx, &run.machines).await?;
        let printed = printed?.map_err(|error| error.to_string());
        let said = what_it_said(&records, printed)?;
        typed.0.push((records, said));

        let next = vec![format!("next-{n}")];
        let after = type_records(ctx, &next).await?;
        assert!(matches!(after, Said::Committed(_)), "{after:?}");
        typed.0.push((next, after));
        typed.judge(&read_all(ctx).await?).map_err(failed)?;
        if said == Said::MaybeWritten {
            return Ok(());
        }
    }
    Err(failed(format!("no cut hit a write: {typed:?}")))
}

/// A take over whose claim won and lost its answer, and that another program
/// released: the take over goes on under a new id. A claim of the old id can
/// still be on its way, and it must not name the writer.
async fn released_claim(ctx: &SimContext, run: &Run) -> SimulationResult<()> {
    let once = Patience {
        total: Some(Duration::ZERO),
        ..Patience::DEFAULT
    };
    let handle_waits = WriteLimits::DEFAULT.tunables().call_timeout;
    with_client(ctx, once, async |client| {
        on_journal(
            &client.namespace(NamespacePath::default_of(acme())),
            &orders(),
            async |journal| {
                for _ in 0..CUT_CLAIMS {
                    let before = match journal.view().await {
                        Ok(view) => view.leader,
                        Err(error) if is_unanswered(&error) => continue,
                        Err(error) => return Err(failed(error)),
                    };
                    run.lock().released = None;
                    let began = ctx.time().now();
                    let cuts = async {
                        let wait = Duration::from_micros(ctx.random().random_range(0..100_000));
                        ctx.time().sleep(wait).await.map_err(failed)?;
                        cut_one_round(ctx, run).await
                    };
                    let (taken, cuts) = join(journal.take_over(), cuts).await;
                    cuts?;
                    let took = ctx.time().now().saturating_sub(began);
                    let released = run.lock().released;
                    heal(ctx, &run.machines).await?;
                    let end = match taken {
                        Ok(view) => view.next_seq,
                        Err(JournalError::Busy) => continue,
                        Err(error) if is_unanswered(&error) => continue,
                        Err(error) => return Err(failed(error)),
                    };
                    // A take over that ended in time had its answer. A release
                    // of the writer from before says nothing of the claim.
                    if took < handle_waits || released.is_none() || released == before {
                        continue;
                    }
                    match journal.write(vec![value("one")]).await {
                        Ok(at) => assert_eq!(at, end),
                        // The other program released this claim too.
                        Err(JournalError::Deposed) => continue,
                        Err(error) => return Err(failed(error)),
                    }
                    if journal.writer() == released {
                        return Err(failed("leads again: a released writer"));
                    }
                    return Ok(());
                }
                Err(failed("no cut hit the answer of a claim"))
            },
        )
        .await
    })
    .await
}

/// Releases each writer that it sees while the first client is cut, until
/// that client ended.
async fn release_all(ctx: &SimContext, run: &Run) -> SimulationResult<()> {
    with_client(ctx, Patience::DEFAULT, async |client| {
        on_journal(
            &client.namespace(NamespacePath::default_of(acme())),
            &orders(),
            async |journal| {
                while !run.lock().over {
                    ctx.time().sleep(POLL).await.map_err(failed)?;
                    if !run.machines.is_cut() {
                        continue;
                    }
                    let Some(leader) = journal.view().await.map_err(failed)?.leader else {
                        continue;
                    };
                    let ended = journal
                        .handle()
                        .map_err(failed)?
                        .set_leader(None, Some(leader))
                        .await;
                    if ended.is_ok() {
                        run.lock().released = Some(leader);
                    }
                }
                Ok(())
            },
        )
        .await
    })
    .await
}

/// `claim`, `release` and `write` one after the other. Then `write`, again
/// and again, while another program claims and releases the journal without a
/// pause, until one command met a claim and one did not.
async fn claimed_command(ctx: &SimContext) -> SimulationResult<()> {
    let mut typed = Typed::default();
    let writer = async |who: &str| {
        let shown = parosctl(ctx, &["journal", "status", ORDERS])
            .await?
            .map_err(failed)?;
        let line = format!("  Writer                 - {who}\n");
        assert!(shown.contains(&line), "{shown}");
        Ok::<_, SimulationError>(())
    };
    let says = async |command: &str, text: &str| {
        let printed = parosctl(ctx, &["journal", command, ORDERS]).await?;
        let printed = printed.map(|text| untimed(&text));
        assert_eq!(printed.as_deref(), Ok(text), "{command}");
        Ok::<_, SimulationError>(())
    };
    writer("everyone").await?;
    says(
        "release",
        "Journal acme/default/orders was not claimed, everyone can write it\n",
    )
    .await?;
    // The second one claims it from the first one.
    for n in 0..2 {
        says(
            "claim",
            "Journal acme/default/orders claimed\n\
             Writes are refused until: parosctl journal release acme/default/orders\n",
        )
        .await?;
        writer("only the program that claimed it").await?;
        let records = vec![format!("claimed-{n}")];
        let said = type_records(ctx, &records).await?;
        assert_eq!(said, Said::Refused);
        typed.0.push((records, said));
    }
    says(
        "release",
        "Journal acme/default/orders released, everyone can write it\n",
    )
    .await?;
    writer("everyone").await?;

    for n in 0..CLAIMED_COMMANDS {
        let records = vec![format!("a-{n}")];
        let command = async {
            // The other program opens the journal in this time.
            let wait = Duration::from_millis(ctx.random().random_range(0..200));
            ctx.time().sleep(wait).await.map_err(failed)?;
            type_records(ctx, &records).await
        };
        let other = with_client(ctx, Patience::DEFAULT, async |client| {
            on_journal(
                &client.namespace(NamespacePath::default_of(acme())),
                &orders(),
                async |journal| {
                    loop {
                        let me = journal.take_over().await.map_err(failed)?.leader;
                        let me = me.expect("this program claimed it");
                        let view = journal.release(me).await.map_err(failed)?;
                        if view.leader.is_some() {
                            return Err::<(), _>(failed("nobody else claims it"));
                        }
                    }
                },
            )
            .await
        });
        let said = match select(pin!(command), pin!(other)).await {
            Either::Left((said, _)) => said?,
            Either::Right((other, _)) => return other,
        };
        typed.0.push((records, said));
        // The other program can have left while the journal was its own.
        while let Err(error) = parosctl(ctx, &["journal", "release", ORDERS]).await? {
            // Its last claim landed in the middle of this command.
            let path = Box::new(ORDERS.parse().expect("a path"));
            let busy = CommandError::Journal(path, JournalError::Busy);
            assert_eq!(error, busy.to_string());
        }
        typed.judge(&read_all(ctx).await?).map_err(failed)?;
        let met = |wanted: fn(&Said) -> bool| typed.0[2..].iter().any(|(_, said)| wanted(said));
        if met(|said| *said == Said::Refused) && met(|said| matches!(said, Said::Committed(_))) {
            return Ok(());
        }
    }
    Err(failed(format!("each command met the same: {typed:?}")))
}

/// Appends whose answer does not come, and what [`Journal::settle`] says of
/// each one. Then a release whose answer does not come.
async fn unsettled_append(ctx: &SimContext, run: &Run) -> SimulationResult<()> {
    let once = Patience {
        total: Some(Duration::ZERO),
        ..Patience::DEFAULT
    };
    with_client(ctx, once, async |client| {
        on_journal(
            &client.namespace(NamespacePath::default_of(acme())),
            &orders(),
            async |journal| {
                assert!(matches!(journal.settle().await, Ok(None)));
                let at = appended(ctx, journal, "one").await.map_err(failed)?;
                assert_eq!(at, Seq(0));

                // The program drops an append that left.
                let dropped = journal.append(vec![value("two")]).now_or_never();
                assert!(dropped.is_none(), "{dropped:?}");
                let next = journal.append(vec![value("no")]).await;
                assert!(matches!(next, Err(JournalError::Unsettled)), "{next:?}");
                assert_eq!(settled(ctx, journal).await.map_err(failed)?, Some(Seq(1)));
                assert!(matches!(journal.settle().await, Ok(None)));

                // An append with no answer, and the journal is open.
                unanswered(ctx, run, journal, "three").await?;
                assert_eq!(settled(ctx, journal).await.map_err(failed)?, Some(Seq(2)));

                // The same, on a journal that another program claimed.
                let claimed = parosctl(ctx, &["journal", "claim", ORDERS]).await?;
                claimed.map_err(failed)?;
                unanswered(ctx, run, journal, "four").await?;
                let refused = settled(ctx, journal).await;
                assert!(matches!(refused, Err(JournalError::Claimed)), "{refused:?}");
                assert!(matches!(journal.settle().await, Ok(None)));

                // The one round of the release ends before the cut does. The
                // journal opens again, and the release goes again.
                let writer = viewed(ctx, journal).await.map_err(failed)?.leader;
                let writer = writer.expect("it is claimed");
                let old = journal.handle().map_err(failed)?.clone();
                let far = ctx.time().now() + HEALS;
                let released = loop {
                    cut_one_round(ctx, run).await?;
                    match journal.release(writer).await {
                        // The round that opens it also ended before the cut.
                        Err(error) if is_unanswered(&error) => {
                            assert!(ctx.time().now() < far, "it never opens again");
                        }
                        released => break released.map_err(failed)?,
                    }
                };
                assert_eq!(released.leader, None);
                let answer = old.read(Seq(0), 1).await;
                assert_eq!(answer, Err(CallError::Unknown), "it did not open again");
                let at = appended(ctx, journal, "five").await.map_err(failed)?;
                assert_eq!(at, Seq(3));
                Ok(())
            },
        )
        .await
    })
    .await?;
    let read = read_all(ctx).await?;
    assert_eq!(read, ["one", "two", "three", "five"]);
    Ok(())
}

/// Settles the append of `journal`, again after each wait with no answer:
/// the network of the run loses packets, so one wait can end while the cell
/// still works on the append.
async fn settled(
    ctx: &SimContext,
    journal: &mut Journal<'_, SimProviders>,
) -> Result<Option<Seq>, JournalError> {
    let far = ctx.time().now() + HEALS;
    loop {
        match journal.settle().await {
            Err(JournalError::NoAnswer) => assert!(ctx.time().now() < far, "it never settles"),
            settled => return settled,
        }
    }
}

/// Appends `record`, and settles it when its answer does not come
/// ([`settled`]).
async fn appended(
    ctx: &SimContext,
    journal: &mut Journal<'_, SimProviders>,
    record: &str,
) -> Result<Seq, JournalError> {
    match journal.append(vec![value(record)]).await {
        Err(JournalError::NoAnswer) => {
            let at = settled(ctx, journal).await?;
            Ok(at.expect("its outcome was not known"))
        }
        appended => appended,
    }
}

/// The view of the journal, asked again after each call with no answer, as
/// [`settled`] does.
async fn viewed(
    ctx: &SimContext,
    journal: &mut Journal<'_, SimProviders>,
) -> Result<JournalView, JournalError> {
    let far = ctx.time().now() + HEALS;
    loop {
        match journal.view().await {
            Err(error) if is_unanswered(&error) => {
                assert!(ctx.time().now() < far, "it never answers: {error}");
            }
            view => return view,
        }
    }
}

/// Appends `record` while the network cuts this client.
async fn unanswered(
    ctx: &SimContext,
    run: &Run,
    journal: &mut Journal<'_, SimProviders>,
    record: &str,
) -> SimulationResult<()> {
    cut(ctx, &run.machines, Duration::from_hours(1)).await?;
    let unknown = journal.append(vec![value(record)]).await;
    assert!(
        matches!(unknown, Err(JournalError::NoAnswer)),
        "{unknown:?}"
    );
    // The journal does not open again: nobody would hear the append.
    let view = journal.view().await;
    assert!(matches!(view, Err(JournalError::NoAnswer)), "{view:?}");
    heal(ctx, &run.machines).await
}

/// A command does not wait for the first machine that it names when that one is
/// silent: the others answer.
async fn silent_machine(ctx: &SimContext, run: &Run) -> SimulationResult<()> {
    let first = (ctx.my_ip().to_owned(), cell::socket(1).ip().to_string());
    let long = Duration::from_hours(1);
    run.machines.cut(ctx, [first], long).await?;
    for _ in 0..5 {
        let began = ctx.time().now();
        let printed = parosctl(ctx, &["tenant", "list"]).await?;
        assert_eq!(
            printed,
            Ok(format!("TENANT  NOTE\n{TENANT}\nparos   used by paros\n"))
        );
        let took = ctx.time().now().saturating_sub(began);
        // A silent machine is dead for the client after a longer time.
        if took >= Duration::from_secs(3) {
            return Err(failed(format!("silent: the command took {took:?}")));
        }
    }
    heal(ctx, &run.machines).await
}

/// Runs `words` with little time, while the network is cut at first, until the
/// text is `whole`. An answer can be late again, so one run can show less.
async fn late_answers(
    ctx: &SimContext,
    run: &Run,
    words: &[&str],
    whole: impl Fn(&str) -> bool,
) -> SimulationResult<()> {
    let words = [&["--timeout", "3"], words].concat();
    let end = ctx.time().now() + HEALS;
    loop {
        cut(ctx, &run.machines, Duration::from_millis(800)).await?;
        let person = Person::default();
        let _ = types(ctx, &person, &words).await?;
        let shown = person.printed();
        if whole(&shown) {
            return Ok(());
        }
        assert!(ctx.time().now() < end, "{words:?}: {shown}");
    }
}

/// One second can be too short for the network. A `status` then says that it had
/// little time, and names no outage of a cell that works.
async fn short_status(ctx: &SimContext, run: &Run) -> SimulationResult<()> {
    let end = ctx.time().now() + HEALS;
    let healthy = loop {
        match parosctl(ctx, &["cell", "status"]).await? {
            Ok(shown) if shown.starts_with("The cell is available.\n") => break shown,
            shown => assert!(
                ctx.time().now() < end,
                "the cell is never healthy: {shown:?}"
            ),
        }
        ctx.time().sleep(POLL).await.map_err(failed)?;
    };
    let person = Person::default();
    let ended = types(ctx, &person, &["--timeout", "1", "cell", "status"]).await?;
    let shown = person.printed();
    assert!(!shown.contains("no node answered.\n"), "{shown}");
    let little = person.notes().contains("This status had little time.");
    assert!(little || ended.is_ok(), "{shown}");
    let unknown = shown.contains("unknown") || shown.contains("Nobody could");
    assert_eq!(little, unknown, "{shown}");

    // No node answers at first. The command has more time, so it waits for one, and
    // asks the others again.
    let whole = |shown: &str| shown.contains("Configuration:") && !shown.contains("if node");
    late_answers(ctx, run, &["cell", "status"], whole).await?;
    // It also waits for the nodes of another cell.
    let words = ["cell", "status", "--cell-id", "0000000000000001"];
    late_answers(ctx, run, &words, |shown| shown.contains("another cell")).await?;

    // Only the controller gives no answer: it can be slow, so it is not gone.
    let at = controller_in(&healthy);
    let at = at.ok_or_else(|| failed(format!("no controller: {healthy}")))?;
    let pair = (ctx.my_ip().to_owned(), at);
    let long = Duration::from_hours(1);
    run.machines.cut(ctx, [pair], long).await?;
    let person = Person::default();
    let _ = types(ctx, &person, &["--timeout", "3", "cell", "status"]).await?;
    let shown = person.printed();
    for gone in ["The controller is down.", "has no controller now."] {
        assert!(!shown.contains(gone), "{shown}");
    }
    let little = person.notes().contains("This status had little time.");
    assert!(little, "{shown}");
    heal(ctx, &run.machines).await?;
    unheard_node(ctx, run, false).await?;
    unheard_node(ctx, run, true).await
}

/// The address of the controller that `cell status` shows, with no port.
fn controller_in(shown: &str) -> Option<String> {
    let mut lines = shown.lines().map(str::trim);
    let named = lines.find_map(|line| line.strip_prefix("Controller")?.split_once("- "));
    Some(named?.1.split_once(':')?.0.to_owned())
}

/// The network between the controller and one node is cut, and both answer this
/// client: `status` says that the node is up, and names the cut. With `alone` the
/// person names only the controller, so only the cell knows the node.
async fn unheard_node(ctx: &SimContext, run: &Run, alone: bool) -> SimulationResult<()> {
    let end = ctx.time().now() + HEALS;
    let mut pair = None;
    loop {
        // The controller calls a node silent after some rounds, and a call can be lost.
        let person = Person::default();
        let words = ["cell", "status"];
        let _ = match &pair {
            Some((controller, _)) if alone => {
                types_to(ctx, &person, &format!("{controller}:4500"), &words).await?
            }
            _ => types(ctx, &person, &words).await?,
        };
        let shown = person.printed();
        if let Some((controller, node)) = &pair {
            let says = format!("Node {node}:4500 is up, but the controller does not hear it.");
            if shown.contains(&says) {
                let whole = [(String::clone(controller), String::clone(node))];
                return run.machines.cut(ctx, whole, Duration::ZERO).await;
            }
        }
        assert!(ctx.time().now() < end, "{pair:?} {shown}");
        // Another node can become the controller at each time.
        let now = controller_in(&shown);
        if now.is_some() && now.as_ref() != pair.as_ref().map(|(controller, _)| controller) {
            run.machines.cut(ctx, pair.take(), Duration::ZERO).await?;
            let mut nodes = (1..=cell::MACHINES).map(|n| cell::socket(n).ip().to_string());
            let node = nodes.find(|node| Some(node) != now.as_ref());
            pair = now.zip(node);
            let long = Duration::from_hours(1);
            run.machines.cut(ctx, pair.clone(), long).await?;
        }
        ctx.time().sleep(POLL).await.map_err(failed)?;
    }
}

/// No node answers. One second is too short to call that an outage, and the whole
/// time is not.
async fn silent_status(ctx: &SimContext) -> SimulationResult<()> {
    for (seconds, says) in [
        (
            "1",
            "Nobody could say if the cell is available: no node answered",
        ),
        ("20", "The cell is unavailable: no node answered."),
    ] {
        let person = Person::default();
        let words = ["--timeout", seconds, "cell", "status"];
        assert!(types(ctx, &person, &words).await?.is_err());
        let shown = person.printed();
        assert!(shown.starts_with(says), "{seconds} s: {shown}");
    }
    Ok(())
}

/// Four of the five nodes are down. `status` prints what the last one knows, and the
/// journal does not answer once each node had its time.
async fn one_node_status(ctx: &SimContext) -> SimulationResult<()> {
    for (seconds, says) in [
        (
            3,
            "Nobody could say if the journal acme/default/orders is available",
        ),
        (14, "The journal acme/default/orders does not answer."),
    ] {
        let person = Person::default();
        let limit = seconds.to_string();
        let words = ["--timeout", &limit, "journal", "status", ORDERS];
        let began = ctx.time().now();
        let ended = types(ctx, &person, &words).await?;
        let took = ctx.time().now().saturating_sub(began);
        assert!(took <= Duration::from_secs(seconds) + POLL, "{took:?}");
        let shown = person.printed();
        assert!(ended.is_err(), "{shown}");
        assert!(shown.contains(says), "{seconds} s, {ended:?}: {shown}");
    }
    Ok(())
}

/// A command ends in the time of `--timeout`, and says what it knows.
async fn time_limit(ctx: &SimContext, run: &Run) -> SimulationResult<()> {
    const LIMIT: Duration = Duration::from_secs(20);
    let timed = async |limit: Duration, words: &[&str]| {
        let seconds = limit.as_secs().to_string();
        let began = ctx.time().now();
        let words: Vec<&str> = ["--timeout", &seconds]
            .iter()
            .chain(words)
            .copied()
            .collect();
        let printed = parosctl(ctx, &words).await?;
        let took = ctx.time().now().saturating_sub(began);
        // The timer starts once the program listens.
        assert!(took <= limit + POLL, "{words:?}: {took:?}");
        Ok::<_, SimulationError>(printed)
    };
    cut(ctx, &run.machines, Duration::from_hours(1)).await?;
    let silent = Err(ClientError::NoAnswer.to_string());
    assert_eq!(timed(LIMIT, &["tenant", "create", "beta"]).await?, silent);
    assert_eq!(timed(LIMIT, &["journal", "read", ORDERS]).await?, silent);
    assert_eq!(
        timed(LIMIT, &["journal", "write", ORDERS, "one"]).await?,
        silent
    );
    // The person knows that the command still waits, and the input has the
    // same limit.
    let began = ctx.time().now();
    let person = Person::with(["one"]);
    let limit = LIMIT.as_secs().to_string();
    let words = ["--timeout", &limit, "journal", "write", ORDERS];
    assert!(types(ctx, &person, &words).await?.is_err());
    assert!(ctx.time().now().saturating_sub(began) <= LIMIT + POLL);
    let waits = "No answer yet. The command waits ";
    assert!(person.notes().starts_with(waits), "{}", person.notes());
    // Less than the wait for one answer: the limit of the command ends it.
    let short = Duration::from_secs(1);
    let ended = |changes| {
        let after = short;
        Err(program::Error::TimedOut { after, changes }.to_string())
    };
    let create = timed(short, &["tenant", "create", "beta"]).await?;
    assert_eq!(create, ended(true));
    assert_eq!(
        timed(short, &["journal", "read", ORDERS]).await?,
        ended(false)
    );
    let maybe = Err(CommandError::MaybeWritten(ORDERS.parse().expect("a path")).to_string());
    assert_eq!(
        timed(short, &["journal", "write", ORDERS, "one"]).await?,
        maybe
    );
    let maybe = Err(CommandError::MaybeDone(ORDERS.parse().expect("a path")).to_string());
    for command in ["claim", "release"] {
        assert_eq!(timed(short, &["journal", command, ORDERS]).await?, maybe);
    }
    silent_status(ctx).await?;
    heal(ctx, &run.machines).await?;

    // Four machines with a node of the journal are down, and the other one
    // answers: a command makes several calls, and the limit is for all of them.
    let of = with_client(ctx, Patience::DEFAULT, async |client| {
        let tenant = client.namespace(NamespacePath::default_of(acme()));
        tenant.describe(&orders()).await.map_err(failed)
    })
    .await?;
    let nodes = &of.booking().nodes;
    for node in nodes.members.values().chain(nodes.spares.values()).take(4) {
        let machine = of.machines()[node].ip().to_string();
        run.machines.lock().down.insert(machine);
    }
    ctx.time().sleep(LIMIT).await.map_err(failed)?;
    let read = timed(LIMIT, &["journal", "read", ORDERS]).await?;
    assert!(read.is_err(), "{read:?}");
    one_node_status(ctx).await?;
    // A machine answers, and no controller can lead without the others.
    let create = timed(LIMIT, &["tenant", "create", "beta"]).await?;
    assert_eq!(create, Err(ClientError::NotReady.to_string()));
    run.machines.lock().down.clear();
    // The journal answers again.
    let end = ctx.time().now() + HEALS;
    while let Err(error) = timed(LIMIT, &["journal", "read", ORDERS]).await? {
        let again = [ClientError::NoAnswer, ClientError::NotReady].map(|one| one.to_string());
        let after = LIMIT;
        let path = Box::new(ORDERS.parse().expect("a path"));
        let silent = CommandError::Journal(path, JournalError::NoAnswer).to_string();
        let late = program::Error::TimedOut {
            after,
            changes: false,
        }
        .to_string();
        let again = again.contains(&error) || error == silent || error == late;
        assert!(again, "{error}");
        assert!(ctx.time().now() < end, "the journal never heals: {error}");
    }
    let wrote = timed(LIMIT, &["journal", "write", ORDERS, "one"]).await?;
    assert_eq!(wrote.map(|text| untimed(&text)), Ok(committed(0, 1)));
    Ok(())
}

/// Runs one new seed of `case`. When it is red, it gives the seed and the
/// cause.
fn red(case: Case) -> Option<(u64, String)> {
    let run = Run::default();
    let machines = run.machines.clone();
    cell::red(&machines, |simulation| {
        simulation
            .workload(First(run.clone(), case))
            .workload(Second(run, case))
    })
}

fn holds(case: Case, seeds: usize) {
    cell::holds(&format!("{case:?}"), || red(case), seeds);
}

fn turns_red(case: Case, rule: &str, others: &[&str]) {
    cell::turns_red(&format!("{case:?}"), || red(case), rule, others);
}

#[test]
fn two_clients_write_what_they_say() {
    holds(Case::TwoClients(Pen::Parosctl), 4);
}

#[test]
fn two_programs_write_what_they_say() {
    holds(Case::TwoClients(Pen::Library), 4);
}

#[test]
fn two_programs_append_what_they_say() {
    holds(Case::TwoClients(Pen::Append), 4);
}

#[test]
fn a_client_that_appends_again_after_no_answer_turns_red() {
    turns_red(Case::TwoClients(Pen::AppendsAgain), "once:", &[]);
}

#[test]
fn a_client_that_counts_no_answer_as_written_turns_red() {
    turns_red(Case::TwoClients(Pen::NoAnswerIsWritten), "committed:", &[]);
}

#[test]
fn a_client_that_writes_again_at_a_new_position_turns_red() {
    turns_red(
        Case::TwoClients(Pen::WritesAtANewPosition),
        "once:",
        &["refused:"],
    );
}

#[test]
fn a_client_that_takes_no_place_turns_red() {
    turns_red(Case::TwoClients(Pen::TakesNoPlace), "committed:", &[]);
}

#[test]
fn a_read_goes_on_after_a_full_page() {
    holds(Case::ManyPages, 1);
}

#[test]
fn a_write_takes_the_input_and_a_read_follows_it() {
    holds(Case::InputAndFollow, 2);
}

#[test]
fn a_deposed_program_writes_nothing_more() {
    holds(Case::Deposed { again: false }, 1);
}

#[test]
fn a_deposed_program_that_takes_over_by_itself_turns_red() {
    turns_red(Case::Deposed { again: true }, "refused:", &[]);
}

#[test]
fn the_commands_go_on_when_a_machine_dies() {
    holds(Case::OneMachineDies, 2);
}

#[test]
fn a_write_with_no_answer_goes_again_and_lands_once() {
    holds(Case::NoAnswer, 2);
}

#[test]
fn a_command_with_no_answer_says_that_the_records_can_be_there() {
    holds(Case::CommandWithoutAnswer, 2);
}

#[test]
fn each_namespace_shows_its_own_journals() {
    holds(Case::Namespaces, 4);
}

#[test]
fn a_command_does_not_wait_for_a_silent_machine() {
    holds(Case::SilentMachine, 4);
}

#[test]
fn a_command_ends_in_its_time_limit() {
    holds(Case::TimeLimit, 2);
}

#[test]
fn a_command_writes_only_a_journal_that_nobody_claimed() {
    holds(Case::ClaimedCommand, 4);
}

#[test]
fn an_append_with_no_answer_settles() {
    holds(Case::UnsettledAppend, 4);
}

/// A first client that fails also ends the second one, so the run names the
/// cause and does not stall.
#[test]
fn a_run_whose_first_client_fails_names_the_cause() {
    let (seed, cause) = red(Case::NoJournal).expect("the first client fails");
    assert!(cause.contains("setup: no journal"), "{seed}: {cause}");
}

#[test]
fn a_claim_that_lost_its_answer_and_its_place_never_leads_again() {
    holds(Case::ReleasedClaim, 2);
}
