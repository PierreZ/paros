//! What a settled journal is, for the check of the end of a run ([`super::End`]).
//!
//! [`Journal`] looks at one journal of a run and names each condition that is open. In a run
//! with more journals each one has an end of its own, so a red journal leaves the others to
//! end their work:
//!
//! - **settle**: a rule of the judge [`Settle`], as the stream of the journal shows it.
//! - **changed**: the journal is settled, and it was not all the time since the last look,
//!   or its leadership is another one. The stream gets a note each [`AGAIN`]
//!   ([`Event::Poll`], [`Event::Look`]), and the judge reads the journal at each one.
//! - **views**: a view beyond the configuration in force ([`System::stale_shards`]).
//! - **copies**: a shard of the journal keeps fewer clean copies than its rule needs
//!   (`below_rule`), which moonpool asserts at the end of the run. A leader that declares
//!   nodes which tolerate fewer failures asks more clean copies of the replicas, so damage
//!   that the faults were allowed to do leaves the tier below its rule until the scrub of
//!   the replicas finds each damaged record and they learn it again. The judge does not see
//!   it: a damaged record is learned.
//! - **processes**: a process that moonpool took down is not up again
//!   (`down_processes`). A node that a wipe left blank answers that it is lost only once
//!   its process runs, and the journal controllers count it as gone only once they hear that.
//! - **disks**: a failed disk is not replaced
//!   ([`failed_disks`](crate::runner::failed_disks)). A disk fails on an I/O, which parks;
//!   the process meets the failure when that I/O passes its time limit
//!   (`Tunables::storage_timeout`) and crashes itself onto a replacement disk.
//! - **spares**: a node that left served in no settled configuration since the faults
//!   stopped. It is a spare again, whether it voted or not (departure M3): the journal
//!   controller offers it, and a spare counts only if the journal can use it.
//!
//! Between two looks that are not settled, the check acts only as an operator or a client
//! does ([`Settled::help`]):
//!
//! - It asks a node that the operator asked to retire again, until it retires. Such a node
//!   is no spare.
//! - Once no move and no handover runs, it moves the journal onto the configuration in force
//!   with its lowest member replaced by a node that left. The replaced member then left and
//!   is a spare again; it served as a member, so it is proven, and two nodes do not take
//!   turns for ever. A matchmaker that holds the node retired refuses the move (`retired
//!   member`): the node is no spare, and it settles only by its retirement (the controller
//!   reads the retired nodes from the matchmakers and finishes it, rule 6).
//! - While a spare is not whole, it tries one write, as a client does
//!   ([`Settle::spares_not_whole`] says why).

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use async_trait::async_trait;
use moonpool_sim::{SIM_FAULT_EVENT_NAME, SimContext, TimeProvider, TraceQuery, assert_sometimes};

use super::{AGAIN, During, LOOKS, Open, Settled};
use crate::event::{AcceptorId, Event, JournalRef, Registry, Stamped};
use crate::judge::settle::{SILENT_WINDOWS, STEADY_WINDOWS, Settle};
use crate::judge::{Judge, Verdict};
use crate::operation::{Change, ChangeAnswer};
use crate::system::{JournalClient, System};
use crate::topology::TaskId;
use crate::workload::now_ms;

// The looks that count span the steady windows that the judge asks for at the end.
const _: () = assert!((LOOKS as u64 - 1) * SILENT_WINDOWS == STEADY_WINDOWS);

/// What the stream of one journal shows at each look. It reads each event once.
pub struct Stream {
    registry: Registry,
    settle: Settle,
    /// The judges that end the wait at once when one is red.
    judges: Vec<Box<dyn Judge>>,
    /// How many events it read.
    read: usize,
    /// The time of the last look, when it found the judge settled.
    settled: Option<u64>,
    /// The first red verdict.
    red: Option<String>,
}

impl Stream {
    /// The stream of `registry`, read by `judges` too.
    #[must_use]
    pub fn new(registry: Registry, judges: Vec<Box<dyn Judge>>) -> Self {
        Self {
            registry,
            settle: Settle::default(),
            judges,
            read: 0,
            settled: None,
            red: None,
        }
    }

    /// Notes at `now` that the run looks, and reads what is new. Returns each rule of the
    /// judge that is open now, and whether it was open, or the leadership another one, at
    /// any note since the last look.
    pub fn look(&mut self, now: u64, during: During) -> Vec<Open> {
        self.note(now, during);
        self.read();
        let mut open: Vec<Open> = self
            .settle
            .unsettled()
            .into_iter()
            .map(|why| Open::new("settle", why))
            .collect();
        let since = self.settle.steady_ms().map(|steady| now - steady);
        let last = std::mem::replace(&mut self.settled, since.map(|_| now));
        if let (Some(last), Some(since)) = (last, since)
            && since > last
        {
            open.push(Open::new(
                "changed",
                format!("the journal is settled in its leadership only since {since} ms"),
            ));
        }
        open
    }

    /// Reads what is new.
    fn read(&mut self) {
        let Self {
            registry,
            settle,
            judges,
            read,
            red,
            ..
        } = self;
        registry.read(*read, |events| {
            for event in events {
                settle.observe(event);
                for judge in judges.iter_mut() {
                    if let Verdict::Red { at, why } = judge.observe(event) {
                        let name = judge.name();
                        red.get_or_insert_with(|| {
                            format!("judge {name}: red at event {at}: {why}")
                        });
                    }
                }
            }
            *read += events.len();
        });
    }

    /// Tells the judge `event`, after the story up to `now`. Only this reader hears it: a
    /// test that keeps a machine away judges the journal as if the machine were lost, and it
    /// comes back later.
    pub fn tells(&mut self, now: u64, event: Event) {
        self.read();
        self.settle.observe(&Stamped {
            seq: self.read as u64,
            time_ms: now,
            event,
        });
    }

    /// Does the journal need one write to settle ([`Settle::spares_not_whole`])?
    #[must_use]
    pub fn needs_a_write(&self) -> bool {
        !self.settle.spares_not_whole().is_empty()
    }

    /// Must the learners of the journal hold a write that had its answer since the faults
    /// stopped ([`Settle::learn_to`])?
    #[must_use]
    pub fn owes_a_write(&self) -> bool {
        self.settle.learn_to().is_some()
    }

    /// The first red verdict of its judges, up to the last look.
    #[must_use]
    pub fn red(&self) -> Option<&str> {
        self.red.as_deref()
    }

    /// Notes at `now` that the run looks: the judges read the journal there.
    pub fn note(&self, now: u64, during: During) {
        let event = match during {
            During::Wait => Event::Poll,
            During::Write | During::Read => Event::Look,
        };
        self.registry.record(now, event);
    }
}

/// The one write that the check of the end of a run asks for while a spare is not whole.
#[async_trait]
pub trait OneWrite: Send {
    /// Tries to write to the journal, and starts no new try after `end`. A
    /// write that gets no answer fails nothing.
    async fn try_write(&mut self, end: Duration);
}

/// One journal of a run, as the check of the end of the run sees it.
pub struct Journal<'a> {
    system: &'a dyn System,
    client: &'a dyn JournalClient,
    writer: &'a mut dyn OneWrite,
    stream: Stream,
    /// The nodes that served as members of a settled configuration since
    /// the faults stopped: each one is a usable spare once it leaves.
    proven: BTreeSet<TaskId>,
    /// The nodes that left and are not proven, at the last look.
    unproven: Vec<TaskId>,
    /// The nodes that it booked again.
    booked: BTreeSet<TaskId>,
    /// The nodes that it did not book: a decided wipe leaves the target
    /// with no quorum.
    declined: BTreeSet<TaskId>,
}

/// The nodes `nodes`, as tasks.
fn tasks(nodes: Vec<AcceptorId>) -> impl Iterator<Item = TaskId> {
    nodes
        .into_iter()
        .filter_map(|node| u16::try_from(node.0).ok().map(TaskId))
}

impl<'a> Journal<'a> {
    /// The journal of `system`. `client` asks for its changes, and `writer` makes the
    /// writes that it needs to settle. `judges` read its stream at each look.
    #[must_use]
    pub fn new(
        ctx: &SimContext,
        system: &'a dyn System,
        client: &'a dyn JournalClient,
        writer: &'a mut dyn OneWrite,
        judges: Vec<Box<dyn Judge>>,
    ) -> Self {
        Self {
            system,
            client,
            writer,
            stream: Stream::new(Registry::of(ctx.state(), system.journal()), judges),
            proven: BTreeSet::new(),
            unproven: Vec::new(),
            booked: BTreeSet::new(),
            declined: BTreeSet::new(),
        }
    }

    /// Asks the journal for `change`, and records it.
    async fn change(&mut self, ctx: &SimContext, change: Change) -> ChangeAnswer {
        let answer = self.client.change(&change).await;
        let event = Event::Change {
            change,
            answer: answer.clone(),
        };
        self.stream.registry.record(now_ms(ctx), event);
        answer
    }

    /// Moves the journal onto the configuration in force with its lowest
    /// member replaced by `spare`, once no move runs. Returns the
    /// replaced member when the move started: it served as a member of the
    /// configuration in force, so it is proven.
    async fn book_again(&mut self, ctx: &SimContext, spare: TaskId) -> Option<TaskId> {
        let ChangeAnswer::Members {
            since,
            members,
            moving: false,
            ..
        } = self.change(ctx, Change::Members).await
        else {
            return None;
        };
        let replaced = *members.first()?;
        let mut chosen: Vec<TaskId> = members[1..].iter().copied().chain([spare]).collect();
        chosen.sort();
        // No move onto a target that a decided wipe leaves with no
        // quorum. No spare is kept in reserve: no wipe comes now.
        if !self.system.keeps_quorum(ctx, &chosen) {
            self.declined.insert(spare);
            return None;
        }
        self.booked.insert(spare);
        let change = Change::Reconfigure {
            since,
            members: chosen,
        };
        let started = matches!(self.change(ctx, change).await, ChangeAnswer::Started(_));
        if started {
            assert_sometimes!(true, "journal-sim: a node that left is booked again");
        }
        started.then_some(replaced)
    }
}

#[async_trait]
impl Settled for Journal<'_> {
    async fn look(&mut self, ctx: &SimContext, during: During) -> Vec<Open> {
        let mut open = self.stream.look(now_ms(ctx), during);
        let stale = self.system.stale_shards(ctx);
        if !stale.is_empty() {
            open.push(Open::new(
                "views",
                format!("a view beyond the configuration in force: {stale:?}"),
            ));
        }
        let below = below_rule(ctx, self.system.journal());
        open.extend(below.into_iter().map(|below| Open::new("copies", below)));
        let down = down_processes(ctx);
        if !down.is_empty() {
            open.push(Open::new("processes", format!("{down:?} are down")));
        }
        let failed = crate::runner::failed_disks(ctx);
        if !failed.is_empty() {
            let detail = format!("processes {failed:?} have a failed disk");
            open.push(Open::new("disks", detail));
        }
        let judge = &self.stream.settle;
        if open.is_empty() {
            settled_marks(ctx, self.system, &self.stream.registry.since(0), judge);
            self.proven.extend(tasks(judge.members()));
        }
        // A node whose disk the fault engine took is no spare, also before
        // the node reads the loss at its next boot or load
        // (`System::may_book`): its store is gone for good.
        self.unproven = tasks(judge.spares_again())
            .filter(|node| !self.proven.contains(node) && self.system.may_book(ctx, &[*node]))
            .collect();
        if !self.unproven.is_empty() {
            open.push(Open::new(
                "spares",
                format!(
                    "nodes {:?} left and no settled configuration took them since the faults \
                     stopped (booked again: {:?}; not booked, a decided wipe leaves no \
                     majority: {:?})",
                    self.unproven, self.booked, self.declined
                ),
            ));
        }
        open
    }

    fn broken(&self) -> Result<(), String> {
        self.stream.red().map_or(Ok(()), |red| Err(red.into()))
    }

    /// The windows of beats after which a controller acts on a silent member.
    fn pace(&self) -> Duration {
        let silent = u32::try_from(SILENT_WINDOWS).expect("a few windows");
        self.system.window() * silent
    }

    async fn help(&mut self, ctx: &SimContext, end: Duration) {
        // A node that the operator asked to retire is asked again: a
        // restart forgets the check of a node.
        let mut unknown = false;
        for node in tasks(self.stream.settle.to_retire()) {
            let answer = self.change(ctx, Change::Retire(node)).await;
            unknown |= answer == ChangeAnswer::Refused("unknown member");
        }
        // A handle knows a node that joined after its `JournalConfig` only
        // once it read the pool from the leader (`Handle::members`): the
        // operator reads it, and asks again after the next look.
        if unknown {
            self.change(ctx, Change::Members).await;
        }
        // A move names a spare only once it reports a whole store
        // (departure M12); rule 5 waits for each spare to report one.
        let whole = |node: &&TaskId| self.stream.settle.whole(AcceptorId(u64::from(node.0)));
        if let Some(spare) = self.unproven.iter().find(whole).copied()
            && let Some(replaced) = self.book_again(ctx, spare).await
        {
            self.proven.insert(replaced);
        }
        // A spare that is not whole may wait for the journal to choose
        // more slots ([`Settle::spares_not_whole`]): one write, for the
        // time of one silent call. A write that gets no answer fails
        // nothing here: the next look names what is still open.
        if self.stream.needs_a_write() {
            let call = paros_journal::config::Tunables::DEFAULT.call_timeout;
            self.writer
                .try_write(end.min(ctx.time().now() + call))
                .await;
        }
    }

    async fn rest(&mut self, ctx: &SimContext, time: Duration, during: During) {
        let end = ctx.time().now() + time;
        loop {
            let left = end.saturating_sub(ctx.time().now());
            if ctx.time().sleep(left.min(AGAIN)).await.is_err() || left <= AGAIN {
                return;
            }
            self.stream.note(now_ms(ctx), during);
        }
    }
}

/// The coverage marks of a journal that settled: what it healed from.
fn settled_marks(ctx: &SimContext, system: &dyn System, events: &[Stamped], judge: &Settle) {
    // The place in the stream of the last wipe of a node or a
    // matchmaker: the number of events up to the strike that came
    // before its boot, so that a run that started at or past it started
    // after the wipe.
    let last_wipe = events
        .iter()
        .filter(|event| matches!(event.event, Event::Wiped { .. }))
        .map(|event| event.time_ms)
        .max()
        .map(|booted| {
            let struck = crate::under_test::disks::last_wipe_ms(ctx, booted).unwrap_or(booted);
            events
                .iter()
                .filter(|event| event.time_ms <= struck)
                .count() as u64
        });
    if events
        .iter()
        .any(|event| matches!(event.event, Event::Damaged { .. }))
    {
        assert_sometimes!(true, "journal-sim: the journal healed after a damage");
    }
    if judge.retired_any() {
        assert_sometimes!(true, "journal-sim: a node retired");
    }
    if judge.waited_for_a_replica() {
        assert_sometimes!(true, "journal-sim: the journal waits for a replica alone");
    }
    if crate::helix::reached(events) {
        assert_sometimes!(true, "journal-sim: every node holds a faulty slot at once");
    }
    if let Some(last_wipe) = last_wipe {
        assert_sometimes!(true, "journal-sim: the journal healed after a wipe");
        if judge.no_spare_left() {
            assert_sometimes!(true, "journal-sim: no spare is left after a wipe");
        }
        // The configuration in force came from a run of a
        // controller that started after the last wipe struck: a
        // restart that remembered nothing of the journal before it.
        let members: Vec<TaskId> = judge
            .members()
            .into_iter()
            .filter_map(|node| u16::try_from(node.0).ok().map(TaskId))
            .collect();
        if system
            .controllers(ctx)
            .moved_by_a_run_after(&members, last_wipe.saturating_sub(1))
        {
            assert_sometimes!(
                true,
                "journal-sim: controllers restarted, then a heal ended"
            );
        }
    }
}

/// The shards of `journal` that keep fewer clean copies than their rule needs
/// now, and how many. The name of a shard of a journal starts with the journal,
/// so a journal does not wait for the shards of another one on its machines.
fn below_rule(ctx: &SimContext, journal: JournalRef) -> Vec<String> {
    let own = format!("journal {} ", journal.0);
    let below = ctx.shards().below_rule();
    let below = below.iter().filter(|below| below.shard.starts_with(&own));
    below.map(ToString::to_string).collect()
}

/// The processes that moonpool's faults took down and did not start again:
/// a process is down from its shutdown or kill until its next restart. A
/// process that moonpool retires never comes back, and nothing waits for it.
fn down_processes(ctx: &SimContext) -> Vec<String> {
    let mut down: BTreeMap<&str, bool> = BTreeMap::new();
    let events = ctx.observability().snapshot(SIM_FAULT_EVENT_NAME);
    for event in &events {
        let (Some(kind), Some(ip)) = (event.str("kind"), event.str("ip")) else {
            continue;
        };
        match kind {
            "process_graceful_shutdown" | "process_force_kill" => {
                down.insert(ip, true);
            }
            "process_restart" | "process_spawn" | "process_retire" => {
                down.insert(ip, false);
            }
            _ => {}
        }
    }
    down.into_iter()
        .filter(|(_, down)| *down)
        .map(|(ip, _)| ip.to_owned())
        .collect()
}
