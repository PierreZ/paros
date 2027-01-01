//! What a settled cell is, for the check of the end of a run ([`journal_sim::end`]).
//!
//! [`Whole`] looks at the whole cell. One look reads all of it, and names each condition that
//! is open by the part of the judge **whole** ([`Part`]) that it belongs to:
//!
//! - **One controller**: a controller serves, and it is the one of the last look. The cell
//!   wrote no record in the control journal since then: nobody asks it for anything. Each
//!   machine that runs answers with an id that is in service.
//! - **Every journal**: each task has its seat, each journal has its spares, and each
//!   task runs on the machine that has its place, and on no other one
//!   ([`Runtime::not_whole`]). The judge of the quiet tail of journal-sim ([`Stream`]) finds
//!   each journal settled, in the leadership of the last look. No matchmaker in force is on a
//!   machine that is gone.
//! - **One state**: each machine that runs gives the plan, the tenants and the journals of the
//!   cell.
//! - **True health**: the controller, `status` and the numbers of the machines say the truth,
//!   and the controller takes a report of each machine that runs between two looks that count.
//!
//! A look first reads what the harness knows itself, and this takes no time. Only when nothing
//! is open there, and the numbers of the machines are true, does it ask the machines, for some
//! seconds. Once the budget is spent, it does
//! both, so that the error names each open condition.
//!
//! "Healthy" changes with the machines that the harness keeps away ([`Kept`]): each stop and
//! each return has a `Whole` of its own.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::time::Duration;

use async_trait::async_trait;
use futures::future;
use journal_sim::end::journals::Stream;
use journal_sim::end::{AGAIN, Budget, During, Open, Settled};
use journal_sim::event::{Event, Registry};
use journal_sim::topology::TaskId;
use moonpool_sim::{SimContext, SimulationError, SimulationResult, TimeProvider};
use paros_consensus::journal::JournalId;
use paros_control::cell::{Booking, Cell, MachineId, Plan};
use paros_journal::config::{JournalConfig, Role};

use super::{POLL, Runtime, away, states_of};
use crate::planted::Break;
use crate::record;
use crate::whole::Part;

/// What the machines that the harness keeps away change in a settled cell.
#[derive(Clone, Default)]
pub(super) struct Kept {
    /// The journals that cannot heal without these machines. They take writes and give
    /// their records, and do not settle.
    pub(super) short: BTreeSet<JournalId>,
    /// The machines that come back later: a journal settles as if their nodes were lost.
    pub(super) back: BTreeSet<MachineId>,
}

/// One journal of the cell, as the looks read it.
struct Journal {
    registry: Registry,
    stream: Stream,
    /// The pools that the judge knows ([`Pools`]).
    pools: Option<Pools>,
}

/// The nodes, the matchmakers and the replicas of a journal.
type Pools = [Vec<TaskId>; 3];

/// Who serves, and what the cell wrote, at a look.
#[derive(Clone, PartialEq, Eq)]
struct Served {
    /// The machine whose controller serves.
    by: Option<String>,
    /// How many writers took the control journal.
    wins: usize,
    /// The last position of the control journal.
    written: Option<u64>,
}

/// The whole cell ([module docs](self)).
pub(super) struct Whole<'a> {
    of: &'a Runtime,
    plan: Plan,
    budget: &'a Budget,
    kept: Kept,
    journals: BTreeMap<JournalId, Journal>,
    /// What the last look found.
    last: Option<Served>,
    /// Since when each machine owes the controller one more report: the start of a look that
    /// found nothing open. `None` after a look that found something.
    reports_since: Option<Duration>,
    /// What the story of the run last said to be open.
    told: String,
}

impl<'a> Whole<'a> {
    /// The cell of `of`, without the machines that the harness holds now.
    pub(super) fn new(of: &'a Runtime, budget: &'a Budget, kept: Kept) -> Self {
        Self {
            of,
            plan: of.record.plan().expect("the cell is formed"),
            budget,
            kept,
            journals: BTreeMap::new(),
            last: None,
            reports_since: None,
            told: String::new(),
        }
    }

    /// Every condition that is open now.
    async fn finds(&mut self, ctx: &SimContext, during: During) -> Vec<Open> {
        let cell = self.of.cell();
        // No wait before the return: the end of the last work can drop only the questions,
        // and they change nothing here.
        let mut open = self.sees(&cell, during);
        let is_late = self.budget.is_spent(ctx);
        if open.is_empty() || is_late {
            let leave = self.of.matchmakers_that_stay(&cell).into_iter();
            open.extend(leave.map(|why| Open::new(Part::Journals.line(), why)));
        }
        if !open.is_empty() && !is_late {
            return open;
        }
        match asks(self.of, &self.plan, &cell, self.budget).await {
            Ok(said) => open.extend(said),
            Err(red) => {
                let red = match red {
                    SimulationError::InvalidState(why) => why,
                    other => other.to_string(),
                };
                // In a cell that is not settled, the answer can be an old one.
                if open.is_empty() {
                    self.of.record.red(red.clone());
                }
                open.push(Open::new("an answer", red));
            }
        }
        open
    }

    /// Adds `open` to the story of the run, when it is not what the last look found.
    fn tells(&mut self, ctx: &SimContext, open: &[Open]) {
        let first = |why: &str| -> String {
            let line = why.lines().next().unwrap_or_default();
            line.chars().take(200).collect()
        };
        let open: Vec<_> = open.iter().map(|one| first(&one.detail)).collect();
        let open = open.join("; ");
        if open != self.told {
            let what = if open.is_empty() { "nothing" } else { &open };
            self.of.record.note(ctx, format_args!("open: {what}"));
            self.told = open;
        }
    }

    /// What the harness knows to be open in `cell`, without a question.
    fn sees(&mut self, cell: &Cell, during: During) -> Vec<Open> {
        let mut open: Vec<Open> = (self.of.not_whole(cell).into_iter())
            .map(|why| Open::new(Part::Journals.line(), why))
            .collect();
        open.extend(self.changed(cell));
        open.extend(self.unheard(cell));
        for booking in cell.bookings() {
            let why = self.unsettled(cell, booking, during);
            if why.is_empty() || self.kept.short.contains(&booking.journal) {
                continue;
            }
            let id = booking.journal.0;
            let why = format!("journal {id:x} did not settle: {}", why.join("; "));
            open.push(Open::new(Part::Journals.line(), why));
        }
        open
    }

    /// Whether the controller, or the control journal, is another one than at the last look.
    fn changed(&mut self, cell: &Cell) -> Vec<Open> {
        let reigns = self.of.record.reigns();
        let now = Served {
            by: reigns.serving_ip(),
            wins: reigns.wins(),
            written: (self
                .of
                .record
                .written()
                .get(&cell.control().journal)
                .copied())
            .flatten(),
        };
        let mut why = Vec::new();
        if now.by.is_none() {
            why.push("liveness: no controller serves");
        }
        if let Some(last) = self.last.replace(now.clone()) {
            if (&last.by, last.wins) != (&now.by, now.wins) {
                why.push("liveness: no controller stays");
            }
            if last.written != now.written {
                why.push("load: the control journal grows in an idle cell");
            }
        }
        let open = why.into_iter();
        open.map(|why| Open::new(Part::Controller.line(), why))
            .collect()
    }

    /// The machines whose report no controller took for a whole [`Settled::pace`] of a settled
    /// cell. The controller asks each machine for it again and again, also while nothing
    /// changes.
    fn unheard(&self, cell: &Cell) -> Vec<Open> {
        let now = self.of.ctx.time().now();
        let since = self.reports_since;
        let Some(since) = since.filter(|since| now >= *since + self.pace()) else {
            return Vec::new();
        };
        let up = self.of.up();
        let machines = cell.machines().iter();
        let machines = machines.filter(|(_, one)| one.in_service && up.contains(&one.socket));
        self.of.record.with_heard(|heard| {
            let silent = machines.filter(|(id, _)| heard.last(**id).is_none_or(|at| at < since));
            let why = silent.map(|(_, one)| {
                let why = format!("load: no controller took a report of {}", one.socket);
                Open::new(Part::Health.line(), why)
            });
            why.collect()
        })
    }

    /// Looks at the journal of `booking`: why it is not settled.
    fn unsettled(&mut self, cell: &Cell, booking: &Booking, during: During) -> Vec<String> {
        let now = self.of.now_ms();
        let (of, kept) = (self.of, &self.kept);
        let one = (self.journals.entry(booking.journal)).or_insert_with(|| {
            let registry = of.record.journal(booking.journal, &of.ctx);
            let mut stream = Stream::new(registry.clone());
            // The judge takes them for a part of the story, and the record of the run does
            // not hold them.
            let away = away(booking, &kept.back);
            for event in away.into_iter().chain(of.kept_off(cell, booking)) {
                stream.tells(now, event);
            }
            Journal {
                registry,
                stream,
                pools: None,
            }
        });
        one.declare(of, cell, booking);
        of.tell_learned(booking, &one.registry);
        let open = one.stream.look(now, during).into_iter();
        // Without one, the judge asks nothing of the members and the replicas of a journal
        // that was born after the last fault.
        let none = (!one.stream.owes_a_write())
            .then(|| "liveness: no store holds a chosen write that had its answer".to_owned());
        open.map(|open| open.detail).chain(none).collect()
    }
}

/// What the machines of `cell` say to `of`, against the truth. The cell was formed with `plan`.
async fn asks(
    of: &Runtime,
    plan: &Plan,
    cell: &Cell,
    budget: &Budget,
) -> SimulationResult<Vec<Open>> {
    let is_late = || budget.is_spent(&of.ctx);
    // Before the first question: a call that waits is a number too.
    after_numbers(
        of.untrue_numbers(),
        is_late,
        asks_the_machines(of, plan, cell),
    )
    .await
}

/// What is open by `numbers`, and then by the `questions` to the machines. With false numbers
/// the look is open already, and it asks nothing more, but for a look that `is_late` once the
/// numbers are read: that one names each open condition, also in the error of a question that
/// is red. So an answer that is red is not seen at an earlier look whose numbers are false.
async fn after_numbers(
    numbers: impl Future<Output = SimulationResult<Option<String>>>,
    is_late: impl Fn() -> bool,
    questions: impl Future<Output = SimulationResult<Vec<Open>>>,
) -> SimulationResult<Vec<Open>> {
    let why = numbers.await?;
    let wrong = why.map(|why| Open::new(Part::Health.line(), why));
    let mut open = Vec::from_iter(wrong);
    if open.is_empty() || is_late() {
        match questions.await {
            Ok(said) => open.extend(said),
            Err(SimulationError::InvalidState(red)) => {
                let numbers = open.into_iter().map(|one| one.detail);
                let all: Vec<_> = numbers.chain([red]).collect();
                return Err(SimulationError::InvalidState(all.join("; ")));
            }
            Err(other) => return Err(other),
        }
    }
    Ok(open)
}

/// What the machines of `cell` answer to `of`, against the truth.
async fn asks_the_machines(of: &Runtime, plan: &Plan, cell: &Cell) -> SimulationResult<Vec<Open>> {
    let truth = &states_of(&of.health(cell));
    let up = of.up().into_iter();
    let machines = future::try_join_all(up.map(|at| Box::pin(asks_one(of, plan, cell, at))));
    let waits = async { Ok(of.untrue_waits(truth).await) };
    let health = Box::pin(Part::Health.piece(of.untrue_health()));
    let said_of_all = Box::pin(Part::Health.piece(of.untrue_status(truth)));
    let (machines, health, said_of_all, waits) =
        future::try_join4(machines, health, said_of_all, Box::pin(waits)).await?;
    let said = [health, said_of_all, waits].into_iter().flatten();
    let said = said.map(|why| Open::new(Part::Health.line(), why));
    Ok(machines.into_iter().flatten().chain(said).collect())
}

/// What the machine at `at` says of itself, of `plan`, and of the state of `cell`.
async fn asks_one(
    of: &Runtime,
    plan: &Plan,
    cell: &Cell,
    at: SocketAddr,
) -> SimulationResult<Vec<Open>> {
    let service = of.not_in_service(cell, at).await;
    let service = service.map(|why| Open::new(Part::Controller.line(), why));
    let state = async { Ok([of.no_plan(plan, at).await?, of.no_state(cell, at).await?]) };
    let state = Part::State.piece(state).await?.into_iter().flatten();
    let state = state.map(|why| Open::new(Part::State.line(), why));
    Ok(service.into_iter().chain(state).collect())
}

impl Journal {
    /// Tells the judge the shape of the journal of `booking`, when it is new.
    fn declare(&mut self, of: &Runtime, cell: &Cell, booking: &Booking) {
        let config = cell.describe(booking).config();
        // A machine that came back still runs a node or a matchmaker whose seat another
        // one has, and the journal can have it in force. The configuration does not
        // name it.
        let left = booking.tasks().filter(|(role, _)| booking.was_left(*role));
        let left = left.filter(|(_, on)| cell.machines()[on].in_service);
        let left: Vec<Role> = left.map(|(role, _)| role).collect();
        let left_nodes = left.iter().filter_map(|role| match role {
            Role::Node(id) => Some(id),
            _ => None,
        });
        let left_matchmakers = left.iter().filter_map(|role| match role {
            Role::Matchmaker(id) => Some(id),
            _ => None,
        });
        let nodes = config.nodes.keys().chain(left_nodes);
        let nodes = nodes.map(|id| super::node_task(*id)).collect();
        let matchmakers = config.matchmakers.keys().chain(left_matchmakers);
        let matchmakers = matchmakers.map(|id| super::matchmaker_task(*id)).collect();
        let replicas = 0..config.replicas.len();
        let replicas = replicas.map(|index| record::task_id(Role::Replica(index)));
        let pools = [nodes, matchmakers, replicas.collect()];
        if self.pools.as_ref() == Some(&pools) {
            return;
        }
        let now = of.now_ms();
        let [nodes, matchmakers, replicas] = pools.clone();
        self.registry.record(now, Event::Pool(nodes));
        self.registry
            .record(now, Event::MatchmakerPool(matchmakers));
        self.registry.record(now, Event::Replicas(replicas));
        let window_ms = u64::try_from(window(&config).as_millis()).unwrap_or(u64::MAX);
        let silent_windows = of.record.silent_windows();
        let pace = Event::Pace {
            window_ms,
            silent_windows,
        };
        self.registry.record(now, pace);
        self.pools = Some(pools);
    }
}

/// The window of beats of a journal.
fn window(config: &JournalConfig) -> Duration {
    let ticks = u32::try_from(config.tunables.election_ticks.1).unwrap_or(u32::MAX);
    config.tunables.tick * ticks
}

#[async_trait]
impl Settled for Whole<'_> {
    async fn look(&mut self, ctx: &SimContext, during: During) -> Vec<Open> {
        let now = ctx.time().now();
        let open = self.finds(ctx, during).await;
        let owed = self
            .reports_since
            .filter(|since| now < *since + self.pace());
        self.reports_since = open.is_empty().then_some(owed.unwrap_or(now));
        self.tells(ctx, &open);
        open
    }

    /// The timeout of the election, after which another candidate takes the turn of a
    /// silent controller.
    fn pace(&self) -> Duration {
        self.of.record.pace(&self.of.ctx).election.timeout
    }

    /// While a spare of a journal is not whole, it writes one record there: a spare can wait
    /// for the journal to choose more slots.
    async fn help(&mut self, ctx: &SimContext, end: Duration) {
        let cell = self.of.cell();
        let soon = end.min(ctx.time().now() + POLL);
        let waits = |booking: &&Booking| {
            let one = self.journals.get(&booking.journal);
            !self.kept.short.contains(&booking.journal)
                && one.is_some_and(|one| one.stream.needs_a_write())
        };
        let waiting: Vec<_> = cell.bookings().filter(waits).collect();
        let of = self.of;
        let writes = waiting
            .into_iter()
            .map(|booking| Box::pin(of.writes_to(&cell, booking, soon)));
        if let Err(SimulationError::InvalidState(why)) = future::try_join_all(writes).await {
            of.record.red(why);
        }
    }

    async fn rest(&mut self, ctx: &SimContext, time: Duration, during: During) {
        let end = ctx.time().now() + time;
        if self.of.planted == Some(Break::WritesTheLoad) {
            // Only a cell that nobody uses shows it.
            let _ = self.of.creator().create_tenant(end).await;
        }
        loop {
            let left = end.saturating_sub(ctx.time().now());
            if ctx.time().sleep(left.min(AGAIN)).await.is_err() || left <= AGAIN {
                return;
            }
            let cell = self.of.cell();
            for booking in cell.bookings() {
                if let Some(one) = self.journals.get(&booking.journal) {
                    self.of.tell_learned(booking, &one.registry);
                    one.stream.note(self.of.now_ms(), during);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell as Flag;
    use std::future::ready;

    use futures::executor::block_on;

    use super::*;

    /// A look that finds the numbers `wrong`, `is_late` once it read them, and finds "a plan"
    /// open in an answer. It gives what is open, and whether it asked the machines.
    fn looks(wrong: bool, is_late: bool) -> (Vec<&'static str>, bool) {
        let (read, asked) = (Flag::new(false), Flag::new(false));
        let numbers = async {
            read.set(true);
            Ok(wrong.then(|| "a false number".to_owned()))
        };
        let questions = async {
            asked.set(true);
            Ok(vec![Open::new("a plan", "late")])
        };
        // The budget can end while the look reads the numbers.
        let open = block_on(after_numbers(numbers, || read.get() && is_late, questions));
        let open = open.expect("no red").iter().map(|one| one.name).collect();
        (open, asked.get())
    }

    #[test]
    fn a_look_with_a_false_number_asks_the_machines_nothing_more() {
        let health = Part::Health.line();
        assert_eq!(looks(true, false), (vec![health], false));
        assert_eq!(looks(false, false), (vec!["a plan"], true));
    }

    #[test]
    fn a_late_look_with_a_false_number_names_everything() {
        let health = Part::Health.line();
        assert_eq!(looks(true, true), (vec![health, "a plan"], true));
        let red = ready(Err(SimulationError::InvalidState(
            "another plan".to_owned(),
        )));
        let wrong = ready(Ok(Some("a false number".to_owned())));
        let red = block_on(after_numbers(wrong, || true, red)).expect_err("it is red");
        assert!(
            red.to_string().contains("a false number; another plan"),
            "{red}"
        );
    }
}
