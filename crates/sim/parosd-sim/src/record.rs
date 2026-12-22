//! What a run did, in memory outside the machines, so it survives every
//! restart.
//!
//! Three rules are judged here, at the moment that a machine breaks one:
//!
//! - **One cell.** The machines that hold a plan hold the same one. Each
//!   plan has a random cell tenant, and each task names it.
//! - **A store is formatted once.** A node never finds its store gone, if no
//!   fault took it. The matchmaker of a store that was written never reads a
//!   store that is new.
//! - **A lost task never runs again.** After a machine lost its disk, no
//!   task of its earlier life runs from a store.
//!
//! The events of each journal go to a [`Registry`] of journal-sim, for the
//! judge of votes and the judge of the quiet tail.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use journal_sim::event::{Event, Registry};
use journal_sim::runner::Recorder;
use journal_sim::topology::TaskId;
use journal_sim::under_test::{matchmaker_task, node_task};
use moonpool_sim::{SimContext, TimeProvider};
use paros_consensus::journal::JournalId;
use paros_control::cell::{Plan, Task, TenantId};
use paros_journal::config::Role;

use crate::ledger::Ledger;

const KEY: &str = "parosd-sim record";

/// The record of one run.
#[derive(Clone, Default)]
pub struct Record {
    inner: Arc<Mutex<Inner>>,
}

#[derive(Default)]
struct Inner {
    journals: BTreeMap<JournalId, Registry>,
    ledgers: BTreeMap<JournalId, Ledger>,
    machines: BTreeMap<String, Machine>,
    /// The tasks whose store is lost.
    lost: BTreeSet<Task>,
    /// The tasks that a machine lost with its whole disk.
    disks: BTreeSet<Task>,
    /// The matchmakers whose store was written.
    written: BTreeSet<Task>,
    /// The machines that run now.
    up: BTreeSet<String>,
    plan: Option<Plan>,
    quiet: bool,
    counts: BTreeMap<&'static str, u64>,
    reds: Vec<String>,
    story: Vec<String>,
}

/// What a machine did, over all its starts.
#[derive(Default)]
struct Machine {
    /// How many times its disk was wiped, at its last start.
    wipes: usize,
    /// The tasks that ran from a store of its disk.
    stores: BTreeSet<Task>,
    /// The cell of the tasks that it runs since its last start.
    cell: Option<TenantId>,
    /// The manifest that a planted break did not finish to write.
    planting: Option<Vec<Vec<u8>>>,
}

fn now_ms(ctx: &SimContext) -> u64 {
    u64::try_from(ctx.time().now().as_millis()).unwrap_or(u64::MAX)
}

/// The name of `task` in the event stream of its journal.
fn task_id(task: Task) -> TaskId {
    match task.role {
        Role::Matchmaker(id) => matchmaker_task(id),
        Role::Node(id) | Role::Controller(id) => node_task(id),
        Role::Batcher(_) | Role::Unbatcher(_) => unreachable!("a cell books no batcher"),
    }
}

impl Record {
    /// The record of this iteration, made on the first call.
    #[must_use]
    pub fn of(ctx: &SimContext) -> Self {
        if let Some(record) = ctx.state().get::<Self>(KEY) {
            return record;
        }
        let record = Self::default();
        ctx.state().publish(KEY, record.clone());
        record
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Counts `what` once.
    pub fn count(&self, what: &'static str) {
        *self.lock().counts.entry(what).or_default() += 1;
    }

    /// Every count of the run.
    #[must_use]
    pub fn counts(&self) -> BTreeMap<&'static str, u64> {
        self.lock().counts.clone()
    }

    /// Adds a line to the story of the run, which a replay prints.
    pub fn note(&self, ctx: &SimContext, what: impl std::fmt::Display) {
        let line = format!("{:>7} ms  {}  {what}", now_ms(ctx), ctx.my_ip());
        self.lock().story.push(line);
    }

    /// The manifest that a planted break writes on the disk of the machine
    /// of `ctx`, `None` once it is there.
    pub fn plants(&self, ctx: &SimContext, entries: Option<Vec<Vec<u8>>>) {
        let mut inner = self.lock();
        let machine = inner.machines.entry(ctx.my_ip().to_owned()).or_default();
        machine.planting = entries;
    }

    /// The manifest of [`Record::plants`] that is not on the disk yet.
    #[must_use]
    pub fn planting(&self, ctx: &SimContext) -> Option<Vec<Vec<u8>>> {
        self.lock().machines.get(ctx.my_ip())?.planting.clone()
    }

    /// What happened, in order.
    #[must_use]
    pub fn story(&self) -> Vec<String> {
        self.lock().story.clone()
    }

    /// Notes that a rule is broken.
    pub fn red(&self, why: String) {
        self.lock().reds.push(why);
    }

    /// Every broken rule so far.
    #[must_use]
    pub fn reds(&self) -> Vec<String> {
        self.lock().reds.clone()
    }

    /// The event stream of `journal`.
    #[must_use]
    pub fn journal(&self, journal: JournalId, ctx: &SimContext) -> Registry {
        let mut inner = self.lock();
        let quiet = inner.quiet;
        let new = || {
            let registry = Registry::default();
            if quiet {
                registry.record(now_ms(ctx), Event::Quiet);
            }
            registry
        };
        inner.journals.entry(journal).or_insert_with(new).clone()
    }

    /// The event stream of every journal.
    #[must_use]
    pub fn journals(&self) -> BTreeMap<JournalId, Registry> {
        self.lock().journals.clone()
    }

    /// The faults stopped.
    pub fn quiet(&self, ctx: &SimContext) {
        let mut inner = self.lock();
        inner.quiet = true;
        for registry in inner.journals.values() {
            registry.record(now_ms(ctx), Event::Quiet);
        }
    }

    /// What the program wrote to `journal`.
    #[must_use]
    pub fn ledger(&self, journal: JournalId) -> Ledger {
        self.lock().ledgers.entry(journal).or_default().clone()
    }

    /// The plan of the cell, once `cell init` ended.
    #[must_use]
    pub fn plan(&self) -> Option<Plan> {
        self.lock().plan.clone()
    }

    /// `cell init` ended with `plan`.
    pub fn formed(&self, plan: Plan) {
        self.lock().plan = Some(plan);
    }

    /// The recorder of `task`.
    #[must_use]
    pub fn recorder(&self, task: Task, ctx: &SimContext) -> Recorder {
        Recorder::new(self.journal(task.journal, ctx), task_id(task), ctx)
    }

    /// The machine of `ctx` starts. When its disk was wiped since its last
    /// start, every task that ran from it is lost.
    ///
    /// # Panics
    ///
    /// When `ctx` has no ip: moonpool gives each process one.
    pub fn starts(&self, ctx: &SimContext) {
        let ip = ctx.my_ip();
        let wipes = ctx
            .faults()
            .wipes(ip.parse().expect("moonpool gives each process an ip"));
        let mut inner = self.lock();
        if inner.up.is_empty() && inner.ledgers.values().any(Ledger::wrote) {
            *inner.counts.entry("whole cell restarted").or_default() += 1;
        }
        inner.up.insert(ip.to_owned());
        let machine = inner.machines.entry(ip.to_owned()).or_default();
        machine.cell = None;
        let disk_gone = wipes > machine.wipes;
        machine.wipes = wipes;
        drop(inner);
        self.note(ctx, format_args!("starts, disk wiped: {disk_gone}"));
        if disk_gone {
            self.lose_all(ctx);
        }
    }

    /// The machine of `ctx` stopped.
    pub fn stops(&self, ip: &str) {
        self.lock().up.remove(ip);
    }

    /// The machine of `ctx` lost its disk: every task that ran from it is
    /// lost.
    pub fn lose_all(&self, ctx: &SimContext) {
        let stores = {
            let mut inner = self.lock();
            let machine = inner.machines.entry(ctx.my_ip().to_owned()).or_default();
            std::mem::take(&mut machine.stores)
        };
        if !stores.is_empty() {
            self.count("machine lost its disk");
        }
        for task in stores {
            self.lose_with_disk(task, ctx);
        }
    }

    /// The store of `task` is lost with the whole disk of its machine.
    pub fn lose_with_disk(&self, task: Task, ctx: &SimContext) {
        self.lock().disks.insert(task);
        self.lose(task, ctx);
    }

    /// The store of `task` is lost.
    pub fn lose(&self, task: Task, ctx: &SimContext) {
        if !self.lock().lost.insert(task) {
            return;
        }
        self.note(ctx, format_args!("lost {}", task.name()));
        let recorder = self.recorder(task, ctx);
        match task.role {
            Role::Node(_) => recorder.wiped(),
            _ => recorder.matchmaker_lost(),
        }
    }

    /// The machine of `ctx` runs `task` now.
    pub fn runs(&self, task: Task, ctx: &SimContext) {
        self.note(ctx, format_args!("runs {}", task.name()));
        let mut inner = self.lock();
        let me = ctx.my_ip();
        inner.machines.entry(me.to_owned()).or_default().cell = Some(task.tenant);
        let other = inner
            .machines
            .iter()
            .find(|(_, machine)| machine.cell.is_some_and(|cell| cell != task.tenant));
        let why = other.map(|(ip, _)| format!("one cell: {me} and {ip} hold two plans"));
        inner.reds.extend(why);
    }

    /// Whether a journal of `plan` lost most of its first nodes or most of
    /// its first matchmakers with the disks of their machines. `cell init`
    /// sees only these: a machine that lost one store keeps its id.
    #[must_use]
    pub fn lost_majority(&self, plan: &Plan) -> bool {
        let inner = self.lock();
        [plan.control(), plan.election()].iter().any(|booking| {
            let lost = |role: Role| {
                inner.disks.contains(&Task {
                    tenant: booking.tenant,
                    journal: booking.journal,
                    role,
                })
            };
            let nodes = booking.nodes.members.keys();
            let matchmakers = booking.matchmakers.members.keys();
            let nodes = nodes.map(|id| lost(Role::Node(*id)));
            let matchmakers = matchmakers.map(|id| lost(Role::Matchmaker(*id)));
            let most = |lost: Vec<bool>| 2 * lost.iter().filter(|lost| **lost).count() > lost.len();
            most(nodes.collect()) || most(matchmakers.collect())
        })
    }

    /// The store of `task` is on the disk of the machine of `ctx`, and the
    /// task runs from it.
    pub fn runs_from_store(&self, task: Task, ctx: &SimContext) {
        let mut inner = self.lock();
        let machine = inner.machines.entry(ctx.my_ip().to_owned()).or_default();
        machine.stores.insert(task);
        if inner.lost.contains(&task) {
            let why = format!("lost task: {} runs again after it was lost", task.name());
            inner.reds.push(why);
        }
    }

    /// The machine of `ctx` finds no store of `task`, which its manifest
    /// calls formatted. Only a store that is lost can be gone.
    pub fn finds_no_store(&self, task: Task) {
        let mut inner = self.lock();
        if inner.lost.contains(&task) {
            *inner.counts.entry("lost node found no store").or_default() += 1;
        } else {
            let why = format!("format: the store of {} is gone", task.name());
            inner.reds.push(why);
        }
    }

    /// The matchmaker `task` wrote to its store.
    pub fn wrote(&self, task: Task) {
        self.lock().written.insert(task);
    }

    /// The matchmaker `task` read its store: is it `new`?
    pub fn read(&self, task: Task, new: bool) {
        let mut inner = self.lock();
        if new && inner.written.contains(&task) {
            let why = format!("format: the store of {} is new again", task.name());
            inner.reds.push(why);
        }
    }
}
