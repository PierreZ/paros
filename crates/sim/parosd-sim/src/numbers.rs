//! The judge of the numbers that a machine records (`parosd::metrics`).
//!
//! The harness counts what passes at the ports of the tasks by itself, and never
//! believes the numbers. It compares the two at the end of each life of a
//! machine, and one time more when the cell is whole. Four rules:
//!
//! - **A count is true.** The writes of the stores and the packets are the ones
//!   that the harness saw, with their outcome.
//! - **What is taken is given back.** At the end of a life no call waits, no task runs
//!   and no controller serves.
//! - **The gauges show the cell.** Once it is whole, one machine says that it is the
//!   controller, and each one says the tenants, the journals and the tasks that
//!   there are, and how far it read.
//!
//! - **A wait shows, and its reason.** Each machine says how many
//!   journals a node of it leads. A controller of a
//!   journal waits while a member is down and no spare can take its place, and
//!   for nothing else.
//!
//! One more rule needs two runs: to record changes nothing
//! ([`Report::seals`](crate::campaign::Report::seals)).

use std::collections::BTreeMap;
use std::io;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use moonpool_sim::{RandomProvider, SimContext};
use paros_client::MachineId;
use paros_consensus::NodeId;
use paros_consensus::membership::MatchmakerId;
use paros_control::cell::{Cell, Owner};
use paros_journal::config::{Address, Role};
use paros_journal::measured::{NETWORK_PACKETS, STORE_WRITES};
use paros_journal::numbers::{CALLS_HELD, CALLS_HELD_LIMIT, HOLDING, LEADS, WRITES_WAITING};
use paros_journal::ports::Network;
use paros_journal::task::Kind;
use paros_journal::wire::Packet;
use paros_metrics::{Definition, MemoryMetrics, Metrics};
use parosctl::status::MachineState;
use parosd::metrics::{CALLS_ACTIVE, CONTROLLER, JOURNALS, MACHINES, POSITION, TASKS, TENANTS};

use crate::planted::Break;
use crate::status::InForce;

/// The numbers of a whole cell are the truth.
pub(crate) const OF_A_CELL: &str = "numbers: the truth of a whole cell";

/// The numbers of a life of a machine are the truth.
pub(crate) const OF_A_LIFE: &str = "numbers: the truth of a life that ended";

/// The numbers say who leads and what waits, and it is the truth.
pub(crate) const OF_THE_JOURNALS: &str = "numbers: the truth of the journals";

/// The numbers show a journal that waits for a spare.
pub(crate) const OF_A_WAIT: &str = "numbers: a journal that waits for a spare";

/// How many roles a task can have, one of each.
const ROLES: [Role; 7] = [
    Role::Node(NodeId(1)),
    Role::Matchmaker(MatchmakerId(1)),
    Role::Controller(NodeId(1)),
    Role::Batcher(0),
    Role::Unbatcher(0),
    Role::ProxyLeader(0),
    Role::Replica(0),
];

/// The labels of a series, and its value.
type Series = BTreeMap<Vec<&'static str>, i128>;

/// What the harness saw in one life of a machine.
#[derive(Default)]
struct Truth {
    writes: Series,
    packets: Series,
    tasks: Series,
}

/// What a campaign does with the numbers of its machines.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Keeps {
    /// It keeps them, and every judge reads them.
    Judged,
    /// It keeps them, to compare the run with one that drops them. The judge of the
    /// waits ([`false_wait`]) is off: it takes time until the numbers are true, and a
    /// run without numbers cannot take the same time.
    Compared,
    /// It drops them.
    Nothing,
}

/// The numbers of one life of a machine, and what the harness saw of it.
pub struct Numbers {
    keeps: Keeps,
    /// `None` when this campaign drops the numbers.
    kept: Option<MemoryMetrics>,
    planted: Option<Break>,
    ctx: SimContext,
    truth: Mutex<Truth>,
}

impl Numbers {
    /// For a machine that starts.
    pub(crate) fn new(ctx: &SimContext, keeps: Keeps, planted: Option<Break>) -> Self {
        Self {
            keeps,
            kept: (keeps != Keeps::Nothing).then(MemoryMetrics::new),
            planted,
            ctx: ctx.clone(),
            truth: Mutex::default(),
        }
    }

    fn truth(&self) -> MutexGuard<'_, Truth> {
        self.truth.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The store of a task of `role` answered a write.
    pub(crate) fn wrote(&self, role: Role, ok: bool) {
        let series = vec![role.name(), outcome(ok)];
        *self.truth().writes.entry(series).or_default() += 1;
    }

    fn moved(&self, role: Role, direction: &'static str, ok: bool) {
        let series = vec![role.name(), direction, outcome(ok)];
        *self.truth().packets.entry(series).or_default() += 1;
    }

    /// Why the counts of this life are false now.
    fn false_count(&self) -> Option<String> {
        let kept = self.kept.as_ref()?;
        let truth = self.truth();
        let compare = |metric: &'static Definition, truth: &Series, labels: &[&'static str]| {
            let (saw, says) = (
                truth.get(labels).copied().unwrap_or(0),
                kept.value(metric, labels),
            );
            // A series that is not there is as good as a zero.
            (saw != says.unwrap_or(0)).then(|| {
                format!(
                    "{} {labels:?} is {says:?}, and the harness saw {saw}",
                    metric.name
                )
            })
        };
        ROLES.iter().find_map(|role| {
            [OK, FAILED].iter().find_map(|ended| {
                let writes = STORE_WRITES.definition();
                compare(writes, &truth.writes, &[role.name(), ended]).or_else(|| {
                    [SENT, RECEIVED].iter().find_map(|direction| {
                        let packets = NETWORK_PACKETS.definition();
                        compare(packets, &truth.packets, &[role.name(), direction, ended])
                    })
                })
            })
        })
    }

    /// Why the numbers are false after the end of this life.
    pub(crate) fn false_after_its_end(&self) -> Option<String> {
        let kept = self.kept.as_ref()?;
        let given_back = [
            CALLS_ACTIVE.definition(),
            TASKS.definition(),
            CONTROLLER.definition(),
            MACHINES.definition(),
            WRITES_WAITING.definition(),
            CALLS_HELD.definition(),
            CALLS_HELD_LIMIT.definition(),
            LEADS.definition(),
            HOLDING.definition(),
        ];
        self.false_count().or_else(|| {
            given_back.into_iter().find_map(|level| {
                let left = kept.total(level);
                (left != 0)
                    .then(|| format!("{} is {left} after the end of the machine", level.name))
            })
        })
    }

    /// Why the numbers of a machine that runs in the whole `cell` are false now.
    fn false_in(&self, cell: &Cell) -> Option<String> {
        let kept = self.kept.as_ref()?;
        let differs = |metric: &'static Definition, labels: &[&'static str], there: i128| {
            let says = kept.value(metric, labels);
            (says.unwrap_or(0) != there)
                .then(|| format!("{} {labels:?} is {says:?}, and it is {there}", metric.name))
        };
        let tenants = cell.tenants_of(Owner::Person).map(|(_, one)| one);
        let journals: usize = tenants.clone().map(|one| one.journals().count()).sum();
        let tasks = self.truth().tasks.clone();
        self.false_count()
            .or_else(|| differs(TENANTS.definition(), &[], tenants.clone().count() as i128))
            .or_else(|| differs(JOURNALS.definition(), &[], journals as i128))
            .or_else(|| differs(POSITION.definition(), &[], i128::from(cell.position().0)))
            .or_else(|| differs(CALLS_ACTIVE.definition(), &[], 0))
            .or_else(|| {
                ROLES.iter().find_map(|role| {
                    let runs = tasks.get(&[role.name()][..]).copied().unwrap_or(0);
                    differs(TASKS.definition(), &[role.name()], runs)
                })
            })
    }
}

/// Why the numbers of `machines`, all that run in the whole `cell`, are false now.
/// The other machines in service are down.
pub(crate) fn false_number(
    cell: &Cell,
    machines: &BTreeMap<String, Arc<Numbers>>,
) -> Option<String> {
    for (ip, numbers) in machines {
        if let Some(why) = numbers.false_in(cell) {
            return Some(format!("{ip}: {why}"));
        }
    }
    let kept: Vec<_> = machines
        .values()
        .filter_map(|one| one.kept.as_ref())
        .collect();
    if kept.is_empty() && !machines.is_empty() {
        // This campaign keeps no numbers.
        return None;
    }
    let says = |one: &&MemoryMetrics| one.total(CONTROLLER.definition());
    let leading: Vec<_> = kept.into_iter().filter(|one| says(one) != 0).collect();
    let [controller] = leading[..] else {
        return Some(format!(
            "{} machines say that they are the controller",
            leading.len()
        ));
    };
    if says(&controller) != 1 {
        return Some("a machine says that it is more than one controller".to_owned());
    }
    for (ip, numbers) in machines {
        let Some(kept) = &numbers.kept else { continue };
        if says(&kept) == 0 && kept.total(MACHINES.definition()) != 0 {
            return Some(format!(
                "{ip} counts the machines, and it is not the controller"
            ));
        }
    }
    let up = machines.len() as i128;
    let in_service = cell.machines().values().filter(|one| one.in_service);
    let there = [up, in_service.count() as i128 - up, 0].map(Some);
    let seen = ["answers", "silent", "unknown"]
        .map(|health| controller.value(MACHINES.definition(), &[health]));
    (seen != there).then(|| {
        format!(
            "the controller says {seen:?} machines (answers, silent, unknown), and it is {there:?}"
        )
    })
}

/// Does this campaign judge the waits of `machines` ([`Keeps::Judged`])?
pub(crate) fn is_judged(machines: &BTreeMap<String, Arc<Numbers>>) -> bool {
    machines.values().all(|one| one.keeps == Keeps::Judged)
}

/// Why the numbers of `machines`, all that run, are false now about the leaders and the
/// waits of `journals`, all of `cell`, whose machines are in `states`.
/// Ask only when [`is_judged`].
pub(crate) fn false_wait(
    cell: &Cell,
    states: &BTreeMap<MachineId, MachineState>,
    journals: &[InForce],
    machines: &BTreeMap<String, Arc<Numbers>>,
) -> Option<String> {
    if let Some(one) = journals.iter().find(|one| one.leader.is_none()) {
        return Some(format!("no node leads {}", one.name));
    }
    let mut seen = 0;
    for (ip, numbers) in machines {
        let kept = numbers.kept.as_ref()?;
        // The seats of a lost machine stay in the booking, at the address of the
        // machine that took its place.
        let here = |on: &&MachineId| {
            let machine = &cell.machines()[on];
            machine.in_service && machine.socket.ip().to_string() == *ip
        };
        let leaders = journals.iter().filter_map(|one| one.leader.as_ref());
        let leads = leaders.filter(here).count() as i128;
        let says = kept.total(LEADS.definition());
        if says != leads {
            return Some(format!("{ip}: {says} nodes lead, and it is {leads}"));
        }
        seen += leads;
        let waits = |reason| -> i128 {
            let waits = journals
                .iter()
                .filter(|one| one.wait(states) == Some(reason))
                .map(|one| one.controllers.iter().filter(here).count() as i128);
            waits.sum()
        };
        let reasons = [Kind::NoSpare, Kind::NoSpareMatchmaker];
        let there = reasons.map(waits);
        let says = |reason: Kind| kept.value(HOLDING.definition(), &[reason.name()]);
        let said = reasons.map(|reason| says(reason).unwrap_or(0));
        let all = kept.total(HOLDING.definition());
        if said != there || all != there.iter().sum() {
            return Some(format!(
                "{ip}: {all} controllers wait, {said:?} for a spare (node, matchmaker), and it is {there:?}"
            ));
        }
    }
    (seen != journals.len() as i128).then(|| {
        format!(
            "{seen} nodes lead on the machines that run, and there are {} journals",
            journals.len()
        )
    })
}

/// It records as [`MemoryMetrics`] does, unless a break changes it.
impl Metrics for Numbers {
    fn add(&self, counter: &'static Definition, labels: &[&'static str], by: u64) {
        let is_forgotten = self.planted == Some(Break::ForgetsAStore)
            && counter == STORE_WRITES.definition()
            && labels[0] == "matchmaker";
        if let Some(kept) = &self.kept
            && !is_forgotten
        {
            if self.planted == Some(Break::RecordingDraws) {
                let _: u64 = self.ctx.random().random();
            }
            kept.add(counter, labels, by);
        }
    }

    fn change(&self, level: &'static Definition, labels: &[&'static str], by: i64) {
        let is_kept = self.planted == Some(Break::KeepsACall)
            && level == CALLS_ACTIVE.definition()
            && by < 0
            && self.ctx.random().random_bool(0.01);
        let is_hidden =
            self.planted == Some(Break::HidesTheController) && level == CONTROLLER.definition();
        let is_lead = self.planted == Some(Break::KeepsALead) && level == LEADS.definition();
        let is_wait = self.planted == Some(Break::HidesAWait) && level == HOLDING.definition();
        if let Some(kept) = &self.kept
            && !is_kept
            && !is_hidden
            && !is_wait
            && !(is_lead && by < 0)
        {
            kept.change(level, labels, by);
        }
    }

    fn set(&self, gauge: &'static Definition, labels: &[&'static str], value: u64) {
        if let Some(kept) = &self.kept {
            kept.set(gauge, labels, value);
        }
    }
}

const OK: &str = "ok";
const FAILED: &str = "failed";
const SENT: &str = "sent";
const RECEIVED: &str = "received";

fn outcome(ok: bool) -> &'static str {
    if ok { OK } else { FAILED }
}

/// The network of a task as the machine gives it: the harness counts each packet
/// here, below everything that the harness itself changes. While it lives, the
/// task runs.
pub struct Counted<N> {
    inner: N,
    role: Role,
    /// A node or a matchmaker that only answers that its store is lost is no task.
    is_task: bool,
    numbers: Arc<Numbers>,
}

impl<N> Counted<N> {
    pub(crate) fn new(inner: N, role: Role, is_task: bool, numbers: Arc<Numbers>) -> Self {
        let counted = Self {
            inner,
            role,
            is_task,
            numbers,
        };
        counted.runs(1);
        counted
    }

    fn runs(&self, by: i128) {
        if self.is_task {
            let mut truth = self.numbers.truth();
            *truth.tasks.entry(vec![self.role.name()]).or_default() += by;
        }
    }
}

impl<N> Drop for Counted<N> {
    fn drop(&mut self) {
        self.runs(-1);
    }
}

impl<N: Network> Network for Counted<N> {
    async fn send(&self, to: &Address, packet: Packet) -> io::Result<()> {
        let sent = self.inner.send(to, packet).await;
        self.numbers.moved(self.role, SENT, sent.is_ok());
        sent
    }

    async fn receive(&self) -> io::Result<Packet> {
        let received = self.inner.receive().await;
        self.numbers.moved(self.role, RECEIVED, received.is_ok());
        received
    }

    fn host(&self, address: &Address) -> String {
        self.inner.host(address)
    }

    fn moving(&self, address: &Address) -> Option<paros_consensus::links::Moving> {
        self.inner.moving(address)
    }

    fn is_dead(&self, address: &Address) -> bool {
        self.inner.is_dead(address)
    }
}
