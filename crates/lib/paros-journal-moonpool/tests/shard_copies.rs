//! What the fault engine of moonpool-sim takes from the stores of a replica
//! tier: the damage of one record must leave a copy of every slot.
//!
//! Three replicas keep all but one store. Two of them hold the same slots,
//! one in its sealed state (`FOLDED`) and one in its learned log
//! (`LEARNED`). The third holds none of them (`LATE`). Whichever of the two
//! copies the engine takes first, it must keep the other.
//!
//! A replica that lost its sealed state learns an older one and the slots from
//! there on. Each state that it writes on the way holds the slots below its
//! own floor.

use std::ops::Range;
use std::time::Duration;

use async_trait::async_trait;
use moonpool_buggify::shard;
use moonpool_buggify::shard::Keep;
use moonpool_sim::{
    FaultContext, FaultInjector, Process, SimContext, SimulationBuilder, SimulationError,
    SimulationResult, StateHandle, TimeProvider, Workload,
};
use paros_consensus::journal::state::JournalState;
use paros_consensus::journal::{Command, Entry, JournalId, LeaderUuid, Op, Request, Seq};
use paros_consensus::{Ballot, Config, NodeId, Slot, Value, WriteOp};
use paros_journal::ports::{Scrubbed, Storage};
use paros_journal::shard::replicas;
use paros_journal_moonpool::storage::{
    JournalConfig as StoreConfig, NodeRecord, StoreKind, journal_id,
};
use paros_journal_moonpool::{NodeStore, SharedDisk};

const DIR: &str = "replica";
const JOURNAL: JournalId = JournalId(1);

const FOLDED: usize = 0;
const LEARNED: usize = 1;
const LATE: usize = 2;

/// The slots that two replicas hold: each below the floor of `FOLDED`.
const SLOTS: u64 = 4;

/// The seeds of each run.
const SEEDS: usize = 5;

/// A damage that the injector asks for: the replica and the record.
type Strike = (usize, NodeRecord);

const SEALED: Strike = (FOLDED, NodeRecord::Sealed);
const SLOT: Strike = (LEARNED, NodeRecord::Learned(Slot(1)));
/// A slot at the floor of `FOLDED`, which every replica has as a record.
const ABOVE: Strike = (LEARNED, NodeRecord::Learned(Slot(SLOTS)));

/// The floor of the older state that `FOLDED` learns after a damage.
const OLDER: u64 = 2;

/// The states that `FOLDED` writes after a damage: the older one, and the
/// same as its base once it holds the slots up to the lost floor.
const HEALED: [(&str, NodeRecord); 2] = [
    ("interim", NodeRecord::Interim),
    ("rebased", NodeRecord::Sealed),
];

fn sealed_at(floor: u64) -> WriteOp {
    WriteOp::TrimmedTo {
        point: Slot(floor),
        state: JournalState::default(),
    }
}

fn learn(slot: u64) -> WriteOp {
    WriteOp::Learned {
        slot: Slot(slot),
        ballot: Ballot {
            round: 1,
            node: NodeId(1),
            step: 0,
        },
        command: Command::single(Request::anonymous(Op::Write(Entry {
            leader: LeaderUuid(7),
            seq: Seq(slot),
            records: vec![Value::from(b"record".to_vec())],
        }))),
    }
}

async fn wait_for(
    state: &StateHandle,
    time: &impl TimeProvider,
    key: &str,
) -> SimulationResult<()> {
    while state.get::<bool>(key).is_none() {
        time.sleep(Duration::from_millis(5))
            .await
            .map_err(|error| SimulationError::InvalidState(format!("sleep: {error}")))?;
    }
    Ok(())
}

/// A machine that writes its store and stays up.
struct Replica {
    /// `FOLDED` learns again what a strike took.
    heals: bool,
}

#[async_trait]
impl Process for Replica {
    fn name(&self) -> &'static str {
        "replica"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        let me = ctx.my_ip().to_string();
        // A process sees its peers only: add itself, in the injector's order.
        let mut ips = ctx.topology().all_process_ips().clone();
        ips.push(me.clone());
        ips.sort();
        ips.dedup();
        let rank = ips.iter().position(|ip| *ip == me).expect("a rank");
        shard!(replicas(JOURNAL), keep = Keep::AllBut(1), members = ips);
        let id = journal_id(JOURNAL, StoreKind::Replica, 0);
        let store = StoreConfig::small();
        let disk = ctx.storage().clone();
        let config = Config::new(NodeId(1), JOURNAL);
        NodeStore::format(disk.clone(), DIR, id, store.clone(), config).await?;
        let mut store = NodeStore::new(disk, DIR, id, store, &SharedDisk::default());
        store.load().await?;
        // Every store holds the slot above the others.
        let first = if rank == LATE { SLOTS } else { 0 };
        let learned: Vec<WriteOp> = (first..=SLOTS).map(learn).collect();
        store.persist(&learned).await?;
        if rank == FOLDED {
            store.persist(&[sealed_at(SLOTS)]).await?;
        }
        ctx.state().publish(&format!("written:{me}"), true);
        if self.heals && rank == FOLDED {
            wait_for(ctx.state(), ctx.time(), "struck").await?;
            store.load().await?;
            store.persist(&[sealed_at(OLDER)]).await?;
            ctx.state().publish("interim", true);
            wait_for(ctx.state(), ctx.time(), "seen:interim").await?;
            let missed: Vec<WriteOp> = (OLDER..SLOTS).map(learn).collect();
            store.persist(&missed).await?;
            while store.scrub(true).await?.found != Scrubbed::Pass {}
            ctx.state().publish("rebased", true);
        }
        ctx.shutdown().cancelled().await;
        Ok(())
    }
}

/// Asks the engine for `strikes` in order, and publishes which it allowed.
struct Striker {
    strikes: Vec<Strike>,
    /// Publish also which records each state of [`HEALED`] holds.
    heals: bool,
}

#[async_trait]
impl FaultInjector for Striker {
    fn name(&self) -> &'static str {
        "striker"
    }

    async fn inject(&mut self, ctx: &FaultContext) -> SimulationResult<()> {
        let ips = ctx.process_ips();
        for ip in &ips {
            wait_for(ctx.state(), ctx.time(), &format!("written:{ip}")).await?;
        }
        let mut allowed = Vec::new();
        for (machine, record) in &self.strikes {
            let ip = &ips[*machine];
            let copies = ctx.record_copies(ip)?;
            let copy = copies.iter().find(|copy| copy.id == record.id());
            let (path, bytes) = copy
                .expect("the record")
                .locations
                .last()
                .expect("its entry");
            ctx.corrupt_bytes(ip, path, bytes.clone())?;
            let damaged = ctx.record_damage(ip)?.damaged;
            allowed.push(damaged.contains(&(replicas(JOURNAL), record.id())));
        }
        ctx.state().publish("allowed", allowed);
        ctx.state().publish("struck", true);
        if self.heals {
            for (step, record) in HEALED {
                wait_for(ctx.state(), ctx.time(), step).await?;
                let mut copies = ctx.record_copies(&ips[FOLDED])?.into_iter();
                let copy = copies.find(|copy| copy.id == record.id());
                let held = copy.and_then(|copy| copy.stands);
                ctx.state().publish(&format!("held:{step}"), held);
                ctx.state().publish(&format!("seen:{step}"), true);
            }
        }
        Ok(())
    }
}

/// Judges which strikes the engine allowed.
struct Judge {
    expected: Vec<bool>,
    heals: bool,
}

#[async_trait]
impl Workload for Judge {
    fn name(&self) -> &'static str {
        "judge"
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        wait_for(ctx.state(), ctx.time(), "struck").await?;
        let allowed: Option<Vec<bool>> = ctx.state().get("allowed");
        if allowed.as_ref() != Some(&self.expected) {
            return Err(SimulationError::InvalidState(format!(
                "allowed {allowed:?}, expected {:?}",
                self.expected
            )));
        }
        if self.heals {
            let below = NodeRecord::Learned(Slot(0)).id()..NodeRecord::Learned(Slot(OLDER)).id();
            for (step, _) in HEALED {
                wait_for(ctx.state(), ctx.time(), &format!("seen:{step}")).await?;
                let held: Option<Option<Range<u64>>> = ctx.state().get(&format!("held:{step}"));
                if held != Some(Some(below.clone())) {
                    return Err(SimulationError::InvalidState(format!(
                        "{step}: the state holds {held:?}, expected {below:?}"
                    )));
                }
            }
        }
        Ok(())
    }
}

fn check(strikes: &[Strike], expected: &[bool]) {
    run(strikes, expected, false);
}

fn run(strikes: &[Strike], expected: &[bool], heals: bool) {
    let (strikes, expected) = (strikes.to_vec(), expected.to_vec());
    let report = SimulationBuilder::new()
        .processes(3, move || Box::new(Replica { heals }))
        .workload_factory(move || {
            Box::new(Judge {
                expected: expected.clone(),
                heals,
            })
        })
        .fault_factory(move || {
            Box::new(Striker {
                strikes: strikes.clone(),
                heals,
            })
        })
        .chaos_duration(Duration::from_secs(5))
        .set_iterations(SEEDS)
        .run()
        .expect("a valid simulation");
    assert_eq!(report.failed_runs, 0, "{:?}", report.failure_causes);
}

#[test]
fn one_copy_of_a_slot_may_go() {
    check(&[SEALED], &[true]);
    check(&[SLOT], &[true]);
}

#[test]
fn the_learned_record_stays_when_the_sealed_state_is_gone() {
    check(&[SEALED, SLOT], &[true, false]);
}

#[test]
fn the_sealed_state_stays_when_a_learned_record_is_gone() {
    check(&[SLOT, SEALED], &[true, false]);
}

/// The sealed state is no copy of a slot at or above its floor, so its damage
/// protects none of them: a stricter engine would take fewer copies than the
/// replicas can lose.
#[test]
fn a_slot_above_the_floor_may_go_when_the_sealed_state_is_gone() {
    check(&[SEALED, ABOVE], &[true, true]);
    check(&[ABOVE, SEALED], &[true, true]);
}

#[test]
fn each_state_of_a_repair_holds_the_slots_below_its_floor() {
    run(&[SEALED], &[true], true);
}
