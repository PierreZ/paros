//! A leader stays while slow disks write large records.
//!
//! Each disk writes 1 MB in a second, the slowest disk that moonpool draws. A durable
//! write costs its bytes twice, for the write and for its sync, so a vote for a record
//! of 2.5 MB takes 5 s. That is longer than an election timeout, and longer
//! than the time in which a node with a disk that hangs goes silent
//! (`Tunables::repeated_beats`). The store moves its data in pieces and counts them
//! (`paros_journal::ports::LearnedStorage::progress`), so the leader beats for the
//! whole write, and waits for the vote of a follower whose disk works.
//!
//! No disk and no connection fails. As in [`crate::link`], a fault site can lose
//! messages in some seeds, and the same judge stands at the network of each node: once
//! the journal took a record, no node asks for a new round before a message was lost.
//! The program is a judge too: enough records are through at the end.
//!
//! The controls lose no message, and each one takes one rule away: a node does not hear
//! that its own disk moves, a leader does not hear that the disk of a follower moves, or
//! the first beat of a leader waits for its first large write.

use std::io;
use std::sync::Mutex;
use std::time::Duration;

use moonpool_sim::{
    Chaos, ChaosMode, DEFAULT_BUGGIFY_ACTIVATION, SimContext, SimulationBuilder, SimulationReport,
    StorageConfiguration, TimeProvider,
};
use paros_consensus::{Ballot, Message, Slot};
use paros_journal::config::Tunables;
use paros_journal::ports::{DiskProgress, LearnedStorage, Records, Scrub, Storage};
use paros_journal::wire::Packet;

use crate::{Case, Judges, Machine, Program, TAKEN, assert_red};

/// The bytes that a disk moves in one second.
const SLOW_DISK: u64 = 1_000_000;

/// The bytes that the disk of a fast leader moves in one second.
const FAST_DISK: u64 = 50_000_000;

/// The bytes of one step of the slow disk of a follower.
const PIECE: u64 = 256 << 10;

/// The bytes of each record.
const RECORD: usize = 2_500_000;

/// The key of the count of the large writes that the disk of the machine at `ip` ended.
fn long_writes(ip: &str) -> String {
    format!("large writes of {ip}")
}

/// The key of the address of the last node that sent a beat as a leader.
const LEADER: &str = "leader";

/// A store whose node hears that its disk moves, or not ([`Judges::DeafDisks`]).
///
/// With [`Case::fast_leader`] it also is the slow disk of a follower: a call ends as late
/// as on a slow disk, and the count follows it.
pub(super) struct Heard<S> {
    store: S,
    case: Case,
    ctx: SimContext,
}

impl<S> Heard<S> {
    pub(super) fn new(store: S, case: Case, ctx: &SimContext) -> Self {
        Self {
            store,
            case,
            ctx: ctx.clone(),
        }
    }
}

impl<S: LearnedStorage> Storage for Heard<S> {
    type Image = S::Image;
    type Write = S::Write;

    async fn load(&mut self) -> io::Result<Self::Image> {
        self.store.load().await
    }

    async fn persist(&mut self, writes: &[Self::Write]) -> io::Result<()> {
        let progress = self.store.progress();
        let before = progress.bytes();
        self.store.persist(writes).await?;
        if progress.bytes() - before >= RECORD as u64 {
            let key = long_writes(self.ctx.my_ip());
            let ended = self.ctx.state().get::<u64>(&key).unwrap_or(0);
            self.ctx.state().publish(&key, ended + 1);
        }
        let leader = self.ctx.state().get::<String>(LEADER);
        if self.case.fast_leader && leader.is_some_and(|ip| ip != self.ctx.my_ip()) {
            // For the write and for its sync.
            let piece = Duration::from_secs(2 * PIECE) / u32::try_from(SLOW_DISK).expect("fits");
            for _ in 0..(progress.bytes() - before) / PIECE {
                let slept = self.ctx.time().sleep(piece).await;
                slept.map_err(io::Error::other)?;
                progress.moved(PIECE);
            }
        }
        Ok(())
    }

    async fn scrub(&mut self, soon: bool) -> io::Result<Scrub> {
        self.store.scrub(soon).await
    }
}

impl<S: LearnedStorage> LearnedStorage for Heard<S> {
    fn progress(&self) -> DiskProgress {
        let taken = self.ctx.state().get::<u64>(TAKEN).is_some();
        if self.case.judges == Judges::DeafDisks && taken {
            return DiskProgress::default();
        }
        self.store.progress()
    }

    fn keep_recent(&mut self, bytes: u64) {
        self.store.keep_recent(bytes);
    }

    async fn recall(&mut self, slots: &[Slot], max_bytes: u64) -> io::Result<Records> {
        self.store.recall(slots, max_bytes).await
    }
}

/// What the nodes of a control say wrong.
pub(super) struct Broken {
    case: Case,
    ctx: SimContext,
    /// The ballot that this node leads, and the large writes that its disk ended before
    /// its first beat there.
    won: Mutex<(Ballot, u64)>,
}

impl Broken {
    pub(super) fn new(case: Case, ctx: &SimContext) -> Self {
        Self {
            case,
            ctx: ctx.clone(),
            won: Mutex::default(),
        }
    }

    /// The packet that leaves in the place of `packet`.
    pub(super) fn sends(&self, mut packet: Packet) -> Option<Packet> {
        let Packet::Peer { message, .. } = &mut packet else {
            return Some(packet);
        };
        if matches!(message, Message::Heartbeat { .. }) {
            self.ctx
                .state()
                .publish(LEADER, self.ctx.my_ip().to_owned());
        }
        match (self.case.judges, message) {
            (Judges::SilentDisks, Message::HeartbeatAck { disk, .. })
                if self.ctx.state().get::<u64>(TAKEN).is_some() =>
            {
                *disk = None;
            }
            (Judges::LateBeats, Message::Heartbeat { ballot, .. }) => {
                let key = long_writes(self.ctx.my_ip());
                let ended = self.ctx.state().get::<u64>(&key).unwrap_or(0);
                let mut won = self.won.lock().expect("one thread");
                if won.0 != *ballot {
                    *won = (*ballot, ended);
                }
                if won.1 == ended {
                    return None;
                }
            }
            _ => {}
        }
        Some(packet)
    }
}

/// Runs the journal on slow disks that never fail. The one of the leader can be a faster
/// one: it then waits for the votes of its followers, not for its own disk.
fn run(judges: Judges, fast_leader: bool, seeds: usize) -> SimulationReport {
    let case = Case {
        repeated: Tunables::DEFAULT.repeated_beats,
        judges,
        fast_leader,
        record: RECORD,
        written: 2,
    };
    let bandwidth = if fast_leader { FAST_DISK } else { SLOW_DISK };
    let fault_sites = match judges {
        // A lost message would excuse the new round.
        Judges::LargeWrites => DEFAULT_BUGGIFY_ACTIVATION,
        _ => 0.0,
    };
    SimulationBuilder::new()
        .buggify_activation(fault_sites)
        .processes(3, move || Box::new(Machine(case)))
        .workload(Program(case))
        .enable_chaos([Chaos::Storage(ChaosMode::Random)])
        .tune_storage_chaos(move |disk| {
            // The disk is slow, and nothing else.
            *disk = StorageConfiguration {
                bandwidth,
                ..StorageConfiguration::default()
            };
        })
        .set_iterations(seeds)
        .run()
        .expect("the simulation is configured")
}

#[test]
fn a_leader_stays_while_slow_disks_write_large_records() {
    for fast_leader in [false, true] {
        let report = run(Judges::LargeWrites, fast_leader, 2);
        let red = &report.failure_causes;
        assert!(report.seeds_failing.is_empty(), "{fast_leader}: {red:?}");
    }
}

/// The control: nodes that take a slow disk for one that hangs.
#[test]
fn nodes_that_do_not_hear_that_their_disk_moves_change_the_leader() {
    assert_red(
        &run(Judges::DeafDisks, false, 2),
        2,
        "records, with no message lost",
    );
}

/// The control: a leader that takes the late vote of a slow disk for a lost one.
#[test]
fn a_leader_that_does_not_hear_the_disk_of_a_follower_opens_a_new_round() {
    assert_red(
        &run(Judges::SilentDisks, true, 2),
        2,
        "records, with no message lost",
    );
}

/// The control: a leader whose beat waits for its first large write. Its followers elect
/// another one during that write, again and again. Their patience grows at each election,
/// so a few seeds end with a leader: one red seed is enough.
#[test]
fn a_leader_that_writes_before_its_beat_does_not_stay() {
    let report = run(Judges::LateBeats, false, 5);
    let causes = &report.failure_causes;
    let mut found = causes.values();
    let red = found.any(|cause| cause.contains("only 0 records"));
    assert!(red, "{causes:?}");
}
