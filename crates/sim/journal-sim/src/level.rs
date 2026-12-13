//! The fault levels: the faults go up one level at a time.
//!
//! Pierre's order (2026-12-11): start with almost no fault, and raise the
//! level each time the journal is green at the level below, until every
//! fault family is on for the whole run. Each level holds every fault of the
//! levels below it. A level never goes back down, and no judge is made less
//! strict to pass a level. The `buggify!` points of the system under test
//! (the repeated and held-back packets of paros-journal-moonpool) fire at
//! every level, [`Level::Calm`] included: moonpool-sim turns `buggify!` on
//! for each iteration, and the table names only the fault families of the
//! simulation.
//!
//! | Level | Faults that are on | Green means |
//! |---|---|---|
//! | [`Level::Calm`] | no fault family (the `buggify!` points above still fire) | the four calls work |
//! | [`Level::Reboot`] | a clean reboot or a crash of a process | a process loads again from its disk, and the client sends again |
//! | [`Level::Messages`] | slow, lost, cut and delayed connections, flipped bits, the retry of a call | no acknowledged write is lost, and the order holds |
//! | [`Level::Cuts`] | cuts of the network, clocks that drift | the same, and the journal serves again when the cut ends |
//! | [`Level::LongDown`] | a process down for a long time, then back with its data | the journal serves while a minority is down, and a process that returns catches up |
//! | [`Level::Wipe`] | the disk of a process is wiped; the system decides which processes may lose their disk | the journal heals with nobody watching, and a wiped node never comes back under its id |
//! | [`Level::TornWrite`] | a torn write at a crash, failed syncs, short transfers, writeback errors and writes that fail with `EIO`, a slow disk | a torn batch keeps all or nothing, and a task whose disk fails crashes its process, which restarts and heals |
//! | [`Level::Rot`] | a rotted, misdirected or phantom write, a read that fails with `EIO` | a rotted record is seen at boot: a faulty entry is healed from the promise quorum, and a store that refuses on damage loses its task, which never runs again under its id (as a wipe), and the journal heals around it |
//! | [`Level::Top`] | every family above, a subset drawn for each seed, plus a busy CPU, a machine that is alive but slow and moonpool's buggify knobs (`Chaos::BuggifyKnobs`, new at this level) | stage 1 is done |
//!
//! **Near the limit**: the faults are as bad as they can be without
//! leaving the journal unable to heal or to go on. No level keeps a fault
//! budget below that edge. The edge is computed from the live state of each
//! seed, never from a fixed count:
//!
//! - a kill, a hold-down and a cut are judged by the shard gate of moonpool
//!   on what the journal declares (`shard!`): a fault that would leave a
//!   configuration in force with fewer live processes than its majority
//!   becomes a clean restart, or is not made. The gate counts a live
//!   process as up even when its node does not run (a wiped node), so a
//!   kill can still stop the journal until the killed process restarts;
//!   it never loses data, and the journal goes on after the restart. So
//!   `max_dead` is the count of processes of the system
//!   ([`System::victims`]): the gate alone bounds it;
//! - the attrition pushes a shard to its minimum on half of its rounds
//!   ([`EDGE`]: every replica outside one minimal set that keeps `progress`
//!   goes down at once). On each declaring site that starts a move, which
//!   moonpool turns on with probability one half per seed, it strikes the
//!   replicas of the moving shard [`AIM`] times as often while the move is
//!   in flight;
//! - a wipe is judged by the system's kill policy (`moonpool_sim::KillPolicy`)
//!   on the live state, and then by the gate: any other wipe runs as a
//!   crash. No wipe budget counts wipes.
//!
//! No process is lost for good at any level (Pierre, 2026-12-11): a process
//! always restarts. Below [`Level::Wipe`] it restarts with its data. From
//! [`Level::Wipe`] on (step 5 of the plan: wipe the storage of a Paxos
//! node, never of a matchmaker), a process may restart with an empty disk:
//! a regime of its own draws only wipes, as many processes at a time as the
//! crashes. So a seed at this level always has reboots, whatever its swarm
//! draws. Each surface runs in swarm mode: each seed turns on a subset of
//! the families that its level allows, so a seed with only one family
//! happens as often as a seed with all of them (swarm testing).

use std::ops::Range;

use moonpool_sim::{
    Aim, Attrition, AttritionScope, AttritionVictims, Chaos, ChaosMode, GrayFailure, NetworkFault,
    NetworkFaultMask, ShardFaults, SimulationBuilder, StorageFault, StorageFaultMask,
};

use crate::system::System;

/// The share of the attrition rounds that push a shard to its edge: every
/// live replica outside one minimal set that keeps `progress` goes down at
/// once (`moonpool_sim::ShardFaults::edge`). Half: the other half keeps the
/// single kills, which reach the states between the edge and no fault.
pub const EDGE: f64 = 0.5;

/// How much more often the attrition strikes the replicas of a shard while
/// it moves (`moonpool_sim::Aim::moves`): a move is where the journal holds
/// on two configurations at once, so it is closest to its edge there. The
/// shard gate still bounds each strike, so a high factor stays inside what
/// the journal heals: a move lasts a few hundred milliseconds, and a factor
/// of 8 struck a moving shard in 7 of 200 reboot seeds, 64 in 18 of 200.
pub const AIM: f64 = 64.0;

/// One fault level.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Level {
    /// No fault family of the simulation. The `buggify!` points of the
    /// system under test still fire.
    #[default]
    Calm,
    /// A clean reboot or a crash of a process. A crash loses the writes
    /// that no sync covered, and nothing else.
    Reboot,
    /// The faults of messages: slow, cut and delayed connections, failed
    /// connects, flipped bits, and the retry of a call by the workload.
    Messages,
    /// Cuts of the network, and clocks that drift.
    Cuts,
    /// A process that stays down for a long time, then restarts with its
    /// data.
    LongDown,
    /// The disk of a process is wiped, when the system survives it.
    Wipe,
    /// A torn write at a crash, failed disk calls and a slow disk.
    TornWrite,
    /// A rotted, misdirected or phantom write, and a read that fails with
    /// `EIO` (a latent sector error, [`Level::storage`]).
    Rot,
    /// Every family above, drawn for each seed, and the rest of moonpool's
    /// chaos: a busy CPU, a machine that is alive but slow, and moonpool's
    /// buggify knobs (`Chaos::BuggifyKnobs`, on only at this level).
    Top,
}

impl Level {
    /// Every level, from the lowest.
    pub const ALL: [Self; 9] = [
        Self::Calm,
        Self::Reboot,
        Self::Messages,
        Self::Cuts,
        Self::LongDown,
        Self::Wipe,
        Self::TornWrite,
        Self::Rot,
        Self::Top,
    ];

    /// Does the workload send a call again after an unknown answer?
    #[must_use]
    pub fn retries(self) -> bool {
        self >= Self::Messages
    }

    /// The network faults this level allows.
    #[must_use]
    pub fn network(self) -> NetworkFaultMask {
        let mut mask = NetworkFaultMask::none();
        if self >= Self::Messages {
            for fault in [
                NetworkFault::Clog,
                NetworkFault::BitFlip,
                NetworkFault::RandomClose,
                NetworkFault::ConnectFailure,
                NetworkFault::BuggifiedDelay,
                NetworkFault::PairLatency,
                NetworkFault::BlackHole,
            ] {
                mask = mask.with(fault);
            }
        }
        if self >= Self::Cuts {
            mask = mask
                .with(NetworkFault::Partition)
                .with(NetworkFault::ClockDrift);
        }
        mask
    }

    /// The storage faults this level allows, for a system that survives a
    /// rotted record or not. A failed disk never answers again: it is a
    /// lost process, and no level loses one.
    ///
    /// A read that fails with `EIO` is in the family of rot: it is a latent
    /// sector error (the drive and the kernel retried first), so the sector
    /// stays unreadable until a write lands on it, across restarts. It
    /// destroys durable bytes, as a rotted record does, and the store counts
    /// the block as damaged. moonpool's honest disk leaves it out for the
    /// same reason. A write that fails with `EIO` destroys nothing that a
    /// sync covered: it is a failed disk call of the torn-write level, with
    /// a failed sync, a short transfer and a writeback error.
    #[must_use]
    pub fn storage(self, survives_rot: bool) -> StorageFaultMask {
        let mut mask = StorageFaultMask::none();
        if self >= Self::TornWrite {
            for fault in [
                StorageFault::CrashDamage,
                StorageFault::DirEntryLoss,
                StorageFault::DroppedMutationDiscard,
                StorageFault::SyncFailure,
                StorageFault::ShortTransfer,
                StorageFault::WritebackError,
                StorageFault::WriteEio,
                StorageFault::Degradation,
            ] {
                mask = mask.with(fault);
            }
        }
        if self >= Self::Rot && survives_rot {
            for fault in [
                StorageFault::Corruption,
                StorageFault::ReadEio,
                StorageFault::Misdirect,
                StorageFault::PhantomWrite,
            ] {
                mask = mask.with(fault);
            }
        }
        mask
    }

    /// How long a stopped process stays down, in milliseconds.
    fn recovery(self) -> Range<usize> {
        if self >= Self::LongDown {
            500..20_000
        } else {
            100..2_000
        }
    }

    /// Turns on the faults of this level for `system` in `builder`.
    #[must_use]
    pub fn apply(self, system: &dyn System, builder: SimulationBuilder) -> SimulationBuilder {
        let (victims, max_dead) = system.victims();
        self.apply_to(victims, max_dead, system.survives_rot(), builder)
    }

    /// The shard fault shapes of this level: from [`Level::Reboot`] on, the
    /// attrition pushes the shards to their edge ([`EDGE`]) and aims at
    /// moves ([`AIM`]). The gate is on at every level.
    #[must_use]
    pub fn shard_faults(self) -> ShardFaults {
        if self >= Self::Reboot {
            ShardFaults::default().edge(EDGE).aim(Aim::moves(AIM))
        } else {
            ShardFaults::default()
        }
    }

    /// Turns on the faults of this level in `builder`: the levels with
    /// reboots stop `victims`, at most `max_dead` at one time (and the
    /// shard gate bounds each stop by what the system declared). A system
    /// that does not survive a rotted record never gets one.
    #[must_use]
    pub fn apply_to(
        self,
        victims: AttritionVictims,
        max_dead: usize,
        survives_rot: bool,
        builder: SimulationBuilder,
    ) -> SimulationBuilder {
        let mut chaos = Vec::new();
        if self >= Self::Reboot {
            chaos.push(Chaos::Attrition {
                config: Attrition {
                    max_dead,
                    prob_graceful: 0.4,
                    prob_crash: 0.6,
                    prob_wipe: 0.0,
                    recovery_delay_ms: Some(self.recovery()),
                    grace_period_ms: None,
                    scope: AttritionScope::PerProcess,
                    victims: victims.clone(),
                    wipe_budget: None,
                },
                mode: ChaosMode::Swarm,
            });
        }
        if self >= Self::Wipe {
            chaos.push(Chaos::Attrition {
                config: Attrition {
                    max_dead,
                    prob_graceful: 0.0,
                    prob_crash: 0.0,
                    prob_wipe: 1.0,
                    recovery_delay_ms: Some(self.recovery()),
                    grace_period_ms: None,
                    scope: AttritionScope::PerProcess,
                    victims,
                    // The kill policy of the system and the shard gate judge
                    // each wipe on the live state: no budget counts them.
                    wipe_budget: None,
                },
                mode: ChaosMode::Random,
            });
        }
        if self >= Self::Messages {
            chaos.push(Chaos::Network(ChaosMode::Swarm));
        }
        if self >= Self::Cuts {
            chaos.push(Chaos::Clocks(ChaosMode::Swarm));
        }
        if self >= Self::TornWrite {
            chaos.push(Chaos::Storage(ChaosMode::Swarm));
        }
        if self >= Self::Top {
            chaos.push(Chaos::Cpu(ChaosMode::Swarm));
            chaos.push(Chaos::GrayFailure {
                config: GrayFailure::new(1),
                mode: ChaosMode::Swarm,
            });
            chaos.push(Chaos::BuggifyKnobs);
        }
        builder
            .shard_faults(self.shard_faults())
            .network_fault_mask(self.network())
            .storage_fault_mask(self.storage(survives_rot))
            .enable_chaos(chaos)
    }
}
