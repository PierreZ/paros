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
//! | [`Level::TornWrite`] | a torn write at a crash, disk errors, a slow disk | a torn batch keeps all or nothing |
//! | [`Level::Rot`] | a rotted, misdirected or phantom write | a rotted record is seen at boot |
//! | [`Level::Top`] | every family above, a subset drawn for each seed, plus a busy CPU, a machine that is alive but slow and moonpool's buggify knobs (`Chaos::BuggifyKnobs`, new at this level) | stage 1 is done |
//!
//! No process is lost for good at any level (Pierre, 2026-12-11): a process
//! always restarts. Below [`Level::Wipe`] it restarts with its data. From
//! [`Level::Wipe`] on (step 5 of the plan: wipe the storage of a Paxos
//! node, never of a matchmaker), a process may restart with an empty disk:
//! a regime of its own draws only wipes, at most one process at a time, and
//! at most one wiped process that is not healed in each run (a
//! [`WipeBudget`] that heals only on a signal, which no system gives yet).
//! The system says which wipes it survives with a kill policy
//! (`moonpool_sim::KillPolicy`): any other wipe runs as a crash. So a seed
//! at this level always has reboots, whatever its swarm draws. Each surface runs
//! in swarm mode: each seed turns on a subset of the families that its
//! level allows, so a seed with only one family happens as often as a seed
//! with all of them (swarm testing).

use std::ops::Range;

use moonpool_sim::{
    Attrition, AttritionScope, AttritionVictims, Chaos, ChaosMode, GrayFailure, NetworkFault,
    NetworkFaultMask, SimulationBuilder, StorageFault, StorageFaultMask, WipeBudget, WipeHeal,
};

use crate::system::System;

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
    /// A torn write at a crash, disk errors and a slow disk.
    TornWrite,
    /// A rotted, misdirected or phantom write.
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
    #[must_use]
    pub fn storage(self, survives_rot: bool) -> StorageFaultMask {
        let mut mask = StorageFaultMask::none();
        if self >= Self::TornWrite {
            for fault in [
                StorageFault::CrashDamage,
                StorageFault::DirEntryLoss,
                StorageFault::DroppedMutationDiscard,
                StorageFault::Eio,
                StorageFault::SyncFailure,
                StorageFault::ShortTransfer,
                StorageFault::WritebackError,
                StorageFault::Degradation,
            ] {
                mask = mask.with(fault);
            }
        }
        if self >= Self::Rot && survives_rot {
            for fault in [
                StorageFault::Corruption,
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

    /// Turns on the faults of this level in `builder`: the levels with
    /// reboots stop `victims`, at most `max_dead` at one time. A system that
    /// does not survive a rotted record never gets one.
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
                    max_dead: 1,
                    prob_graceful: 0.0,
                    prob_crash: 0.0,
                    prob_wipe: 1.0,
                    recovery_delay_ms: Some(self.recovery()),
                    grace_period_ms: None,
                    scope: AttritionScope::PerProcess,
                    victims,
                    wipe_budget: Some(WipeBudget {
                        max_unhealed: 1,
                        heal: WipeHeal::Signal,
                    }),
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
            .network_fault_mask(self.network())
            .storage_fault_mask(self.storage(survives_rot))
            .enable_chaos(chaos)
    }
}
