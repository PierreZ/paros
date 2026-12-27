//! The fault levels: the faults go up one level at a time.
//!
//! Pierre's order (2026-12-11): start with almost no fault, and raise the
//! level each time the journal is green at the level below, until every
//! fault family is on for the whole run. Each level holds every fault of the
//! levels below it. A level never goes back down, and no judge is made less
//! strict to pass a level. The `buggify!` points of the system under test
//! fire at every level, [`Level::Calm`] included: moonpool-sim turns
//! `buggify!` on for each iteration, and the table names only the fault
//! families of the simulation.
//!
//! | Level | Faults that are on | Green means |
//! |---|---|---|
//! | [`Level::Calm`] | no fault family (the `buggify!` points above still fire) | the four calls work |
//! | [`Level::Reboot`] | a clean reboot or a crash of a process | a process loads again from its disk, and the client sends again |
//! | [`Level::Messages`] | slow, lost, cut and delayed connections, flipped bits, the retry of a call | no acknowledged write is lost, and the order holds |
//! | [`Level::Cuts`] | cuts of the network, clocks that drift | the same, and the journal serves again when the cut ends |
//! | [`Level::LongDown`] | a process down for a long time, then back with its data; a process that freezes (up to two at once, some for longer than a call timeout) and wakes up with a stale view; every group losing power at one instant (`Chaos::Outage`, on half of the seeds) | the journal serves while a minority is down, a process that returns catches up, and the journal comes back from its disks alone after a power loss |
//! | [`Level::Wipe`] | the disk of a process is wiped; the system decides which processes may lose their disk | the journal heals with nobody watching, and a wiped node never comes back under its id |
//! | [`Level::TornWrite`] | a torn write at a crash, failed syncs, short transfers, writeback errors and writes that fail with `EIO`, a slow disk | a torn batch keeps all or nothing, and a task whose disk fails crashes its process, which restarts and heals |
//! | [`Level::Rot`] | a rotted, misdirected or phantom write, a read that fails with `EIO` | a rotted record is seen at boot: a faulty entry is healed from the promise quorum, and a store that refuses on damage loses its task, which never runs again under its id (as a wipe), and the journal heals around it |
//! | [`Level::Top`] | every family above, a subset drawn for each seed, plus a busy CPU, a machine that is alive but slow and moonpool's buggify knobs (`Chaos::BuggifyKnobs`, new at this level) | stage 1 is done |
//!
//! **Near the limit**: the faults are as bad as they can be without
//! leaving the journal unable to heal or to go on. No level keeps a fault
//! budget below that edge. moonpool's fault engine decides every reboot,
//! wipe and storage fault with one rule: after the fault, each shard that
//! the journal declares (`shard!`, `paros_journal::shard`) still keeps a
//! majority of clean copies, of the whole copy and of each slot (the node
//! store declares its slots with `record!`). It chooses its faults from
//! what the rule allows, and on a share of the seeds that it draws it
//! pushes a shard to its edge or takes a whole quorum down for a while.
//! The network is not judged: its faults stay random. Every group of
//! processes takes the kinds of fault that the level gives
//! ([`Level::kinds`]).
//!
//! No process is lost for good at any level (Pierre, 2026-12-11): a process
//! always restarts. Below [`Level::Wipe`] it restarts with its data. From
//! [`Level::Wipe`] on (step 5 of the plan, and #1770 (matchmaker faults in
//! journal-sim) for the matchmakers), a process may restart with an empty disk:
//! a regime of its own draws only wipes, as many processes at a time as the
//! crashes. So a seed at this level always has reboots, whatever its swarm
//! draws. Each surface runs in swarm mode: each seed turns on a subset of
//! the families that its level allows, so a seed with only one family
//! happens as often as a seed with all of them (swarm testing).
//!
//! Only a task that holds no data is lost for good. From [`Level::Reboot`] on,
//! a part of the seeds loses a batcher, an unbatcher or a proxy leader: it never
//! answers at its address again, and a new one takes its place
//! (`under_test::helpers`).

use std::ops::Range;

use moonpool_sim::engine::Kind;
use moonpool_sim::{
    Attrition, AttritionScope, Chaos, ChaosMode, GrayFailure, NetworkFault, NetworkFaultMask,
    Outage, Pause, SimulationBuilder, StorageFault, StorageFaultMask,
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
    /// data; a process that freezes and wakes up late; and, with the
    /// groups of [`Level::apply_to`], every group losing power at once.
    LongDown,
    /// The disk of a process is wiped, when the system survives it.
    Wipe,
    /// A torn write at a crash, failed disk calls, a slow disk and a disk
    /// that fills for a while (`under_test::full_disk`).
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
    /// rotted record or not.
    ///
    /// A failed disk parks every later call of its process until the
    /// process reboots onto a replacement disk. The fault engine judges it
    /// like the loss of every copy on the machine, so it is in the family
    /// of rot.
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
        if self.damages_disks() {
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
                StorageFault::DiskFailure,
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

    /// Does this level damage disks: storage faults, from
    /// [`Level::TornWrite`] on? A store that refuses on damage at a level
    /// with honest disks is a finding, never a lost task.
    #[must_use]
    pub fn damages_disks(self) -> bool {
        self >= Self::TornWrite
    }

    /// The kinds of fault that moonpool's fault engine may use at this
    /// level: a reboot from [`Level::Reboot`]
    /// on, a wipe from [`Level::Wipe`] on and the storage faults from
    /// [`Level::TornWrite`] on. Every group takes the same kinds: the
    /// engine judges each fault on what the journal declares, and a group
    /// that holds nothing takes any fault (`GroupFaults::Random`).
    #[must_use]
    pub fn kinds(self) -> Vec<Kind> {
        let mut kinds = Vec::new();
        if self >= Self::Reboot {
            kinds.push(Kind::Reboot);
        }
        if self >= Self::Wipe {
            kinds.push(Kind::Wipe);
        }
        if self.damages_disks() {
            kinds.push(Kind::Damage);
        }
        kinds
    }

    /// The reboots of this level: a clean reboot or a crash of a process,
    /// which stays down for the level's recovery time. From [`Level::Reboot`] on,
    /// [`Level::apply_to`] draws them in swarm mode, so a seed may have none.
    #[must_use]
    pub fn reboots(self) -> Attrition {
        Attrition {
            prob_graceful: 0.4,
            prob_crash: 0.6,
            prob_wipe: 0.0,
            recovery_delay_ms: Some(self.recovery()),
            grace_period_ms: None,
            interval_ms: None,
            scope: AttritionScope::PerProcess,
        }
    }

    /// Turns on the faults of this level for `system` in `builder`.
    #[must_use]
    pub fn apply(self, system: &dyn System, builder: SimulationBuilder) -> SimulationBuilder {
        self.apply_to(
            system.survives_rot(),
            &system.groups(),
            system.wipe_interval_ms(),
            builder,
        )
    }

    /// Turns on the faults of this level in `builder`: the levels with
    /// reboots reboot the processes that moonpool's fault engine allows
    /// (each group takes the kinds of [`Level::kinds`]). A system that does
    /// not survive a rotted record never gets one. From [`Level::LongDown`]
    /// on, every group of `groups` loses power at one instant on half of
    /// the seeds (`Chaos::Outage`): what survives is what the disks hold.
    /// `wipe_interval_ms` is that of [`System::wipe_interval_ms`].
    #[must_use]
    pub fn apply_to(
        self,
        survives_rot: bool,
        groups: &[&'static str],
        wipe_interval_ms: Option<Range<usize>>,
        builder: SimulationBuilder,
    ) -> SimulationBuilder {
        let mut chaos = Vec::new();
        if self >= Self::Reboot {
            chaos.push(Chaos::Attrition {
                config: self.reboots(),
                mode: ChaosMode::Swarm,
            });
        }
        if self >= Self::LongDown {
            // A frozen process keeps its memory and its disk, and wakes up
            // with a stale view: a leader that still thinks it leads, a
            // call answered after its caller gave up. A pause costs no
            // copy, so the fault engine does not judge it: two at once can
            // freeze a quorum for a while,
            // and the journal must serve again when they wake.
            chaos.push(Chaos::Pause {
                config: Pause::new(2),
                mode: ChaosMode::Swarm,
            });
            if !groups.is_empty() {
                chaos.push(Chaos::Outage {
                    config: Outage::groups(groups.iter().copied()),
                    mode: ChaosMode::Swarm,
                });
            }
        }
        if self >= Self::Wipe {
            // A regime of wipes alone, so a seed at this level always has
            // wipes, whatever its swarm draws. The fault engine judges each
            // one on the live state: no budget counts them.
            chaos.push(Chaos::Attrition {
                config: Attrition {
                    prob_graceful: 0.0,
                    prob_crash: 0.0,
                    prob_wipe: 1.0,
                    recovery_delay_ms: Some(self.recovery()),
                    grace_period_ms: None,
                    interval_ms: wipe_interval_ms,
                    scope: AttritionScope::PerProcess,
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
        if self.damages_disks() {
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
