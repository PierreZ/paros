//! The faults of the simulation, and the contract of a system under test.
//!
//! The list has the ten faults of the plan and two that moonpool also has:
//! disk errors and slowness (decision 1 of `README.md`). Each [`Fault`] names
//! the moonpool families that make it ([`Fault::sources`]). Every family of
//! moonpool-sim 0.9 is in exactly one fault, so no family is off without a
//! name.
//!
//! | Fault | Its moonpool families |
//! |---|---|
//! | `Kill` | reboot `Crash`; `Outage` (a power cut of a group) |
//! | `Restart` | reboot `Graceful`, reboot `KillKeepCache` |
//! | `Cut` | network `Partition` |
//! | `Loss` | network `RandomClose`, `ConnectFailure`, `BlackHole`, `BitFlip` |
//! | `Repeat` | the workload (a call sent again with its call id) |
//! | `Reorder` | network `Clog`, `PairLatency` |
//! | `TornWrite` | storage `CrashDamage`, `DirEntryLoss`, `DroppedMutationDiscard` |
//! | `Rot` | storage `Corruption`, `Misdirect`, `PhantomWrite` |
//! | `LostDisk` | reboot `CrashAndWipe` |
//! | `Clock` | network `ClockDrift`; `Clocks` (a clock per process) |
//! | `DiskError` | storage `Eio`, `SyncFailure`, `ShortTransfer`, `WritebackError`, `DiskFailure` |
//! | `Slow` | storage `Degradation`; network `BuggifiedDelay`; `Cpu`; `GrayFailure` |
//!
//! The faults stay on for the whole run. Only the last check, after the
//! workload stops, is quiet ([`crate::event::Event::Quiet`]).
//!
//! A system says which faults it survives in its [`Contract`]. A fault
//! outside the contract is not injected: it would break the system, not bend
//! it, and the run would test nothing (AGENTS.md, "Bend, do not break"). A
//! contract only grows: a later gate never removes a fault from a contract
//! that an earlier gate approved.

use moonpool_sim::{NetworkFault, RebootKind, StorageFault};

/// One fault the simulation injects.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Fault {
    /// A machine stops at once: no drain, open connections reset, and the
    /// writes that no sync covers may be lost. A power cut of several
    /// machines at one time is a kill of each.
    Kill,
    /// A machine stops and starts again: a graceful stop, or a kill that
    /// keeps the page cache, and then a boot from its disk.
    Restart,
    /// The network between two groups of machines is cut, in one direction
    /// or both, for a time.
    Cut,
    /// Bytes in flight are lost: a connection closes, a connect fails or
    /// hangs, a connection drops what it sends, or a frame arrives with a
    /// flipped bit and must be thrown away.
    Loss,
    /// A call arrives two times. The workload sends a call again with the
    /// same call id when its answer was lost.
    Repeat,
    /// Messages arrive in another order than they were sent. One connection
    /// keeps its order; a clogged connection, or a slow link beside a fast
    /// one, lets a later message on another connection arrive first.
    Reorder,
    /// A crash damages the sectors written since the last sync: each one
    /// is old, new, lost or torn. A directory entry not yet synced may go,
    /// and a write that never reached the device is lost.
    TornWrite,
    /// Synced bytes change or go silently: a corrupted read or write, a
    /// misdirected one, a write that reports success and never lands.
    Rot,
    /// A machine stops and its whole disk is gone. It starts again empty.
    LostDisk,
    /// The clocks of the machines drift: a timer fires late, and two
    /// machines do not agree on the time.
    Clock,
    /// The disk says that it failed: an I/O error, a failed sync, a short
    /// read or write, a writeback error, a disk that fails for good.
    DiskError,
    /// A machine is slow for a time: stalls of the disk, delayed timers,
    /// a busy CPU, a machine that is alive but slow.
    Slow,
}

impl Fault {
    /// Every fault, in the order of this enum.
    pub const ALL: [Self; 12] = [
        Self::Kill,
        Self::Restart,
        Self::Cut,
        Self::Loss,
        Self::Repeat,
        Self::Reorder,
        Self::TornWrite,
        Self::Rot,
        Self::LostDisk,
        Self::Clock,
        Self::DiskError,
        Self::Slow,
    ];

    /// The moonpool families that make this fault.
    #[must_use]
    pub fn sources(self) -> &'static [Source] {
        todo!()
    }
}

/// Where a fault comes from in moonpool-sim, or in the workload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Source {
    /// A family of the network surface (`Chaos::Network`).
    Network(NetworkFault),
    /// A family of the storage surface (`Chaos::Storage`).
    Storage(StorageFault),
    /// A reboot of a process by the attrition surface (`Chaos::Attrition`).
    Reboot(RebootKind),
    /// A power cut of a group of processes (`Chaos::Outage`).
    Outage,
    /// A clock per process (`Chaos::Clocks`).
    Clocks,
    /// A machine that is alive but slow (`Chaos::GrayFailure`).
    GrayFailure,
    /// The cost of CPU time on each poll of a process (`Chaos::Cpu`).
    Cpu,
    /// The workload itself: a call sent again with the same call id.
    Workload,
}

/// The faults a system under test survives.
///
/// The campaign turns on the moonpool surfaces of these faults, in swarm
/// mode, and masks the families of every other fault.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Contract {
    /// The faults the system survives. A fault not here is never injected.
    pub survives: Vec<Fault>,
}

impl Contract {
    /// Every fault of [`Fault::ALL`]: the contract of a journal on three
    /// machines or more (gate 4).
    #[must_use]
    pub fn every_fault() -> Self {
        todo!()
    }

    /// Does the system survive `fault`?
    #[must_use]
    pub fn survives(&self, fault: Fault) -> bool {
        todo!()
    }
}
