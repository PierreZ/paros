//! How busy a machine is, in the numbers that a person reads.
//!
//! A machine reads the counters of its host again and again. Two readings make
//! a window, and each share here is the one of the last window. The numbers are
//! only to be seen: nothing places or heals because of them, and no command of
//! the control journal holds one.
//!
//! A number that the host does not tell is `None`, and never zero.

/// The load of a machine in its last window.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Load {
    /// The CPU time of the process, in thousandths of one core. It can be above
    /// one thousand when the process uses many cores.
    pub process_cpu: Option<u32>,
    /// The time when the run loop of the process was busy, in thousandths. At
    /// one thousand the machine can do no more, whatever the other cores do.
    pub run_loop: Option<u32>,
    /// The busy time of all the cores of the host, in thousandths of them all.
    pub machine_cpu: Option<u32>,
    /// The time when the disk had at least one operation to do, in thousandths.
    pub disk_busy: Option<u32>,
    /// The operations that the disk had to do at the end of the window.
    pub disk_active: Option<u64>,
    /// The filesystem of the machine.
    pub disk: Option<Room>,
    /// The memory of the process, in bytes.
    pub process_memory: Option<u64>,
    /// The memory of the host.
    pub memory: Option<Room>,
}

/// A thing that fills up.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Room {
    /// The bytes that are left.
    pub free: u64,
    /// All its bytes.
    pub total: u64,
}
