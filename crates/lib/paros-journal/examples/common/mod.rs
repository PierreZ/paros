//! What the example `journal` needs and the library does not give: the
//! four traits of `paros_journal::ports` in memory, a small executor, and
//! the machines that run the tasks of the journal. A real program puts its
//! own disks, network and runtime here.

pub mod clock;
pub mod disks;
pub mod executor;
pub mod machines;
pub mod wire;
