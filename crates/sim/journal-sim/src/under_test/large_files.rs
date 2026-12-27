//! How far the files of the stores of parosd grow ([`ParosJournal::with_shipped_stores`]):
//! an observer that looks at the disks while the faults run, for one mark.
//!
//! A run on stores with the file sizes of parosd proves something only when a store
//! writes a file that is larger than the files of the other runs. The observer
//! damages nothing and draws nothing. It reads where the records of the stores are
//! (`FaultContext::record_copies`).
//!
//! [`ParosJournal::with_shipped_stores`]: super::ParosJournal::with_shipped_stores

use std::time::Duration;

use async_trait::async_trait;
use moonpool_sim::{FaultContext, FaultInjector, SimulationResult, assert_sometimes};

use crate::topology::Topology;

/// The time between two looks at the disks.
pub const LOOK: Duration = Duration::from_millis(500);

/// The end of a record that no small file holds: such a file starts another one
/// after 64 KiB, so it ends past them by one commit at most.
const LARGE: u64 = 1 << 20;

/// The end of the name of a data file of a store.
const DATA_FILE: &str = ".data";

/// The observer ([module docs](self)).
pub struct LargeFiles;

#[async_trait]
impl FaultInjector for LargeFiles {
    fn name(&self) -> &'static str {
        "observer of large files"
    }

    async fn inject(&mut self, ctx: &FaultContext) -> SimulationResult<()> {
        while !ctx.chaos_shutdown().is_cancelled() {
            ctx.sleep(LOOK).await?;
            let Some(topology) = Topology::drawn(ctx.state()) else {
                continue;
            };
            for ip in &topology.processes {
                if holds_a_large_file(ctx, ip)? {
                    assert_sometimes!(true, "journal-sim: a store writes a file of 1 MiB");
                }
            }
        }
        Ok(())
    }
}

/// Does a data file on the disk of the process at `ip` hold a record past 1 MiB, which
/// no file of a small store does?
///
/// # Errors
///
/// The simulated world is gone.
pub fn holds_a_large_file(ctx: &FaultContext, ip: &str) -> SimulationResult<bool> {
    let copies = ctx.record_copies(ip)?;
    let mut locations = copies.into_iter().flat_map(|copy| copy.locations);
    Ok(locations.any(|(path, bytes)| path.ends_with(DATA_FILE) && bytes.end > LARGE))
}
