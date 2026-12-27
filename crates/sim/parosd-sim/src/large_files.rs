//! The stores with the file sizes that parosd ships
//! ([`Campaign::on_shipped_stores`](crate::campaign::Campaign::on_shipped_stores)): an
//! observer that looks at the disks while the faults run, for the count [`LARGE_FILE`].
//!
//! Such a run proves something only when a store writes a file that no small store
//! writes. The observer damages nothing and draws nothing.

use async_trait::async_trait;
use journal_sim::under_test::large_files::{LOOK, holds_a_large_file};
use moonpool_sim::{FaultContext, FaultInjector, SimulationResult};

use crate::GROUP;
use crate::record::Record;

/// A store wrote a file past 1 MiB. A small store starts another one after 64 KiB.
pub const LARGE_FILE: &str = "store writes a file of 1 MiB";

/// The observer ([module docs](self)).
pub(crate) struct LargeFiles;

#[async_trait]
impl FaultInjector for LargeFiles {
    fn name(&self) -> &'static str {
        "observer of large files"
    }

    async fn inject(&mut self, ctx: &FaultContext) -> SimulationResult<()> {
        while !ctx.chaos_shutdown().is_cancelled() {
            ctx.sleep(LOOK).await?;
            let Some(record) = Record::known(ctx.state(), GROUP) else {
                continue;
            };
            for ip in ctx.ips_in_group(GROUP) {
                if holds_a_large_file(ctx, &ip)? {
                    record.count(LARGE_FILE);
                    return Ok(());
                }
            }
        }
        Ok(())
    }
}
