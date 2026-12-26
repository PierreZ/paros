//! The handles that a machine opens on the journals of its cell and of the universe.

use std::io;

use moonpool_core::RandomProvider;
use moonpool_rpc::RpcProviders;
use paros_client::{JournalHandle, JournalReceiver};
use paros_control::cell::Description;
use paros_journal::handle::Handle;
use paros_journal_moonpool::{MoonpoolClock, MoonpoolRandom, address};

use crate::controller::Machinery;
use crate::watch::{CellJournal, Watch};

/// The handle of a journal, behind the watch, and its receiver.
type Opened<P, W> = (<W as Watch>::Journal<JournalHandle<P>>, JournalReceiver<P>);

/// Opens `journal`, which `description` describes, for the part `who` of a
/// machine. The part runs the receiver beside its calls.
pub(crate) fn open<P: RpcProviders, W: Watch>(
    on: &Machinery<'_, P, W>,
    journal: CellJournal,
    description: &Description,
    who: &str,
) -> io::Result<Opened<P, W>> {
    let providers = on.providers;
    let config = description.config();
    // The answers to the handle of an earlier life never reach this one.
    let life: u64 = providers.random().random();
    let me = address(on.settings.socket, &format!("{who}-{life:016x}"));
    let network = on.journals.network(&config, &me)?;
    let clock = MoonpoolClock(providers.time().clone());
    let random = MoonpoolRandom(providers.random().clone());
    let (handle, receiver) = Handle::new(config, me, network, clock, &random);
    Ok((on.watch.journal(journal, description, handle), receiver))
}
