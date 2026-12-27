//! The handles that a machine opens on the two journals of its cell.

use std::io;

use moonpool_core::{LocalProviders, RandomProvider};
use moonpool_rpc::RpcProviders;
use paros_client::JournalHandle;
use paros_control::cell::Description;
use paros_journal::handle::{Handle, Receiver};
use paros_journal_moonpool::{MoonpoolClock, MoonpoolRandom, RpcNetwork, address};

use crate::controller::Machinery;
use crate::watch::{CellJournal, Watch};

/// The handle of a journal, behind the watch, and its receiver.
type Opened<P, W> = (
    <W as Watch>::Journal<JournalHandle<P>>,
    Receiver<RpcNetwork<P>, MoonpoolClock<<P as LocalProviders>::Time>>,
);

/// Opens `journal`, which `description` describes, for the part `who` of a
/// machine. The part runs the receiver beside its calls.
pub(crate) fn open<P: RpcProviders, W: Watch>(
    on: &Machinery<'_, P, W>,
    journal: CellJournal,
    description: &Description,
    who: &str,
) -> io::Result<Opened<P, W>> {
    let providers = on.providers;
    let config = on.helpers.config(description);
    // The answers to the handle of an earlier life never reach this one.
    let life: u64 = providers.random().random();
    let me = address(on.settings.socket, &format!("{who}-{life:016x}"));
    let network = on.journals.network(&config, &me)?;
    let clock = MoonpoolClock(providers.time().clone());
    let random = MoonpoolRandom(providers.random().clone());
    let (handle, receiver) = Handle::new(config, me, network, clock, &random);
    Ok((on.watch.journal(journal, description, handle), receiver))
}
