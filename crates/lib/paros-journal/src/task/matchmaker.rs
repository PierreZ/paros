//! The loop of a matchmaker: a `Matchmaker` of paros-consensus, its storage
//! and its network. A matchmaker has no clock: it only answers, the
//! requests of the nodes and the questions of a journal controller.

use moonpool_buggify::hint;
use paros_consensus::Matchmaker;
use paros_consensus::matchmaker::{MatchmakerPhase, MatchmakerWriteOp, RegistryStorage};
use paros_consensus::membership::MatchmakerId;

use crate::config::{Address, JournalConfig, Role};
use crate::ports::{Network, Storage};
use crate::shard;
use crate::task::TaskError;
use crate::wire::{Feedback, Packet};

/// Runs matchmaker `id` of the journal until its storage or its network
/// fails.
///
/// Each request is one batch: the matchmaker steps it, the loop writes the
/// batch and waits until it is durable, and only then sends the answers. A
/// request that comes meanwhile waits in the network.
///
/// # Errors
///
/// The storage or the network failed ([`TaskError`]), or the journal has
/// no matchmaker `id`.
pub async fn run_matchmaker<S, N>(
    config: &JournalConfig,
    id: MatchmakerId,
    mut storage: S,
    network: N,
) -> Result<(), TaskError>
where
    S: Storage<Write = MatchmakerWriteOp>,
    S::Image: RegistryStorage,
    N: Network,
{
    if !config.matchmakers.contains_key(&id) {
        return Err(TaskError::NotInJournal(Role::Matchmaker(id)));
    }
    let image = storage.load().await.map_err(TaskError::Storage)?;
    let mut matchmaker =
        Matchmaker::new(&config.matchmaker_config(id), &image, config.core_limits());
    drop(image);
    let mut declared = None;
    declare(config, &matchmaker, &network, &mut declared, View::Durable);
    loop {
        let packet = network.receive().await.map_err(TaskError::Network)?;
        // A request of a node, or a controller that asks for the feedback,
        // reaches a matchmaker. Anything else is not for it: a correct peer
        // does not send it here.
        let request = match packet {
            Packet::ToMatchmaker(request) => request,
            Packet::AskFeedback { reply_to } => {
                let feedback = Feedback::Matchmaker(matchmaker.feedback());
                let _ = network.send(&reply_to, Packet::Feedback(feedback)).await;
                continue;
            }
            _ => continue,
        };
        matchmaker.step(request);
        // The step applied its batch to the registry in memory. A
        // registration is declared before the batch is written: a crash
        // after the write and before a later declaration leaves it on the
        // disk, and the simulation holds on it from now on. The view keeps
        // what the disk still holds until the write returns.
        declare(config, &matchmaker, &network, &mut declared, View::Writing);
        let ready = matchmaker.ready();
        if !ready.writes().is_empty() {
            storage
                .persist(ready.writes())
                .await
                .map_err(TaskError::Storage)?;
            hint!("paros-journal: a matchmaker batch is durable, not sent").await;
        }
        let replies = ready.replies();
        ready.advance();
        // The batch is durable: the view is the registry alone, so a raised
        // watermark lets the configurations below it go.
        declare(config, &matchmaker, &network, &mut declared, View::Durable);
        for (to, reply) in replies {
            if let Some(address) = config.nodes.get(&to) {
                let _ = network.send(address, Packet::FromMatchmaker(reply)).await;
            }
        }
    }
}

/// What a declaration of a matchmaker covers.
#[derive(Clone, Copy, PartialEq, Eq)]
enum View {
    /// A batch is being written: the registry in memory, and what the last
    /// view held, which the disk may still hold after a crash.
    Writing,
    /// The registry is durable: it alone.
    Durable,
}

/// Declares to a simulation the configurations that the registry of
/// `matchmaker` holds (with `view`), when it is active and they changed
/// since `declared` ([`crate::shard`]). A matchmaker that is not active
/// keeps its last view.
fn declare<N: Network>(
    config: &JournalConfig,
    matchmaker: &Matchmaker,
    network: &N,
    declared: &mut Option<Vec<Vec<String>>>,
    view: View,
) {
    if !moonpool_buggify::shard::is_active() || matchmaker.phase() != MatchmakerPhase::Active {
        return;
    }
    let host = |address: &Address| network.host(address);
    let mut configurations: Vec<Vec<String>> = matchmaker
        .registry()
        .values()
        .map(|registration| shard::hosts(config, registration.config.members(), &host))
        .collect();
    if view == View::Writing {
        configurations.extend(declared.iter().flatten().cloned());
    }
    configurations.sort();
    configurations.dedup();
    if declared.as_ref() == Some(&configurations) {
        return;
    }
    shard::declare_registry(config, matchmaker.id(), &configurations);
    *declared = Some(configurations);
}
