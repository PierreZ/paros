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
    let mut declared = Declared::Nothing;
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
    /// The batch is durable: what the disk holds alone.
    Durable,
}

/// What this matchmaker declared last ([`crate::shard`]).
#[derive(Clone, PartialEq, Eq)]
enum Declared {
    /// Nothing yet in this run of the task: the book may still hold a view
    /// of an earlier boot.
    Nothing,
    /// The hosts of each configuration of its view.
    View(Vec<Vec<String>>),
    /// Its view was withdrawn: its generation has a successor that it is
    /// not a member of.
    Withdrawn,
}

/// Declares to a simulation the configurations that `matchmaker` holds,
/// with `view`, when they changed since `declared` ([`crate::shard`]):
///
/// - an active matchmaker declares its registry;
/// - every matchmaker also declares the registry of each bootstrap that it
///   holds for a proposed successor, because the decree can choose that set
///   and the bootstrap then becomes its registry. A member declares it
///   before it answers the bootstrap, and the reconfigurer starts the
///   decree only once every member of the target answered, so every member
///   of a chosen set declared before the set is chosen;
/// - a frozen matchmaker keeps its last view, until it learns a successor
///   that it is not a member of: then the members of the successor declared
///   (above), and it withdraws its view, once that successor is durable;
/// - a matchmaker with nothing to declare keeps its last view.
fn declare<N: Network>(
    config: &JournalConfig,
    matchmaker: &Matchmaker,
    network: &N,
    declared: &mut Declared,
    view: View,
) {
    if !moonpool_buggify::shard::is_active() {
        return;
    }
    let phase = matchmaker.phase();
    if phase == MatchmakerPhase::Stopped {
        let replaced = matchmaker
            .successor()
            .is_some_and(|successor| !successor.contains(matchmaker.id()));
        if replaced {
            if view == View::Durable && *declared != Declared::Withdrawn {
                probe!(
                    reachable,
                    "paros-journal: a stopped matchmaker withdraws its view of the nodes"
                );
                shard::withdraw_registry(config, matchmaker.id());
                *declared = Declared::Withdrawn;
            }
            return;
        }
    }
    let host = |address: &Address| network.host(address);
    let pending = &matchmaker.hard_state().pending;
    if pending
        .iter()
        .any(|bootstrap| !bootstrap.registry.history.is_empty())
    {
        probe!(
            reachable,
            "paros-journal: a matchmaker declares the registry of a bootstrap it holds"
        );
    }
    let registrations = pending
        .iter()
        .flat_map(|bootstrap| bootstrap.registry.history.values());
    let mut configurations: Vec<Vec<String>> = if phase == MatchmakerPhase::Active {
        registrations
            .chain(matchmaker.registry().values())
            .map(|registration| shard::hosts(config, registration.config.members(), &host))
            .collect()
    } else {
        registrations
            .map(|registration| shard::hosts(config, registration.config.members(), &host))
            .collect()
    };
    let last = match declared {
        Declared::View(last) => last.as_slice(),
        Declared::Nothing | Declared::Withdrawn => &[],
    };
    // A batch that is being written, or a frozen matchmaker, keeps what
    // its last view held.
    if view == View::Writing || phase == MatchmakerPhase::Stopped {
        configurations.extend(last.iter().cloned());
    }
    configurations.sort();
    configurations.dedup();
    if configurations.is_empty() || configurations == last {
        return;
    }
    shard::declare_registry(config, matchmaker.id(), &configurations);
    *declared = Declared::View(configurations);
}
