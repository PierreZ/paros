//! The loop of a matchmaker: a `Matchmaker` of paros-consensus, its storage
//! and its network. A matchmaker has no clock: it only answers, the
//! requests of the nodes and the questions of a journal controller.

use moonpool_buggify::hint;
use paros_consensus::Matchmaker;
use paros_consensus::matchmaker::{MatchmakerPhase, MatchmakerWriteOp, RegistryStorage};
use paros_consensus::membership::{AcceptorConfig, MatchmakerId};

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
    declare(
        config,
        &matchmaker,
        &network,
        &mut declared,
        View::Durable,
        false,
    );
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
        // A done move of the nodes supersedes, in the book of a
        // simulation, every stable view of the configuration it left, the
        // view of this matchmaker too, though its registry still holds
        // that configuration until a garbage collection lets it go. The
        // matchmaker cannot see the move. Its dropped view matters again
        // only when a batch makes the registry it declares needed again (a
        // registration, a raised watermark), so a batch that writes renews
        // the view even when it did not change, before the write; a
        // request that writes nothing renews nothing. A renewed view can end
        // a node move whose target is the one configuration it holds: this
        // matchmaker then let the old configuration go, and a matchmaker
        // that still holds it declares it in its own view.
        let renew = !matchmaker.ready().writes().is_empty();
        // The step applied its batch to the registry in memory. A
        // registration is declared before the batch is written: a crash
        // after the write and before a later declaration leaves it on the
        // disk, and the simulation holds on it from now on. The view keeps
        // what the disk still holds until the write returns.
        declare(
            config,
            &matchmaker,
            &network,
            &mut declared,
            View::Writing,
            renew,
        );
        let ready = matchmaker.ready();
        if renew {
            storage
                .persist(ready.writes())
                .await
                .map_err(TaskError::Storage)?;
            hint!("paros-journal: a matchmaker batch is durable, not sent").await;
        }
        let replies = ready.replies();
        ready.advance();
        // The batch is durable: the view is what the matchmaker holds
        // alone, so a raised watermark lets the configurations below it go
        // (an empty registry keeps the last view: stricter, never looser).
        declare(
            config,
            &matchmaker,
            &network,
            &mut declared,
            View::Durable,
            false,
        );
        for (to, reply) in replies {
            if let Some(address) = config.sender(to) {
                let _ = network.send(address, Packet::FromMatchmaker(reply)).await;
            }
        }
    }
}

/// What a declaration of a matchmaker covers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum View {
    /// A batch is being written: what the matchmaker holds in memory, and
    /// what the last view held, which the disk may still hold after a
    /// crash.
    Writing,
    /// The batch is durable: what the matchmaker holds alone.
    Durable,
}

/// What this matchmaker declared last in this run of its task
/// ([`crate::shard`]).
#[derive(Clone, Debug, PartialEq, Eq)]
enum Declared {
    /// Nothing yet in this run of the task. The book of the simulation can
    /// still hold a view of an earlier boot; a declaration replaces it and
    /// a withdraw takes it out.
    Nothing,
    /// The hosts of each configuration of its view.
    View(Vec<Vec<String>>),
    /// Its view was withdrawn.
    Withdrawn,
}

/// What [`declare`] does with the view of a matchmaker.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Plan {
    /// Nothing changed.
    Keep,
    /// Declare these configurations (the hosts of each one).
    Declare(Vec<Vec<String>>),
    /// Withdraw the view.
    Withdraw,
}

/// Declares to a simulation the configurations that `matchmaker` holds,
/// with `view`, when they changed since `declared`, or when `renew` asks
/// for it ([`crate::shard`], [`plan`]).
fn declare<N: Network>(
    config: &JournalConfig,
    matchmaker: &Matchmaker,
    network: &N,
    declared: &mut Declared,
    view: View,
    renew: bool,
) {
    if !moonpool_buggify::shard::is_active() {
        return;
    }
    let host = |address: &Address| network.host(address);
    let hosts = |acceptors: &AcceptorConfig| shard::hosts(config, acceptors.members(), &host);
    match plan(matchmaker, declared, view, renew, hosts) {
        Plan::Keep => {}
        Plan::Declare(configurations) => {
            shard::declare_registry(config, matchmaker.id(), &configurations);
            *declared = Declared::View(configurations);
        }
        Plan::Withdraw => {
            if matchmaker.phase() == MatchmakerPhase::Stopped {
                probe!(
                    reachable,
                    "paros-journal: a stopped matchmaker withdraws its node view"
                );
            }
            shard::withdraw_registry(config, matchmaker.id());
            *declared = Declared::Withdrawn;
        }
    }
}

/// What the view of `matchmaker` holds, after `declared`, with `view`.
/// `hosts` names the hosts of a configuration.
///
/// - A matchmaker that holds a registry declares it: an active one, and a
///   frozen one that no chosen successor replaced (its frozen registry is
///   what a stop reports, so a later bootstrap can carry it).
/// - Every matchmaker also declares the registry of each bootstrap that it
///   holds for a proposed successor, because the decree can choose that set
///   and the bootstrap then becomes its registry. A member declares it
///   before it answers the bootstrap, and the reconfigurer starts the
///   decree only once a majority of the target answered, so a majority of
///   a chosen set declared before the set is chosen, and each member
///   declares before it activates.
/// - A batch that is being written also keeps the last view.
/// - A view that did not change is declared again only to renew it
///   (`renew`, a batch that writes: a done move of the nodes can have
///   superseded it in the book of a simulation).
/// - A matchmaker that holds nothing (a frozen one that a chosen successor
///   replaced, or one that is not active and holds no bootstrap) withdraws
///   its view once that is durable. The members of the successor declared
///   the registry before it was chosen, and a bootstrap goes only when its
///   set is settled.
fn plan(
    matchmaker: &Matchmaker,
    declared: &Declared,
    view: View,
    renew: bool,
    hosts: impl Fn(&AcceptorConfig) -> Vec<String>,
) -> Plan {
    let phase = matchmaker.phase();
    let replaced = matchmaker
        .successor()
        .is_some_and(|successor| !successor.contains(matchmaker.id()));
    let holds =
        phase == MatchmakerPhase::Active || (phase == MatchmakerPhase::Stopped && !replaced);
    let pending = &matchmaker.hard_state().pending;
    if pending
        .iter()
        .any(|bootstrap| !bootstrap.registry.history.is_empty())
    {
        probe!(
            reachable,
            "paros-journal: a matchmaker declares a bootstrap registry"
        );
    }
    let registry = matchmaker.registry().values().filter(|_| holds);
    let mut configurations: Vec<Vec<String>> = pending
        .iter()
        .flat_map(|bootstrap| bootstrap.registry.history.values())
        .chain(registry)
        .map(|registration| hosts(&registration.config))
        .collect();
    let last = match declared {
        Declared::View(last) => last.as_slice(),
        Declared::Nothing | Declared::Withdrawn => &[],
    };
    if view == View::Writing {
        configurations.extend(last.iter().cloned());
    }
    configurations.sort();
    configurations.dedup();
    if configurations.is_empty() {
        // An active matchmaker with an empty registry needs nothing yet.
        if !holds && view == View::Durable && *declared != Declared::Withdrawn {
            return Plan::Withdraw;
        }
        return Plan::Keep;
    }
    if configurations == last && !renew {
        return Plan::Keep;
    }
    Plan::Declare(configurations)
}

#[cfg(test)]
mod tests;
