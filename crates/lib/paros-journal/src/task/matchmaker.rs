//! The loop of a matchmaker: a `Matchmaker` of paros-consensus, its storage
//! and its network. A matchmaker only answers, the requests of the nodes
//! and the questions of a journal controller: its clock only bounds its
//! storage calls ([`Tunables::storage_timeout`]).
//!
//! [`Tunables::storage_timeout`]: crate::config::Tunables::storage_timeout

use moonpool_buggify::hint;
use paros_consensus::Matchmaker;
use paros_consensus::matchmaker::{MatchmakerWriteOp, RegistryStorage};
use paros_consensus::membership::MatchmakerId;

use crate::config::{JournalConfig, Role};
use crate::ports::{Clock, Network, Storage};
use crate::task::TaskError;
use crate::task::limited::Limited;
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
/// The storage or the network failed ([`TaskError`]): a storage call
/// that takes more than [`Tunables::storage_timeout`] fails. Or the journal
/// has no matchmaker `id`.
///
/// # Panics
///
/// When a tunable of `config` is below its floor
/// ([`Tunables::assert_valid`]).
///
/// [`Tunables::storage_timeout`]: crate::config::Tunables::storage_timeout
/// [`Tunables::assert_valid`]: crate::config::Tunables::assert_valid
pub async fn run_matchmaker<S, N, C>(
    config: &JournalConfig,
    id: MatchmakerId,
    storage: S,
    network: N,
    clock: C,
) -> Result<(), TaskError>
where
    S: Storage<Write = MatchmakerWriteOp>,
    S::Image: RegistryStorage,
    N: Network,
    C: Clock,
{
    if !config.matchmakers.contains_key(&id) {
        return Err(TaskError::NotInJournal(Role::Matchmaker(id)));
    }
    config.tunables.assert_valid();
    let mut storage = Limited::new(storage, &clock, config.tunables.storage_timeout);
    let image = storage.load().await.map_err(TaskError::Storage)?;
    let mut matchmaker =
        Matchmaker::new(&config.matchmaker_config(id), &image, config.core_limits());
    drop(image);
    loop {
        let packet = network.receive().await.map_err(TaskError::Network)?;
        // A request of a node, or a controller that asks for the feedback,
        // reaches a matchmaker. Anything else is not for it: a correct peer
        // does not send it here.
        let request = match packet {
            Packet::ToMatchmaker(request) => request,
            Packet::AskFeedback { reply_to, ask } => {
                let feedback = Feedback::Matchmaker(matchmaker.feedback());
                let _ = network
                    .send(&reply_to, Packet::Feedback { ask, feedback })
                    .await;
                continue;
            }
            _ => continue,
        };
        matchmaker.step(request);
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
        for (to, reply) in replies {
            if let Some(address) = config.sender(to) {
                let _ = network.send(address, Packet::FromMatchmaker(reply)).await;
            }
        }
    }
}
