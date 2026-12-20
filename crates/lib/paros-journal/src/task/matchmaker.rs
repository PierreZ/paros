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
    report(config, &matchmaker, &network);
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
        report(config, &matchmaker, &network);
        for (to, reply) in replies {
            if let Some(address) = config.sender(to) {
                let _ = network.send(address, Packet::FromMatchmaker(reply)).await;
            }
        }
    }
}

/// Reports the durable state of `matchmaker` to a simulation
/// ([`shard::report_matchmaker`]): its set, whether it serves it, its
/// floor and the configurations it keeps. It reports before it sends the
/// answers of the batch, so a registration that lands has a shard before
/// any campaign counts it.
fn report<N: Network>(config: &JournalConfig, matchmaker: &Matchmaker, network: &N) {
    if !moonpool_buggify::shard::is_active() {
        return;
    }
    let set = matchmaker.set();
    let reported = shard::Reported {
        set: (set.generation.0, set.members().to_vec()),
        active: matchmaker.phase() == MatchmakerPhase::Active,
        watermark: matchmaker.gc_watermark(),
        kept: matchmaker
            .registry()
            .iter()
            .map(|(ballot, registration)| (*ballot, registration.config.members().to_vec()))
            .collect(),
    };
    let host = |address: &Address| network.host(address);
    if shard::report_matchmaker(config, matchmaker.id(), reported, &host) > 0 {
        probe!(
            reachable,
            "paros-journal: a floor at every matchmaker ends a registration"
        );
    }
}
