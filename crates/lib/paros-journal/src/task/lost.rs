//! The answer of a node or a matchmaker whose store is lost.

use paros_consensus::Matchmaker;
use paros_consensus::matchmaker::MemRegistry;

use crate::config::{JournalConfig, Role};
use crate::ports::Network;
use crate::task::TaskError;
use crate::wire::{Feedback, Packet};

/// Runs the answer of the node or the matchmaker `role` of the journal of `config`
/// whose store is lost ([`TaskError::Blank`], or a store that refused on damage), until
/// its network fails: it answers each ask of a journal controller that it is lost, and
/// drops every other packet. It holds no promise, no vote and no registration, so it
/// takes no part in the journal.
///
/// Without it the task is only slow for the journal: its machine lives, so the failure
/// detector never says that it is dead. A program that runs a new task on the same
/// machine first says that this one is lost ([`crate::shard::lose_node`],
/// [`crate::shard::lose_matchmaker`]).
///
/// # Errors
///
/// The network failed ([`TaskError::Network`]), or `role` is no node and no matchmaker
/// of the journal.
pub async fn run_lost<N: Network>(
    config: &JournalConfig,
    role: Role,
    network: N,
) -> Result<(), TaskError> {
    let feedback = match role {
        Role::Node(id) if config.nodes.contains_key(&id) => Feedback::Lost(id),
        Role::Matchmaker(id) if config.matchmakers.contains_key(&id) => {
            // A store with no identity mark: the core says that it is lost.
            let blank = Matchmaker::new(
                &config.matchmaker_config(id),
                &MemRegistry::default(),
                config.core_limits(),
            );
            Feedback::Matchmaker(Box::new(blank.feedback()))
        }
        _ => return Err(TaskError::NotInJournal(role)),
    };
    loop {
        if let Packet::AskFeedback { reply_to, ask } =
            network.receive().await.map_err(TaskError::Network)?
        {
            match role {
                Role::Node(_) => {
                    probe!(reachable, "paros-journal: a lost node answers it is lost");
                }
                _ => probe!(
                    reachable,
                    "paros-journal: a lost matchmaker answers it is lost"
                ),
            }
            let feedback = feedback.clone();
            let _ = network
                .send(&reply_to, Packet::Feedback { ask, feedback })
                .await;
        }
    }
}
