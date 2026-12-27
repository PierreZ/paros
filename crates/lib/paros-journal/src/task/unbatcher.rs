//! The loop of an unbatcher (Compartmentalized Paxos §4.2): it takes the
//! results of a slot from the replica that answers it, and sends each
//! result to its client. It keeps nothing and knows no slot: a lost batch
//! of results is healed by the clients, which send their requests again.

use paros_consensus::batcher::Unbatcher;

use crate::config::{JournalConfig, Role};
use crate::ports::Network;
use crate::task::{TaskError, send_alive, send_reply};
use crate::wire::Packet;

/// Runs unbatcher `index` of the journal ([`JournalConfig::unbatchers`])
/// until its network fails.
///
/// # Errors
///
/// The network failed ([`TaskError::Network`]), or the journal has no
/// unbatcher `index`.
pub async fn run_unbatcher<N: Network>(
    config: &JournalConfig,
    index: usize,
    network: N,
) -> Result<(), TaskError> {
    let role = Role::Unbatcher(index);
    let Some(place) = config.place(role) else {
        return Err(TaskError::NotInJournal(role));
    };
    loop {
        let packet = network.receive().await.map_err(TaskError::Network)?;
        match packet {
            Packet::Results(batch) => {
                probe!(
                    reachable,
                    "paros-journal: an unbatcher scatters the results of a slot"
                );
                for reply in Unbatcher::scatter(batch) {
                    send_reply(&network, reply).await;
                }
            }
            Packet::AskFeedback { reply_to, ask } => {
                send_alive(&network, &reply_to, ask, (role, place.generation)).await;
            }
            // Only the results of a slot and the asks of a controller come to
            // an unbatcher; anything else is not for it.
            _ => {}
        }
    }
}
