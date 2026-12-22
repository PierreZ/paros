//! The loop of a matchmaker: a `Matchmaker` of paros-consensus, its storage
//! and its network. A matchmaker only answers, the requests of the nodes
//! and the questions of a journal controller: it has no clock.

use moonpool_buggify::hint;
use paros_consensus::Matchmaker;
use paros_consensus::matchmaker::{MatchmakerPhase, MatchmakerWriteOp, RegistryStorage};
use paros_consensus::membership::MatchmakerId;

use crate::config::{Address, AddressBook, JournalConfig, Role};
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
/// The storage or the network failed ([`TaskError`]): a storage I/O that
/// takes more than [`Tunables::storage_timeout`] fails
/// ([`Storage`](crate::ports::Storage)). Or the journal has no matchmaker
/// `id`.
///
/// # Panics
///
/// When a tunable of `config` is below its floor
/// ([`Tunables::assert_valid`]).
///
/// [`Tunables::storage_timeout`]: crate::config::Tunables::storage_timeout
/// [`Tunables::assert_valid`]: crate::config::Tunables::assert_valid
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
    config.tunables.assert_valid();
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
        let (request, reply_to) = match packet {
            Packet::ToMatchmaker { request, reply_to } => (request, reply_to),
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
        // Each answer of the batch answers the request: it goes to its
        // sender.
        for (_, reply) in replies {
            let _ = network.send(&reply_to, Packet::FromMatchmaker(reply)).await;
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
    // A registration names the address of each member that joined the
    // journal after its configuration.
    let mut book = AddressBook::new(config);
    for registration in matchmaker.registry().values() {
        book.learn(&registration.config);
    }
    let host = |address: &Address| network.host(address);
    if shard::report_matchmaker(config, &book, matchmaker.id(), reported, &host) > 0 {
        probe!(
            reachable,
            "paros-journal: a floor at every matchmaker ends a registration"
        );
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::io;
    use std::pin::pin;
    use std::task::{Context, Poll, Waker};

    use paros_consensus::NodeId;
    use paros_consensus::journal::JournalId;
    use paros_consensus::matchmaker::MemRegistry;

    use super::*;
    use crate::config::Address;

    /// A matchmaker storage whose I/O passes its time limit: a disk that
    /// hangs.
    struct Hung;

    impl Storage for Hung {
        type Image = MemRegistry;
        type Write = MatchmakerWriteOp;

        fn load(&mut self) -> impl Future<Output = io::Result<MemRegistry>> {
            std::future::ready(Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "a storage I/O took more than 30s",
            )))
        }

        fn persist(
            &mut self,
            _writes: &[MatchmakerWriteOp],
        ) -> impl Future<Output = io::Result<()>> {
            std::future::pending()
        }

        fn scrub(&mut self, _spare: bool) -> impl Future<Output = io::Result<bool>> {
            std::future::pending()
        }
    }

    /// A network that a matchmaker on a hung disk never reaches.
    struct Idle;

    impl Network for Idle {
        fn send(&self, _to: &Address, _packet: Packet) -> impl Future<Output = io::Result<()>> {
            std::future::ready(Ok(()))
        }

        fn receive(&self) -> impl Future<Output = io::Result<Packet>> {
            std::future::pending()
        }

        fn host(&self, address: &Address) -> String {
            address.0.clone()
        }
    }

    #[test]
    fn a_matchmaker_whose_storage_times_out_stops() {
        let nodes = [1, 2, 3].map(|n| (NodeId(n), Address(format!("node-{n}"))));
        let matchmakers = [0, 1, 2].map(|m| (MatchmakerId(m), Address(format!("mm-{m}"))));
        let config = JournalConfig::new(JournalId(1), nodes, matchmakers);
        let run = run_matchmaker(&config, MatchmakerId(0), Hung, Idle);
        let Poll::Ready(result) = pin!(run)
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        else {
            panic!("matchmaker 0 waits for a hung disk");
        };
        match result {
            Err(TaskError::Storage(error)) => {
                assert_eq!(error.kind(), io::ErrorKind::TimedOut, "a device failure");
            }
            other => panic!("matchmaker 0 stopped with {other:?}, not a timed-out load"),
        }
    }
}
