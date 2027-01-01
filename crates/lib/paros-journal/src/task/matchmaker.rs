//! The loop of a matchmaker: a `Matchmaker` of paros-consensus, its storage
//! and its network. A matchmaker answers the requests of the nodes and the
//! questions of a journal controller. Its clock serves one thing: while no
//! controller asks it for feedback, it tells each controller where it is, so
//! a matchmaker that joined under a new id gets known (#1869 (pool
//! refills)).

use std::collections::BTreeMap;

use moonpool_buggify::hint;
use paros_consensus::Matchmaker;
use paros_consensus::matchmaker::{
    FromMatchmaker, MatchmakerPhase, MatchmakerWriteOp, ReconfigureOutcome, ReconfigurePurpose,
    ReconfigureReply, ReconfigureRequest, RegistryStorage, ToMatchmaker,
};
use paros_consensus::membership::{MatchmakerId, MatchmakerSet};

use crate::config::{Address, AddressBook, JournalConfig, Role};
use crate::ports::{Clock, Network, Storage};
use crate::race::{First, first};
use crate::shard;
use crate::task::{TaskError, announce_to, next_beat_after};
use crate::wire::{ClientCall, Feedback, Packet};

/// Runs matchmaker `id` of the journal until its storage or its network
/// fails, or until a journal controller releases it: the program wants it out
/// ([`JournalConfig::leave_matchmaker`]), and no set needs it any more
/// ([`ClientCall::Release`]). A release ends the task with `Ok`, and keeps the store:
/// the program deletes it once it took the matchmaker out. A restart before that runs
/// the matchmaker again, and a controller releases it again.
///
/// Each request is one batch: the matchmaker steps it, the loop writes the
/// batch and waits until it is durable, and only then sends the answers. A
/// request that comes meanwhile waits in the network. At each tick of
/// [`Tunables::tick`](crate::config::Tunables::tick), it announces itself
/// ([`Feedback::MatchmakerAnnounce`]) to each controller that did not ask
/// it for feedback for
/// [`Tunables::announce_ticks`](crate::config::Tunables::announce_ticks)
/// ticks.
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
pub async fn run_matchmaker<S, N, C>(
    config: &JournalConfig,
    id: MatchmakerId,
    mut storage: S,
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
    let image = storage.load().await.map_err(TaskError::Storage)?;
    let mut matchmaker =
        Matchmaker::new(&config.matchmaker_config(id), &image, config.core_limits());
    drop(image);
    report(config, &matchmaker, &network);
    let me = config.matchmakers[&id].clone();
    let tick = config.tunables.tick;
    let mut next_beat = clock.now() + tick;
    let mut ticks = 0;
    // The tick of the last ask of each controller, or of the last
    // announcement to it.
    let mut asked: BTreeMap<Address, u64> = BTreeMap::new();
    loop {
        let wait = next_beat.saturating_sub(clock.now());
        let packet = if wait.is_zero() {
            None
        } else {
            match first(network.receive(), clock.sleep(wait)).await {
                First::Left(packet) => Some(packet.map_err(TaskError::Network)?),
                First::Right(()) => None,
            }
        };
        let Some(packet) = packet else {
            ticks += 1;
            next_beat = next_beat_after(next_beat, tick, clock.now());
            announce(config, id, &me, &network, &mut asked, ticks).await;
            continue;
        };
        // A request of a node, or a task that asks for the feedback,
        // reaches a matchmaker. Anything else is not for it: a correct peer
        // does not send it here.
        let (request, reply_to) = match packet {
            // A matchmaker that the program wants out takes no new seat
            // ([`takes_a_new_seat`]): a controller that did not learn the leave
            // yet may offer it as a spare, and its machine deletes its store
            // once it is released.
            Packet::ToMatchmaker { request, .. }
                if config.matchmakers_leaving().contains(&id)
                    && takes_a_new_seat(&matchmaker, &request) =>
            {
                continue;
            }
            Packet::ToMatchmaker { request, reply_to } => (request, reply_to),
            Packet::Call {
                call: ClientCall::Release { set },
                ..
            } => {
                if is_released(config, &matchmaker, &set) {
                    probe!(
                        reachable,
                        "paros-journal: a matchmaker that leaves ends on a release"
                    );
                    return Ok(());
                }
                continue;
            }
            Packet::AskFeedback { reply_to, ask } => {
                if config.controllers.values().any(|at| *at == reply_to) {
                    asked.insert(reply_to.clone(), ticks);
                }
                let feedback = Feedback::Matchmaker(Box::new(matchmaker.feedback()));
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
        // The matchmaker holds a part of a bootstrap, in memory only: a
        // restart here loses it, and the next page gets the answer that asks
        // the first page again (departure M17).
        if replies.iter().any(|(_, reply)| {
            matches!(
                reply,
                FromMatchmaker::Reconfigure(ReconfigureReply {
                    outcome: ReconfigureOutcome::BootstrapPaged {
                        next_from_ballot: Some(_),
                        ..
                    },
                    ..
                })
            )
        }) {
            hint!("paros-journal: a matchmaker holds a part of a bootstrap").await;
        }
        report(config, &matchmaker, &network);
        // Each answer of the batch answers the request: it goes to its
        // sender.
        for (_, reply) in replies {
            let _ = network.send(&reply_to, Packet::FromMatchmaker(reply)).await;
        }
    }
}

/// Whether `request` hands `matchmaker` a page of a bootstrap of a set in
/// which it holds no seat yet. It holds a seat in the set after a set that
/// names it and that it holds: the set that it serves or froze in, or the
/// set of a bootstrap that it holds. A handover from generation `g` always
/// proposes generation `g + 1`. So a member keeps its seat: with no spare to
/// take its place, the handover of its set to itself (items M1 and M2)
/// brings it back, and without that bootstrap the set never serves whole
/// again. A former member of an older set takes no seat in a later one.
fn takes_a_new_seat(matchmaker: &Matchmaker, request: &ToMatchmaker) -> bool {
    let ToMatchmaker::Reconfigure(ReconfigureRequest {
        purpose: ReconfigurePurpose::Bootstrap { set, .. },
        ..
    }) = request
    else {
        return false;
    };
    let id = matchmaker.id();
    let pending = matchmaker.hard_state().pending.iter().map(|held| &held.set);
    let mut held = std::iter::once(matchmaker.set()).chain(pending);
    !held.any(|before| {
        before.contains(id) && before.generation.0.checked_add(1) == Some(set.generation.0)
    })
}

/// Whether `matchmaker` ends on a release that names the set in force `set`
/// ([`ClientCall::Release`]): the program wants it out, it is outside `set`, and it
/// knows an older set, or the generation of `set` without serving it. A member of an
/// older set that missed its stop still serves that set, but no quorum of it is left.
/// Its store then holds nothing that a set can need: each member of `set` holds the
/// bootstrap of `set`, and a later handover stops `set`, never an older one (MMP §5).
fn is_released(config: &JournalConfig, matchmaker: &Matchmaker, set: &MatchmakerSet) -> bool {
    let id = matchmaker.id();
    let (mine, now) = (matchmaker.set().generation, set.generation);
    let is_past = mine < now || (mine == now && matchmaker.phase() != MatchmakerPhase::Active);
    config.matchmakers_leaving().contains(&id) && !set.contains(id) && is_past
}

/// Tells each controller of `config` that did not ask matchmaker `id` for
/// feedback for [`Tunables::announce_ticks`] ticks that it is at `me`
/// (#1869 (pool refills)). A controller that knows a matchmaker asks it at
/// each beat, so the announcement goes only to a controller that is down
/// or does not know it.
///
/// [`Tunables::announce_ticks`]: crate::config::Tunables::announce_ticks
async fn announce<N: Network>(
    config: &JournalConfig,
    id: MatchmakerId,
    me: &Address,
    network: &N,
    asked: &mut BTreeMap<Address, u64>,
    now: u64,
) {
    let controllers = announce_to(
        config.controllers.values(),
        asked,
        now,
        config.tunables.announce_ticks(),
    );
    if controllers.is_empty() {
        return;
    }
    probe!(
        reachable,
        "paros-journal: a matchmaker announces itself to the controllers"
    );
    let packet = Packet::Feedback {
        ask: 0,
        feedback: Feedback::MatchmakerAnnounce {
            matchmaker: id,
            at: me.clone(),
        },
    };
    for address in controllers {
        asked.insert(address.clone(), now);
        let _ = network.send(&address, packet.clone()).await;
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
    use crate::ports::Scrub;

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

        fn scrub(&mut self, _soon: bool) -> impl Future<Output = io::Result<Scrub>> {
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

        fn moving(&self, _address: &Address) -> Option<paros_consensus::links::Moving> {
            None
        }

        fn is_dead(&self, _address: &Address) -> bool {
            false
        }
    }

    impl Clock for Idle {
        fn now(&self) -> std::time::Duration {
            std::time::Duration::ZERO
        }

        fn sleep(&self, _duration: std::time::Duration) -> impl Future<Output = ()> {
            std::future::pending()
        }
    }

    /// A network that keeps what it sends.
    #[derive(Default)]
    struct Recording(std::cell::RefCell<Vec<(Address, Packet)>>);

    impl Network for Recording {
        fn send(&self, to: &Address, packet: Packet) -> impl Future<Output = io::Result<()>> {
            self.0.borrow_mut().push((to.clone(), packet));
            std::future::ready(Ok(()))
        }

        fn receive(&self) -> impl Future<Output = io::Result<Packet>> {
            std::future::pending()
        }

        fn host(&self, address: &Address) -> String {
            address.0.clone()
        }

        fn moving(&self, _address: &Address) -> Option<paros_consensus::links::Moving> {
            None
        }

        fn is_dead(&self, _address: &Address) -> bool {
            false
        }
    }

    /// A matchmaker tells each controller that did not ask it for
    /// `announce_ticks` ticks where it is, and none that asked since
    /// (#1869 (pool refills)).
    #[test]
    fn a_matchmaker_announces_itself_to_each_controller_that_did_not_ask_it() {
        let nodes = [1, 2, 3].map(|n| (NodeId(n), Address(format!("node-{n}"))));
        let matchmakers = [0, 1, 2, 9].map(|m| (MatchmakerId(m), Address(format!("mm-{m}"))));
        let config = JournalConfig::new(JournalId(1), nodes, matchmakers).with_controllers(
            [(100, "ctl-100"), (101, "ctl-101")].map(|(id, at)| (NodeId(id), Address::from(at))),
        );
        let every = config.tunables.announce_ticks();
        let network = Recording::default();
        let me = Address::from("mm-9");
        let mut asked = BTreeMap::new();
        let run = |asked: &mut BTreeMap<Address, u64>, now: u64| {
            let announce = announce(&config, MatchmakerId(9), &me, &network, asked, now);
            assert!(
                pin!(announce)
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_ready(),
                "a send to a recording network is at once"
            );
        };
        let announced = |network: &Recording| -> Vec<Address> {
            network
                .0
                .take()
                .into_iter()
                .filter(|(_, packet)| {
                    matches!(
                        packet,
                        Packet::Feedback {
                            feedback: Feedback::MatchmakerAnnounce { matchmaker, at },
                            ..
                        } if *matchmaker == MatchmakerId(9) && *at == Address::from("mm-9")
                    )
                })
                .map(|(to, _)| to)
                .collect()
        };
        run(&mut asked, 1);
        assert_eq!(
            announced(&network),
            ["ctl-100", "ctl-101"].map(Address::from)
        );
        // Controller 100 asks: only 101 hears it again once the pace is due.
        asked.insert(Address::from("ctl-100"), 1 + every);
        run(&mut asked, 1 + every);
        assert_eq!(announced(&network), [Address::from("ctl-101")]);
        run(&mut asked, 2 + every);
        assert_eq!(announced(&network), Vec::<Address>::new());
    }

    /// A disk that holds a formatted store and keeps every write at once.
    struct Formatted;

    impl Storage for Formatted {
        type Image = MemRegistry;
        type Write = MatchmakerWriteOp;

        fn load(&mut self) -> impl Future<Output = io::Result<MemRegistry>> {
            std::future::ready(Ok(MemRegistry::formatted()))
        }

        fn persist(
            &mut self,
            _writes: &[MatchmakerWriteOp],
        ) -> impl Future<Output = io::Result<()>> {
            std::future::ready(Ok(()))
        }

        fn scrub(&mut self, _soon: bool) -> impl Future<Output = io::Result<Scrub>> {
            std::future::pending()
        }
    }

    /// A network that hands out the packets of its queue, then nothing,
    /// and keeps what it sends.
    #[derive(Default)]
    struct Queued {
        inbox: std::cell::RefCell<std::collections::VecDeque<Packet>>,
        sent: Recording,
    }

    impl Network for Queued {
        fn send(&self, to: &Address, packet: Packet) -> impl Future<Output = io::Result<()>> {
            self.sent.send(to, packet)
        }

        fn receive(&self) -> impl Future<Output = io::Result<Packet>> {
            let next = self.inbox.borrow_mut().pop_front();
            async move {
                match next {
                    Some(packet) => Ok(packet),
                    None => std::future::pending().await,
                }
            }
        }

        fn host(&self, address: &Address) -> String {
            address.0.clone()
        }

        fn moving(&self, _address: &Address) -> Option<paros_consensus::links::Moving> {
            None
        }

        fn is_dead(&self, _address: &Address) -> bool {
            false
        }
    }

    impl Network for &Queued {
        fn send(&self, to: &Address, packet: Packet) -> impl Future<Output = io::Result<()>> {
            (*self).send(to, packet)
        }

        fn receive(&self) -> impl Future<Output = io::Result<Packet>> {
            (*self).receive()
        }

        fn host(&self, address: &Address) -> String {
            (*self).host(address)
        }

        fn moving(&self, address: &Address) -> Option<paros_consensus::links::Moving> {
            (*self).moving(address)
        }

        fn is_dead(&self, address: &Address) -> bool {
            (*self).is_dead(address)
        }
    }

    impl Clock for &Ticking {
        fn now(&self) -> std::time::Duration {
            (*self).now()
        }

        fn sleep(&self, duration: std::time::Duration) -> impl Future<Output = ()> {
            (*self).sleep(duration)
        }
    }

    /// A clock whose sleeps end at once, for `left` sleeps, then never.
    struct Ticking {
        now: std::cell::Cell<std::time::Duration>,
        left: std::cell::Cell<u64>,
    }

    impl Clock for Ticking {
        fn now(&self) -> std::time::Duration {
            self.now.get()
        }

        // A sleep counts only once it runs: one that loses the race with a
        // packet is dropped unpolled.
        async fn sleep(&self, duration: std::time::Duration) {
            if self.left.get() == 0 {
                std::future::pending::<()>().await;
            }
            self.left.set(self.left.get() - 1);
            self.now.set(self.now.get() + duration);
        }
    }

    /// The loop: a controller that asks the matchmaker for feedback hears
    /// no announcement while it keeps asking, and a controller that never
    /// asks hears one at each `announce_ticks` ticks. A client that asks
    /// changes nothing.
    #[test]
    fn the_loop_announces_only_to_the_controllers_that_do_not_ask() {
        let nodes = [1, 2, 3].map(|n| (NodeId(n), Address(format!("node-{n}"))));
        let matchmakers = [0, 1, 2].map(|m| (MatchmakerId(m), Address(format!("mm-{m}"))));
        let config = JournalConfig::new(JournalId(1), nodes, matchmakers).with_controllers(
            [(100, "ctl-100"), (101, "ctl-101")].map(|(id, at)| (NodeId(id), Address::from(at))),
        );
        let ask = |from: &str| Packet::AskFeedback {
            reply_to: Address::from(from),
            ask: 1,
        };
        let network = Queued::default();
        network
            .inbox
            .borrow_mut()
            .extend([ask("ctl-100"), ask("client-7")]);
        let ticks = config.tunables.announce_ticks();
        let clock = Ticking {
            now: std::cell::Cell::new(std::time::Duration::ZERO),
            left: std::cell::Cell::new(ticks - 1),
        };
        let run = run_matchmaker(&config, MatchmakerId(0), Formatted, &network, &clock);
        assert!(
            pin!(run)
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending(),
            "the matchmaker waits for its next packet"
        );
        let announced: Vec<Address> = network
            .sent
            .0
            .take()
            .into_iter()
            .filter(|(_, packet)| {
                matches!(
                    packet,
                    Packet::Feedback {
                        feedback: Feedback::MatchmakerAnnounce { .. },
                        ..
                    }
                )
            })
            .map(|(to, _)| to)
            .collect();
        // Within fewer than `announce_ticks` ticks of its ask, controller
        // 100 hears nothing; 101, which never asked, hears it once.
        assert_eq!(announced, [Address::from("ctl-101")]);
    }

    #[test]
    fn a_matchmaker_whose_storage_times_out_stops() {
        let nodes = [1, 2, 3].map(|n| (NodeId(n), Address(format!("node-{n}"))));
        let matchmakers = [0, 1, 2].map(|m| (MatchmakerId(m), Address(format!("mm-{m}"))));
        let config = JournalConfig::new(JournalId(1), nodes, matchmakers);
        let run = run_matchmaker(&config, MatchmakerId(0), Hung, Idle, Idle);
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

    /// A release ends the loop of a spare matchmaker that the program wants out,
    /// and of no other one: a member of the set, a spare that stays, or a release
    /// that names a set with the matchmaker in it.
    #[test]
    fn a_release_ends_only_a_matchmaker_that_leaves_and_serves_no_set() {
        let nodes = [1, 2, 3].map(|n| (NodeId(n), Address(format!("node-{n}"))));
        let matchmakers = [0, 1, 2, 3].map(|m| (MatchmakerId(m), Address(format!("mm-{m}"))));
        let config = JournalConfig::new(JournalId(1), nodes, matchmakers)
            .with_matchmaker_members([0, 1, 2].map(MatchmakerId));
        let set = |members: [u64; 3]| {
            MatchmakerSet::new(
                paros_consensus::membership::MatchmakerGeneration(0),
                members.map(MatchmakerId).to_vec(),
            )
        };
        let ends = |config: &JournalConfig, id: u64, named: MatchmakerSet| {
            let network = Queued::default();
            network.inbox.borrow_mut().push_back(Packet::Call {
                reply_to: Address::from("ctl-100"),
                id: 1,
                call: ClientCall::Release { set: named },
            });
            let clock = Ticking {
                now: std::cell::Cell::new(std::time::Duration::ZERO),
                left: std::cell::Cell::new(0),
            };
            let run = run_matchmaker(config, MatchmakerId(id), Formatted, &network, &clock);
            match pin!(run)
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
            {
                Poll::Ready(ended) => {
                    assert!(ended.is_ok(), "a release ends the task with Ok");
                    true
                }
                Poll::Pending => false,
            }
        };
        assert!(!ends(&config, 3, set([0, 1, 2])), "the spare stays");
        config.leave_matchmaker(MatchmakerId(3));
        config.leave_matchmaker(MatchmakerId(0));
        assert!(ends(&config, 3, set([0, 1, 2])));
        assert!(
            !ends(&config, 3, set([0, 1, 3])),
            "a set that names it needs it"
        );
        assert!(!ends(&config, 0, set([0, 1, 2])), "a member serves its set");
        let later = MatchmakerSet::new(
            paros_consensus::membership::MatchmakerGeneration(1),
            [1, 2, 3].map(MatchmakerId).to_vec(),
        );
        assert!(
            ends(&config, 0, later),
            "a member of an older set that missed its stop"
        );
    }

    /// A matchmaker that the program wants out takes no new seat: a controller that
    /// did not learn the leave yet offers it as a spare, and the store of a member
    /// must not be deleted. The same page gets an answer from a spare that stays,
    /// and from a member that leaves, which keeps its seat while no spare takes it.
    #[test]
    fn a_matchmaker_that_leaves_takes_no_new_seat() {
        let nodes = [1, 2, 3].map(|n| (NodeId(n), Address(format!("node-{n}"))));
        let matchmakers = [0, 1, 2, 3].map(|m| (MatchmakerId(m), Address(format!("mm-{m}"))));
        let config = JournalConfig::new(JournalId(1), nodes, matchmakers)
            .with_matchmaker_members([0, 1, 2].map(MatchmakerId));
        let offered = |config: &JournalConfig, id: MatchmakerId, generation: u64| {
            let set = MatchmakerSet::new(
                paros_consensus::membership::MatchmakerGeneration(generation),
                [0, 1, 3].map(MatchmakerId).to_vec(),
            );
            let page = paros_consensus::matchmaker::JournalRegistry::default().page(None, 16);
            let network = Queued::default();
            network.inbox.borrow_mut().push_back(Packet::ToMatchmaker {
                request: ToMatchmaker::Reconfigure(ReconfigureRequest {
                    from: NodeId(1),
                    purpose: ReconfigurePurpose::Bootstrap { set, page },
                }),
                reply_to: Address::from("ctl-100"),
            });
            let clock = Ticking {
                now: std::cell::Cell::new(std::time::Duration::ZERO),
                left: std::cell::Cell::new(0),
            };
            let run = run_matchmaker(config, id, Formatted, &network, &clock);
            let polled = pin!(run)
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()));
            assert!(polled.is_pending(), "the matchmaker runs on");
            let packets = network.sent.0.borrow();
            packets
                .iter()
                .any(|(_, packet)| matches!(packet, Packet::FromMatchmaker(_)))
        };
        let answers = |config: &JournalConfig, id: MatchmakerId| offered(config, id, 1);
        assert!(
            answers(&config, MatchmakerId(3)),
            "a spare takes the bootstrap"
        );
        assert!(
            offered(&config, MatchmakerId(0), 2),
            "a member takes a later seat"
        );
        config.leave_matchmaker(MatchmakerId(3));
        assert!(
            !answers(&config, MatchmakerId(3)),
            "a spare that leaves takes none"
        );
        config.leave_matchmaker(MatchmakerId(0));
        assert!(
            answers(&config, MatchmakerId(0)),
            "a member that leaves keeps its seat in a handover of its set"
        );
        assert!(
            !offered(&config, MatchmakerId(0), 2),
            "a member that leaves takes no seat in a set after the next one"
        );
    }
}
