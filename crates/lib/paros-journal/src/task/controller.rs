//! The loop of a journal controller: the rules of `paros-controller` over
//! the feedback of the tasks of one journal.
//!
//! At each beat the controller ages its view, asks every node and every
//! matchmaker of the journal for its feedback ([`Packet::AskFeedback`]),
//! and evaluates the rules once. Between two beats it keeps each feedback
//! that arrives ([`Packet::Feedback`]). An order of the rules becomes the
//! call that an operator makes: a reconfiguration to the leader, a
//! retirement to the node. The controller persists nothing and sends
//! nothing else: a controller that restarts knows nothing and holds until
//! feedback arrives, and two controllers at one time are safe
//! (`paros_controller`, "Two controllers at the same time are safe").

use std::collections::BTreeSet;

use paros_consensus::NodeId;
use paros_controller::{Decision, Order, Policy, View, evaluate};

use crate::config::{Address, JournalConfig};
use crate::ports::{Clock, Network};
use crate::race::{First, first};
use crate::task::TaskError;
use crate::wire::{ClientCall, Feedback, Packet};

/// Runs a journal controller of the journal of `config` at `me`, with the
/// thresholds of `policy`, until its network fails.
///
/// The controller offers as spares the spare nodes of the journal
/// ([`JournalConfig::spares`]) that no configuration it saw named, and
/// that no matchmaker checked for a retirement. A spare that never was a
/// member hears the floor of the leader like a node that left, so only this
/// memory tells the two apart: the rules retire a node that left (rule 6 of
/// `paros_controller::rules`), and never a spare that the controller
/// offers. A controller that restarts forgets what it saw: it may offer
/// again a spare that was a member and left. That costs a lost campaign at
/// most, never safety (the module doc of `paros_controller::rules`). The
/// rules take a spare only once it answers, so a node that never answers
/// is never a spare. A node whose storage was wiped never runs under its
/// id again ([`super::run_node`]): it is silent, and the controller
/// replaces it with a spare.
///
/// # Errors
///
/// The network of the controller stopped ([`TaskError::Network`]).
///
/// # Panics
///
/// When a tunable is below its floor
/// ([`Tunables::assert_valid`](crate::config::Tunables::assert_valid)), or
/// when `policy.silent_windows` is zero.
pub async fn run_controller<N, C>(
    config: &JournalConfig,
    me: Address,
    network: N,
    clock: C,
    policy: Policy,
) -> Result<(), TaskError>
where
    N: Network,
    C: Clock,
{
    config.tunables.assert_valid();
    assert!(
        policy.silent_windows > 0,
        "a member is silent for one window at least"
    );
    let beat = config.tunables.controller_tick;
    let mut controller = Controller {
        config,
        me,
        network,
        view: View::new(),
        named: BTreeSet::new(),
        next_call: 0,
    };
    let mut next_beat = clock.now();
    loop {
        let wait = next_beat.saturating_sub(clock.now());
        // A due beat goes first: `first` polls the network before the clock,
        // so steady feedback would otherwise starve the beats.
        if wait.is_zero() {
            controller.beat(&policy).await;
            next_beat += beat;
            continue;
        }
        match first(controller.network.receive(), clock.sleep(wait)).await {
            First::Left(packet) => controller.take(packet.map_err(TaskError::Network)?),
            First::Right(()) => {
                controller.beat(&policy).await;
                next_beat += beat;
            }
        }
    }
}

/// A controller and its view.
struct Controller<'a, N> {
    config: &'a JournalConfig,
    me: Address,
    network: N,
    view: View,
    /// Every node that a configuration in a feedback named.
    named: BTreeSet<NodeId>,
    /// The id of the next call that carries an order.
    next_call: u64,
}

impl<N: Network> Controller<'_, N> {
    /// Keeps a feedback. Every other packet is not for a controller (the
    /// answer to an order included: the next feedback shows what it did).
    fn take(&mut self, packet: Packet) {
        match packet {
            Packet::Feedback(Feedback::Node(feedback))
                if self.config.nodes.contains_key(&feedback.id) =>
            {
                self.named
                    .extend(feedback.acceptors.members().iter().copied());
                let prior = feedback.leading.iter().flat_map(|leading| &leading.prior);
                for config in prior {
                    self.named.extend(config.members().iter().copied());
                }
                self.view.observe_node(feedback);
            }
            Packet::Feedback(Feedback::Matchmaker(feedback))
                if self.config.matchmakers.contains_key(&feedback.id) =>
            {
                if let Some((_, effective)) = &feedback.effective {
                    self.named.extend(effective.members().iter().copied());
                }
                self.view.observe_matchmaker(feedback);
            }
            // A feedback of a task that the journal does not have, or a
            // packet that is not a feedback.
            _ => {}
        }
    }

    /// One beat: age the view, ask every task again, and carry the order
    /// of the rules, if any.
    async fn beat(&mut self, policy: &Policy) {
        self.view.tick();
        let ask = Packet::AskFeedback {
            reply_to: self.me.clone(),
        };
        let tasks = self
            .config
            .nodes
            .values()
            .chain(self.config.matchmakers.values());
        for address in tasks {
            let _ = self.network.send(address, ask.clone()).await;
        }
        let spares = self.spares();
        if let Decision::Order(order) = evaluate(&self.view, &spares, policy) {
            self.carry(order).await;
        }
    }

    /// The nodes that the controller offers to replace a silent member:
    /// the spares of the journal that no configuration it saw named, and
    /// that no matchmaker checked for a retirement.
    fn spares(&self) -> Vec<NodeId> {
        let checked = |id: &NodeId| {
            self.view
                .nodes()
                .get(id)
                .is_some_and(|aged| aged.feedback.retire_mark.checked)
        };
        let spares: Vec<NodeId> = self
            .config
            .spares()
            .into_iter()
            .filter(|id| !self.named.contains(id) && !checked(id))
            .collect();
        assert!(
            spares.iter().all(|id| !self.named.contains(id)),
            "a spare was never named by a configuration"
        );
        spares
    }

    /// Sends the call that carries `order` to the node that carries it.
    async fn carry(&mut self, order: Order) {
        let (to, call) = match order {
            Order::Reconfigure {
                leader,
                since,
                config,
                ..
            } => (
                leader,
                ClientCall::Reconfigure {
                    since,
                    members: config.members().to_vec(),
                },
            ),
            Order::Retire { node, .. } => (node, ClientCall::Retire),
        };
        let Some(address) = self.config.nodes.get(&to) else {
            return;
        };
        let packet = Packet::Call {
            reply_to: self.me.clone(),
            id: self.next_call,
            call,
        };
        self.next_call += 1;
        let _ = self.network.send(address, packet).await;
    }
}
