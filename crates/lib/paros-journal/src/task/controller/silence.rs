//! Which helpers and replicas of the journal do not answer: the journal
//! controller is the one judge of their silence (#2286 (replace dead
//! roles)). It moves nothing itself, because it knows no machine: it tells
//! its program ([`super::Observer`]), and the cell books another one.
//!
//! The controller asks each of them for its feedback at each beat, as it
//! asks a node, and counts the asks since the last one that the task
//! answered. It counts asks and reads no clock: a controller that did not
//! run for a while sent no ask, so the tasks owe it no answer for that time.
//! A run that starts counts from its first ask, so it calls nothing silent
//! before a whole window of its own.

use std::collections::BTreeMap;

use crate::config::{JournalConfig, Role, Tunables};

/// The batchers, the unbatchers, the proxy leaders and the replicas that a
/// journal controller finds silent, each with the generation of its place
/// ([`Place::generation`](crate::config::Place::generation)): the machine
/// that a new one replaces.
pub type Silent = BTreeMap<Role, u64>;

/// The last sign of life of one task.
#[derive(Clone, Copy, Debug)]
struct Heard {
    /// The generation of the place that the asks go to.
    generation: u64,
    /// The newest ask that the task there answered, or the ask before the
    /// first one that went there.
    ask: u64,
}

/// What a controller heard of each task that it judges.
#[derive(Debug, Default)]
pub(super) struct Silence(BTreeMap<Role, Heard>);

/// The asks with no answer after which `role` is silent: those of its window
/// ([`Tunables::helper_silence`], [`Tunables::replica_silence`]).
fn asks(tunables: &Tunables, role: Role) -> u64 {
    let window = match role {
        Role::Replica(_) => tunables.replica_silence,
        _ => tunables.helper_silence,
    };
    let beat = tunables.controller_tick.as_nanos();
    u64::try_from(window.as_nanos().div_ceil(beat)).unwrap_or(u64::MAX)
}

/// Whether the controller judges `role` here: the rules judge the nodes and
/// the matchmakers, and no controller judges a controller.
fn judged(role: Role) -> bool {
    match role {
        Role::Batcher(_) | Role::Unbatcher(_) | Role::ProxyLeader(_) | Role::Replica(_) => true,
        Role::Node(_) | Role::Matchmaker(_) | Role::Controller(_) => false,
    }
}

impl Silence {
    /// `role` answered the ask `ask` from its place of `generation`. An
    /// answer from an older place says nothing of the task that has the place
    /// now, and a late answer to an old ask says nothing of now.
    pub(super) fn heard(&mut self, role: Role, generation: u64, ask: u64) {
        if let Some(heard) = self.0.get_mut(&role)
            && generation >= heard.generation
        {
            heard.ask = heard.ask.max(ask);
        }
    }

    /// Every task that the controller judges. The ask `ask` goes to each of
    /// them next, at the place that it has when the packet leaves. A task at
    /// a new place gets a whole window.
    pub(super) fn asks(&mut self, config: &JournalConfig, ask: u64) -> Vec<Role> {
        let tasks = config.tasks().into_iter().map(|(role, _)| role);
        let places = tasks
            .filter(|role| judged(*role))
            .filter_map(|role| Some((role, config.place(role)?)));
        let mut to = Vec::new();
        for (role, place) in places {
            let new = Heard {
                generation: place.generation,
                ask: ask.saturating_sub(1),
            };
            let heard = self.0.entry(role).or_insert(new);
            if heard.generation < new.generation {
                *heard = new;
            }
            to.push(role);
        }
        to
    }

    /// The tasks that left a whole window of asks with no answer, when
    /// `asked` is the last ask that went out. The answers to that one are
    /// still on their way.
    pub(super) fn silent(&self, tunables: &Tunables, asked: u64) -> Silent {
        let silent = self.0.iter().filter(|(role, heard)| {
            let owed = asked.saturating_sub(1).saturating_sub(heard.ask);
            owed >= asks(tunables, **role)
        });
        silent
            .map(|(role, heard)| (*role, heard.generation))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use paros_consensus::NodeId;
    use paros_consensus::journal::JournalId;
    use paros_consensus::membership::MatchmakerId;

    use super::*;
    use crate::config::{Address, Place};

    const BATCHER: Role = Role::Batcher(0);
    const REPLICA: Role = Role::Replica(1);

    /// A journal with two of each role, whose helpers are silent after 4
    /// asks and whose replicas are silent after 10.
    fn journal() -> JournalConfig {
        let two = |name: &str| [0, 1].map(|index| Address(format!("{name}-{index}")));
        let nodes = [1, 2, 3].map(|n| (NodeId(n), Address(format!("node-{n}"))));
        let matchmakers = [(MatchmakerId(0), Address::from("mm-0"))];
        let mut config = JournalConfig::new(JournalId(1), nodes, matchmakers)
            .with_batchers(two("batcher"), two("unbatcher"))
            .with_proxy_leaders(two("proxy"))
            .with_replicas(two("replica"));
        config.tunables.controller_tick = Duration::from_millis(250);
        config.tunables.helper_silence = Duration::from_secs(1);
        config.tunables.replica_silence = Duration::from_millis(2500);
        config
    }

    #[test]
    fn a_task_is_silent_after_its_window_of_asks() {
        let config = journal();
        let mut silence = Silence::default();
        let mut first = BTreeMap::new();
        for ask in 100..120 {
            assert_eq!(
                silence.asks(&config, ask).len(),
                8,
                "the nodes are not here"
            );
            for role in silence.silent(&config.tunables, ask).into_keys() {
                first.entry(role).or_insert(ask - 100);
            }
            for role in [Role::Batcher(1), Role::Replica(0)] {
                silence.heard(role, 1, ask);
            }
        }
        // Asks 0 to 3 had no answer when ask 4 goes out.
        let silent = [
            BATCHER,
            Role::Unbatcher(0),
            Role::Unbatcher(1),
            Role::ProxyLeader(0),
            Role::ProxyLeader(1),
        ];
        let mut expected: BTreeMap<Role, u64> = silent.map(|role| (role, 4)).into();
        expected.insert(REPLICA, 10);
        assert_eq!(first, expected);
    }

    #[test]
    fn a_task_at_a_new_place_gets_a_whole_window() {
        let config = journal();
        let mut silence = Silence::default();
        for ask in 1..=5 {
            silence.asks(&config, ask);
        }
        assert_eq!(silence.silent(&config.tunables, 5).get(&BATCHER), Some(&1));

        let place = Place {
            generation: 2,
            address: Address::from("another machine"),
        };
        assert!(config.move_helper(BATCHER, place));
        assert!(silence.asks(&config, 6).contains(&BATCHER));
        for ask in 7..=9 {
            silence.asks(&config, ask);
            // The old task runs still: it does not hide the new one.
            silence.heard(BATCHER, 1, ask);
            assert_eq!(silence.silent(&config.tunables, ask).get(&BATCHER), None);
        }
        silence.asks(&config, 10);
        assert_eq!(silence.silent(&config.tunables, 10).get(&BATCHER), Some(&2));
        silence.heard(BATCHER, 2, 10);
        assert_eq!(silence.silent(&config.tunables, 10).get(&BATCHER), None);
        // A late answer to an older ask takes nothing back.
        silence.heard(BATCHER, 2, 3);
        assert_eq!(silence.silent(&config.tunables, 10).get(&BATCHER), None);
    }
}
