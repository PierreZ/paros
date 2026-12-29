//! Which tasks of the journal run on a dead machine (#2286 (replace dead roles), #2374
//! (every wait counts only silence)). The journal controller moves none of them
//! itself, because it knows no machine: it tells its program ([`super::Observer`]), and
//! the cell books another one.
//!
//! The failure detector of the network says it ([`Network::is_dead`]), and nothing else
//! does: a task that is only slow is never silent. The asks of each beat keep the
//! detector awake, because it knows nothing of an address that gets no packet.
//!
//! A task with no store moves at the first beat that finds its machine dead. One with a store
//! waits for [`Tunables::replica_silence`]: its machine can come back with the data. The
//! controller counts the beats in a row that find the machine dead, so a
//! controller that did not run counts nothing for that time.
//!
//! [`Network::is_dead`]: crate::ports::Network::is_dead

use std::collections::BTreeMap;

use crate::config::{Role, Tunables};

/// The tasks that a journal controller finds silent, each with the generation of its
/// place ([`Place::generation`](crate::config::Place::generation)): the machine
/// that a new one replaces. A node and a matchmaker have one place for ever.
pub type Silent = BTreeMap<Role, u64>;

/// A task whose machine is dead.
#[derive(Clone, Copy, Debug)]
struct Dead {
    /// The generation of its place.
    generation: u64,
    /// The beats in a row that found it dead.
    beats: u64,
}

/// The tasks whose machine was dead at the last beat.
#[derive(Debug, Default)]
pub(super) struct Silence(BTreeMap<Role, Dead>);

/// The beats that find the machine of `role` dead before `role` is silent.
fn beats(tunables: &Tunables, role: Role) -> u64 {
    match role {
        Role::Replica(_) | Role::Node(_) | Role::Matchmaker(_) => {
            let beat = tunables.controller_tick.as_nanos();
            let beats = tunables.replica_silence.as_nanos().div_ceil(beat);
            u64::try_from(beats).unwrap_or(u64::MAX)
        }
        _ => 1,
    }
}

impl Silence {
    /// One beat finds the machine of `role`, at its place of `generation`, dead or not.
    pub(super) fn finds(&mut self, role: Role, generation: u64, is_dead: bool) {
        let before = self.0.remove(&role);
        if is_dead {
            let before = before.filter(|dead| dead.generation == generation);
            let beats = before.map_or(1, |dead| dead.beats.saturating_add(1));
            self.0.insert(role, Dead { generation, beats });
        }
    }

    /// The tasks whose machine is dead for long enough.
    pub(super) fn silent(&self, tunables: &Tunables) -> Silent {
        let silent = self.0.iter();
        let silent = silent.filter(|(role, dead)| dead.beats >= beats(tunables, **role));
        silent
            .map(|(role, dead)| (*role, dead.generation))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use paros_consensus::NodeId;

    use super::*;

    const BATCHER: Role = Role::Batcher(0);
    const REPLICA: Role = Role::Replica(1);

    /// A replica is silent after 10 beats.
    fn tunables() -> Tunables {
        Tunables {
            controller_tick: Duration::from_millis(250),
            replica_silence: Duration::from_millis(2500),
            ..Tunables::DEFAULT
        }
    }

    #[test]
    fn a_task_with_no_store_is_silent_at_once_and_one_with_a_store_later() {
        let roles = [
            BATCHER,
            REPLICA,
            Role::Node(NodeId(1)),
            Role::ProxyLeader(0),
        ];
        let mut silence = Silence::default();
        let mut first = BTreeMap::new();
        for beat in 1..=12 {
            for role in roles {
                silence.finds(role, 1, role != Role::ProxyLeader(0));
            }
            for role in silence.silent(&tunables()).into_keys() {
                first.entry(role).or_insert(beat);
            }
        }
        let expected = [(BATCHER, 1), (REPLICA, 10), (Role::Node(NodeId(1)), 10)];
        assert_eq!(first, expected.into());
    }

    #[test]
    fn a_machine_that_comes_back_and_a_new_place_start_the_count_again() {
        let mut silence = Silence::default();
        let mut finds = |beats, generation, is_dead| {
            for _ in 0..beats {
                silence.finds(REPLICA, generation, is_dead);
            }
            silence.silent(&tunables()).get(&REPLICA).copied()
        };
        assert_eq!(finds(9, 1, true), None);
        assert_eq!(finds(1, 1, false), None);
        assert_eq!(finds(9, 1, true), None);
        assert_eq!(finds(1, 1, true), Some(1));
        assert_eq!(finds(9, 2, true), None, "another machine has the place");
        assert_eq!(finds(1, 2, true), Some(2));
        assert_eq!(finds(1, 2, false), None);
    }
}
