//! What the owners of the matchmaker set did: each step of a handover that
//! each run of a journal controller sent, for the must-reach marks of the
//! owner (#1766 (matchmaker failure: one owner), rule 9: the owner can
//! change, run twice, and reboot during a handover).
//!
//! A run of a controller is one life of its task: from a start (a boot of
//! its process, or a restart of the task alone) to the next. The log reads
//! only the requests that a run sends to the matchmakers, and the event
//! stream for the set in force and for the matchmakers that lost their
//! store. It judges nothing:
//! each case that it sees is a mark (`assert_sometimes!`), which a night of
//! seeds must reach (`crate::must_reach`).
//!
//! The marks, each seen when a run sends the first `Chosen` of a
//! generation (a set replaced it, and the owner tells it):
//!
//! - a run that stopped after a step of a handover (the stop, the
//!   bootstrap, the decree) and a later run that finishes it: the
//!   handover ends after its owner rebooted at that step; a run that
//!   stopped while it published, and a later run that publishes again;
//! - the first stop came from one controller, and another one chose the
//!   set while the first one never did: the owner changed;
//! - two controllers bootstrapped two targets for the same set: two owners
//!   ran one handover at the same time;
//! - a member of a target lost its store after the target got its
//!   bootstrap: the handover ends all the same (rule 6), and a member of
//!   the chosen set that the owner never gave the bootstrap gets it again
//!   (#1841 (a later owner cannot bootstrap a chosen set again));
//! - the chosen set has the members of the set that it replaces: a set
//!   handed over to itself.

use std::collections::{BTreeMap, BTreeSet};

use moonpool_sim::assert_sometimes;
use paros_consensus::matchmaker::{ReconfigurePurpose, ToMatchmaker};
use paros_consensus::membership::MatchmakerId;
use paros_journal::wire::Packet;

use crate::event::{Event, MatchmakerRef, Registry};
use crate::topology::TaskId;

/// One run of a controller: its task, and the place in the event stream
/// where the run started.
pub type Run = (TaskId, usize);

/// A step of a handover that a run sent last.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Step {
    /// A stop of the old set.
    Stop,
    /// A bootstrap of a target.
    Bootstrap,
    /// A prepare or an accept of the decree.
    Decree,
    /// A `Chosen`: the run publishes the chosen set.
    Chosen,
}

/// What the runs did for the handover of one set (by the generation of
/// the set that it replaces).
#[derive(Default)]
struct Handover {
    /// The run that sent the first stop.
    first_stop: Option<Run>,
    /// The target of each run that sent a bootstrap.
    targets: BTreeMap<Run, BTreeSet<MatchmakerId>>,
    /// The place in the stream of the first bootstrap.
    first_bootstrap: Option<usize>,
    /// The runs that sent a `Chosen`.
    publishers: BTreeSet<Run>,
}

/// The log of the owners, in the state of the iteration (inside the log
/// of the controllers).
#[derive(Default)]
pub struct Owners {
    /// Each handover, by the generation of the set that it replaces.
    handovers: BTreeMap<u64, Handover>,
    /// The last step that each run sent, and the generation of its set.
    last: BTreeMap<Run, (u64, Step)>,
    /// The handovers that a run left at a step when it stopped, which a
    /// later run has not finished yet.
    left: Vec<(Run, u64, Step)>,
}

impl Owners {
    /// A run starts; `before` is the run of the same task before it,
    /// if any. A handover that `before` left at a step waits for a later
    /// run to finish it.
    pub fn start(&mut self, before: Option<Run>) {
        let Some(before) = before else {
            return;
        };
        if let Some(&(generation, step)) = self.last.get(&before) {
            self.left.push((before, generation, step));
        }
    }

    /// Run `run` sends `packet`; `registry` is the event stream.
    pub fn send(&mut self, run: Run, packet: &Packet, registry: &Registry) {
        let Packet::ToMatchmaker(ToMatchmaker::Reconfigure(request)) = packet else {
            return;
        };
        let (generation, step) = match &request.purpose {
            ReconfigurePurpose::Stop { generation } => (generation.0, Step::Stop),
            ReconfigurePurpose::Bootstrap { bootstrap } => {
                let Some(generation) = bootstrap.set.generation.0.checked_sub(1) else {
                    return;
                };
                let handover = self.handovers.entry(generation).or_default();
                handover
                    .targets
                    .entry(run)
                    .or_insert_with(|| bootstrap.set.members().iter().copied().collect());
                handover.first_bootstrap.get_or_insert(registry.len());
                (generation, Step::Bootstrap)
            }
            ReconfigurePurpose::DecreePrepare { generation, .. }
            | ReconfigurePurpose::DecreeAccept { generation, .. } => (generation.0, Step::Decree),
            ReconfigurePurpose::Chosen {
                generation,
                successor,
            } => {
                let members: BTreeSet<MatchmakerId> = successor.members().iter().copied().collect();
                self.chosen(run, generation.0, &members, registry);
                (generation.0, Step::Chosen)
            }
        };
        let handover = self.handovers.entry(generation).or_default();
        if step == Step::Stop {
            handover.first_stop.get_or_insert(run);
        }
        self.last.insert(run, (generation, step));
    }

    /// Run `run` tells a matchmaker that `members` replaced the set of
    /// `generation`.
    fn chosen(
        &mut self,
        run: Run,
        generation: u64,
        members: &BTreeSet<MatchmakerId>,
        registry: &Registry,
    ) {
        let first = {
            let handover = self.handovers.entry(generation).or_default();
            let first = handover.publishers.is_empty();
            handover.publishers.insert(run);
            first
        };
        self.finish_left(run, generation);
        if !first {
            return;
        }
        let handover = &self.handovers[&generation];
        if let Some(stopper) = handover.first_stop
            && stopper.0 != run.0
            && !handover.publishers.iter().any(|other| other.0 == stopper.0)
        {
            assert_sometimes!(true, "journal-sim: another controller ends a handover");
        }
        let targets: BTreeSet<&BTreeSet<MatchmakerId>> = handover.targets.values().collect();
        let tasks: BTreeSet<TaskId> = handover.targets.keys().map(|run| run.0).collect();
        if targets.len() > 1 && tasks.len() > 1 {
            assert_sometimes!(
                true,
                "journal-sim: two controllers run one handover, two targets"
            );
        }
        if let Some(from) = handover.first_bootstrap {
            let named: BTreeSet<u64> = handover.targets.values().flatten().map(|id| id.0).collect();
            let lost = registry.since(from).iter().any(|event| {
                matches!(event.event, Event::MatchmakerLost { matchmaker: MatchmakerRef(id) }
                    if named.contains(&id))
            });
            if lost {
                assert_sometimes!(
                    true,
                    "journal-sim: a handover ends after a target member is lost"
                );
            }
        }
        let in_force: BTreeSet<u64> = registry
            .matchmakers_in_force()
            .iter()
            .map(|member| member.0)
            .collect();
        let chosen: BTreeSet<u64> = members.iter().map(|id| id.0).collect();
        if !in_force.is_empty() && in_force == chosen {
            assert_sometimes!(true, "journal-sim: a matchmaker set hands over to itself");
        }
    }

    /// Run `run` sent a `Chosen` for the set of `generation`: each handover
    /// of that set that an earlier run left at a step ends.
    fn finish_left(&mut self, run: Run, generation: u64) {
        let (done, left): (Vec<_>, Vec<_>) = self
            .left
            .drain(..)
            .partition(|(before, at, _)| *at == generation && *before != run);
        self.left = left;
        for (_, _, step) in done {
            match step {
                Step::Stop => assert_sometimes!(
                    true,
                    "journal-sim: handover ends after an owner reboot at the stop"
                ),
                Step::Bootstrap => assert_sometimes!(
                    true,
                    "journal-sim: handover ends after an owner reboot at bootstrap"
                ),
                Step::Decree => assert_sometimes!(
                    true,
                    "journal-sim: handover ends after an owner reboot at the decree"
                ),
                Step::Chosen => assert_sometimes!(
                    true,
                    "journal-sim: a publication goes on after its owner stopped"
                ),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Owners, Step};
    use crate::topology::TaskId;

    #[test]
    fn a_run_that_stops_leaves_its_step_to_the_next_run() {
        let mut owners = Owners::default();
        let run = (TaskId(9), 0);
        owners.last.insert(run, (3, Step::Decree));
        owners.start(Some(run));
        assert_eq!(owners.left, vec![(run, 3, Step::Decree)]);
        owners.finish_left((TaskId(9), 40), 2);
        assert_eq!(owners.left.len(), 1, "another set leaves it waiting");
        owners.finish_left((TaskId(10), 50), 3);
        assert!(owners.left.is_empty(), "a later run ends it");
    }
}
