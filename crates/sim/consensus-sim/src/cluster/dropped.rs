//! The record that a handover drops, a script of a [`Steer::HeldCheck`]
//! walk in the chaos and in the quiet phase (#2109 (a node keeps a stale refusal)).
//!
//! A retirement check of a spare reaches two matchmakers of three and ends
//! with a restart of the spare. A leader, `heard`, moves the journal onto
//! the spare, and the two refuse the move. An owner then hands the set over to
//! itself, and the network loses the `Stop`s to one of the two, so the third
//! matchmaker is in the stop quorum and the new set holds no record of the
//! check (M2 of `docs/design/paper-departures.md`). The spare is a spare again (M3), and
//! `heard` moves the journal onto it: the judge
//! [`REFUSED_BY_A_QUORUM`](crate::oracle::retired::REFUSED_BY_A_QUORUM)
//! fails when it still refuses.
//!
//! Each step is a legal fault or a move of the operator. A step that the
//! faults made impossible ends the script, and a later beat starts it again.

use std::collections::BTreeSet;

use moonpool_walk::{Cx, Phase, sometimes};
use paros_consensus::NodeId;
use paros_consensus::matchmaker::{MatchOutcome, MatchRefusal, MatchReply, ReconfigurePurpose};
use paros_consensus::membership::{MatchmakerGeneration, MatchmakerId, MatchmakerSet};

use super::{Cluster, ClusterEvent, Mutant, Party, Steer, Wire, reach};

/// Where the script is.
#[derive(Clone, Debug, Default)]
pub(super) enum Dropped {
    /// Not started.
    #[default]
    Waits,
    /// `spare` asks its check, and the network loses each ask to `missed`.
    Checks {
        spare: NodeId,
        missed: MatchmakerId,
        set: MatchmakerSet,
    },
    /// `heard` asked the move onto `spare`, and got the `refusals`.
    Refused {
        spare: NodeId,
        heard: NodeId,
        set: MatchmakerSet,
        refusals: Vec<MatchReply>,
    },
    /// An owner hands the set over, and `silent`, which refused, hears no
    /// `Stop`.
    HandsOver {
        silent: MatchmakerId,
        spare: NodeId,
        heard: NodeId,
        old: MatchmakerGeneration,
        refusals: Vec<MatchReply>,
    },
    /// `heard` moved onto the spare that the handover freed.
    Done,
}

/// What a beat of the last step did.
enum Moved {
    /// It is not time yet.
    Waits,
    /// The chaos made the step impossible: the script starts again.
    Again,
    /// `heard` moved the journal onto the spare.
    Done,
}

impl Cluster {
    /// One beat of the script.
    pub(super) fn tick_dropped(&mut self, cx: &mut Cx<'_, Self>) {
        if self.flavor.steer != Steer::HeldCheck {
            return;
        }
        if cx.phase() == Phase::Settle {
            self.dropped = Dropped::Done;
            return;
        }
        self.dropped = match std::mem::take(&mut self.dropped) {
            Dropped::Waits => self.check_a_spare(cx),
            Dropped::Checks { spare, missed, set } => self.refuse_a_move(spare, missed, set, cx),
            Dropped::Refused {
                spare,
                heard,
                set,
                refusals,
            } => self.replace_a_refuser(spare, heard, set, refusals, cx),
            Dropped::HandsOver {
                silent,
                spare,
                heard,
                old,
                refusals,
            } => match self.move_again(spare, heard, old, &refusals, cx) {
                Moved::Waits => Dropped::HandsOver {
                    silent,
                    spare,
                    heard,
                    old,
                    refusals,
                },
                Moved::Again => Dropped::Waits,
                Moved::Done => Dropped::Done,
            },
            Dropped::Done => Dropped::Done,
        };
    }

    /// Whether the network loses `wire` on its way to `to`: the ask of the
    /// check that must not complete, or a `Stop` to the silent matchmaker.
    pub(super) fn loses_the_check(&self, to: &Party, wire: &Wire) -> bool {
        match (&self.dropped, to, wire) {
            (Dropped::Checks { spare, missed, .. }, Party::Matchmaker(id), Wire::Match(ask)) => {
                id == missed && ask.from == *spare && ask.purpose.retire_watermark().is_some()
            }
            (
                Dropped::HandsOver { silent, .. },
                Party::Matchmaker(id),
                Wire::Reconfigure(request),
            ) => id == silent && matches!(request.purpose, ReconfigurePurpose::Stop { .. }),
            _ => false,
        }
    }

    /// Node `id` hears `reply`: keep it when it refuses the move.
    pub(super) fn hears_a_refusal(&mut self, id: NodeId, reply: &MatchReply) {
        if let Dropped::Refused {
            spare,
            heard,
            set,
            refusals,
        } = &mut self.dropped
            && id == *heard
            && reply.generation == set.generation
            && reply.outcome == MatchOutcome::Refused(MatchRefusal::Retired { node: *spare })
            && refusals.iter().all(|r| r.matchmaker != reply.matchmaker)
        {
            refusals.push(reply.clone());
        }
    }

    /// Node `id` crashed: it forgot the refusals, or its open check.
    pub(super) fn forgets_the_script(&mut self, id: NodeId) {
        if matches!(
            &self.dropped,
            Dropped::Checks { spare: node, .. }
                | Dropped::Refused { heard: node, .. }
                | Dropped::HandsOver { heard: node, .. } if *node == id
        ) {
            self.dropped = Dropped::Waits;
        }
    }

    /// The matchmakers of `set` that run, serve it and hold `node` retired.
    fn retired_at(&self, set: &MatchmakerSet, node: NodeId) -> BTreeSet<MatchmakerId> {
        set.members()
            .iter()
            .copied()
            .filter(|id| {
                self.matchmaker(*id).live.as_ref().is_some_and(|m| {
                    let feedback = m.feedback();
                    feedback.active && feedback.set == *set && feedback.retired.contains(&node)
                })
            })
            .collect()
    }

    /// The set in force, when its three members run and serve it.
    fn whole_set(&self) -> Option<MatchmakerSet> {
        let set = self.set_in_force()?;
        let whole = set.members().len() == 3 && set.members().iter().all(|m| self.serves(*m, &set));
        whole.then_some(set)
    }

    /// A spare that no matchmaker holds retired asks its check, on the floor
    /// that the leader made effective.
    fn check_a_spare(&mut self, cx: &mut Cx<'_, Self>) -> Dropped {
        let (&[leader], Some(set)) = (self.leaders().as_slice(), self.whole_set()) else {
            return Dropped::Waits;
        };
        let node = self.node(leader).live.as_ref().expect("a leader runs");
        let Some((floor, _)) = node.gc_effective() else {
            return Dropped::Waits;
        };
        let members = node.acceptors().members().to_vec();
        let spares: Vec<NodeId> = self
            .pool
            .iter()
            .copied()
            .filter(|id| !members.contains(id) && self.checking != Some(*id))
            .filter(|id| !self.asked_names(*id, floor))
            .filter(|id| {
                let node = self.node(*id).live.as_ref();
                node.is_some_and(|node| !node.retire_mark().checked)
            })
            .filter(|id| self.retired_at(&set, *id).is_empty())
            .collect();
        let Some(&spare) = cx.rng().pick(&spares) else {
            return Dropped::Waits;
        };
        let missed = *cx.rng().pick(set.members()).expect("a set has members");
        self.publish_to_node(&set, spare, cx);
        let Some(node) = self.node_mut(spare).live.as_mut() else {
            return Dropped::Waits;
        };
        if !node.check_retirement(floor) {
            return Dropped::Waits;
        }
        // The first asks leave now: the network loses the one to `missed`.
        self.drain_node(spare, cx);
        if self.node(spare).live.is_none() {
            // The write before the asks crashed it.
            return Dropped::Waits;
        }
        Dropped::Checks { spare, missed, set }
    }

    /// Once the two other matchmakers hold the spare retired, it restarts,
    /// which ends its check, and the leader moves the journal onto it.
    fn refuse_a_move(
        &mut self,
        spare: NodeId,
        missed: MatchmakerId,
        set: MatchmakerSet,
        cx: &mut Cx<'_, Self>,
    ) -> Dropped {
        if self.whole_set().as_ref() != Some(&set) || self.node(spare).live.is_none() {
            return Dropped::Waits;
        }
        let holders = self.retired_at(&set, spare);
        if holders.contains(&missed) {
            return Dropped::Waits;
        }
        let &[heard] = self.leaders().as_slice() else {
            return Dropped::Checks { spare, missed, set };
        };
        let leader = self.node(heard).live.as_ref().expect("a leader runs");
        if holders.len() < 2
            || leader.matchmaking_pending()
            || leader.matchmaker_set() != Some(&set)
            || !leader.pool().contains(&spare)
        {
            return Dropped::Checks { spare, missed, set };
        }
        self.crash_node(spare, cx);
        cx.crashed(&Party::Node(spare));
        cx.drop_where(|envelope| {
            matches!(&envelope.msg, Wire::Match(request)
                if request.from == spare && request.purpose.retire_watermark().is_some())
        });
        self.boot_node(spare, true, cx);
        if !self.move_onto(heard, spare, cx) || self.node(heard).live.is_none() {
            // No move started, or the write of the move crashed the leader.
            return Dropped::Waits;
        }
        Dropped::Refused {
            spare,
            heard,
            set,
            refusals: Vec::new(),
        }
    }

    /// Once two matchmakers refused the move, an owner hands the set over to
    /// itself, and one of the two hears no `Stop`.
    fn replace_a_refuser(
        &mut self,
        spare: NodeId,
        heard: NodeId,
        set: MatchmakerSet,
        refusals: Vec<MatchReply>,
        cx: &mut Cx<'_, Self>,
    ) -> Dropped {
        if self.set_in_force().as_ref() != Some(&set) {
            return Dropped::Waits;
        }
        let Some(node) = self.node(heard).live.as_ref() else {
            return Dropped::Waits;
        };
        if refusals.len() < 2 && !node.matchmaking_pending() {
            // The campaign ended before the second refusal came.
            return Dropped::Waits;
        }
        if refusals.len() < 2 || self.whole_set().is_none() || self.idle_owner().is_none() {
            return Dropped::Refused {
                spare,
                heard,
                set,
                refusals,
            };
        }
        let silent = cx.rng().pick(&refusals).expect("two refusals").matchmaker;
        self.carry_handover(&set, set.members().to_vec(), cx);
        Dropped::HandsOver {
            silent,
            spare,
            heard,
            old: set.generation,
            refusals,
        }
    }

    /// Once `heard` believes a later set, it moves the journal onto the
    /// spare, unless a matchmaker of the set holds the spare retired.
    fn move_again(
        &mut self,
        spare: NodeId,
        heard: NodeId,
        old: MatchmakerGeneration,
        refusals: &[MatchReply],
        cx: &mut Cx<'_, Self>,
    ) -> Moved {
        let Some(node) = self.node(heard).live.as_ref() else {
            return Moved::Again;
        };
        let set = node.matchmaker_set().expect("a walk with matchmakers");
        if set.generation == old || self.set_in_force().as_ref() != Some(set) {
            return Moved::Waits;
        }
        let set = set.clone();
        if !self.retired_at(&set, spare).is_empty()
            || self.retired.contains(&spare)
            || self.checking == Some(spare)
        {
            return Moved::Again;
        }
        let node = self.node_mut(heard).live.as_mut().expect("it runs");
        if !node.is_leader() {
            if !node.matchmaking_pending() && cx.rng().chance(1, 4) {
                node.campaign();
                self.drain_node(heard, cx);
            }
            return Moved::Waits;
        }
        if node.matchmaking_pending() {
            return Moved::Waits;
        }
        if node.acceptors().contains(spare) {
            return Moved::Done;
        }
        if self.flavor.mutant == Some(Mutant::KeepsRefusals) {
            // The planted bug: the refusals of the old set count in the new
            // one.
            cx.record(ClusterEvent::Planted);
            let node = self.node_mut(heard).live.as_mut().expect("it runs");
            for refusal in refusals {
                let _ = node.step_matchmaker(MatchReply {
                    generation: set.generation,
                    ..refusal.clone()
                });
            }
        }
        let moved = self.move_onto(heard, spare, cx);
        sometimes!(moved, reach::FREED_SPARE);
        Moved::Done
    }

    /// `leader` moves the journal to its configuration with `spare` in the
    /// place of another member. Returns whether the move started.
    fn move_onto(&mut self, leader: NodeId, spare: NodeId, cx: &mut Cx<'_, Self>) -> bool {
        let node = self.node(leader).live.as_ref().expect("a leader runs");
        let mut members = node.acceptors().members().to_vec();
        let Some(out) = members.iter().position(|id| *id != leader) else {
            return false;
        };
        members[out] = spare;
        self.move_to(leader, members, cx).is_some()
    }
}
