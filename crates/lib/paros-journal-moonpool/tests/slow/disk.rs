//! A leader on a hard disk beats while it waits for the disk, and a follower
//! answers, under moonpool-sim.
//!
//! A hard disk makes about 120 operations each second, and one call of a store
//! is many of them: a commit, or a scrub that reads one small batch after the
//! other. Such a call outlasts the election timeout of the followers, and the
//! node is one task, which waits for it. So the leader repeats its beat meanwhile
//! (`Tunables::repeated_beats`), and a follower repeats its last answer: a leader
//! that misses the answers of a member reports it silent, and the controller
//! replaces it.
//!
//! No disk and no connection fails: the disks are only slow. In some seeds a fault
//! site of moonpool-rpc refuses requests, so some messages are lost. A program
//! writes one record after the other for a minute. The judge stands at the network
//! of each node: from its first beat at a ballot until it leaves that ballot, a
//! leader must not be silent for half of the shortest election timeout. It leaves
//! the ballot when it asks for a new round, or when it hears a ballot of another
//! node: that last silence counts too, since it is the one that can cost the
//! journal. It also leaves it when two things happen after its last beat. First,
//! an acceptor refuses that ballot (a `Nack`) above its floor: so the acceptor
//! promised a higher ballot. Second, the node stops leading: the core deposes a
//! leader on a refusal of its work in flight, as frankenpaxos leaves its round on
//! an `AcceptorNack`. The node says itself that it stops leading, with the level
//! `paros.journal.leads` ([`Leads`]). Its silence then counts up to that moment.
//! A refusal that does not depose the leader changes nothing.
//!
//! The control is a leader that repeats no beat: the judge is red on every seed.
//! A second judge stands there for the followers: between two answers at one
//! ballot, a follower must not be silent for the shortest election timeout, which
//! is the least window in which a leader counts the answers. Its control is a
//! follower that repeats no answer.
//!
//! The judge does not count the leaders: the judge of [`crate::large`] does. It is
//! strict for a leader that resigns with no refusal, as on a window with no
//! quorum: its silence is red.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use moonpool_sim::{
    Chaos, ChaosMode, SimContext, SimTimeProvider, SimulationBuilder, SimulationReport,
    StorageConfiguration, TimeProvider,
};
use paros_consensus::Ballot;
use paros_consensus::Slot;
use paros_consensus::contract::message::Message;
use paros_consensus::matchmaker::ToMatchmaker;
use paros_journal::config::Tunables;
use paros_journal::numbers::LEADS;
use paros_journal::wire::Packet;
use paros_metrics::{Definition, Metrics};

use crate::{Case, Judges, Machine, Program, assert_red};

/// The operations that a hard disk makes in one second.
const HARD_DISK: u64 = 120;

/// What the judge knows of the turn of one node at the highest ballot that the
/// node used or heard.
#[derive(Debug, Default)]
struct Turn {
    ballot: Ballot,
    /// When the node beat last at `ballot`, if it leads there.
    beat: Option<Duration>,
    /// Whether an acceptor refused `ballot` above its floor after that beat.
    refused: bool,
    /// When the node stopped leading after that refusal.
    deposed: Option<Duration>,
}

impl Turn {
    /// The node beats at `ballot` (`beats`), or leaves a lower ballot for it, at
    /// `now`. The result is the ballot that the node led until now and the
    /// silence of the node there.
    fn moves(&mut self, ballot: Ballot, beats: bool, now: Duration) -> Option<(Ballot, Duration)> {
        let led = self.ballot;
        // A move of a leader asks at the next step of its ballot, and the
        // leader beats at the step before until then.
        let same = (ballot.round, ballot.node) == (led.round, led.node);
        if ballot < led || (same && !beats) {
            return None;
        }
        let silent = self.beat.map(|at| {
            // A leader that a refusal deposed left its ballot at that moment.
            let left = if beats {
                now
            } else {
                self.deposed.unwrap_or(now)
            };
            (led, left.saturating_sub(at))
        });
        *self = Self {
            ballot,
            beat: beats.then_some(now),
            ..Self::default()
        };
        silent
    }

    /// An acceptor with the floor `floor` refuses `ballot` at `slot`. Below the
    /// floor, the refusal says nothing of the promise of the acceptor.
    fn refused(&mut self, ballot: Ballot, slot: Slot, floor: Slot) {
        if ballot == self.ballot && self.beat.is_some() && slot >= floor {
            self.refused = true;
        }
    }

    /// The node stops leading at `now`.
    fn stops_leading(&mut self, now: Duration) {
        if self.refused && self.deposed.is_none() {
            self.deposed = Some(now);
        }
    }
}

/// The judges of the beats and of the answers of one node.
pub(super) struct Beats {
    time: SimTimeProvider,
    longest: Duration,
    /// The turn of the node.
    seen: Mutex<Turn>,
    /// The ballot of the last answer to a beat of the node, and when it left.
    answered: Mutex<(Ballot, Duration)>,
    judges: Judges,
}

impl Beats {
    /// `longest` is the silence of a leader that is too long.
    pub(super) fn new(judges: Judges, ctx: &SimContext, longest: Duration) -> Self {
        Self {
            time: ctx.time().clone(),
            longest,
            seen: Mutex::default(),
            answered: Mutex::default(),
            judges,
        }
    }

    /// The node answers a beat of `ballot`: it was not silent for too long since
    /// its last answer there. A silence that no later answer at that ballot ends
    /// is not judged here: the follower may have no leader then.
    fn judge_answer(&self, ballot: Ballot) {
        if !matches!(self.judges, Judges::Beats | Judges::Followers) {
            return;
        }
        let now = self.time.now();
        let mut answered = self.answered.lock().expect("no judge panics but this one");
        let (last, at) = std::mem::replace(&mut *answered, (ballot, now));
        let silent = now.saturating_sub(at);
        assert!(
            last != ballot || silent < self.longest * 2,
            "a follower was silent for {silent:?} at {ballot:?}"
        );
    }

    /// The node beats at `ballot`, or it leaves a lower one for it: it was not
    /// silent for too long until now.
    fn judge(&self, ballot: Ballot, beats: bool) {
        if !matches!(self.judges, Judges::Beats | Judges::Leaders) {
            return;
        }
        let mut seen = self.seen.lock().expect("no judge panics with the lock");
        let moved = seen.moves(ballot, beats, self.time.now());
        // The numbers of the node take the lock when its task unwinds.
        drop(seen);
        if let Some((led, silent)) = moved {
            assert!(
                silent < self.longest,
                "a leader was silent for {silent:?} at {led:?}, until {ballot:?}"
            );
        }
    }

    /// The node stops leading.
    fn stops_leading(&self) {
        let mut seen = self.seen.lock().expect("no judge panics with the lock");
        seen.stops_leading(self.time.now());
    }

    /// The node sends `packet`.
    pub(super) fn sends(&self, packet: &Packet) {
        match packet {
            Packet::Peer {
                message: Message::Heartbeat { ballot, .. },
                ..
            } => self.judge(*ballot, true),
            Packet::Peer {
                message: Message::HeartbeatAck { ballot, .. },
                ..
            } => self.judge_answer(*ballot),
            Packet::ToMatchmaker {
                request: ToMatchmaker::Match(request),
                ..
            } => self.judge(request.ballot, false),
            _ => {}
        }
    }

    /// The node hears `packet`.
    pub(super) fn hears(&self, packet: &Packet) {
        match packet {
            Packet::Peer {
                message: Message::Heartbeat { ballot, .. } | Message::Prepare { ballot, .. },
                ..
            } => self.judge(*ballot, false),
            Packet::Peer {
                message:
                    Message::Nack {
                        ballot,
                        slot,
                        floor,
                        ..
                    },
                ..
            } => {
                let mut seen = self.seen.lock().expect("no judge panics with the lock");
                seen.refused(*ballot, *slot, *floor);
            }
            _ => {}
        }
    }
}

/// The numbers of one node: the judge of its beats hears when it stops leading.
#[derive(Clone)]
pub(super) struct Leads(pub(super) Arc<Beats>);

impl Metrics for Leads {
    fn add(&self, _: &'static Definition, _: &[&'static str], _: u64) {}

    fn change(&self, level: &'static Definition, _: &[&'static str], by: i64) {
        if std::ptr::eq(level, LEADS.definition()) && by < 0 {
            self.0.stops_leading();
        }
    }

    fn set(&self, _: &'static Definition, _: &[&'static str], _: u64) {}
}

/// Runs the journal on hard disks that never fail.
fn run(repeated: u64, judges: Judges, seeds: usize) -> SimulationReport {
    let case = Case {
        repeated,
        fast_leader: false,
        judges,
        record: 8,
        written: 30,
    };
    SimulationBuilder::new()
        .processes(3, move || Box::new(Machine(case)))
        .workload(Program(case))
        .enable_chaos([Chaos::Storage(ChaosMode::Random)])
        .tune_storage_chaos(|disk| {
            *disk = StorageConfiguration {
                iops: HARD_DISK,
                ..StorageConfiguration::default()
            };
        })
        .set_iterations(seeds)
        .run()
        .expect("the simulation is configured")
}

#[test]
fn a_node_beats_or_answers_while_it_waits_for_a_hard_disk() {
    let report = run(Tunables::DEFAULT.repeated_beats, Judges::Beats, 10);
    let red = &report.failure_causes;
    assert!(report.seeds_failing.is_empty(), "{red:?}");
}

/// The control: a leader that is silent while it waits for its disk.
#[test]
fn a_leader_that_repeats_no_beat_is_silent() {
    let report = run(0, Judges::Leaders, 5);
    assert_red(&report, 5, "a leader was silent");
}

/// The control: a follower that is silent while it waits for its disk.
#[test]
fn a_follower_that_repeats_no_answer_is_silent() {
    let report = run(0, Judges::Followers, 5);
    assert_red(&report, 5, "a follower was silent");
}

const MS: Duration = Duration::from_millis(1);

fn ballot(round: u64, node: u64) -> Ballot {
    Ballot::new(round, paros_consensus::NodeId(node))
}

/// A turn that a refusal ends: the silence counts up to the moment that the
/// node stops leading.
#[test]
fn a_leader_that_a_refusal_deposes_leaves_its_ballot() {
    let mut turn = Turn::default();
    assert_eq!(turn.moves(ballot(1, 1), true, 100 * MS), None);
    turn.refused(ballot(1, 1), Slot(4), Slot(0));
    turn.stops_leading(101 * MS);
    let silent = turn.moves(ballot(2, 3), false, 900 * MS);
    assert_eq!(silent, Some((ballot(1, 1), MS)));
}

/// A refusal that does not depose the leader hides none of its silence.
#[test]
fn a_refusal_that_does_not_depose_hides_no_silence() {
    let mut turn = Turn::default();
    turn.moves(ballot(1, 1), true, 100 * MS);
    turn.refused(ballot(1, 1), Slot(4), Slot(0));
    let silent = turn.moves(ballot(2, 3), false, 900 * MS);
    assert_eq!(silent, Some((ballot(1, 1), 800 * MS)));
}

/// A leader that resigns with no refusal, or after a refusal below the floor of
/// the acceptor, or of another ballot, is silent up to the next ballot.
#[test]
fn a_resignation_with_no_refusal_is_silence() {
    let refusals = [
        None,
        Some((ballot(1, 1), Slot(2), Slot(3))),
        Some((ballot(0, 2), Slot(4), Slot(0))),
    ];
    for refusal in refusals {
        let mut turn = Turn::default();
        turn.moves(ballot(1, 1), true, 100 * MS);
        if let Some((refused, slot, floor)) = refusal {
            turn.refused(refused, slot, floor);
        }
        turn.stops_leading(101 * MS);
        let silent = turn.moves(ballot(2, 3), false, 900 * MS);
        assert_eq!(silent, Some((ballot(1, 1), 800 * MS)), "{refusal:?}");
    }
}

/// A beat after a refusal starts the turn again: the refusal of the old beat
/// counts no more.
#[test]
fn a_beat_after_a_refusal_starts_the_turn_again() {
    let mut turn = Turn::default();
    turn.moves(ballot(1, 1), true, 100 * MS);
    turn.refused(ballot(1, 1), Slot(4), Slot(0));
    assert_eq!(
        turn.moves(ballot(1, 1), true, 150 * MS),
        Some((ballot(1, 1), 50 * MS))
    );
    turn.stops_leading(151 * MS);
    let silent = turn.moves(ballot(2, 3), false, 900 * MS);
    assert_eq!(silent, Some((ballot(1, 1), 750 * MS)));
}
