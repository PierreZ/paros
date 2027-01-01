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
//! journal. It also leaves it when an acceptor refuses that ballot (a `Nack`) and
//! it beats no more there: the refusal says that the acceptor promised a higher
//! ballot, so the leader can choose nothing more at its own (frankenpaxos leaves
//! its round on an `AcceptorNack`). Its silence then counts up to the first
//! refusal. A leader that beats again after a refusal did not leave, and its whole
//! silence counts. The control is a leader that repeats no beat: the judge is red on
//! every seed. A second judge stands there for the followers: between two answers
//! at one ballot, a follower must not be silent for the shortest election
//! timeout, which is the least window in which a leader counts the answers. Its
//! control is a follower that repeats no answer.
//!
//! The judge does not count the leaders: the judge of [`crate::large`] does. It is
//! strict for a leader that resigns with no refusal: no packet says so, and its
//! silence is red.

use std::sync::Mutex;
use std::time::Duration;

use moonpool_sim::{
    Chaos, ChaosMode, SimContext, SimTimeProvider, SimulationBuilder, SimulationReport,
    StorageConfiguration, TimeProvider,
};
use paros_consensus::Ballot;
use paros_consensus::contract::message::Message;
use paros_consensus::matchmaker::ToMatchmaker;
use paros_journal::config::Tunables;
use paros_journal::wire::Packet;

use crate::{Case, Judges, Machine, Program, assert_red};

/// The operations that a hard disk makes in one second.
const HARD_DISK: u64 = 120;

/// The highest ballot that one node used or heard.
#[derive(Default)]
struct Led {
    ballot: Ballot,
    /// When the node beat last at `ballot`, if it leads there.
    beat: Option<Duration>,
    /// When an acceptor first refused `ballot` after that beat.
    refused: Option<Duration>,
}

/// The judges of the beats and of the answers of one node.
pub(super) struct Beats {
    time: SimTimeProvider,
    longest: Duration,
    /// The highest ballot that the node used or heard, and what it did there.
    seen: Mutex<Led>,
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
        let now = self.time.now();
        let mut seen = self.seen.lock().expect("no judge panics but this one");
        let led = seen.ballot;
        // A move of a leader asks at the next step of its ballot, and the
        // leader beats at the step before until then.
        let same = (ballot.round, ballot.node) == (led.round, led.node);
        if ballot < led || (same && !beats) {
            return;
        }
        if let Some(at) = seen.beat {
            // A leader that beats again after a refusal did not leave its
            // ballot at the refusal.
            let left = if beats {
                now
            } else {
                seen.refused.unwrap_or(now)
            };
            let silent = left.saturating_sub(at);
            assert!(
                silent < self.longest,
                "a leader was silent for {silent:?} at {led:?}, until {ballot:?}"
            );
        }
        *seen = Led {
            ballot,
            beat: beats.then_some(now),
            refused: None,
        };
    }

    /// An acceptor refuses `ballot` to the node: if the node leads there, it
    /// may leave it now.
    fn refused(&self, ballot: Ballot) {
        let mut seen = self.seen.lock().expect("no judge panics but this one");
        if seen.ballot == ballot && seen.beat.is_some() && seen.refused.is_none() {
            seen.refused = Some(self.time.now());
        }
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
                message: Message::Nack { ballot, .. },
                ..
            } => self.refused(*ballot),
            _ => {}
        }
    }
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
