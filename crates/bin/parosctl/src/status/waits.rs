//! What the controllers of one journal do, or wait for, in the words of a person
//! and for a program.

use std::collections::BTreeMap;
use std::fmt::Display;
use std::net::SocketAddr;
use std::time::Duration;

use paros_control::cell::{Decided, MachineId};
use paros_journal::task::Kind;
use serde_json::{Value as Json, json};

use super::issue::{Issue, IssueName};
use super::views::node_word;
use super::{JournalFact, MachineState, Report};

/// One controller of a journal.
pub(super) struct Line {
    node: SocketAddr,
    /// The state of its machine.
    state: MachineState,
    /// `None` when nobody said it.
    decided: Option<Names>,
}

/// What a controller decided, with the addresses of the members that it names.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Names {
    kind: Kind,
    acceptors: Vec<String>,
    matchmakers: Vec<String>,
    lasts: Duration,
}

/// The controllers of the journal of `fact`, in the order of their addresses. A
/// controller on a machine that lost its disk is gone: it is not here.
pub(super) fn lines(fact: &JournalFact, report: &Report) -> Vec<Line> {
    let Some(description) = &fact.description else {
        return Vec::new();
    };
    let (booking, sockets) = (description.booking(), description.machines());
    let state = |on: &MachineId| {
        let mut machines = report.machines.iter().flatten();
        let line = machines.find(|line| line.id == *on);
        line.map_or(MachineState::Unknown, |line| line.state)
    };
    let nodes: BTreeMap<_, _> = booking.nodes.all().collect();
    let matchmakers: BTreeMap<_, _> = booking.matchmakers.all().collect();
    let address = |on: Option<&MachineId>| {
        let at = on.and_then(|on| sockets.get(on));
        at.map_or_else(|| "an unknown node".to_owned(), SocketAddr::to_string)
    };
    let names = |decided: &Decided| {
        let acceptors = decided.nodes.iter().map(|id| address(nodes.get(id)));
        let matchmakers = (decided.matchmakers.iter()).map(|id| address(matchmakers.get(id)));
        Names {
            kind: decided.kind,
            acceptors: acceptors.collect(),
            matchmakers: matchmakers.collect(),
            lasts: decided.lasts,
        }
    };
    let controllers = booking.controllers.values();
    let lines = controllers.map(|on| Line {
        node: sockets[on],
        state: state(on),
        decided: fact.decided.get(on).map(names),
    });
    let gone = |line: &Line| matches!(line.state, MachineState::Lost | MachineState::New);
    let mut lines: Vec<Line> = lines.filter(|line| !gone(line)).collect();
    lines.sort_by_key(|line| line.node);
    lines
}

/// One issue of `journal` for each thing that a controller of `lines` waits for, with
/// the longest time.
pub(super) fn issues(journal: &str, lines: &[Line]) -> Vec<Issue> {
    let mut waits: BTreeMap<String, Duration> = BTreeMap::new();
    for names in lines.iter().filter_map(|line| line.decided.as_ref()) {
        if names.kind.waits() {
            let lasts = waits.entry(names.sentence()).or_default();
            *lasts = names.lasts.max(*lasts);
        }
    }
    let issue = |(sentence, lasts)| {
        let message = format!("The repair {sentence}, for {}.", time(lasts));
        Issue::of_journals(IssueName::RepairWaits, [journal], message)
    };
    waits.into_iter().map(issue).collect()
}

/// The address of each controller, and what there is to say of it. The time counts for
/// a person only when the controller waits.
pub(super) fn details(lines: &[Line]) -> Vec<(String, Vec<String>)> {
    let facts = |line: &Line| match &line.decided {
        Some(names) if names.kind.waits() => {
            vec![names.sentence(), format!("for {}", time(names.lasts))]
        }
        Some(names) => vec![names.sentence()],
        None if line.state == MachineState::Silent => vec!["DOWN".to_owned()],
        None => vec!["unknown".to_owned()],
    };
    let lines = lines.iter();
    lines
        .map(|line| (line.node.to_string(), facts(line)))
        .collect()
}

/// The same for a program.
pub(super) fn json(lines: &[Line]) -> Json {
    let one = |line: &Line| {
        let names = line.decided.as_ref();
        json!({
            "node": line.node.to_string(),
            "state": node_word(line.state),
            "decision": names.map(|names| names.kind.name()),
            "waits": names.map(|names| names.kind.waits()),
            "acceptors": names.map(|names| &names.acceptors),
            "matchmakers": names.map(|names| &names.matchmakers),
            "seconds": names.map(|names| names.lasts.as_secs()),
        })
    };
    lines.iter().map(one).collect()
}

impl Names {
    /// What the controller does. A person reads it after "the repair" or after the
    /// address of the controller.
    fn sentence(&self) -> String {
        let acceptors = self.acceptors.join(", ");
        let matchmakers = self.matchmakers.join(", ");
        // The acceptors that did not answer, when the decision names one.
        let silent = |what: &str| match acceptors.as_str() {
            "" => what.to_owned(),
            who => format!("{what} (no answer from {who})"),
        };
        match self.kind {
            Kind::Steady => "has nothing to do".to_owned(),
            Kind::Configure => "moves the journal to other acceptors".to_owned(),
            Kind::Retire => format!("retires the acceptor of {acceptors}"),
            Kind::StepDown => {
                format!("tells the leader on {acceptors} to start a new election")
            }
            Kind::RunHandover => format!("moves the matchmakers to {matchmakers}"),
            Kind::Publish if self.matchmakers.is_empty() => {
                format!("tells the acceptor of {acceptors} who the matchmakers are")
            }
            Kind::Publish => {
                format!("tells the matchmaker of {matchmakers} who the matchmakers are")
            }
            Kind::Adopt => {
                format!("tells the acceptor of {acceptors} with which acceptors to start")
            }
            Kind::Release => {
                format!("lets the old matchmaker of {matchmakers} go, because it left")
            }
            Kind::NoLeader => "waits for a leader".to_owned(),
            Kind::LeadershipMoves => "waits for the end of an election".to_owned(),
            Kind::Matchmakers if self.matchmakers.is_empty() => {
                "waits for the first answer of a matchmaker".to_owned()
            }
            // One that answers can be there too: it lost its store, or a handover froze it.
            Kind::Matchmakers => {
                format!("waits for a majority of the matchmakers (without {matchmakers})")
            }
            Kind::LeaderBehind => "waits until the leader knows the newest acceptors".to_owned(),
            Kind::Phase1Lost => silent("waits for a quorum of the acceptors"),
            Kind::Unsettled => "waits until a new leader has read the old votes".to_owned(),
            Kind::GcNotEffective => {
                silent("waits until the acceptors before the last move are out")
            }
            Kind::NoSpare => format!("waits for a spare to replace the acceptor of {acceptors}"),
            Kind::SpareNotAdmitted => {
                format!("waits until each acceptor knows the spare that replaces {acceptors}")
            }
            Kind::NewConfigurationLost => {
                format!("waits for more acceptors: a spare that replaces {acceptors} is not enough")
            }
            Kind::NoSpareMatchmaker => {
                format!("waits for a spare to replace the matchmaker of {matchmakers}")
            }
        }
    }
}

/// `lasts`, in the largest unit that is there.
fn time(lasts: Duration) -> impl Display {
    match lasts.as_secs() {
        seconds @ 0..120 => format!("{seconds} s"),
        seconds @ 120..7200 => format!("{} min", seconds / 60),
        seconds => format!("{} h", seconds / 3600),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A decision that names nobody leaves no hole in its sentence, when it can come
    /// with no name, and a wait says so.
    #[test]
    fn each_kind_has_a_sentence() {
        for kind in Kind::ALL {
            let at = |port| vec![format!("10.0.0.1:{port}")];
            let whole = Names {
                kind: *kind,
                acceptors: at(1),
                matchmakers: at(2),
                lasts: Duration::ZERO,
            };
            let said = whole.sentence();
            assert_eq!(said.starts_with("waits "), kind.waits(), "{said}");
            let none = Names {
                acceptors: Vec::new(),
                matchmakers: Vec::new(),
                ..whole
            };
            if matches!(
                kind,
                Kind::Matchmakers | Kind::Phase1Lost | Kind::GcNotEffective
            ) {
                assert!(!none.sentence().contains("()"), "{}", none.sentence());
                assert_ne!(none.sentence(), said);
            }
        }
    }

    /// Three waits of the third rule: each one says its own reason.
    #[test]
    fn a_wait_for_the_matchmakers_blames_nobody_else() {
        let said = |kind, matchmakers: &[&str]| {
            let names = Names {
                kind,
                acceptors: Vec::new(),
                matchmakers: matchmakers.iter().map(ToString::to_string).collect(),
                lasts: Duration::ZERO,
            };
            names.sentence()
        };
        assert_eq!(
            said(Kind::Matchmakers, &[]),
            "waits for the first answer of a matchmaker"
        );
        assert_eq!(
            said(Kind::Matchmakers, &["a", "b"]),
            "waits for a majority of the matchmakers (without a, b)"
        );
        assert_eq!(
            said(Kind::LeaderBehind, &[]),
            "waits until the leader knows the newest acceptors"
        );
    }

    #[test]
    fn a_time_has_one_unit() {
        let said = [0, 119, 120, 7199, 7200].map(|n| time(Duration::from_secs(n)).to_string());
        assert_eq!(said, ["0 s", "119 s", "2 min", "119 min", "2 h"]);
    }
}
