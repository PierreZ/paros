use std::cell::Cell;
use std::collections::BTreeMap;
use std::future::{pending, ready};
use std::net::SocketAddr;
use std::time::Duration;

use futures::FutureExt as _;
use futures::channel::mpsc::unbounded;
use futures::future::Either;

use moonpool_core::TokioTimeProvider;
use paros_client::{CellId, MachineId, Named, Who};
use paros_control::cell::{Load, Report};

use super::super::Asked;
use super::{Asks, Controller, LONGEST, ROUND, every, in_rounds, named};

/// 100 calls have no answer, and the last one still runs.
#[test]
fn a_silent_journal_takes_no_place_of_another() {
    let read = Cell::new(false);
    let each = (0..=100).map(|n| {
        if n < 100 {
            Either::Left(pending())
        } else {
            Either::Right(ready(()).inspect(|()| read.set(true)))
        }
    });
    assert_eq!(every(each).now_or_never(), None);
    assert!(read.get());
}

/// A machine that just started names no controller, and another one did not answer yet: it
/// can know one.
#[test]
fn a_controller_that_nobody_heard_yet_is_not_gone() {
    let at = "10.0.0.2:4500".parse().expect("an address");
    assert_eq!(named(&[Named::None, Named::Unknown]), Controller::Unknown);
    assert_eq!(named(&[Named::None, Named::Gone]), Controller::None);
    assert_eq!(named(&[Named::Gone]), Controller::Unknown);
    let down = [Named::None, Named::Unknown, Named::Down(at)];
    assert_eq!(named(&down), Controller::Silent(at));
}

fn at(node: u8) -> SocketAddr {
    SocketAddr::from(([10, 0, 0, node], 4500))
}

/// The answer of machine `id`.
fn machine(id: u64) -> Who {
    Who::Machine(Box::new(Report {
        machine: MachineId(id),
        runs: Duration::ZERO,
        position: None,
        tasks: BTreeMap::new(),
        holds: BTreeMap::new(),
        decided: BTreeMap::new(),
        load: Load::default(),
    }))
}

/// Node 1 is slow, node 2 is dead, and node 3, which the cell names later, gives its
/// answer at the second question. Each one is heard, however long it takes.
#[tokio::test(start_paused = true)]
async fn a_slow_node_is_heard_and_only_a_dead_one_is_silent() {
    let tries = Cell::new(0);
    let ask = |socket| {
        let (after, who) = match socket {
            _ if socket == at(1) => (9_000, machine(1)),
            _ if socket == at(2) => (4_000, Who::Dead),
            _ => {
                tries.set(tries.get() + 1);
                let silent = tries.get() == 1;
                (10, if silent { Who::Silent } else { machine(3) })
            }
        };
        async move {
            tokio::time::sleep(Duration::from_millis(after)).await;
            (socket, who)
        }
    };
    let (found, mut machines) = unbounded();
    let named = [at(1), at(2)];
    let mut asks = Asks::new(ask, named.into_iter());
    for socket in [at(1), at(3)] {
        found.unbounded_send(socket).expect("it listens");
    }
    let started = tokio::time::Instant::now();
    while asks.waits.len() > 1 {
        asks.next(&mut machines).await;
    }
    // Nobody waits for node 1, and it is not called dead.
    assert_eq!(started.elapsed(), Duration::from_secs(4));
    assert_eq!(asks.asked[&at(1)], Asked::Late);
    assert!(!asks.are_all_gone(&named));
    while !asks.waits.is_empty() {
        asks.next(&mut machines).await;
    }
    let ids = [
        Asked::Is(MachineId(1)),
        Asked::Silent,
        Asked::Is(MachineId(3)),
    ];
    assert_eq!(asks.asked.into_values().collect::<Vec<_>>(), ids);
    assert_eq!(asks.reports.len(), 2);
}

/// The controller calls three nodes silent. Node 1 stopped after its first answer, so one
/// failed connection is enough. Node 2 answers again, and node 3, which nobody asked before,
/// answers too.
#[tokio::test(start_paused = true)]
async fn a_node_that_the_controller_calls_silent_is_asked_again() {
    let tries = Cell::new(0);
    let ask = |socket| {
        tries.set(tries.get() + 1);
        let who = match socket {
            _ if socket == at(1) && tries.get() > 2 => Who::Silent,
            _ if socket == at(1) => machine(1),
            _ if socket == at(2) => machine(2),
            _ => machine(3),
        };
        async move { (socket, who) }
    };
    let (_found, mut machines) = unbounded();
    let mut asks = Asks::new(ask, [at(1), at(2)].into_iter());
    for (silent, heard) in [(vec![], 0), (vec![at(1), at(2), at(3)], 2)] {
        asks.check(silent.into_iter().collect());
        // The time can end here, and then the first answer counts.
        assert_eq!(asks.reports.len(), heard);
        while !asks.waits.is_empty() {
            asks.next(&mut machines).await;
        }
    }
    assert_eq!(tries.get(), 5);
    let ids = [
        Asked::Silent,
        Asked::Is(MachineId(2)),
        Asked::Is(MachineId(3)),
    ];
    assert_eq!(asks.asked.into_values().collect::<Vec<_>>(), ids);
    let ids = [MachineId(2), MachineId(3)];
    assert_eq!(asks.reports.into_keys().collect::<Vec<_>>(), ids);
}

/// With each node dead or in another cell, there is nobody to ask for a fact.
#[tokio::test(start_paused = true)]
async fn nodes_that_are_all_gone_end_the_questions() {
    let named = [at(1), at(2)];
    let ask = |socket| async move {
        let other = Who::OtherCell(CellId(7));
        (socket, if socket == at(1) { other } else { Who::Dead })
    };
    let (_found, mut machines) = unbounded();
    let mut asks = Asks::new(ask, named.into_iter());
    assert!(!asks.are_all_gone(&named));
    while !asks.waits.is_empty() {
        asks.next(&mut machines).await;
    }
    assert!(asks.are_all_gone(&named));
}

/// An answer of the nodes that takes longer than a round counts.
#[tokio::test(start_paused = true)]
async fn an_answer_that_takes_longer_than_a_round_counts() {
    let ask = || async {
        tokio::time::sleep(ROUND * 3).await;
        Ok::<_, ()>(())
    };
    let heard = in_rounds(&TokioTimeProvider::new(), LONGEST, ask).await;
    assert_eq!(heard, (Some(()), false));
}

/// The leader of a journal is gone, and the nodes elect another one while `status` asks.
#[tokio::test(start_paused = true)]
async fn a_leader_elected_since_is_found() {
    let started = tokio::time::Instant::now();
    let ask = |elected: u64| async move {
        // A call before the election follows the old hint, and stays there.
        if started.elapsed() < Duration::from_millis(elected) {
            pending::<()>().await;
        }
        tokio::time::sleep(Duration::from_millis(280)).await;
        Ok::<_, ()>(elected)
    };
    let time = TokioTimeProvider::new();
    let whole = Duration::from_secs(8);
    let heard = in_rounds(&time, whole, || ask(1300)).await;
    assert_eq!(heard, (Some(1300), false));
}

/// A journal with no leader gets half of the time. Its silence means nothing when that
/// is too short to elect a leader.
#[tokio::test(start_paused = true)]
async fn a_silent_journal_leaves_time_for_the_reads() {
    let time = TokioTimeProvider::new();
    for (left, is_silent) in [(8000, true), (4000, true), (3900, false), (1500, false)] {
        let started = tokio::time::Instant::now();
        let left = Duration::from_millis(left);
        let heard = in_rounds(&time, left, pending::<Result<(), ()>>).await;
        assert_eq!(heard, (None, is_silent), "{left:?}");
        assert_eq!(started.elapsed(), left / 2);
    }
}
