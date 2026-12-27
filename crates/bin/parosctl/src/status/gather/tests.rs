use std::cell::Cell;
use std::future::{pending, ready};
use std::net::SocketAddr;
use std::time::Duration;

use futures::FutureExt as _;
use futures::future::Either;

use moonpool_core::TokioTimeProvider;
use paros_client::{CellId, Named};

use super::super::Asked;
use super::{ANSWER, Controller, GAP, LONGEST, Limits, every, in_rounds, named, until_one};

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

/// A machine that just started names no controller, and the one that another machine
/// names is slow.
#[test]
fn a_controller_that_had_little_time_is_not_gone() {
    let at = "10.0.0.2:4500".parse().expect("an address");
    let said = || vec![Named::Silent(at), Named::None];
    assert_eq!(named(said(), true), (Controller::Unknown, None));
    // The one that knows it can also be the one that is slow.
    let slow = vec![Named::None, Named::Unknown];
    assert_eq!(named(slow, true), (Controller::Unknown, None));
    let all = vec![Named::None, Named::None];
    assert_eq!(named(all, true), (Controller::None, None));
    assert_eq!(named(said(), false), (Controller::Silent(at), None));
}

fn at(node: u8) -> SocketAddr {
    SocketAddr::from(([10, 0, 0, node], 4500))
}

/// What the nodes 1 and 2 say when `parosctl` has `total`. Each try hears the answer
/// that `says` gives for its node, after that time.
async fn heard(total: u64, mut says: impl FnMut(SocketAddr) -> (u64, Asked)) -> Vec<Asked> {
    let ask = |socket, within: Duration| {
        let (after, asked) = says(socket);
        async move {
            let after = Duration::from_millis(after);
            tokio::time::sleep(after.min(within)).await;
            let silent = if within < ANSWER {
                Asked::Late
            } else {
                Asked::Silent
            };
            (socket, if after < within { asked } else { silent })
        }
    };
    let limits = Limits::within(Duration::from_secs(total));
    let nodes = [at(1), at(2)].into_iter();
    let asked = until_one(&TokioTimeProvider::new(), nodes, limits, ask).await;
    asked.into_values().collect()
}

/// Each step takes its whole time, and its timer wakes late. The command ends in its
/// limit, and the last step still has the time that makes a silent machine a lost one.
#[test]
fn late_timers_do_not_pass_the_limit() {
    let started = Duration::from_secs(100);
    let limits = Limits::within(LONGEST);
    // A timer of moonpool wakes at the most 150 ms late, and its clock is 150 ms ahead.
    let most = Duration::from_millis(150);
    for late in [Duration::ZERO, Duration::from_micros(49), GAP, most] {
        let facts = started + limits.answer + late;
        let now = (facts + limits.facts).min(limits.end_of_facts(started)) + late;
        let last = limits.last(started, now);
        assert!(now + last + late + most <= started + LONGEST, "{late:?}");
        assert_eq!(last == ANSWER, late <= GAP, "{late:?}");
    }
    // Less time in all is less time for each part.
    let total = Duration::from_secs(1);
    let limits = Limits::within(total);
    let now = limits.end_of_facts(started);
    assert_eq!(limits.last(started, now), limits.answer);
    assert!(limits.end(started) < started + total);
}

/// A slow node is heard with each limit that gives it the time. More time never makes
/// an outage of it.
#[tokio::test(start_paused = true)]
async fn a_slow_node_is_no_outage() {
    for total in 3..12 {
        let slow = |_| (1300, Asked::Answers);
        let asked = heard(total, slow).await;
        assert!(asked.contains(&Asked::Answers), "{total} s: {asked:?}");
        let gone = heard(total, |_| (60_000, Asked::Answers)).await;
        assert_eq!(gone, [Asked::Silent; 2], "{total} s");
    }
    let gone = heard(1, |_| (60_000, Asked::Answers)).await;
    assert_eq!(gone, [Asked::Late; 2]);
}

/// A node of another cell is not lost while the others are asked on.
#[tokio::test(start_paused = true)]
async fn another_cell_is_heard_once() {
    let other = Asked::OtherCell(CellId(7));
    let says = |socket| {
        if socket == at(1) {
            (10, other)
        } else {
            (60_000, other)
        }
    };
    assert_eq!(heard(6, says).await, [other, Asked::Silent]);
    // The network loses the first try to each node. It ends after the second one.
    for total in 3..12 {
        let mut tries = 0;
        let lost_first = |_| {
            tries += 1;
            (if tries > 2 { 10 } else { 60_000 }, other)
        };
        assert_eq!(heard(total, lost_first).await, [other; 2], "{total} s");
    }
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
