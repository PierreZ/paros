use std::cell::Cell;
use std::future::{pending, ready};

use futures::FutureExt as _;
use futures::future::Either;

use paros_client::Named;

use super::{Controller, READS, every, named};

/// 100 journals answer no read, and the last one is still read.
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
    assert_eq!(every(READS, each).now_or_never(), None);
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
