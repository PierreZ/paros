use super::{
    APPLY_BATCH, BOOTSTRAP_TRANSFERS, CATCHUP_ANSWER, CATCHUP_ANSWER_BYTES, Limits, PROMISE_BATCH,
    RECOVERY_BATCH, REGISTRY_PAGE,
};
use crate::types::Slot;

/// The default limits run every page at its ceiling. They pass their own
/// check.
#[test]
fn the_default_limits_are_the_ceilings() {
    let limits = Limits::default();
    assert_eq!(limits, Limits::DEFAULT);
    assert_eq!(limits.recovery_page, RECOVERY_BATCH);
    assert_eq!(limits.promise_page, PROMISE_BATCH);
    assert_eq!(limits.apply_page, APPLY_BATCH);
    assert_eq!(limits.registry_page, REGISTRY_PAGE);
    assert_eq!(limits.bootstrap_transfers, BOOTSTRAP_TRANSFERS);
    assert_eq!(limits.page_bytes, u64::MAX, "no byte budget by default");
    assert_eq!(
        limits.window_bytes,
        u64::MAX,
        "every record stays in memory"
    );
    limits.assert_valid();
}

/// A page of one is the smallest valid page. The check accepts it.
#[test]
fn a_page_of_one_is_valid() {
    Limits {
        recovery_page: 1,
        promise_page: 1,
        apply_page: 1,
        registry_page: 1,
        page_bytes: 1,
        table_page: 1,
        table_answer: 1,
        table_patience: 1,
        bootstrap_transfers: 1,
        window_bytes: 0,
        report_beats: 1,
    }
    .assert_valid();
}

/// A page of zero can never make progress. The check refuses it.
#[test]
#[should_panic(expected = "a promise page carries at least one entry")]
fn a_page_of_zero_is_refused() {
    Limits {
        promise_page: 0,
        ..Limits::DEFAULT
    }
    .assert_valid();
}

/// A page above its ceiling is larger than a receiver accepts. The check
/// refuses it.
#[test]
#[should_panic(expected = "an apply page never exceeds its ceiling")]
fn a_page_above_its_ceiling_is_refused() {
    Limits {
        apply_page: APPLY_BATCH + 1,
        ..Limits::DEFAULT
    }
    .assert_valid();
}

/// A byte budget of zero could not hold an empty command. The check
/// refuses it.
#[test]
#[should_panic(expected = "a page budget holds at least one byte")]
fn a_page_budget_of_zero_is_refused() {
    Limits {
        page_bytes: 0,
        ..Limits::DEFAULT
    }
    .assert_valid();
}

/// A matchmaker that keeps no bootstrap transfer could never take a paged
/// bootstrap. The check refuses it.
#[test]
#[should_panic(expected = "a matchmaker keeps at least one bootstrap transfer")]
fn no_bootstrap_transfer_is_refused() {
    Limits {
        bootstrap_transfers: 0,
        ..Limits::DEFAULT
    }
    .assert_valid();
}

/// More bootstrap transfers than the ceiling pass the memory bound of M17.
/// The check refuses them.
#[test]
#[should_panic(expected = "a matchmaker keeps at most BOOTSTRAP_TRANSFERS bootstrap transfers")]
fn bootstrap_transfers_above_the_ceiling_are_refused() {
    Limits {
        bootstrap_transfers: BOOTSTRAP_TRANSFERS + 1,
        ..Limits::DEFAULT
    }
    .assert_valid();
}

/// A mark rises on one beat of `report_beats`, at once for a page of slots or
/// when something waits for it, and never when nothing is new.
#[test]
fn a_mark_rises_on_a_reporting_beat_or_for_a_reason() {
    let limits = Limits {
        report_beats: 4,
        promise_page: 8,
        ..Limits::DEFAULT
    };
    let mark = |last, now, beat, waits| limits.mark(Slot(last), Slot(now), beat, waits).0;
    let rises = (1..=8).filter(|beat| mark(0, 1, *beat, false) == 1);
    assert_eq!(rises.collect::<Vec<_>>(), vec![4, 8]);
    assert_eq!(mark(0, 1, 1, true), 1, "GC or the memory waits");
    assert_eq!(mark(1, 8, 1, false), 1, "under a page");
    assert_eq!(mark(1, 9, 1, false), 9, "a page waits");
    for beat in 1..=4 {
        assert_eq!(mark(1, 1, beat, false), 1, "nothing is new");
        assert_eq!(mark(2, 1, beat, false), 1, "less is held now");
    }
}

/// A learner that never reports would hold the acceptor floor for ever. The
/// check refuses it.
#[test]
#[should_panic(expected = "a learner reports at least once in some beats")]
fn no_report_beat_is_refused() {
    Limits {
        report_beats: 0,
        ..Limits::DEFAULT
    }
    .assert_valid();
}

/// An answer to a learner holds many small pages, a bounded number of bytes,
/// and at least one page.
#[test]
fn an_answer_holds_as_many_bytes_as_its_pages() {
    let answer = |page_bytes| {
        let limits = Limits {
            page_bytes,
            ..Limits::DEFAULT
        };
        limits.answer_bytes()
    };
    assert_eq!(answer(100), 100 * CATCHUP_ANSWER as u64);
    assert_eq!(answer(CATCHUP_ANSWER_BYTES / 2), CATCHUP_ANSWER_BYTES);
    assert_eq!(answer(2 * CATCHUP_ANSWER_BYTES), 2 * CATCHUP_ANSWER_BYTES);
    assert_eq!(answer(u64::MAX), u64::MAX, "no byte budget by default");
}
