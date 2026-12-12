use super::{APPLY_BATCH, Limits, PROMISE_BATCH, RECOVERY_BATCH, REGISTRY_PAGE, RESEND_BATCH};

/// The default limits run every page at its ceiling. They pass their own
/// check.
#[test]
fn the_default_limits_are_the_ceilings() {
    let limits = Limits::default();
    assert_eq!(limits, Limits::DEFAULT);
    assert_eq!(limits.recovery_page, RECOVERY_BATCH);
    assert_eq!(limits.promise_page, PROMISE_BATCH);
    assert_eq!(limits.resend_page, RESEND_BATCH);
    assert_eq!(limits.apply_page, APPLY_BATCH);
    assert_eq!(limits.registry_page, REGISTRY_PAGE);
    assert_eq!(
        limits.proxy_retention,
        u64::MAX,
        "a proxy keeps every round by default"
    );
    assert_eq!(limits.page_bytes, u64::MAX, "no byte budget by default");
    limits.assert_valid();
}

/// A page of one is the smallest valid page. The check accepts it.
#[test]
fn a_page_of_one_is_valid() {
    Limits {
        recovery_page: 1,
        promise_page: 1,
        resend_page: 1,
        apply_page: 1,
        registry_page: 1,
        proxy_retention: 1,
        page_bytes: 1,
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

/// A retention of zero would evict a round before its first re-fan-out.
/// The check refuses it.
#[test]
#[should_panic(expected = "a proxy keeps a round for at least one re-fan-out")]
fn a_proxy_retention_of_zero_is_refused() {
    Limits {
        proxy_retention: 0,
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
