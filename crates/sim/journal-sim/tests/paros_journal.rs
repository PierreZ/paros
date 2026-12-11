//! One journal of paros-journal under journal-sim, at the calm level: the
//! four calls work on every drawn topology, and every judge stays green.
//!
//! The storage and the network are the stand-ins in memory
//! (`journal_sim::under_test::stand_in`), which are honest at this level
//! only. The levels above it come with paros-journal-moonpool.

use journal_sim::campaign::Campaign;
use journal_sim::level::Level;
use journal_sim::under_test::ParosJournal;

/// Every seed is green, the seeds did each kind of call, and the nodes
/// booted, promised and voted through the recording wrappers: the judges
/// read a run that did something.
#[test]
fn the_journal_is_green_with_no_fault() {
    let report = Campaign::new(ParosJournal, Level::Calm).seeds(12).run();
    assert!(report.is_green(), "{report:#?}");
    for kind in ["written", "records", "leader", "trimmed"] {
        assert!(
            report.answered(kind) > 0,
            "no seed got a {kind:?} answer: {:?}",
            report.answers
        );
    }
    for kind in ["boot", "promise", "vote", "promise sent", "vote sent"] {
        assert!(
            report.recorded(kind) > 0,
            "no node recorded a {kind:?} event: {:?}",
            report.answers
        );
    }
}
