//! The control of the watch of a campaign: a seed that never ends turns the
//! campaign red, and its line names the seed.

use std::process::Command;
use std::time::Duration;

use async_trait::async_trait;
use moonpool_sim::{SimContext, SimulationResult, Workload};

use journal_sim::campaign::Campaign;
use journal_sim::level::Level;
use journal_sim::under_test::ParosJournal;
use journal_sim::workload::JournalWorkload;

/// A workload that does its work, and then never gives back control.
struct Endless(JournalWorkload);

#[async_trait]
impl Workload for Endless {
    fn name(&self) -> &str {
        self.0.name()
    }

    async fn run(&mut self, ctx: &SimContext) -> SimulationResult<()> {
        self.0.run(ctx).await?;
        loop {
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

#[test]
#[ignore = "ends its process, run by a_seed_that_never_ends_is_red_and_has_a_name"]
fn a_campaign_that_never_ends() {
    let report = Campaign::new(ParosJournal::default(), Level::Calm)
        .workload(|system, level, tally| {
            Box::new(Endless(JournalWorkload::new(system, level, tally)))
        })
        .far_limit(Duration::from_secs(20))
        .seeds(1)
        .run();
    unreachable!("the campaign ended: {report:?}");
}

/// The process of the campaign ends red. The seed that never ended has its
/// line at the start, none at the end, and the red line with the last event
/// of the journal.
#[test]
fn a_seed_that_never_ends_is_red_and_has_a_name() {
    let output = Command::new(std::env::current_exe().expect("this test binary"))
        .args(["--exact", "a_campaign_that_never_ends", "--ignored"])
        .arg("--nocapture")
        .output()
        .expect("the campaign starts");
    let text = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "the campaign is green: {text}");
    let seed = text
        .lines()
        .find_map(|line| {
            line.strip_prefix("journal-sim: seed ")?
                .strip_suffix(" starts")
        })
        .expect("the line of the start names the seed");
    assert!(!text.contains(&format!("seed {seed} ended")), "{text}");
    let red = format!("journal-sim red seed: calm {seed}: it did not end in 20s: the last of ");
    let red = text.lines().find(|line| line.starts_with(&red));
    let red = red.unwrap_or_else(|| panic!("no red line names the seed: {text}"));
    assert!(red.contains(" is event "), "no last event: {red}");
}
