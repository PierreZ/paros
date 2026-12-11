//! The reference journal under the simulation, and one broken copy.
//!
//! A campaign runs the reference journal with every fault of its contract on
//! for the whole run, and all five judges stay green. Then a copy that
//! answers a write before its sync runs the same campaign, and the judge of
//! durability turns red: a kill lost an acknowledged write.
//!
//! Run it with `cargo run -p parosd-sim --example reference_journal`.

use parosd_sim::campaign::Campaign;
use parosd_sim::reference::{Break, ReferenceJournal};

fn main() {
    let right = Campaign::new(ReferenceJournal::new()).seeds(200).run();
    assert!(
        right.is_green(),
        "the reference journal is right: {right:?}"
    );
    println!("{}: {} seeds, every judge green", right.system, right.seeds);

    let broken = Campaign::new(ReferenceJournal::broken(Break::AnswerBeforeSync))
        .seeds(200)
        .run();
    assert!(
        broken.turned_red(Break::AnswerBeforeSync.judge()),
        "a write answered before its sync must turn the durability judge red: {broken:?}"
    );
    for red in &broken.red {
        println!("seed {} red for {}: {:?}", red.seed, red.judge, red.verdict);
    }
}
