//! The walks of a cell, with the Quint model `paros-consensus/models/Log.qnt`:
//! the model takes each step of the production `ColocatedNode`, and each planted
//! bug and each altered step turns it red.

use std::collections::{BTreeMap, BTreeSet};

use consensus_sim::cluster::{Cluster, ClusterEvent, Flavor, Mutant, SEEDS, log_labels};
use moonpool_machine::Follow as _;
use moonpool_quint::{Follower, Label, Value};
use moonpool_walk::Walk;

use crate::script::load;

/// The chaos steps of a walk that the model follows.
const CHAOS: u64 = 150;

/// The chaos steps of a walk with a planted bug, and its seeds, from seed 1: one
/// bound for all, so no control names a seed of its own.
const CONTROL_CHAOS: u64 = 40;
const CONTROL_SEEDS: u64 = 80;

/// The states of the model that a walk must reach.
const RECOVERED: &str = "recovered";
const AHEAD: &str = "ahead";
const FILLED: &str = "filled";

/// The steps of the walk of `seed`, when every oracle passes it, and whether the
/// planted bug changed one.
fn walk(flavor: &Flavor, seed: u64, chaos: u64) -> Result<(Vec<Label>, bool), String> {
    let built = flavor.clone();
    let run = Walk::<Cluster>::new()
        .chaos_steps(chaos)
        .quiet_steps(10)
        .model(move |cx| Cluster::build(built.clone(), cx))
        .replay(seed)
        .map_err(|failure| failure.to_string())?;
    let events: Vec<ClusterEvent> = run.events().cloned().collect();
    let planted = events.contains(&ClusterEvent::Planted);
    Ok((log_labels(flavor, &events), planted))
}

/// The model takes `labels`, and the states of `reach` that it is in on the way
/// leave the set. Else the step that it refuses, and why.
fn follow(
    model: &mut Follower,
    labels: &[Label],
    reach: &mut BTreeSet<&str>,
) -> Result<(), String> {
    let (start, steps) = labels.split_first().expect("a walk starts");
    model.start(start).map_err(|why| why.to_string())?;
    for (at, label) in steps.iter().enumerate() {
        model
            .follow(label)
            .map_err(|why| format!("step {at}, {label}: {why}"))?;
        reach.retain(|name| model.get(name) != Ok(Value::from(true)));
    }
    Ok(())
}

/// The model takes every walk of `flavor`, and some walk reaches each of `reach`.
fn followed(flavor: &Flavor, reach: &[&'static str]) {
    let model = load("Log.qnt");
    let mut model = model.borrow_mut();
    let mut missed: BTreeSet<&str> = reach.iter().copied().collect();
    for seed in 1..=SEEDS {
        let (labels, _) = walk(flavor, seed, CHAOS).unwrap_or_else(|failure| panic!("{failure}"));
        follow(&mut model, &labels, &mut missed)
            .unwrap_or_else(|why| panic!("{} seed {seed}: {why}", flavor.name));
    }
    assert!(
        missed.is_empty(),
        "no walk of {} reached {missed:?}",
        flavor.name
    );
}

/// One test for each flavor whose log the model has: no matchmaker and no faulty
/// record.
macro_rules! follows {
    ($($flavor:ident: $($reach:expr),+;)*) => {
        $(
            #[test]
            fn $flavor() {
                followed(&Flavor::$flavor(), &[$($reach),+]);
            }
        )*
    };
}

follows! {
    multi_paxos: RECOVERED, AHEAD;
    grid: RECOVERED, AHEAD;
    proxies: RECOVERED, AHEAD;
    lost_proxy: RECOVERED, AHEAD;
    lost_member: RECOVERED, AHEAD, FILLED;
    lost_member_direct: RECOVERED, AHEAD, FILLED;
    compartments: RECOVERED, AHEAD;
    many_writers: RECOVERED, AHEAD;
    seated_again: RECOVERED, AHEAD;
    compaction: RECOVERED, AHEAD;
    compartments_compacting: RECOVERED, AHEAD;
}

/// The model refuses a step of some walk that every oracle passes and that holds
/// `mutant`.
fn refused(flavor: Flavor, mutant: Mutant) {
    let flavor = flavor.with(mutant);
    let model = load("Log.qnt");
    let mut model = model.borrow_mut();
    let red = (1..=CONTROL_SEEDS)
        .filter_map(|seed| walk(&flavor, seed, CONTROL_CHAOS).ok())
        .filter(|(_, planted)| *planted)
        .any(|(labels, _)| follow(&mut model, &labels, &mut BTreeSet::new()).is_err());
    assert!(red, "the model takes every walk with {mutant:?}");
}

#[test]
fn a_promise_that_hides_its_votes_is_refused() {
    refused(Flavor::multi_paxos(), Mutant::HideVotes);
    refused(Flavor::grid(), Mutant::HideVotes);
}

#[test]
fn a_disk_that_forgets_votes_is_refused() {
    refused(Flavor::multi_paxos(), Mutant::ForgetVotes);
}

/// Values near `value`, which the model must be able to tell from it.
fn near(value: &Value) -> Vec<Value> {
    match value {
        Value::Int(n) => vec![Value::Int(n + 1), Value::Int(n - 1)],
        Value::Set(items) => {
            let mut near: Vec<Value> = items
                .iter()
                .map(|gone| Value::set(items.iter().filter(|item| *item != gone).cloned()))
                .collect();
            near.push(Value::set(
                items.iter().cloned().chain([Value::from(99_u64)]),
            ));
            near
        }
        other => panic!("no value near {other:?}"),
    }
}

/// The model judges each argument of each step: at some step of a walk, another
/// value of that argument alone is refused.
#[test]
fn each_argument_of_a_step_is_judged() {
    let model = load("Log.qnt");
    let mut model = model.borrow_mut();
    let mut judged: BTreeMap<(String, String), bool> = BTreeMap::new();
    for seed in 1..=10 {
        let flavor = Flavor::multi_paxos();
        let (labels, _) = walk(&flavor, seed, CHAOS).unwrap_or_else(|failure| panic!("{failure}"));
        model.start(&labels[0]).expect("the walk starts");
        for label in &labels[1..] {
            let before = model.state();
            for (name, value) in &label.args {
                let key = (label.action.clone(), name.clone());
                if judged.get(&key) == Some(&true) {
                    continue;
                }
                let red = near(value).into_iter().any(|other| {
                    let mut altered = label.clone();
                    altered.args.insert(name.clone(), other);
                    let red = model.follow(&altered).is_err();
                    model.restore(&before).expect("a state of the model");
                    red
                });
                *judged.entry(key).or_default() |= red;
            }
            model.follow(label).expect("a step of the model");
        }
    }
    let never: Vec<_> = judged.iter().filter(|(_, red)| !**red).collect();
    assert!(never.is_empty(), "no other value is refused: {never:?}");
    assert_eq!(judged.len(), 25, "every argument is in a walk: {judged:?}");
}
