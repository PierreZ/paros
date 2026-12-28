//! The walks of the production `ColocatedNode` beside a Quint model: the model
//! takes each step of a walk, and refuses a planted bug and an altered step.

use std::collections::{BTreeMap, BTreeSet};

use consensus_sim::cluster::{ClusterEvent, Flavor, Mutant, SEEDS, handover_labels, log_labels};
use consensus_sim::harness::{CHAOS, cluster_walk};
use moonpool_machine::Follow as _;
use moonpool_quint::{Follower, Label, Value};

use crate::script::load;

/// The seeds of the walks with a planted bug, from seed 1: one bound for all, so
/// no control names a seed of its own.
const CONTROL_SEEDS: u64 = 80;

/// The arguments that only the steps after theirs judge: the owner of a new
/// ballot, and what a matchmaker holds.
const LATE: &[(&str, &str)] = &[("Select", "p"), ("Register", "b"), ("Forget", "b")];

/// A model, and the steps of it in the events of a walk.
#[derive(Clone, Copy)]
pub struct Judge {
    file: &'static str,
    labels: fn(&Flavor, &[ClusterEvent]) -> Vec<Label>,
}

/// The log, the matchmakers and the moves of a leader.
pub const LOG: Judge = Judge {
    file: "Log.qnt",
    labels: log_labels,
};

/// The handover of the matchmaker set.
pub const HANDOVER: Judge = Judge {
    file: "Handover.qnt",
    labels: handover_labels,
};

impl Judge {
    /// The steps of the walk of `seed`, when every oracle passes it, and whether the
    /// planted bug changed one.
    fn walk(self, flavor: &Flavor, seed: u64) -> Result<(Vec<Label>, bool), String> {
        let run = cluster_walk(flavor.clone(), CHAOS)
            .replay(seed)
            .map_err(|failure| failure.to_string())?;
        let events: Vec<ClusterEvent> = run.events().cloned().collect();
        let planted = events.contains(&ClusterEvent::Planted);
        Ok(((self.labels)(flavor, &events), planted))
    }

    /// The model takes every walk of `flavor`, and some walk reaches each of `reach`.
    pub fn followed(self, flavor: &Flavor, reach: &[&'static str]) {
        let model = load(self.file);
        let mut model = model.borrow_mut();
        let mut missed: BTreeSet<&str> = reach.iter().copied().collect();
        for seed in 1..=SEEDS {
            let (labels, _) = self
                .walk(flavor, seed)
                .unwrap_or_else(|failure| panic!("{failure}"));
            follow(&mut model, &labels, &mut missed)
                .unwrap_or_else(|why| panic!("{} seed {seed}: {why}", flavor.name));
        }
        assert!(
            missed.is_empty(),
            "no walk of {} reached {missed:?}",
            flavor.name
        );
    }

    /// The model refuses a step of some walk that every oracle passes and that holds
    /// `mutant`.
    pub fn refused(self, flavor: Flavor, mutant: Mutant) {
        let flavor = flavor.with(mutant);
        let model = load(self.file);
        let mut model = model.borrow_mut();
        let red = (1..=CONTROL_SEEDS)
            .filter_map(|seed| self.walk(&flavor, seed).ok())
            .filter(|(_, planted)| *planted)
            .any(|(labels, _)| follow(&mut model, &labels, &mut BTreeSet::new()).is_err());
        assert!(red, "the model takes every walk with {mutant:?}");
    }

    /// The model judges each argument of each step: at some step of a walk, another
    /// value of that argument alone is refused. Each flavor comes with the count of its
    /// walks.
    pub fn judges_each_argument(self, flavors: &[(Flavor, u64)], arguments: usize) {
        let model = load(self.file);
        let mut model = model.borrow_mut();
        let mut judged: BTreeMap<(String, String), bool> = BTreeMap::new();
        for (flavor, seed) in flavors
            .iter()
            .flat_map(|(flavor, seeds)| (1..=*seeds).map(move |seed| (flavor, seed)))
        {
            let (labels, _) = self
                .walk(flavor, seed)
                .unwrap_or_else(|failure| panic!("{failure}"));
            model.start(&labels[0]).expect("the walk starts");
            for (at, label) in labels[1..].iter().enumerate() {
                let before = model.state();
                for (name, value) in &label.args {
                    let key = (label.action.clone(), name.clone());
                    if judged.get(&key) == Some(&true) {
                        continue;
                    }
                    let red = near(value).into_iter().any(|other| {
                        let mut altered = label.clone();
                        altered.args.insert(name.clone(), other);
                        let mut red = model.follow(&altered).is_err();
                        // The steps after it judge some arguments.
                        if LATE.contains(&(label.action.as_str(), name.as_str())) {
                            let mut rest = labels[at + 2..].iter();
                            red = red || rest.any(|label| model.follow(label).is_err());
                        }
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
        assert_eq!(
            judged.len(),
            arguments,
            "every argument is in a walk: {judged:?}"
        );
    }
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
        Value::Record(fields) => fields
            .iter()
            .flat_map(|(name, field)| {
                near(field).into_iter().map(|other| {
                    let mut fields = fields.clone();
                    fields.insert(name.clone(), other);
                    Value::Record(fields)
                })
            })
            .collect(),
        other => panic!("no value near {other:?}"),
    }
}
