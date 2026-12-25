//! The Quint models of `paros-consensus/models/`, for the tests of a walk.

use std::path::Path;

use moonpool_quint::{Follower, Label, Refusal, Value};

/// The model `file`, which must stay `safe` in each state.
pub fn load(file: &str) -> Follower {
    let models = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../lib/paros-consensus/models");
    Follower::load(models.join(file))
        .and_then(|model| model.invariant("safe"))
        .unwrap_or_else(|error| panic!("{error}"))
}

/// A run of a model alone, by hand: the control of its guards.
pub struct Script(Follower);

impl Script {
    /// The model in the state that `start` gives.
    pub fn start(mut model: Follower, start: &Label) -> Self {
        model.start(start).unwrap_or_else(|why| panic!("{why}"));
        Self(model)
    }

    /// The model takes the step.
    pub fn takes(&mut self, label: &Label) -> &mut Self {
        self.0
            .follow(label)
            .unwrap_or_else(|why| panic!("a step of the model: {why}"));
        self
    }

    /// The model refuses the step, because of `guard`.
    pub fn refuses(&mut self, label: &Label, guard: &str) -> &mut Self {
        let result = self.0.follow(label);
        assert!(
            matches!(result, Err(Refusal::NoStep { .. })),
            "{guard}: {label}: {result:?}"
        );
        self
    }

    /// The definition `name` of the model is `value`.
    pub fn holds(&mut self, name: &str, value: &Value) -> &mut Self {
        let model = self.0.get(name).unwrap_or_else(|why| panic!("{why}"));
        assert_eq!(&model, value, "{name}");
        self
    }
}
