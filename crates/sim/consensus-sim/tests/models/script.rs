//! The Quint models of `paros-consensus/models/`, for the tests of a walk.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::rc::Rc;

use moonpool_quint::{Follower, Label, Refusal, Value};

/// A compiled model, for the walks and the scripts of a test.
pub type Model = Rc<RefCell<Follower>>;

thread_local! {
    /// The models that this thread compiled.
    static MODELS: RefCell<BTreeMap<String, Model>> = const { RefCell::new(BTreeMap::new()) };
}

/// Where the model `file` is.
pub fn path_of(file: &str) -> PathBuf {
    let models = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../lib/paros-consensus/models");
    models.join(file)
}

/// The model at `path`, which must stay `safe` in each state.
fn compile(path: &Path) -> Model {
    let model = Follower::load(path).and_then(|model| model.invariant("safe"));
    Rc::new(RefCell::new(model.unwrap_or_else(|why| panic!("{why}"))))
}

/// The model `file`. A thread compiles it once.
pub fn load(file: &str) -> Model {
    let held = MODELS.with_borrow(|models| models.get(file).cloned());
    held.unwrap_or_else(|| {
        let model = compile(&path_of(file));
        MODELS.with_borrow_mut(|models| models.insert(file.to_owned(), Rc::clone(&model)));
        model
    })
}

/// This thread uses the model at `path` as the model `file`.
pub fn replace(file: &str, path: &Path) {
    let model = compile(path);
    MODELS.with_borrow_mut(|models| models.insert(file.to_owned(), model));
}

/// A run of a model alone, by hand: the control of its guards.
pub struct Script(Model);

impl Script {
    /// The model in the state that `start` gives.
    pub fn start(model: Model, start: &Label) -> Self {
        let started = model.borrow_mut().start(start);
        started.unwrap_or_else(|why| panic!("{why}"));
        Self(model)
    }

    /// The model takes the step.
    pub fn takes(&mut self, label: &Label) -> &mut Self {
        let result = self.0.borrow_mut().follow(label);
        result.unwrap_or_else(|why| panic!("a step of the model: {why}"));
        self
    }

    /// The model refuses the step, because of `guard`.
    pub fn refuses(&mut self, label: &Label, guard: &str) -> &mut Self {
        let result = self.0.borrow_mut().follow(label);
        assert!(
            matches!(result, Err(Refusal::NoStep { .. })),
            "{guard}: {label}: {result:?}"
        );
        self
    }

    /// The definition `name` of the model is `value`.
    pub fn holds(&mut self, name: &str, value: &Value) -> &mut Self {
        let model = self.0.borrow_mut().get(name);
        assert_eq!(
            &model.unwrap_or_else(|why| panic!("{why}")),
            value,
            "{name}"
        );
        self
    }
}
