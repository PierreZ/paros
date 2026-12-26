//! `MemoryMetrics` keeps the contract, and the contract refuses an output that
//! breaks one rule of it.

use std::cell::Cell;
use std::rc::Rc;
use std::sync::Arc;

use paros_metrics::{
    Counter, Definition, Family, Kind, MemoryMetrics, Metrics, Mistake, NoMetrics, Unit, UpDown,
    check_definitions, contract,
};

#[test]
fn memory_keeps_the_contract() {
    contract::check(MemoryMetrics::new, MemoryMetrics::value);
}

#[test]
fn a_pointer_keeps_the_contract() {
    contract::check(
        || Rc::new(MemoryMetrics::new()),
        |metrics, definition, labels| metrics.value(definition, labels),
    );
    contract::check(
        || Arc::new(MemoryMetrics::new()),
        |metrics, definition, labels| metrics.value(definition, labels),
    );
    contract::check(
        || -> &'static MemoryMetrics { Box::leak(Box::default()) },
        |metrics, definition, labels| metrics.value(definition, labels),
    );
}

/// The one rule that an output breaks.
#[derive(Clone, Copy, PartialEq)]
enum Break {
    HidesZeros,
    KeepsTheLastAdd,
    SortsLabels,
    CutsTo32Bits,
    CutsGaugesToFloats,
    KeysByAddress,
    ForgetsToGiveBack,
    StopsAtZero,
    AddsToGauges,
}

struct Broken(Break, MemoryMetrics, Cell<Option<&'static Definition>>);

impl Broken {
    /// A counter with the name of the first one, at another address.
    fn is_the_first_again(&self, counter: &'static Definition) -> bool {
        let first = self.2.get().unwrap_or(counter);
        self.2.set(Some(first));
        first.name == counter.name && !std::ptr::eq(first, counter)
    }

    fn labels(&self, labels: &[&'static str]) -> Vec<&'static str> {
        let mut labels = labels.to_vec();
        if self.0 == Break::SortsLabels {
            labels.sort_unstable();
        }
        labels
    }
}

impl Metrics for Broken {
    fn add(&self, counter: &'static Definition, labels: &[&'static str], by: u64) {
        let labels = self.labels(labels);
        match self.0 {
            Break::HidesZeros if by == 0 => {}
            // Another definition of the first name has its own series, which
            // nobody reads.
            Break::KeysByAddress if self.is_the_first_again(counter) => {}
            Break::KeepsTheLastAdd => self.1.set(counter, &labels, by),
            Break::CutsTo32Bits => self.1.add(counter, &labels, by & u64::from(u32::MAX)),
            _ => self.1.add(counter, &labels, by),
        }
    }

    fn change(&self, level: &'static Definition, labels: &[&'static str], by: i64) {
        let now = self.1.value(level, labels).unwrap_or(0);
        match self.0 {
            Break::CutsTo32Bits => self.1.change(level, labels, by % (1 << 32)),
            Break::ForgetsToGiveBack if by < -1 => {}
            Break::StopsAtZero if now + i128::from(by) < 0 => self.1.change(level, labels, 0),
            _ => self.1.change(level, labels, by),
        }
    }

    fn set(&self, gauge: &'static Definition, labels: &[&'static str], value: u64) {
        match self.0 {
            Break::AddsToGauges => self.1.add(gauge, labels, value),
            // The digits that a float of 64 bits keeps.
            Break::CutsGaugesToFloats if value > 1 << 53 => self.1.set(gauge, labels, value & !1),
            _ => self.1.set(gauge, labels, value),
        }
    }
}

/// Runs the contract on a broken output, and gives the rule that it names.
fn refusal(broken: Break) -> String {
    let result = std::panic::catch_unwind(|| {
        contract::check(
            || Broken(broken, MemoryMetrics::new(), Cell::new(None)),
            |metrics, definition, labels| metrics.1.value(definition, labels),
        );
    });
    let message = result.expect_err("the contract takes a broken output");
    message.downcast_ref::<String>().expect("a message").clone()
}

#[test]
fn the_contract_refuses_each_break_by_its_rule() {
    for (broken, rule) in [
        (Break::HidesZeros, "a zero shows the series"),
        (Break::KeepsTheLastAdd, "a counter is the sum"),
        (Break::SortsLabels, "each set of label values"),
        (Break::CutsTo32Bits, "a value keeps its unit"),
        (Break::CutsGaugesToFloats, "a value keeps its unit"),
        (Break::KeysByAddress, "one name is one metric"),
        (Break::ForgetsToGiveBack, "what a task held"),
        (Break::StopsAtZero, "a level is the sum of its changes"),
        (Break::AddsToGauges, "a gauge is the last value"),
    ] {
        let message = refusal(broken);
        assert!(message.contains(rule), "{rule:?} is not in {message:?}");
    }
}

#[test]
#[should_panic(expected = "two outputs share nothing")]
fn the_contract_refuses_outputs_that_share() {
    // Every call of `new` gives the same output, so the last one is not empty.
    let shared = Rc::new(MemoryMetrics::new());
    contract::check(
        || Rc::clone(&shared),
        |m, definition, labels| m.value(definition, labels),
    );
}

#[test]
fn a_dropped_task_gives_back_what_it_held() {
    static WAITING: UpDown = UpDown::new("test.calls.waiting", "Calls.", Unit::Count, &[]);
    let metrics = Rc::new(MemoryMetrics::new());
    let held = WAITING.hold(Rc::clone(&metrics), [], 1);
    let task = async move {
        let _held = held;
        std::future::pending::<()>().await;
    };
    assert_eq!(metrics.total(WAITING.definition()), 1);
    drop(task);
    assert_eq!(metrics.total(WAITING.definition()), 0);
}

#[test]
fn an_output_can_be_chosen_while_the_program_runs() {
    static CALLS: Counter = Counter::new("test.calls", "Calls.", Unit::Count, &[]);
    let memory = Rc::new(MemoryMetrics::new());
    let outputs: [Rc<dyn Metrics>; 2] = [Rc::new(NoMetrics), Rc::clone(&memory) as _];
    for output in outputs {
        CALLS.add(&output, [], 1);
    }
    let family = Family {
        definition: CALLS.definition(),
        series: [(vec![], 1)].into(),
    };
    assert_eq!(memory.families(), [family]);
}

const fn definition(name: &'static str, labels: &'static [&'static str]) -> Definition {
    Definition {
        name,
        help: "Help.",
        kind: Kind::Counter,
        unit: Unit::Count,
        labels,
    }
}

#[test]
fn a_mistake_in_a_definition_is_named() {
    static GOOD: Definition = definition("a.b_c.d1", &["role", "outcome"]);
    static SAME: Definition = definition("a.b.c_d1", &[]);
    static NO_HELP: Definition = Definition { help: " ", ..GOOD };
    static BAD_LABEL: Definition = definition("a.b", &["Role"]);
    static LABEL_TWICE: Definition = definition("a.b", &["role", "role"]);
    static ONE_PART: Definition = definition("writes", &[]);
    static EMPTY_PART: Definition = definition("a..b", &[]);
    static CAPITAL: Definition = definition("a.Bc", &[]);
    static BYTES: Definition = definition("a.b_bytes", &[]);
    static TOTAL: Definition = definition("a.total", &[]);
    static DIGIT_FIRST: Definition = definition("a.1b", &[]);

    assert_eq!(check_definitions(&contract::definitions()), Ok(()));
    assert_eq!(check_definitions(&[&GOOD]), Ok(()));
    assert_eq!(
        check_definitions(&[&GOOD, &GOOD]),
        Err(Mistake::Twice("a.b_c.d1"))
    );
    assert_eq!(
        check_definitions(&[&GOOD, &SAME]),
        Err(Mistake::Twice("a.b.c_d1"))
    );
    assert_eq!(
        check_definitions(&[&NO_HELP]),
        Err(Mistake::Help("a.b_c.d1"))
    );
    let said = Mistake::Twice("a.b").to_string();
    assert_eq!(said, "a.b is the name of two metrics");
    for bad in [&BYTES, &TOTAL] {
        assert_eq!(check_definitions(&[bad]), Err(Mistake::Unit(bad.name)));
    }
    for bad in [&BAD_LABEL, &LABEL_TWICE] {
        assert_eq!(check_definitions(&[bad]), Err(Mistake::Label("a.b")));
    }
    for bad in [&ONE_PART, &EMPTY_PART, &CAPITAL, &DIGIT_FIRST] {
        assert_eq!(check_definitions(&[bad]), Err(Mistake::Name(bad.name)));
    }
}
