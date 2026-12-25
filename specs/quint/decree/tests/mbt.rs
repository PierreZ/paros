//! The traces of `Decree.qnt` replayed on `paros_consensus`: Quint draws
//! random runs of the model, and each step of a run is one call of the real
//! `Acceptor` or `Decree`. After each step the state of the code must equal
//! the state of the model.
//!
//! Run it with `quint` on the `PATH`: `cargo test -- --nocapture`. A run
//! that fails prints its seed: `QUINT_SEED=<seed> cargo test`.

use std::collections::BTreeMap;

use paros_consensus::acceptor::{AcceptOutcome, Acceptor, PrepareOutcome};
use paros_consensus::contract::AcceptorWrite;
use paros_consensus::decree::{AcceptFold, DECREE_SLOT, Decree};
use paros_consensus::membership::{AcceptorConfig, QuorumSystem};
use paros_consensus::types::{FNV_OFFSET, Fingerprint, Weigh, fnv1a};
use paros_consensus::{Ballot, NodeId};
use quint_connect::*;
use serde::Deserialize;

/// The value of a decree: the number of the ballot that first proposed it.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Value(i64);

impl Fingerprint for Value {
    fn fingerprint(&self) -> u64 {
        fnv1a(FNV_OFFSET, &self.0.to_le_bytes())
    }
}

impl Weigh for Value {
    fn weight(&self) -> u64 {
        8
    }
}

/// The ballot of the model's ballot `b`: round `b` of proposer `100 + b`.
fn ballot(b: i64) -> Ballot {
    let round = u64::try_from(b).expect("a ballot of the model is positive");
    Ballot {
        round,
        node: NodeId(100 + round),
        step: 0,
    }
}

/// The model's number of a ballot of the code, 0 for the zero ballot.
fn rank(ballot: Ballot) -> i64 {
    i64::try_from(ballot.round).expect("a small round")
}

fn node(name: &str) -> NodeId {
    NodeId(name[1..].parse().expect("an acceptor is named a<number>"))
}

fn acceptors() -> AcceptorConfig {
    AcceptorConfig::new(vec![NodeId(1), NodeId(2), NodeId(3)], QuorumSystem::Majority)
}

/// One acceptor: the role and what it wrote.
struct Machine {
    acceptor: Acceptor<Value>,
    promised: Ballot,
    accepted: Option<(Ballot, Value)>,
}

impl Machine {
    fn new() -> Self {
        Self {
            acceptor: Acceptor::new(Ballot::zero(), BTreeMap::new(), DECREE_SLOT, BTreeMap::new()),
            promised: Ballot::zero(),
            accepted: None,
        }
    }

    fn persist(&mut self, writes: Vec<AcceptorWrite<Value>>) {
        for write in writes {
            match write {
                AcceptorWrite::SetPromise(ballot) => self.promised = ballot,
                AcceptorWrite::AppendAccepted { ballot, value, .. } => {
                    self.accepted = Some((ballot, value));
                }
            }
        }
    }
}

/// The state that the model and the code must share after each step.
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Shared {
    prom: BTreeMap<String, i64>,
    vbal: BTreeMap<String, i64>,
    vval: BTreeMap<String, i64>,
    value: BTreeMap<i64, i64>,
    preempted: BTreeMap<i64, i64>,
    chosen: BTreeMap<i64, bool>,
}

#[derive(Debug, Deserialize)]
struct Promise {
    acc: String,
    bal: i64,
    vbal: i64,
    vval: i64,
}

#[derive(Debug, Deserialize)]
struct Nack {
    bal: i64,
    promised: i64,
}

#[derive(Debug, Deserialize)]
struct Vote {
    acc: String,
    bal: i64,
}

#[derive(Default)]
struct DecreeDriver {
    machines: BTreeMap<String, Machine>,
    decrees: BTreeMap<i64, Decree<NodeId, Value>>,
    chosen: BTreeMap<i64, bool>,
}

impl State<DecreeDriver> for Shared {
    fn from_driver(driver: &DecreeDriver) -> Result<Self> {
        let per_acceptor = |read: fn(&Machine) -> i64| {
            driver.machines.iter().map(|(name, m)| (name.clone(), read(m))).collect()
        };
        let per_ballot = |read: &dyn Fn(Option<&Decree<NodeId, Value>>) -> i64| {
            (1..=3).map(|b| (b, read(driver.decrees.get(&b)))).collect()
        };
        Ok(Self {
            // What the acceptor answers with must be what it wrote.
            prom: per_acceptor(|m| {
                assert_eq!(m.acceptor.promised(), m.promised, "the promise is written");
                rank(m.promised)
            }),
            vbal: per_acceptor(|m| m.accepted.as_ref().map_or(0, |(at, _)| rank(*at))),
            vval: per_acceptor(|m| m.accepted.as_ref().map_or(0, |(_, value)| value.0)),
            value: per_ballot(&|d| d.and_then(Decree::value).map_or(0, |value| value.0)),
            preempted: per_ballot(&|d| d.and_then(Decree::preempted).map_or(0, rank)),
            chosen: (1..=3).map(|b| (b, driver.chosen.get(&b).copied().unwrap_or(false))).collect(),
        })
    }
}

impl Driver for DecreeDriver {
    type State = Shared;

    fn step(&mut self, step: &Step) -> Result {
        switch!(step {
            init => self.init(),
            Open(b) => self.open(b),
            Prepare(a, b) => self.prepare(a, b),
            Promised(p) => self.promised(p),
            Nacked(n) => self.nacked(n),
            Accept(a, b) => self.accept(a, b),
            Accepted(v) => self.accepted(v),
        })
    }
}

impl DecreeDriver {
    fn init(&mut self) {
        self.machines = ["a1", "a2", "a3"].into_iter().map(|a| (a.to_owned(), Machine::new())).collect();
        self.decrees.clear();
        self.chosen.clear();
    }

    fn open(&mut self, b: i64) {
        self.decrees.insert(b, Decree::new(ballot(b), acceptors(), Value(b)));
    }

    fn prepare(&mut self, a: String, b: i64) {
        let machine = self.machines.get_mut(&a).expect("an acceptor");
        let mut writes = Vec::new();
        let outcome = machine.acceptor.prepare(ballot(b), DECREE_SLOT, &mut writes);
        machine.persist(writes);
        // The model wrote the answer; the code must give the same one.
        let promised = matches!(outcome, PrepareOutcome::Promised { .. });
        assert_eq!(promised, rank(machine.acceptor.promised()) == b, "the answer to Prepare({b}) of {a}");
    }

    fn promised(&mut self, p: Promise) {
        let vote = (p.vbal > 0).then(|| (ballot(p.vbal), Value(p.vval)));
        self.decrees.get_mut(&p.bal).expect("an open ballot").on_promise(node(&p.acc), vote);
    }

    fn nacked(&mut self, n: Nack) {
        self.decrees.get_mut(&n.bal).expect("an open ballot").on_nack(ballot(n.promised));
    }

    fn accept(&mut self, a: String, b: i64) {
        let value = self.decrees[&b].value().cloned().expect("Phase 2 is open");
        let machine = self.machines.get_mut(&a).expect("an acceptor");
        if machine.acceptor.admit(ballot(b), DECREE_SLOT) == AcceptOutcome::Admitted {
            let mut writes = Vec::new();
            machine.acceptor.set_promise(ballot(b), &mut writes);
            machine.acceptor.record_accepted(DECREE_SLOT, ballot(b), value, &mut writes);
            machine.persist(writes);
        }
    }

    fn accepted(&mut self, v: Vote) {
        let fold = self.decrees.get_mut(&v.bal).expect("an open ballot").on_accepted(node(&v.acc));
        if matches!(fold, AcceptFold::Chosen(_)) {
            self.chosen.insert(v.bal, true);
        }
    }
}

#[quint_run(spec = "Decree.qnt", max_samples = 2000, max_steps = 40)]
fn the_code_follows_the_model() -> impl Driver {
    DecreeDriver::default()
}
