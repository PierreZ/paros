//! Throwaway proof: a seeded walk drives the real `paros_consensus` decree,
//! and the Quint model `Follow.qnt` follows each step in process (the Rust
//! evaluator of Quint as a library, no `quint` binary at run time).
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::{Duration, Instant};

use paros_consensus::acceptor::{AcceptOutcome, Acceptor, PrepareOutcome};
use paros_consensus::contract::AcceptorWrite;
use paros_consensus::decree::{AcceptFold, DECREE_SLOT, Decree};
use paros_consensus::membership::{AcceptorConfig, QuorumSystem};
use paros_consensus::types::{FNV_OFFSET, Fingerprint, Weigh, fnv1a};
use paros_consensus::{Ballot, NodeId};
use quint_evaluator::Verbosity;
use quint_evaluator::evaluator::{CompiledExpr, Env, Interpreter};
use quint_evaluator::ir::QuintOutput;
use quint_evaluator::storage::Storage;
use quint_evaluator::value::Value as QValue;
use serde_json::{Value as J, json};

// ---------- the model, in process ----------
struct Model {
    interp: Interpreter,
    env: Env,
    storage: Rc<RefCell<Storage>>,
    init: CompiledExpr,
    step: CompiledExpr,
    inv: CompiledExpr,
}

impl Model {
    fn load(json: &str) -> Self {
        let out: QuintOutput = serde_json::from_str(json).expect("the IR of quint compile");
        let find = |name: &str| out.find_definition_by_name(name).expect(name).expr.clone();
        let (init, step, inv) = (find("q::init"), find("q::step"), find("q::inv"));
        let storage = Rc::new(RefCell::new(Storage::default()));
        let env = Env::new(storage.clone(), Verbosity::default());
        let mut interp = Interpreter::with_var_storage(out.table.clone(), storage.clone());
        let (init, step, inv) = (interp.compile(&init), interp.compile(&step), interp.compile(&inv));
        Self { interp, env, storage, init, step, inv }
    }
    fn reset(&mut self) {
        assert!(self.init.execute(&mut self.env).expect("init").as_bool());
        self.interp.shift();
    }
    /// Take the step `ev` names. False: the model has no such step here.
    fn follow(&mut self, ev: &J) -> bool {
        let value = QValue::from_itf(serde_json::from_value::<itf::Value>(ev.clone()).expect("itf"));
        {
            let storage = self.storage.borrow();
            let reg = storage.vars.iter().map(|(_, r)| r).find(|r| r.borrow().name == "ev").expect("var ev");
            reg.borrow_mut().value = Some(value);
        }
        if !self.step.execute(&mut self.env).expect("step").as_bool() {
            return false;
        }
        self.interp.shift();
        assert!(self.inv.execute(&mut self.env).expect("inv").as_bool(), "the model broke its invariant");
        true
    }
    fn state(&self) -> J {
        serde_json::to_value(self.storage.borrow().as_record().to_itf()).expect("json")
    }
}

fn int(n: i64) -> J { json!({ "#bigint": n.to_string() }) }
fn unint(v: &J) -> i64 { v["#bigint"].as_str().expect("int").parse().expect("int") }
fn ev(act: &str) -> J {
    json!({ "act": act, "a": "", "b": int(0),
        "p": { "acc": "", "bal": int(0), "vbal": int(0), "vval": int(0) },
        "n": { "bal": int(0), "promised": int(0) }, "v": { "acc": "", "bal": int(0) } })
}

// ---------- the code under test (as in specs/quint/decree/tests/mbt.rs) ----------
#[derive(Clone, Debug, PartialEq, Eq)]
struct Val(i64);
impl Fingerprint for Val { fn fingerprint(&self) -> u64 { fnv1a(FNV_OFFSET, &self.0.to_le_bytes()) } }
impl Weigh for Val { fn weight(&self) -> u64 { 8 } }
fn ballot(b: i64) -> Ballot { let round = b as u64; Ballot { round, node: NodeId(100 + round), step: 0 } }
fn rank(b: Ballot) -> i64 { b.round as i64 }
fn node(name: &str) -> NodeId { NodeId(name[1..].parse().expect("a<number>")) }
fn acceptors() -> AcceptorConfig { AcceptorConfig::new(vec![NodeId(1), NodeId(2), NodeId(3)], QuorumSystem::Majority) }

struct Machine { acceptor: Acceptor<Val>, promised: Ballot, accepted: Option<(Ballot, Val)> }
impl Machine {
    fn new() -> Self { Self { acceptor: Acceptor::new(Ballot::zero(), BTreeMap::new(), DECREE_SLOT, BTreeMap::new()), promised: Ballot::zero(), accepted: None } }
    fn persist(&mut self, writes: Vec<AcceptorWrite<Val>>) {
        for w in writes { match w {
            AcceptorWrite::SetPromise(b) => self.promised = b,
            AcceptorWrite::AppendAccepted { ballot, value, .. } => self.accepted = Some((ballot, value)),
        } }
    }
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum Mutant { None, RestartLosesPromise, VoteWithoutAdmit, CountPromiseOfOtherBallot }

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 { self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15); let mut z = self.0; z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9); z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb); z ^ (z >> 31) }
    fn below(&mut self, n: usize) -> usize { (self.next() % n as u64) as usize }
}

#[derive(Default)]
struct Stats { steps: u64, model: Duration, restarts: u64, chosen: u64, adopted: u64 }

/// One walk. Err: the step where the model refused, or where the states differ.
fn walk(seed: u64, steps: usize, mutant: Mutant, model: &mut Model, stats: &mut Stats) -> Result<(), String> {
    let names = ["a1", "a2", "a3"];
    let mut rng = Rng(seed);
    let mut machines: BTreeMap<&str, Machine> = names.iter().map(|a| (*a, Machine::new())).collect();
    let mut decrees: BTreeMap<i64, Decree<NodeId, Val>> = BTreeMap::new();
    let mut chosen: BTreeMap<i64, bool> = BTreeMap::new();
    let (mut promises, mut nacks, mut votes): (Vec<J>, Vec<J>, Vec<J>) = (vec![], vec![], vec![]);
    model.reset();
    for i in 0..steps {
        let a = names[rng.below(3)];
        let b = 1 + rng.below(3) as i64;
        let mut e;
        match rng.below(10) {
            0 if !decrees.contains_key(&b) => {
                decrees.insert(b, Decree::new(ballot(b), acceptors(), Val(b)));
                e = ev("Open"); e["b"] = int(b);
            }
            1 | 2 if decrees.contains_key(&b) => {
                let m = machines.get_mut(a).expect("acceptor");
                let mut writes = Vec::new();
                let outcome = m.acceptor.prepare(ballot(b), DECREE_SLOT, &mut writes);
                m.persist(writes);
                if matches!(outcome, PrepareOutcome::Promised { .. }) {
                    let (vb, vv) = m.accepted.as_ref().map_or((0, 0), |(at, v)| (rank(*at), v.0));
                    promises.push(json!({ "acc": a, "bal": int(b), "vbal": int(vb), "vval": int(vv) }));
                } else {
                    nacks.push(json!({ "bal": int(b), "promised": int(rank(m.acceptor.promised())) }));
                }
                e = ev("Prepare"); e["a"] = json!(a); e["b"] = int(b);
            }
            3 | 4 if !promises.is_empty() => {
                let p = promises[rng.below(promises.len())].clone(); // stays in the bag: late, twice, never
                let (vb, vv) = (unint(&p["vbal"]), unint(&p["vval"]));
                let mut bal = unint(&p["bal"]);
                if mutant == Mutant::CountPromiseOfOtherBallot && decrees.contains_key(&b) { bal = b; }
                decrees.get_mut(&bal).expect("open").on_promise(node(p["acc"].as_str().expect("acc")), (vb > 0).then(|| (ballot(vb), Val(vv))));
                e = ev("Promised"); e["p"] = p;
            }
            5 if !nacks.is_empty() => {
                let n = nacks[rng.below(nacks.len())].clone();
                decrees.get_mut(&unint(&n["bal"])).expect("open").on_nack(ballot(unint(&n["promised"])));
                e = ev("Nacked"); e["n"] = n;
            }
            6 | 7 if decrees.get(&b).is_some_and(|d| d.value().is_some()) => {
                let value = decrees[&b].value().cloned().expect("phase 2");
                let m = machines.get_mut(a).expect("acceptor");
                let admitted = m.acceptor.admit(ballot(b), DECREE_SLOT) == AcceptOutcome::Admitted;
                if admitted || (mutant == Mutant::VoteWithoutAdmit && m.accepted.is_none()) {
                    let mut writes = Vec::new();
                    if admitted { m.acceptor.set_promise(ballot(b), &mut writes); }
                    if admitted { m.acceptor.record_accepted(DECREE_SLOT, ballot(b), value, &mut writes); m.persist(writes); }
                    else { m.accepted = Some((ballot(b), value)); } // the planted bug: the driver writes the vote itself
                    votes.push(json!({ "acc": a, "bal": int(b) }));
                } else {
                    nacks.push(json!({ "bal": int(b), "promised": int(rank(m.acceptor.promised())) }));
                }
                e = ev("Accept"); e["a"] = json!(a); e["b"] = int(b);
            }
            8 if !votes.is_empty() => {
                let v = votes[rng.below(votes.len())].clone();
                let bal = unint(&v["bal"]);
                if matches!(decrees.get_mut(&bal).expect("open").on_accepted(node(v["acc"].as_str().expect("acc"))), AcceptFold::Chosen(_)) {
                    chosen.insert(bal, true);
                }
                e = ev("Accepted"); e["v"] = v;
            }
            9 => {
                // A fault of the walk: the acceptor crashes and boots from its disk.
                // The model has no step for it: a restart that loses nothing changes no variable.
                let m = machines.get_mut(a).expect("acceptor");
                if mutant == Mutant::RestartLosesPromise {
                    m.promised = m.accepted.as_ref().map_or(Ballot::zero(), |(at, _)| *at); // the promise had no fsync
                }
                let records = m.accepted.clone().map(|r| (DECREE_SLOT, r)).into_iter().collect();
                m.acceptor = Acceptor::new(m.promised, records, DECREE_SLOT, BTreeMap::new());
                stats.restarts += 1;
                continue;
            }
            _ => continue,
        }
        stats.steps += 1;
        let t = Instant::now();
        let followed = model.follow(&e);
        let state = if followed { model.state() } else { J::Null };
        stats.model += t.elapsed();
        if !followed {
            return Err(format!("step {i}: the model has no step {} {}", e["act"], compact(&e)));
        }
        // the projection: the state of the code against the state of the model
        let map = |var: &str| -> BTreeMap<String, i64> {
            state[var]["#map"].as_array().expect("map").iter().map(|kv| {
                let k = kv[0].as_str().map_or_else(|| unint(&kv[0]).to_string(), str::to_owned);
                let v = kv[1].as_bool().map_or_else(|| unint(&kv[1]), i64::from);
                (k, v)
            }).collect()
        };
        let per_acc = |f: &dyn Fn(&Machine) -> i64| -> BTreeMap<String, i64> { machines.iter().map(|(n, m)| ((*n).to_owned(), f(m))).collect() };
        let per_bal = |f: &dyn Fn(i64) -> i64| -> BTreeMap<String, i64> { (1..=3).map(|b| (b.to_string(), f(b))).collect() };
        let code = [
            ("prom", per_acc(&|m| rank(m.acceptor.promised()))),
            ("vbal", per_acc(&|m| m.accepted.as_ref().map_or(0, |(at, _)| rank(*at)))),
            ("vval", per_acc(&|m| m.accepted.as_ref().map_or(0, |(_, v)| v.0))),
            ("value", per_bal(&|b| decrees.get(&b).and_then(Decree::value).map_or(0, |v| v.0))),
            ("preempted", per_bal(&|b| decrees.get(&b).and_then(Decree::preempted).map_or(0, rank))),
            ("chosen", per_bal(&|b| i64::from(chosen.get(&b).copied().unwrap_or(false)))),
        ];
        for (var, got) in code {
            let want = map(var);
            if got != want {
                return Err(format!("step {i} {} {}: {var} of the code {got:?}, of the model {want:?}", e["act"], compact(&e)));
            }
        }
        if e["act"] == "Accepted" && chosen.values().any(|c| *c) { stats.chosen += 1; }
        if (1..=3).any(|b| decrees.get(&b).and_then(Decree::value).is_some_and(|v| v.0 != b)) { stats.adopted += 1; }
    }
    Ok(())
}

fn compact(e: &J) -> String {
    match e["act"].as_str().unwrap_or("") {
        "Open" => format!("b={}", unint(&e["b"])),
        "Prepare" | "Accept" => format!("a={} b={}", e["a"], unint(&e["b"])),
        "Promised" => e["p"].to_string(), "Nacked" => e["n"].to_string(), _ => e["v"].to_string(),
    }
}

fn main() {
    let t = Instant::now();
    let mut model = Model::load(&std::fs::read_to_string("Follow.json").expect("Follow.json"));
    println!("model loaded and compiled in {:?}", t.elapsed());
    let seeds: u64 = std::env::var("SEEDS").ok().and_then(|s| s.parse().ok()).unwrap_or(2000);
    for mutant in [Mutant::None, Mutant::RestartLosesPromise, Mutant::VoteWithoutAdmit, Mutant::CountPromiseOfOtherBallot] {
        let (t, mut stats, mut red, mut first) = (Instant::now(), Stats::default(), 0u64, None);
        for seed in 1..=seeds {
            if let Err(why) = walk(seed, 120, mutant, &mut model, &mut stats) {
                red += 1;
                first.get_or_insert((seed, why));
            }
        }
        println!("{mutant:?}: {seeds} seeds, {} model steps, {} restarts, {red} red seeds, total {:?}, in the model {:?} ({:.1} us/step); walks with a chosen value {}, steps with an adopted value {}",
            stats.steps, stats.restarts, t.elapsed(), stats.model, stats.model.as_secs_f64() * 1e6 / stats.steps as f64, stats.chosen, stats.adopted);
        if let Some((seed, why)) = first { println!("  first red seed {seed}: {why}"); }
    }
}
