//! The batcher under the walk, with the Quint model
//! `paros-consensus/models/Batcher.qnt` beside it: the correct core passes every
//! seed, each planted bug turns the model red, and each guard of the model
//! refuses a step that it alone refuses.

use std::rc::Rc;

use crate::rules::each_rule_has_a_script;
use crate::script::{Model, Script, load};
use consensus_sim::batcher::{BatchMutant, BatcherWalk, RUN_ONCE, model_reach, reach as batch};
use consensus_sim::campaign::{campaign, try_campaign, walk_of};
use moonpool_quint::{Label, Value, label, record};

/// Seeds of the walk.
const SEEDS: u64 = 2 * consensus_sim::cluster::SEEDS;

/// The model, compiled once for a test.
fn model() -> Model {
    load("Batcher.qnt")
}

#[test]
fn batcher() {
    let model = model();
    let walk = walk_of(BatcherWalk::default().followed(Rc::clone(&model)));
    campaign(
        &walk.seeds(SEEDS),
        &[
            batch::MERGED,
            batch::SCATTERED,
            batch::ALONE,
            batch::TWICE,
            batch::RESENT,
            batch::EMPTY_MERGED,
            model_reach::MERGED,
            model_reach::ANSWERED,
            model_reach::HELD_TWO,
        ],
    );
    // The walk takes every action of the model. No view has the name of these
    // variables: the views show `lanes` and `held` through `pending` and
    // `holds`, and the steps name what the others get.
    let model = model.borrow();
    let actions = [
        "Answer",
        "CrashBatcher",
        "Elect",
        "Flush",
        "Hold",
        "Land",
        "Learn",
        "Push",
        "Scatter",
        "Write",
    ];
    assert!(model.taken().keys().eq(actions), "{:?}", model.taken());
    assert_eq!(
        model.never_compared(),
        [
            "maxRecords",
            "maxBytes",
            "lanes",
            "led",
            "ran",
            "writes",
            "held",
            "batches",
            "results",
            "answers",
        ]
    );
}

/// Each planted bug turns the model red where it changes a step.
#[test]
fn the_model_refuses_each_planted_bug() {
    let model = model();
    for (mutant, wanted) in [
        (BatchMutant::ReverseLane, "no step Flush("),
        (BatchMutant::NoTable, "no step Land("),
    ] {
        let walk = walk_of(BatcherWalk::with(mutant).followed(Rc::clone(&model)));
        let walk = walk.seeds(SEEDS).env_prefix(None);
        let failure = try_campaign(&walk, &[]).expect_err("the model refuses the bug");
        let line = failure.lines().next().unwrap_or_default();
        eprintln!("{mutant:?}: {line}");
        assert!(line.contains(wanted), "{mutant:?}: {failure}");
    }
}

#[test]
fn a_batch_landed_with_no_client_table_is_caught_by_run_once() {
    let walk = walk_of(BatcherWalk::with(BatchMutant::NoTable).system());
    let walk = walk.seeds(SEEDS).env_prefix(None);
    let failure = try_campaign(&walk, &[]).expect_err("the mutant is caught");
    assert!(failure.contains(RUN_ONCE), "{failure}");
}

/// A write of the client `w`, with its count, its journal, its records and
/// their bytes.
fn write(client: u64, name: u64, k: u64, journal: u64, records: u64, bytes: u64) -> Label {
    let write = label!("Write", w = client, t = name, k = k);
    write.arg("j", journal).arg("n", records).arg("b", bytes)
}

fn push(t: u64) -> Label {
    label!("Push", t = t)
}

/// A batch to node 0, that the batcher thinks leads.
fn flush(j: u64, ws: &[u64]) -> Label {
    flush_to(0, j, ws)
}

fn flush_to(l: u64, j: u64, ws: &[u64]) -> Label {
    label!("Flush", l = l, j = j, ws = Value::list(ws.iter().copied()))
}

fn hold(j: u64, ws: &[u64]) -> Label {
    label!("Hold", j = j, ws = Value::list(ws.iter().copied()))
}

fn learn(l: u64, again: &[(u64, &[u64])]) -> Label {
    learn_and_send(l, l, again)
}

/// The batcher hears that `l` leads, and sends the batches to `to`.
fn learn_and_send(l: u64, to: u64, again: &[(u64, &[u64])]) -> Label {
    let dests = Value::set((!again.is_empty()).then_some(to));
    let again = again
        .iter()
        .map(|(j, ws)| record! { jr: *j, ws: Value::list(ws.iter().copied()) });
    label!("Learn", l = l, dests = dests, again = Value::list(again))
}

/// Ranges: a write, its position and its count of records.
fn ranges(ranges: &[(u64, u64, u64)]) -> Value {
    let ranges = ranges.iter();
    Value::list(ranges.map(|(tok, seq, n)| record! { tok: *tok, seq: *seq, n: *n }))
}

fn land(j: u64, ws: &[u64], seq: u64, out: &[(u64, u64, u64)]) -> Label {
    let ws = Value::list(ws.iter().copied());
    label!("Land", j = j, ws = ws, seq = seq, out = ranges(out))
}

fn scatter(batch: &[(u64, u64, u64)], out: &[(u64, u64, u64)]) -> Label {
    label!("Scatter", batch = ranges(batch), out = ranges(out))
}

fn answer(w: u64, t: u64, seq: u64, n: u64) -> Label {
    label!("Answer", w = w, t = t, seq = seq, n = n)
}

/// Three clients, the journals 0 and 1, and batches of 4 records and 10 bytes
/// at most.
fn start() -> Script {
    let start = label!(
        "start",
        clients = Value::set(1..4),
        journals = Value::set(0..2),
        max_records = 4,
        max_bytes = 10,
    );
    Script::start(model(), &start)
}

/// Each guard of the client and of the batcher has its control: a step that
/// this guard alone refuses.
#[test]
fn each_rule_of_the_batcher_has_its_control() {
    let mut run = start();
    run.refuses(&write(1, 0, 1, 0, 1, 1), "0 names no write")
        .refuses(&push(11), "a client made the write")
        .takes(&write(1, 11, 1, 0, 2, 2))
        .refuses(&write(1, 12, 2, 0, 1, 1), "a client waits for one write")
        .refuses(&write(2, 11, 1, 0, 1, 1), "a write has one name")
        .takes(&write(2, 21, 1, 0, 2, 2))
        .takes(&write(3, 31, 1, 0, 1, 1))
        .refuses(&flush(0, &[]), "a batch has a write")
        .takes(&push(11))
        .takes(&push(21))
        .holds("pending", &Value::from(2))
        .refuses(&push(31), "a lane has 4 records at most")
        .refuses(&flush(0, &[21, 11]), "a lane keeps the order")
        .refuses(&flush(0, &[11]), "a lane leaves whole")
        .refuses(&flush(1, &[11, 21]), "a lane is of one journal")
        .refuses(
            &flush_to(1, 0, &[11, 21]),
            "a batch goes to the node that the batcher thinks leads",
        )
        .takes(&flush(0, &[11, 21]))
        .holds("pending", &Value::from(0))
        .refuses(&flush(0, &[31]), "a write that fits goes with its lane");
    // A write over the limits: client 1 waits no more.
    run.takes(&land(0, &[11, 21], 0, &[(11, 0, 2), (21, 2, 2)]))
        .takes(&scatter(
            &[(11, 0, 2), (21, 2, 2)],
            &[(11, 0, 2), (21, 2, 2)],
        ))
        .takes(&answer(1, 11, 0, 2))
        .takes(&answer(2, 21, 2, 2))
        .refuses(&write(1, 12, 1, 0, 5, 5), "the counts of a client grow")
        .takes(&write(1, 12, 2, 0, 5, 5))
        .takes(&write(2, 22, 2, 1, 1, 11))
        .refuses(&push(12), "a write over the limits joins no lane")
        .refuses(&push(22), "a lane has 10 bytes at most")
        .takes(&push(31))
        .refuses(&flush(0, &[12]), "the lane leaves before a lone write")
        .takes(&flush(0, &[31]))
        .refuses(&flush(1, &[12]), "a lone write goes to its journal")
        .refuses(&flush(0, &[12, 12]), "a lone write is alone")
        .refuses(&flush(0, &[99]), "a client made the lone write")
        .takes(&flush(0, &[12]))
        .takes(&flush(1, &[22]));
    // Node 1 leads, and the batcher does not know.
    run.refuses(&hold(1, &[31]), "a held batch was sent")
        .takes(&hold(0, &[31]))
        .takes(&hold(1, &[22]))
        .holds("holds", &Value::from(2))
        .refuses(&learn(1, &[(0, &[31]), (1, &[22])]), "the node led")
        .takes(&label!("Elect", l = 1))
        .refuses(
            &learn(0, &[(0, &[31]), (1, &[22])]),
            "the batcher knew this leader",
        )
        .takes(&learn(0, &[]))
        .holds("holds", &Value::from(2))
        .refuses(
            &learn(1, &[(1, &[22]), (0, &[31])]),
            "the held batches keep the order",
        )
        .refuses(&learn(1, &[(0, &[31])]), "every held batch goes")
        .refuses(
            &learn_and_send(1, 0, &[(0, &[31]), (1, &[22])]),
            "the held batches go to the new leader",
        )
        .takes(&learn(1, &[(0, &[31]), (1, &[22])]))
        .holds("guess", &Value::from(1))
        .holds("holds", &Value::from(0));
    // A crash takes the lanes and the held batches.
    run.takes(&push(31))
        .takes(&hold(0, &[31]))
        .takes(&label!("CrashBatcher"))
        .holds("pending", &Value::from(0))
        .holds("holds", &Value::from(0))
        .holds("guess", &Value::from(0));
}

/// Each guard of the log, of the unbatcher and of an answer has its control.
#[test]
fn each_rule_of_a_landing_has_its_control() {
    let mut run = start();
    run.takes(&write(1, 11, 1, 0, 2, 2))
        .takes(&write(2, 21, 1, 0, 0, 0))
        .takes(&push(11))
        .takes(&push(21))
        .refuses(
            &land(0, &[11, 21], 0, &[(11, 0, 2), (21, 2, 0)]),
            "a batch that lands was sent",
        )
        .takes(&flush(0, &[11, 21]))
        .refuses(
            &land(0, &[11, 21], 1, &[(11, 0, 2), (21, 2, 0)]),
            "a batch lands at the end of its journal",
        )
        .refuses(
            &land(0, &[11, 21], 0, &[(11, 0, 2), (21, 0, 0)]),
            "a write lands after the one before it",
        )
        .takes(&land(0, &[11, 21], 0, &[(11, 0, 2), (21, 2, 0)]))
        .refuses(
            &land(0, &[11, 21], 2, &[(11, 2, 2), (21, 4, 0)]),
            "a write runs once",
        )
        .takes(&land(0, &[11, 21], 2, &[(11, 0, 2), (21, 2, 0)]))
        .holds("ends", &Value::map([(0, 2), (1, 0)]));
    let batch = [(11, 0, 2), (21, 2, 0)];
    run.refuses(&answer(1, 11, 0, 2), "an unbatcher sent the answer")
        .refuses(&scatter(&batch[..1], &batch[..1]), "the results were sent")
        .refuses(&scatter(&batch, &batch[..1]), "each result has its answer")
        .refuses(
            &scatter(&batch, &[(11, 2, 0), (21, 0, 2)]),
            "each write gets its own result",
        )
        .takes(&scatter(&batch, &batch))
        .refuses(&answer(2, 11, 0, 2), "an answer goes to its client")
        .takes(&answer(1, 11, 0, 2))
        .holds("waits", &Value::map([(1, 0), (2, 21), (3, 0)]));
    // Client 1 makes a later write in each journal. The first write is stale
    // in journal 0 only, and an old answer ends no wait.
    run.takes(&write(1, 12, 2, 1, 1, 1))
        .takes(&push(12))
        .takes(&flush(1, &[12]))
        .takes(&land(1, &[12], 0, &[(12, 0, 1)]))
        .takes(&land(0, &[11, 21], 2, &batch))
        .takes(&answer(1, 11, 0, 2))
        .holds("waits", &Value::map([(1, 12), (2, 21), (3, 0)]))
        .takes(&scatter(&[(12, 0, 1)], &[(12, 0, 1)]))
        .takes(&answer(1, 12, 0, 1))
        .takes(&write(1, 13, 3, 0, 1, 1))
        .takes(&push(13))
        .takes(&flush(0, &[13]))
        .takes(&land(0, &[13], 2, &[(13, 2, 1)]))
        .refuses(
            &land(0, &[11, 21], 3, &batch),
            "a stale write gets no answer",
        )
        .takes(&land(0, &[11, 21], 3, &[(21, 2, 0)]))
        .holds("ends", &Value::map([(0, 3), (1, 1)]));
}

/// Without any one of the rules of the model, one of the scripts fails.
#[test]
fn each_rule_of_the_model_has_a_script() {
    each_rule_has_a_script(
        "Batcher.qnt",
        &[
            (
                "records(ws) <= maxRecords and bytes(ws) <= maxBytes",
                "bytes(ws) <= maxBytes",
            ),
            (" and bytes(ws) <= maxBytes", ""),
            (
                "      ws == lanes.get(j),\n",
                "      ws.length() == lanes.get(j).length(),\n",
            ),
            (
                "ws == lanes.get(j)",
                "ws.indices().forall(i => i < lanes.get(j).length() and ws[i] == lanes.get(j)[i])",
            ),
            ("ws.length() == 1", "ws.length() > 0"),
            ("lanes' = lanes.set(j, List())", "lanes' = lanes"),
            ("held' = if (l == guess) held else List()", "held' = held"),
            ("held' = if (l == guess) held", "held' = if (false) held"),
            ("guess' = l,", "guess' = guess,"),
            ("lanes' = lanes.keys().mapBy(_ => List())", "lanes' = lanes"),
            (
                "held' = List(),\n    guess' = 0,\n    batches' = batches, results",
                "held' = held,\n    guess' = 0,\n    batches' = batches, results",
            ),
            (
                "guess' = 0,\n    batches' = batches, results",
                "guess' = guess,\n    batches' = batches, results",
            ),
            ("same.exists(u => writes.get(u).k > w.k)", "false"),
            ("same.contains(t)", "false"),
            (" and writes.get(u).jr == j)\n", ")\n"),
            (
                "if (waits.get(w) == t) waits.set(w, 0) else waits",
                "waits.set(w, 0)",
            ),
        ],
        &[
            each_rule_of_the_batcher_has_its_control,
            each_rule_of_a_landing_has_its_control,
        ],
    );
}
