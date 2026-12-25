//! A store that records what it does, with no knowledge of where the numbers
//! go: `cargo run -p paros-metrics --example record`.

use paros_metrics::{Counter, Gauge, MemoryMetrics, Metrics, NoMetrics, Unit, UpDown};

static WRITES: Counter<1> = Counter::new(
    "shop.store.writes",
    "Writes of the store, by outcome.",
    Unit::Count,
    &["outcome"],
);
static WRITE_TIME: Counter = Counter::new(
    "shop.store.write.time",
    "Time in the writes of the store.",
    Unit::Nanoseconds,
    &[],
);
static ACTIVE: UpDown = UpDown::new(
    "shop.store.writes.active",
    "Writes that did not end yet.",
    Unit::Count,
    &[],
);
static FREE: Gauge = Gauge::new("shop.store.free", "Bytes that are free.", Unit::Bytes, &[]);

struct Store<M> {
    free: u64,
    metrics: M,
}

impl<M: Metrics + Clone> Store<M> {
    fn new(free: u64, metrics: M) -> Self {
        // A zero shows both outcomes before the first failure.
        WRITES.add(&metrics, ["ok"], 0);
        WRITES.add(&metrics, ["full"], 0);
        FREE.set(&metrics, [], free);
        Self { free, metrics }
    }

    /// Writes `bytes` in `nanoseconds`, or refuses them.
    fn write(&mut self, bytes: u64, nanoseconds: u64) -> bool {
        // Each way out of this function gives the part back.
        let _active = ACTIVE.hold(self.metrics.clone(), [], 1);
        let Some(free) = self.free.checked_sub(bytes) else {
            WRITES.add(&self.metrics, ["full"], 1);
            return false;
        };
        self.free = free;
        WRITES.add(&self.metrics, ["ok"], 1);
        WRITE_TIME.add(&self.metrics, [], nanoseconds);
        FREE.set(&self.metrics, [], free);
        true
    }
}

/// The work is the same with each output.
fn work<M: Metrics + Clone>(metrics: M) -> [bool; 3] {
    let mut store = Store::new(100, metrics);
    [
        store.write(60, 2_000_000),
        store.write(60, 0),
        store.write(30, 4_000_000),
    ]
}

fn main() {
    let metrics = MemoryMetrics::new();
    let answers = work(&metrics);
    assert_eq!(answers, work(NoMetrics), "to record changes nothing");

    for family in metrics.families() {
        for (labels, value) in family.series {
            println!("{} {labels:?} {value}", family.definition.name);
        }
    }
    assert_eq!(metrics.value(WRITES.definition(), &["ok"]), Some(2));
    assert_eq!(metrics.value(WRITES.definition(), &["full"]), Some(1));
    assert_eq!(metrics.value(FREE.definition(), &[]), Some(10));
    assert_eq!(metrics.total(ACTIVE.definition()), 0);

    // Two counters give the average time of a write.
    let writes = metrics.value(WRITES.definition(), &["ok"]).unwrap_or(0);
    let average = metrics.total(WRITE_TIME.definition()) / writes;
    println!("average write: {average} ns");
    assert_eq!(average, 3_000_000);
}
