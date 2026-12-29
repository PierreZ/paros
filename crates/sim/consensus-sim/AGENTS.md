# consensus-sim

Deterministic simulation testing of `paros-consensus`: a seeded random walk over the sans-IO
roles, with moonpool-walk. A seed is a run. The walk delivers, drops, duplicates and reorders
messages, crashes a party and restarts it from its disk, and makes the moves of the clients and
the clocks. After each step, the oracles judge the run.
Test only: `publish = false`, never a dependency of another crate.

## Rules

- **Depend on `paros-consensus` directly**, never on the `paros` facade (rule 3 of
  `crates/lib/paros/AGENTS.md`).
- **Drive the core through its public API only.** The core is never buggified and never mutated.
  The cluster is a driver: it honors the driver contract (`ready`, persist the writes, send the
  messages, `advance`) and crashes a party at the points that the contract allows: before
  the persist, inside it (the disk keeps the records of the batch without its scalars, the third
  image of the `WriteOp` doc; the relaxed writes that wait share it), and between the persist and the send. A crash may also lose a suffix of the
  writes that no fsync covers yet: the contract fsyncs only a batch that `MustSync::for_batch`
  marks `Sync`, so a relaxed `SetChosenIndex` may be lost, and a node may boot with a shorter
  chosen prefix than it learned. The traces follow it: a `restart` event carries `upto`, the
  learned slots at or above it that the restart forgets. The batch of a win is synced alone
  (`WriteOp::is_win`): the relaxed writes before it go on waiting.
- **An oracle shares no code with the code it judges.** The Phase-2 rule
  (`oracle/quorum.rs`) is written again from the papers. Its one link to the core is
  a test that agrees with `AcceptorConfig::has_phase2_quorum` on every subset of small systems.
- **Every oracle has a control**: a `Mutant` planted in the driver or the disk, and a test in
  `tests/mutants.rs` that the oracle catches it. A new oracle gets its mutant in the same PR.
- **One list of flavors.** `for_each_flavor!` (`cluster/flavor.rs`) names the constructor of
  every flavor, once. `Flavor::all`, the walks of `tests/flavors.rs`, the coverage gate and the
  differential check all read it, so a new flavor is one line there. A flavor that a second one
  covers (the same parties, a subset of its moves) goes: merge its sites into the larger one.
- **Every flavor walks a second time with no memory for old records**
  (`Flavor::small_memory`, `small_memory` in `tests/flavors.rs` and `tests/models/cluster.rs`).
- **Every flavor names the sites it must reach** (`Flavor::reach`, from `reach::*`), and
  `campaign` fails when no seed reaches one. A site name is at most 63 bytes: the assertion table keeps no more, and a cut
  name never matches (`campaign::try_campaign` refuses a longer one).
- **The campaign owns the assertion table** (`src/campaign.rs`). moonpool-walk judges every
  sometimes site it sees, the core's `probe!`s too. The campaign installs the table itself, so
  the walk judges no coverage, and the campaign judges only the sites of the flavor. The core's
  probes are judged once, over every walk, by `tests/coverage.rs`.
- **Every `probe!` of the core is reached.** `tests/coverage.rs` walks every flavor with exploration on and judges the union against the probes that
  `probes::core_probes` reads from the source of `paros-consensus`. There is no list of excused
  probes. A new probe in the core is reached by a walk in the same PR: add the walk move, the flavor or the steer that bends the
  cluster to it, never a larger budget alone. Each flavor also makes every move it allows.
- **A steer bends the walk, never the core.** A steer is a choice of the driver that makes a
  rare state likely: an aimed fault (`cluster/faults.rs` strikes the split floor), a
  flavor with a small quorum or small pages. It stays a legal move of a real deployment.
- The moonpool version of `moonpool-walk`, `moonpool-machine`, `moonpool-assertions`, `moonpool-tla` and
  `moonpool-explorer` here is the crates.io version of the `moonpool-assertions` line of
  `paros-consensus`, which the root `Cargo.toml` patches to one git commit: one copy of the
  assertion table.
- **A trace records only the steps that change a party's state.**
  A step is recorded when its batch reached the disk; a message sent again is not a step.
  Each event names its step with every argument, so a trace spec follows the trace with no
  search.
- **The walks are a trace harness** (`src/harness.rs`, `docs/walk-traces.md`).
  `Harness::all` lists the views (a `Spec` over a flavor, the decree and batcher walks);
  `examples/walk-traces.rs` writes their traces as NDJSON
  (`harness::ndjson`). A new event kind gets its encoding in
  `cluster/trace/encode.rs` and the `Spec`s that keep it, in the same PR.
- **The single decree and the batcher are state machines of moonpool.** Each party is a `Machine`
  around the unchanged core, and the `System` of moonpool-walk owns the messages, the disks and the
  crashes, also a crash inside a step. An oracle is an `.always(..)` of the system, and the liveness
  claim is its `.eventually(..)`. When the kit cannot say something, change it in moonpool.
- **A Quint model follows both walks** (`DecreeWalk::followed`, `BatcherWalk::followed`): it takes
  each step of the code, and both must have the same state. The model is in the crate of the role,
  `crates/lib/paros-consensus/models/`. Write it from the paper, never from the code. Build the
  label of a step from what the party sent or wrote, never from what it should send. Each rule of
  the model has its control in a scripted test (`each_rule_of_.._has_its_control`), and each planted
  bug turns the model red. `each_rule_of_the_model_has_a_script` takes each guard out of the model
  and must see a script fail; add a rule that is not a guard to its list. The driver of a role
  never repeats a guard of the core, or the core could lose it and stay green. The model is one more judge: no oracle depends on it, and there is no
  list of steps that it may skip.
- **A tool of this crate is an example, never a bin target.** The coverage job builds
  `tests/coverage.rs` with `paros-consensus` instrumented, and cargo links every bin of the
  package for it; a bin cannot link the sancov runtime, a dev-dependency (moonpool-explorer).
- **Every view names the rules its traces must meet** (`Spec::rules`,
  `cluster/trace/rules.rs`), the ones of its own flavor too. `tests/harness.rs` fails when no
  searched walk meets a rule: a trace that never takes a step shows a model nothing. When the
  walks cannot meet a rule, add the walk move or the steer, as for a probe.
- **Every planted bug of the driver that the oracles miss is a control of the traces**
  (`Control::all`): its walks that hold the bug and pass every oracle go to
  `traces/controls/`, and a model checked against the traces must refuse some trace of each. A walk holds the
  bug when the bug's site recorded a `Planted` event (the bug changed a step); a new control
  records `Planted` at its site. `tests/harness.rs` fails when no walk of a control within
  `CONTROL_SEEDS` holds the bug and passes the oracles (when the oracles catch every walk,
  it is an oracle control: move it to `tests/mutants.rs`).

## Where a change goes

Each module's doc (`//!`) says what it does and why, and each `Flavor`, `Steer` and `Mutant`
has its own; read them before you change the module.

| Concern | File |
|---|---|
| a walk over many seeds, and the sites it must reach | `src/campaign.rs`, `src/probes.rs` |
| the safety oracles, written again from the papers | `src/oracle.rs`, `src/oracle/` |
| the model of a deployment, its driver loop, the liveness judge (`Cluster::converged`) | `src/cluster.rs`, `src/cluster/sites.rs` |
| what a flavor deploys, its steer, its limits, the planted bugs | `src/cluster/flavor.rs` |
| a replica that loses its store; the former store of a replica that moved | `src/cluster/{seats,former}.rs` |
| the disk of a party, and what a crash leaves of a batch | `src/cluster/disk.rs` |
| disk faults; retirement and the pools; the controllers; the owners of the matchmaker set | `src/cluster/{faults,retire,control,handover}.rs` |
| the many writers of a journal, their claims and releases; the client readers | `src/cluster/{writers,readers}.rs` |
| a member that is cut off; a leader that its own move removes; a retirement record that a handover drops | `src/cluster/{cut_off,removed,dropped}.rs` |
| a proxy leader that is down, slow or cut off under steady writes | `src/cluster/steady.rs` |
| links that carry large values for many ticks | `src/cluster/slow_links.rs` |
| a member of a grid that is down, slow or cut off under steady writes | `src/cluster/lost_member.rs` |
| the steps of a walk as events, one view for each hand trace spec | `src/cluster/trace.rs`, `src/cluster/trace/` |
| the single decree and the batcher, each under its own walk | `src/decree.rs`, `src/batcher.rs` |
| the views and controls of the trace harness | `src/harness.rs`, `src/trace.rs` |

## Tests and seeds

- `tests/models/decree.rs`, `tests/models/batcher.rs`: the single decree and the batcher, each with its Quint
  model beside it, and the controls of the oracles, of the model and of each rule of the model. They
  run the program `quint` of the dev shell, and fail without it. `log.rs` has the scripts of
  `Log.qnt`, which the walks of the cell with no faulty record follow (`cluster.rs`). `handover.rs` has
  the scripts of `Handover.qnt` and the walks that follow it, and `cell.rs` gives the events of a walk
  of the cell to a model. `script.rs` beside them loads a
  model and scripts its steps, and `rules.rs` takes a rule out of it.
- `examples/check-models.rs`: TLC over every state of a small size of each model, and the wrong
  rules that the size must refute. For a person, not for CI (`docs/walk-traces.md`).
- `tests/flavors.rs`: one walk for each flavor. The
  `proxy-leaders`, `lost-proxy` and `lost-member` walks are the judges of the proxy leader, which has no other
  model in Rust.
- `tests/mutants.rs`: each oracle catches its mutant (`tests/models/decree.rs` and `tests/models/batcher.rs` for their walks).
- `tests/differential.rs`: every flavor walks 12 fixed seeds and the digest of every batch is
  compared with `tests/differential.txt`. A change that says it changes no behaviour of the core
  leaves the file as it is. A pull request that changes the core's behaviour or a walk on
  purpose writes it again (`DIFFERENTIAL_WRITE=1`) and names the change.
- `tests/coverage.rs`: the coverage gate, over all walks with exploration on. Its module doc
  has the shards; `SEEDS` and `EXPLORE` are the budget. Branch coverage needs the instrumented build that CI's
  `coverage-shard` jobs run:
  `RUSTC_WRAPPER=$PWD/scripts/sancov-rustc.sh SANCOV_CRATES=paros_consensus cargo nextest run
  --release --target-dir target/sancov -p consensus-sim --test coverage --no-capture`. Without
  it only the probes steer. The `test` job leaves the gate out, because it is too long in debug;
  the `Coverage nightly` workflow runs it with more seeds.
- `tests/harness.rs`: each view meets its rules within the seed search, and each control keeps
  a walk that the oracles pass. One bound of seeds serves every control: no pinned seed.
- A long run: `MOONPOOL_WALK_SEEDS=1500 cargo nextest run --release -p consensus-sim`. One seed:
  `MOONPOOL_WALK_SEED=17`. The other knobs: `MOONPOOL_WALK_FROM`, `_STEPS`, `_TAIL`, and
  `_EXPLORE` (the runs each root seed may add). A failure in a branched run prints its timeline:
  `MOONPOOL_WALK_TIMELINE=17@120:9e37…` runs it again alone.
- A red seed is a finding. Reproduce it alone, find the cause, and fix the core with a red unit
  test first, or fix the oracle with the reason in the commit message.
