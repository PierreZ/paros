# Quint in moonpool: how to wire the crates

Study of 2026-12-25. No code was written in a repository. The experiments are in `/home/user/trial/agent/`.
Each claim has a source: **ran** (I ran it), **read** (file path), or **my reading** (a judgement).

## Summary

1. Quint does not replace moonpool-walk. It gives the walk one new judge: the model follows each step of each seed, in process.
2. I ran this judge. A seeded walk drove the real `paros_consensus` decree, and `Decree.qnt` followed each step through the Rust evaluator of Quint, used as a library. 2000 walks, 113,848 model steps, 0 red seeds, 9.2 s. Three planted driver bugs went red on seed 1, 5 and 1.
3. One model step costs about 65 microseconds. TLC costs about 1 second for each trace. So the model can judge all seeds, not a sample.
4. The Quint CLI has no command that answers "is this trace a behaviour of the model". A generated `run` plus `quint test` works, but it costs about 50 ms for each event and one chained `run` of 40 steps breaks the Rust backend (12 steps pass).
5. Put the new code in a new crate, `moonpool-quint`. Keep `moonpool-tla` with zero dependencies and keep `moonpool-walk` free of any checker.
6. The Rust evaluator (`quint_evaluator`) is not on crates.io. A crate that needs it cannot be published. `moonpool-quint` must stay unpublished, as `moonpool-rpc-sim` is.
7. Do not make quint-connect a dependency of moonpool. Keep it in paros for the runs where the model drives. Replace it later with a small ITF reader.
8. For "model as a guide" and "counterexample as a regression test", keep the ITF file in the repository, not the Quint seed. And note: `quint verify` with TLC or Apalache gives a counterexample with no action names.
9. First step: add the follower to the decree walk of `consensus-sim` in paros. Its controls (the planted driver bugs that the oracles miss) must go red.

## A. The possible wirings

### A0. What I ran, in short

| # | Experiment | Result |
|---|---|---|
| E1 | Hand trace of 12 events to a generated `run`, then `quint test` | good trace: pass, 1.4 s. Three bad traces: fail, 1.3 to 1.4 s each |
| E2 | Same method, traces of 40 and 500 events with the full state as projection | 40 events: 4.1 s. 500 events: 26 s (0.65 s in the evaluator, the rest in the parser and the type checker) |
| E3 | Same method, 40 chained steps in one `run`, Rust backend | fails: `Error: recursion limit exceeded` (QNT516). Chunks of 10 steps fix it |
| E4 | The Rust evaluator as a library: the walk drives the real code, the model follows in process | 2000 seeds green in 9.2 s, 65 us for each model step; 3 mutants red |
| E5 | Same Quint seed two times; then with the TypeScript backend | same trace two times; a different trace with the other backend |
| E6 | `quint run --observation adopted --mbt --out-itf` | a run of 39 states with action names, 1.9 s |
| E7 | `quint run --mbt --n-traces 2000 --out-itf` (what quint-connect runs) | killed for lack of memory after 74 s and 1386 files (103 MB), while your TLC job held 8 GB. Your job stayed alive |

### A1. The model follows the walk, in process (code drives, model follows)

This is your point 1. It is the wiring with the most value.

- **What the user writes.** (a) Actions with parameters in the model: `PrepareAt(a, b)` beside `Prepare`. (b) A small module with one variable `ev` and one action `follow` that takes the action that `ev` names. (c) In the walk: after each step, one call that gives the event, and a projection of the state of the code.
- **What moonpool provides.** A `Follower` type: load the compiled model, `step(event) -> accepted or refused`, `state()`, and the invariants of the model checked after each step.
- **What it finds that moonpool cannot find today.** A step that the model forbids but that leaves a state the oracles accept. The book gives the example: an acceptor that votes below a promise it forgot. The oracle sees it on 1 seed in 100. A trace check sees it at the first step (read: `book/src/part5-building-on-top/09-walk.md`, "A Trace for a Checker"). Today that check is TLC at 1 s for each trace, so the book says "check a few seeds with TLC". The follower removes this limit.
- **Cost.** The model must log each step with all its arguments (no hidden step). The mapping from code values to model values is hand work (ballot to a small integer, node to a name).

How I know it works (**ran**, E4):

- Files: `/home/user/trial/agent/follow/Follow.qnt` (25 lines), `Decree.qnt` (your model with `...At` actions), `src/main.rs` (the walk and the follower, about 250 lines).
- Compile once: `quint compile Follow.qnt --main Follow --init finit --step follow --invariant safe --flatten false > Follow.json` (516 KB). After this, no `quint` binary and no node at run time.
- The follower uses `quint_evaluator::{evaluator::Interpreter, evaluator::Env, storage::Storage, ir::QuintOutput}`. It writes the event in the register of `ev`, executes the compiled `q::step`, shifts the state, and reads the state back as ITF.
- The walk picks a step from its own seed (open, prepare, promised, nacked, accept, accepted, restart). The messages come from the code and stay in a bag, so a message arrives late, two times or never.
- Command: `nix develop /home/user/paros --command cargo build --release --target-dir /home/user/trial/agent/target` (1 min 32 s), then `target/release/follow-poc`.

```text
None: 2000 seeds, 113848 model steps, 24080 restarts, 0 red seeds, total 9.19 s, in the model 7.47 s (65.6 us/step)
RestartLosesPromise: 1965 red seeds. first red seed 1: step 21 "Promised": prom of the code {a3: 0}, of the model {a3: 2}
VoteWithoutAdmit: 663 red seeds. first red seed 5: step 83 "Accept" a3 b=1: vbal of the code {a3: 1}, of the model {a3: 0}
CountPromiseOfOtherBallot: 1842 red seeds. first red seed 1: step 79 "Promised": value of the code {3: 0}, of the model {3: 3}
```

- Two runs of the binary gave the same verdicts and the same counts (**ran**: `diff` shows only the load time).
- For comparison, your quint-connect test did 2000 runs in 161 s (your number). The two tests do not do the same work, so do not read this as a benchmark of the same thing.

Limit (**my reading**): the follower needs a deterministic `follow`. When the trace hides a step, the model has many possible states and a search is necessary. Keep `moonpool_tla::TraceCheck` (TLC) for that case.

### A2. Is there a way to ask Quint "is this trace a behaviour of the model"?

No command does this. The Quint documentation says that the page on trace validation is still to be written (read: `docs/content/docs/model-based-testing.mdx`). No CLI command takes an ITF file as input (read: `quint/src/cli.ts`, the commands are parse, typecheck, compile, repl, run, test, verify, docs, veil).

| Way | Status | Result |
|---|---|---|
| A generated `run` and `quint test` | **ran** (E1 to E3) | Works for short traces. The verdict is the exit code. The error span ends at the line of the step that failed, so one event for each line gives the index. Cost: 1.3 s fixed (node start) plus about 50 ms for each event with a full projection. A chain of 40 steps fails on the Rust backend (12 steps pass); the generator must cut the run in chunks. Needs node, no JVM |
| The Rust evaluator as a library | **ran** (E4) | Works. 65 us for each step. Needs a git dependency |
| The REPL of the evaluator binary (`repl-from-stdin`, JSON commands) | **read** (`evaluator/src/repl.rs`) | Possible as a long-lived child process with no Rust dependency. The protocol is internal to Quint and takes expressions as parsed IR. Not tried |
| A trace spec written in Quint, checked with `quint verify --backend tlc` | **my reading** | The right way when steps are hidden. Same cost class as TLC today. Not tried: I kept memory free for your TLC job |
| `quint compile --target tlaplus`, then the existing `TraceCheck` | **my reading** | Possible, but the hand trace spec must then use the names that the translation gives. Not tried |

E1 in detail (**ran**; files in `/home/user/trial/agent/tc/`: `gen.py`, `good.json`, `bad-*.json`):

- `good.json`: 12 events, a value chosen at ballot 1, one refused vote. `quint test Follow_good.qnt --max-samples 1`: `ok followTest passed`, exit 0, 1.41 s.
- `bad-vote.json`: an acceptor votes at ballot 1 after it promised ballot 2. Exit 1, 1.42 s. The error span ends at the `AcceptAt("a3", 1)` line.
- `bad-early.json`: an `Accept` before a quorum of promises. Exit 1, `QNT508: Cannot continue to "expect"`, 1.35 s.
- `bad-forged.json`: a proposer takes a promise that no acceptor sent. Exit 1, 1.31 s.

### A3. A walk whose step choice comes from a Quint run (model drives, code follows)

This is quint-connect today, and your `decree/tests/mbt.rs`.

- **What the user writes.** A driver: one function for each action of the model, and the state to compare.
- **What moonpool would provide.** A reader of ITF files with the `mbt::actionTaken` and `mbt::nondetPicks` fields, and a way to give each step to a `moonpool_walk::Harness` (`act`, `deliver`, `deliver_where`, `crash`, `restart`: read `crates/moonpool-walk/src/harness.rs`).
- **What it finds.** Runs that the model can make and that the walk seldom draws. But the model draws them at random too, with no faults of its own.
- **Cost.** One process and one JSON file for each trace. E7 shows the memory cost of 2000 traces.
- **My reading.** Alone, this direction is weaker than A1 for paros. The walk already has a better scheduler: weights, phases, swarm, exploration, a coverage gate. Use this direction only as a prefix (A4) or for a stored run (A5).

### A4. The model as a guide (your point 2)

- **ran** (E6): `quint run Decree.qnt --observation adopted --mbt --max-samples 10000 --max-steps 40 --seed 0x1 --out-itf obs.itf.json` gives a run of 39 states that reaches `adopted`, with action names and picks, in 1.9 s. With `--seed` alone, the default is one sample and the observation is not reached: set `--max-samples`.
- **read**: `quint verify --mbt` works only with the Veil backend. "With another backend, `quint verify` refuses `--mbt`" (`docs/content/docs/quint.md`, "The `--mbt` flag"). So a run that TLC or Apalache finds has states but no action names. The Veil backend does not install here.
- **my reading**: the follower can find the names again. For each pair of states, it tries each candidate event from the first state and compares with the second. Not tried.
- **read**: `Walk::finish(&mut harness)` runs only the quiet steps and the settle rounds after a script. A chaos phase after a scripted prefix does not exist. `Walk::explore` has the mechanism (a child replays a prefix, then draws a new schedule), but the prefix is a seed, not a script (`book/src/part5-building-on-top/09-walk.md`). So "prefix, then chaos" needs a new method in moonpool-walk.
- **A better idea, my reading**: give the `observation` definitions of the model to the walk as coverage sites. The follower evaluates them after each step and records each as a `sometimes` site of `moonpool-assertions`. Then `Walk::explore` forks when the model reaches a new observation. The model then guides the walk online, with faults, and with no prefix file. `moonpool-explorer` gets the same signal for free, because it uses the same discovery hook.

### A5. A counterexample as a regression test (your point 3)

- **What the user writes.** The same driver as A3. The ITF file is committed.
- **What it finds.** Nothing new. It keeps a known bad run red if the bug comes back.
- **Where the run comes from.** The simulator (`quint run --invariant X --mbt --out-itf`) gives action names. TLC and Apalache do not (A4).
- **Determinism** (**ran**, E5): the seed `0x2a` gives the same trace two times with the Rust backend, and another trace with `--backend typescript`. A Quint seed is stable only for one version and one backend. So commit the ITF file.

### A6. ITF in and out of `moonpool_tla::Trace` (your point 4)

This is less direct than it looks (**read**: `crates/moonpool-tla/src/{trace,value}.rs`, and the ITF files that I made).

- The two formats have different shapes. An ITF trace is a list of **states** (each variable with its value). A `Trace` is a list of **events** (a name and fields) plus definitions.
- `Value` has Bool, Int (i64), Str, Seq, Set, Record. ITF also has a map with any key type (`#map`), a tuple (`#tup`), a variant (`tag` and `value`), and big integers (`#bigint`). The state of `Decree.qnt` uses maps with integer keys.
- **ITF in** has value: a labelled run becomes a script (A3 to A5).
- **ITF out** has no reader on the Quint side today, because no Quint command takes a trace. Its only use is a third tool that reads ITF. I would not build it first.
- Where to put it: in `moonpool-quint`, not in `moonpool-tla`. The evaluator already brings `serde_json` and the crate `itf` 0.3. `moonpool-tla` then stays with zero dependencies.

### A7. Faults that the walk injects and the model must allow

- **Lost, late and repeated messages.** Free when the model keeps each message in a set, as `Decree.qnt` does. **ran** (E4): the walk takes a message from a bag and leaves it there.
- **Crash and restart with no loss.** No model step: no variable changes. **ran** (E4): 24,080 restarts, the model stayed in step.
- **Restart that loses a write with no fsync.** If the loss is legal, the model needs an action for it. For paros this is the `restart` event with `upto` (read: `crates/sim/consensus-sim/AGENTS.md`). If the loss is not legal, it is a bug and the follower goes red: **ran**, mutant `RestartLosesPromise`, 1965 of 2000 seeds.
- **A fault that the model does not have** gives a refusal that is not a bug. Same rule as today (read: `book/src/part3-building/35-trace-checking.md`): switch the fault off or model it.
- **my reading**: a crash between the persist and the send is not visible to the model when the trace records a step only once its batch is on the disk. This rule of consensus-sim fits the follower well.

### A8. Determinism

- **Code drives (A1).** Only the moonpool seed draws. The evaluator draws nothing when `follow` is deterministic. **ran**: two runs, same result. A new Quint version changes a verdict only if it changes the semantics of the model.
- Caution (**read**: `evaluator/src/evaluator.rs`, `Env::new` uses `Rand::new()`): if a `follow` action keeps a `nondet` or an `any` with two enabled branches, the evaluator draws from its own generator. The follower must then use `Env::with_rand_state` with a value from the moonpool seed.
- **Model drives (A3 to A5).** The trace depends on the Quint seed, the backend and the version (**ran**, E5). Commit the ITF file.
- **The compiled model.** `Follow.json` comes from the TypeScript CLI and is read by the Rust evaluator. The two must be the same Quint version. Pin both.

### A9. quint-connect: a dependency, a wrapper, or a replacement?

Facts (**read**: `/home/user/ext/quint-connect/connect/src/`):

- It runs the `quint` binary from the `PATH` for each test (`trace/generator/`), with `--mbt` and one ITF file for each trace.
- It reads the files in directory order, not sorted (`trace/iter.rs`).
- It reads `QUINT_SEED` with `option_env!`, at compile time (`runner/seed.rs`).
- `Step::new` and `generate_traces` are private. No public entry takes an ITF file that exists. No hook exists for a fault between two steps.
- Version 0.1.2, Apache-2.0, on crates.io, 1837 lines. Dependencies: anyhow, itf 0.4, serde, serde_json, tempfile, colored, rand 0.9, similar.

**My reading**: do not depend on it in moonpool, and do not wrap it. It cannot do A1 (wrong direction), A4 or A5 (no entry for a file). Its useful part for us is small: read an ITF file and give the action name and the picks. That is about 150 lines over the crate `itf`. Keep quint-connect in paros for `mbt.rs` while it is useful.

## B. Replace moonpool-walk, or extend it?

Extend it. The two tools do different work.

| | moonpool-walk | Quint |
|---|---|---|
| What runs | the real sans-I/O code | a model |
| Faults | drop, duplicate, reorder, crash, restart, buggify, swarm (read: `09-walk.md`) | only what the model writes as actions |
| Liveness | a quiet phase, settle rounds, `Model::converged` | temporal properties, on the model only |
| Coverage | `sometimes!` and `reachable!` sites, a gate, fork at discovery, code edges | `observation` definitions, on the model only |
| Speed | microseconds for each run | simulator: 1237 traces each second on `Decree.qnt` (**ran**); TLC: minutes |
| Replay | a seed or a timeline, exact | a seed for one version and one backend |
| Exhaustive | no | yes, with TLC or Apalache, for small constants |
| Judge of each step | no: the oracles judge states | yes: each step must be an action of the model |
| Shortest counterexample | no (the walk does not shrink) | yes (TLC breadth first) |

What changes with the follower: the walk gets the "judge of each step" row. Quint gets real code, faults and seeds. Neither can drop the other.

What Quint can replace: the hand TLA+ trace specs and the TLC run, for the traces where each step is logged. In paros, that is the role of the trace harness in `src/specular.rs` and its controls. **My reading**: the controls stay as they are; only the judge changes.

## C. Constraints of moonpool, and where each piece goes

Read: `/home/user/moonpool/AGENTS.md`, `crates/moonpool-walk/AGENTS.md`, `book/src/appendix/02-crate-map.md`, `release-plz.toml`.

| Piece | Crate | Why |
|---|---|---|
| `Follower` (load the model, `step`, `state`, invariants, observations) | new `moonpool-quint` | It needs `quint_evaluator`. `moonpool-tla` must stay with zero dependencies. `moonpool-walk` "must never depend on a trace checker" |
| ITF reader (states, action name, picks) | `moonpool-quint` | Same dependencies (`itf`, `serde_json`) |
| Conversion `moonpool_tla::Value` to and from an ITF value | `moonpool-quint` | One event type for TLC and for Quint. Needs a map variant in `Value`, or a set of pairs |
| "Prefix, then chaos" (a walk that starts from a scripted `Harness`) | `moonpool-walk` | It is a schedule. It knows no checker. It changes no draw of an existing seed if it is a new method |
| A follower over the timeline of a simulation | `moonpool-quint`, with `moonpool-sim` as a dev-dependency or behind a feature | `trace_from_timeline` gives the events already. A fork of `moonpool-explorer` copies the follower with the process |

Dependencies of `moonpool-quint`: `quint_evaluator` (git, one commit), `itf`, `serde_json`, and `moonpool-tla` for `Value`. Optional: `moonpool-assertions` for the observation sites.

Rules to respect:

- **No publish.** `quint_evaluator` is version 0.2.0, Apache-2.0, a library target with public modules (read: `evaluator/Cargo.toml`, `src/lib.rs`). It is not on crates.io (**ran**: the crates.io API answers "crate `quint_evaluator` does not exist"). crates.io refuses a crate with a git dependency. So `moonpool-quint` is `publish = false`. paros takes moonpool from a git commit already (read: `/home/user/paros/Cargo.toml`), so paros can use it.
- **Production builds hold no sim crate.** `moonpool-quint` is never a dependency of the facade. It is a dev-dependency of the user.
- **wasm.** The evaluator links mimalloc, tempfile and chrono. Leave `moonpool-quint` out of the wasm check. `moonpool-walk` and `moonpool-tla` stay clean.
- **Determinism.** No `HashMap` order in a verdict or in a message. The evaluator uses hash maps inside; my follower sorts the state before it compares.
- **The book.** A new chapter beside `35-trace-checking.md`, an entry in `llms.md` and in the crate map.
- **An oracle must be able to refuse.** Each test of the crate needs a mutant that the follower refuses, as `tests/paxos.rs` does for TLC.

## D. A staged proposal

### Step 1. The follower on the decree walk of paros (no change in moonpool)

- **Scope.** In paros, a test crate with its own workspace (as `specs/quint/decree`), so the main workspace builds with no git dependency. The decree walk of `consensus-sim` (`src/decree.rs`) gives each `DecreeEvent` to a follower. The follower is the code of my trial, cleaned. The model is `Decree.qnt` with `...At` actions, plus a restart action if the walk loses a write.
- **Hand work.** The rank of a ballot is computed after the run today (`Ranks`, `src/trace.rs`). The follower needs the rank at each step. Use a fixed order-preserving map, for example `round * N + node`.
- **Acceptance.** Every seed of the decree walk in `tests/flavors.rs` is green with the follower on. The added time is under 2 times.
- **Must turn red.** Each decree control of `Control::all` (the planted driver bugs that the oracles miss) within `CONTROL_SEEDS`. One model with an action removed: the follower must say "the model has no step".

### Step 2. `moonpool-quint` with `Follower`

- **Scope.** Move the follower to moonpool. Port `crates/moonpool-walk/tests/paxos_tla/Paxos.tla` to Quint. Add a test like `tests/paxos.rs` that checks every seed, not three.
- **Acceptance.** `scripts/check.sh` and `cargo nextest run` pass. The book chapter builds.
- **Must turn red.** The Paxos mutant that forgets its promise: refused at its first forbidden step, on the first seed where it happens, as TLC does today. A test that fails, not skips, when the compiled model is older than the `.qnt` file.

### Step 3. Observations as coverage sites

- **Scope.** The follower records each `observation` of the model as a `sometimes` site. `Walk::explore` and `moonpool-explorer` then fork on them.
- **Acceptance.** A walk with `explore` reaches an observation that a plain campaign of the same budget does not reach.
- **Must turn red.** An observation that no seed reaches fails the campaign, as a `sometimes!` site does.

### Step 4. ITF in: stored runs and prefixes

- **Scope.** The ITF reader. A new `Walk` method that runs the chaos phase from a scripted `Harness`.
- **Acceptance.** A committed ITF file that reaches `adopted` replays on the code, then 100 seeds continue from it with faults, all green.
- **Must turn red.** A committed run from a control model (a model with one rule removed, as in `matchmaker/checks.qnt`) replays red on the code mutant of the same rule. An ITF file with an action the driver does not know fails with a clear error.

Later, **my reading**: the follower as a live check in `moonpool-sim`, in place of `Live` for traces with no hidden step. It has no limit of 65,535 states and starts no JVM.

## E. Risks and open decisions

1. **The evaluator API is internal.** Its README says that Quint users "should never need" the helper entry (read: `evaluator/src/helpers.rs`). No stability promise exists. My follower writes a register by hand, as `evaluate_at_state` does. A new Quint version can break it. Mitigation: one commit pinned, one file of glue, and the test of step 2. Decision: accept a git dependency on an internal API, or ask Informal Systems to publish the crate.
2. **Tool maturity.** The CLI manual says "preliminary manual" and `--mbt` is "experimental" (read: `docs/content/docs/quint.md`). E3 found a hard limit in the Rust backend. quint-connect is at 0.1.2.
3. **node, npm and a JVM.** The follower needs node only to compile the model, and no JVM. The moonpool flake has `nodejs` and `tlaplus` already (read: `flake.nix`). The `quint` of the pinned nixpkgs is 0.33.1 (**ran**: `nix eval --inputs-from /home/user/moonpool nixpkgs#quint.version`); the trial uses 0.35.1 and its `--observation`. So install Quint from npm, or commit the compiled model. Decision: commit `Follow.json` (516 KB for the decree, no node in CI) or build it in CI.
4. **Downloads at first use.** The CLI downloads the evaluator binary and Apalache into `~/.quint` (217 MB here, **ran**: `du -sh ~/.quint`). A CI with no network fails at this point. The follower in process avoids both.
5. **Time and memory.** Follower: 65 us for each step, 8 ms to load. `quint test` on a generated run: about 50 ms for each event. `quint run --n-traces 2000`: more memory than was free here (E7). TLC through Quint starts with `-Xmx8G` (**ran**: `pgrep` on your job).
6. **What stays hand work.** The model. The `...At` actions (the change kept the `--mbt` output the same: **ran**). The `follow` action. The mapping of values. The projection. The fault actions. The controls.
7. **Two models.** paros has hand TLA+ models and trace specs. A Quint follower adds a second language. Decision: port a model to Quint only when the follower will use it, and retire the TLA+ trace spec of that model then.
8. **A loose model passes.** The follower cannot find a bug that the model also allows. Keep TLC or Apalache on the model itself, with the control modules.
9. **Not tried in this study.** TLC on a Quint trace spec. Finding the action names of a TLC counterexample again. The follower on the walk of `consensus-sim` itself (my walk is a copy of the driver of `mbt.rs`). The Veil backend.
