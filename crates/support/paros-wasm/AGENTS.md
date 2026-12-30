# paros-wasm

What the site runs as wasm. `publish = false`; `cdylib` for the bundles, `rlib` for the native
tests. Each feature is one tool and one bundle, and both are on by default, so clippy and nextest
cover them:

- `paxos`: the engine of the `/paxos/` pages and live widgets. It runs `paros-consensus` one step
  at a time. `scripts/build-wasm.sh` stages its bundle `paros_paxos` into
  `website/site/public/paxos/wasm/`.
- `cell`: a live cell, bundle `paros_cell`, staged into `website/site/public/playground/wasm/`. See
  "The live cell".

## The live cell

`src/cell.rs` runs the library of `parosd` on five simulated nodes, and the library of `parosctl`
for each command. One text crosses to the page: `Live::ask` takes a `Request` and gives a `Reply`,
both JSON.

- **The same code as the programs.** Nothing here is a model of `parosd`. A command goes through
  the parser of `parosctl`. A limit of moonpool is fixed in moonpool.
- **No fault without a visitor.** `buggify_activation(0.0)` and no chaos: each fault is an `Act`.
  The group is `GroupFaults::Unprotected`, because the visitor may stop every node.
- **One `Live` for each thread.** moonpool refuses a second one: free the old one, or end its worker.
- **The seed gives the run.** The same seed and the same requests give the same replies, in the
  browser too: `scripts/cell-in-chromium.mjs` holds Chromium to the replies of the native test.
- No crate of `crates/sim` is in the bundle: it is a demo, not a judge.

| Concern | File |
|---|---|
| the JSON contract, the bounds, the builder | `src/cell.rs` |
| a node, and when it starts again | `src/cell/node.rs` |
| the commands, side by side | `src/cell/operator.rs` |
| the faults of the visitor | `src/cell/visitor.rs` |

## The rule of the step-through engine

**The core is never modified or forked.** The engine is a driver: it calls the public API of
`paros-consensus` and holds no protocol rule of its own. A script only delivers, drops, copies,
ticks, crashes and proposes. The engine validates before it calls the core (a core `assert!` in
wasm is an abort): every refusal a script can reach is an `ActionError`, and a contradiction is
surfaced, never swallowed (`DecreeWorld::violation`).

A "Break the rule" run or exercise causes its fault from **outside** the core, with a move that
the shipped code refuses or never makes (a wipe that boots on an empty disk, an `Accept` with no
Phase 1, a `Commit` after one vote). The receivers are the shipped code, and an exercise says so
in `rule_off`.

## Where a change goes

Each module's doc (`//!`) says what it does; read it before you change the module.

| Concern | File |
|---|---|
| the verbs of a script and their refusals | `src/paxos/action.rs` |
| the log world, its disks, the drain contract | `src/paxos/world.rs`, `src/paxos/world/` |
| the single-decree world | `src/paxos/world/decree.rs` |
| a setup that a trace or an exercise runs on | `src/paxos/level.rs`, `src/paxos/level/` |
| the narration, the view of a world | `src/paxos/narration.rs`, `src/paxos/view.rs` |
| the runs of the pages, one file per page | `src/paxos/trace.rs`, `src/paxos/trace/pages/` |
| the compartmentalized page, which has its own driver | `src/paxos/trace/compart.rs`, `src/paxos/trace/compart/desk.rs` |
| the JSON of a step-through, the beats of a story, the rules of a tour run | `src/steps.rs`, `src/steps/story.rs` |
| the flow playground: one journal in the shape of a parosd journal, moved by the visitor | `src/paxos/flow.rs`, `src/paxos/flow/` |
| the exercises, one file per page | `src/paxos/lab.rs`, `src/paxos/lab/` |
| the widgets: quorum picker, `Ready` inspector | `src/paxos/picker.rs`, `src/paxos/ready_lab.rs` |

The `applied` log in `world/disk.rs` is this engine's own stand-in for an application, kept to
teach "chosen is not applied": paros itself runs no application.

### Changing a run

1. Edit its script. It runs on a setup of `src/paxos/level/`; a page that needs a new world adds
   its setup there. Add no setup for anything else.
2. Run `paxos_traces` and commit `website/site/src/traces/`. Never edit that JSON by hand.
3. Give a new run its place: a lesson in `website/site/src/course.ts`, or a chapter in
   `website/site/src/tour.ts` for a tour run (`Recorder::tour`).
4. `cargo nextest run -p paros-wasm`, then the web gates below.

An answer that a story marks as right is pinned to the world with `Recorder::holds`, so a change
of the core cannot leave a wrong answer on the site. Each exercise has a solution that a test
plays. The tests of a guided exercise hold its dead ends to the list `DEAD_ENDS` of
`lab/tests.rs`.

### Local rules

- No randomness, no clock, no `HashMap`/`HashSet`: the same actions on the same setup give the
  same run.
- Narration is derived from accessor diffs and sent messages, never scripted.
- View conventions: a ballot is `round.node`; a value is plain text; enums cross as enums; node
  and matchmaker ids are different spaces (`MessageView::from_party` / `to_party`).
- `# Panics` on anything that asserts; `#[must_use]` on accessors (pedantic).

## Tests & gates

Prefix each with `nix develop --command`. CI's `wasm` job runs the traces diff, the wasm
build and the tour of the live cell in Chromium; clippy and nextest cover the crate through the workspace.

- `cargo nextest run -p paros-wasm`
- `cargo test -p paros-wasm --test paxos_traces` then `git diff --exit-code -- website/site/src/traces`
- `cargo check --target wasm32-unknown-unknown -p paros-wasm --no-default-features --features paxos`
- `cargo nextest run --cargo-profile campaigns -p paros-wasm -E 'binary(cell)'` (the live cell, a
  minute; CI runs it with the campaigns)
- `scripts/build-wasm.sh --wasm-only` (wasm-bindgen output into `target/wasm-tools/`, not
  committed), then `nix develop .#site --command node scripts/cell-in-chromium.mjs`
- Full deploy build: `scripts/build-wasm.sh`, then `npm run build` in `website/site/` (the Pages
  workflow).

## Deps & pins (`Cargo.toml`)

`paxos`: `serde`, and `paros-consensus` (`default-features = false`, `serde`); on wasm32 also `serde_json`, the JSON of the exports. The native tests take `serde_json` as a dev-dependency.
`cell`: the libraries of `parosd` and `parosctl` without their feature `program`, and
`moonpool-sim` without its default features.
wasm-only `wasm-bindgen`, an exact pin that must equal the flake's `wasm-bindgen-cli` (bump both
together), and `console_error_panic_hook`.
