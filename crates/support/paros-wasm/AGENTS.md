# paros-wasm

The engine of the site's `/paxos/` pages and live widgets: it runs `paros-consensus`, compiled to
wasm, one step at a time. `publish = false`; `cdylib` for the wasm bundle, `rlib` for the native
tests. Its one tool is the feature `paxos`, on by default, so clippy and nextest cover it.
`scripts/build-wasm.sh` stages the bundle `paros_paxos` into `website/site/public/paxos/wasm/`.

## The rule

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
| the exercises, one file per page | `src/paxos/lab.rs`, `src/paxos/lab/` |
| the widgets: quorum picker, grid quorums, `Ready` inspector | `src/paxos/picker.rs`, `src/paxos/quorum_reach.rs`, `src/paxos/ready_lab.rs` |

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

Prefix each with `nix develop --command`. CI's `wasm` job runs the traces diff and the wasm
build; clippy and nextest cover the crate through the workspace.

- `cargo nextest run -p paros-wasm`
- `cargo test -p paros-wasm --test paxos_traces` then `git diff --exit-code -- website/site/src/traces`
- `cargo check --target wasm32-unknown-unknown -p paros-wasm --no-default-features --features paxos`
- `scripts/build-wasm.sh --wasm-only` (wasm-bindgen output into `target/wasm-tools/paxos/`, not
  committed)
- Full deploy build: `scripts/build-wasm.sh`, then `npm run build` in `website/site/` (the Pages
  workflow).

## Deps & pins (`Cargo.toml`)

`paxos`: `serde`, and `paros-consensus` (`default-features = false`, `serde`); on wasm32 also `serde_json`, the JSON of the exports. The native tests take `serde_json` as a dev-dependency.
wasm-only `wasm-bindgen`, an exact pin that must equal the flake's `wasm-bindgen-cli` (bump both
together), and `console_error_panic_hook`.
