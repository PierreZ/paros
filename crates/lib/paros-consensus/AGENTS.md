# paros-consensus

The sans-IO Paxos roles and `ColocatedNode`, the node that wires them: `step`/`tick` in, one
`Ready` out, `advance()`; no I/O, clock, RNG or deps. Bottom of the stack (`paros-consensus` ←
`paros`; `paros-journal`, the examples, the model checkers, `consensus-sim` and `paros-wasm`
drive it). The doctrine below is the one copy; the root `AGENTS.md` only sums it up. The rules
that span many modules (matchmaking, GC, retirement, generations) are in
`docs/design/consensus-rules.md`; each rule that Compartmentalized Paxos does not give
is in `docs/design/paper-departures.md`.

## Doctrine

- **Sans-IO core, driver outside** (etcd-raft's `RawNode`/`Node` split). `ColocatedNode` is a
  pure synchronous state machine: `step`/`tick` in, one `Ready` out, `advance()`; no I/O,
  clock, RNG or runtime. `ready(&mut self) -> Ready<'_>` holds the unique borrow, so a second
  `ready()` before `advance()` is a compile error. Persist before send: the order is
  documented on `Ready` and `HardState`.
- **One file per role; a deployment is wiring.** `ColocatedNode` holds timers, messages and
  the persist-before-send batch, and no protocol tally of its own.
- **No knowledge by colocation.** A component does not learn a fact because the current
  deployment puts it beside another: the proposer builds no message, the acceptor never reads
  the chosen prefix, the replica never sees a ballot tally. The caller hands each the data it
  needs.
- **Every quorum question crosses `membership/`.** The predicates are phase-split
  (`has_phase1_quorum`, `has_phase2_quorum`), and no tally compares a count against a
  threshold. A new quorum system is a `QuorumSystem` variant. Policies are types, never flags.
- **Plain Multi-Paxos is the `None` arm.** Multi-Paxos with a fixed membership read from
  storage is a permanent shape of the crate, never a cargo feature. No matchmaker message,
  `HardState` field or round trip enters the plain path, and a reconfiguration request on a
  deployment with no matchmakers is refused. Grids, matchmakers, proxies and replicas are
  configuration data.
- **A library for everyone.** The crate stays usable alone for plain Multi-Paxos,
  single-decree Paxos and every flavor it builds. It knows no tenant, cell or service: a
  `Config` names one `JournalId`. A paros need comes from composition or an optional
  behaviour, with the plain arm unchanged.
- **No dependency.** With no feature on, the crate depends on nothing. Its features
  (`serde`, `tracing`, `assertions`) only observe (`scripts/check-core-deps.sh`).
- **Never buggified.** No RNG, knob or conditional compilation. A rare but valid decision is
  a method with an honest contract (`step_down`, `campaign`) that a caller perturbs.
- **Hard `assert!` only**, on in release, never `debug_assert!`. Assert preconditions,
  postconditions and invariants; pair them (where data is written and where it is read back);
  assert the negative space; assert relations between constants at compile time
  (`const _: () = assert!(..)`); split compound conditions. An assertion must be able to fail.
  Never assert on what a correct peer (late, duplicated, restarted) or a client can send:
  answer it with a result and bound each size. A message that breaks a Paxos rule (two
  commands at one slot and ballot) is a detected safety violation and keeps its assertion,
  with a comment that names the rule. Reference: TigerBeetle's `TIGER_STYLE.md`.
- **Probes only observe.** A rare branch that a test or a walk must reach is a
  `probe!(reachable, "..")` or `probe!(sometimes, cond, "..")`. A probe is not an invariant.
- **Spans are for humans.** `#[cfg_attr(feature = "tracing", tracing::instrument(..))]` with
  `skip_all` and a few cheap `fields`; entry points at `debug`, per message and per tick at
  `trace`; no `ret` or `err`.

## Models

`models/` holds the Quint model of a role: `Decree.qnt` for `decree` and `acceptor`, `Batcher.qnt`
for `batcher`. A walk of
`consensus-sim` gives each step of the code to it (`docs/walk-traces.md`). `Log.qnt` has the log of
many slots, the matchmakers and the move of a leader; the walks of the cell follow it, all
but the ones with a faulty record. `Handover.qnt` has the handover of the matchmaker set. A change of
a rule of the role changes the model in the same PR, from the paper. The crate itself never reads the file.

## Layers

The modules make three layers that point down only:
**foundations** ← **roles** ← **deployments**.

- **Foundations**: `probe`, `types`, `links`, `membership`, `journal`, `contract`, `retained`.
  A foundation uses only foundations.
- **Roles**: `acceptor`, `proposer`, `replica`, `belief`, `quorum_read`, `reader`, `batcher`, `collector`,
  `decree`, `matchmaking`, `matchmaker`. A role uses foundations and roles, never a deployment.
- **Deployments**: `node`, `proxy_leader`, `replica_node`. A deployment wires roles and owns
  one `Ready`. It never uses another deployment.

`scripts/check-core-layers.sh` fails on a `crate::<module>` path that reaches up a layer (CI
`checks` job). It maps each re-export of the crate root (`crate::ColocatedNode`) to its module,
and fails on the two forms that hide a module: a grouped `use crate::{..}` and
`super::super::`. So the modules write each upward-looking import as `crate::<module>::..`. Its
`--self-test` runs it on `scripts/fixtures/core-layers/` (a good tree, and one bad tree per
form); CI runs both. Test code (`tests.rs`, `tests/`, `models/`, `test_support.rs`) is exempt. A new module
gets its layer in that script.

## Where a change goes

Each module's doc (`//!`) says what it owns and why, with its issue and its model; read it
before you change the module. The table gives only the entry points.

| Concern | Module |
|---|---|
| ids, ballots, slots, the bytes a value holds | `types.rs` |
| every quorum question, the shape of a grid, the column and the proxy of a slot | `membership/` |
| what the log carries, and the journal rules judged at apply (writer fence, client table) | `journal/` |
| what a driver must honor: messages, writes, the storage port, page sizes, feedback | `contract/` |
| the pace of a wait while data moves (slow is not dead) | `links.rs`, `node/links.rs` |
| a map with a floor under it | `retained.rs` |
| promise, votes, acceptor floor, faulty entries (CTRL) | `acceptor.rs`, `acceptor/` |
| Phase 1 and the P2c merge, the repair probe, recovery, the Phase-2 rounds, the leadership fence | `proposer.rs`, `proposer/` |
| chosen prefix, learned log, journal fold, catch-up, floor reports | `replica.rs`, `replica/` |
| the records that are only on disk, and the steps that wait for them | `replica/window.rs` |
| the configuration a deployment believes in force | `belief.rs` |
| leaderless reads: the replica's half and the client's half | `quorum_read.rs`, `reader.rs` |
| batches of requests and their results | `batcher.rs` |
| the leader-side GC tally | `collector.rs` |
| one-shot decisions at slot zero | `decree.rs` |
| the matchmaking phase, the retirement check | `matchmaking.rs`, `matchmaking/` |
| the registry, its generations, the handover of the set | `matchmaker.rs`, `matchmaker/` |
| the wiring of a node, one file per concern | `node.rs`, `node/` |
| the proxy leader, the read replica | `proxy_leader.rs`, `replica_node.rs`, and their folders |

Three hand TLA+ models are named in no module doc:
[`specs/tla/multi-paxos/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/multi-paxos/)
(the plain path of `node.rs`),
[`specs/tla/decree/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/decree/)
(`decree.rs`) and
[`specs/tla/truncation-reconfig/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/truncation-reconfig/)
(`collector.rs`).

Unit tests of a node share the harness of `node/tests.rs` and the message builders of
`node/tests/messages.rs`; a test file adds a helper only for its own concern. The model checker
of the handover is `models/handover.rs`. The proxy leader has no Rust model: the
`proxy-leaders`, `lost-proxy` and `lost-member` walks of `consensus-sim` judge it.

## Public surface

Every module is `pub`, so every item has one path under its module (`paros_consensus::journal::Command`,
`paros_consensus::node::NodeCounters`, `paros_consensus::contract::limits::PROMISE_BATCH`). The root
re-exports only what a driver loop needs: the deployments (`ColocatedNode`, `Ready`,
`ProxyLeader`, `ReplicaNode`, `Matchmaker`, `MatchmakerReconfigurer`), the contract (`Config`,
`HardState`, `Limits`, `Message`, `Storage`, `WriteOp`) and the scalars (`Ballot`, `NodeId`,
`Slot`, `Value`). A deployment takes its `Limits` at construction (`ColocatedNode::new(storage,
limits)`), and reads them back with `limits()`; `set_election_timeout` stays a method, because a
driver draws a new timeout per election.

An item inside a module is `pub` only when a crate outside `paros-consensus` uses it (a driver,
`paros`, `paros-controller`, `paros-wasm`, `consensus-sim`, an example or a doc test), when a
`pub use` names it, or when a public doc tells a driver to use it: the checks a driver runs on
what it built (`Config::assert_valid`, `Limits::assert_valid`), the ceilings and the read window
of `Limits`, the cues of its cadence (`ColocatedNode::gc_pending`) and the counter fields of each
snapshot (`counters()`), which a driver exports. Everything else is `pub(crate)`. An item that only the crate's own tests call
stays `pub`, because a `pub(crate)` item with no caller outside the tests is dead code to the
compiler. A new item starts `pub(crate)`; it becomes `pub` in the pull request that gives it its
first user outside the crate. A public doc does not link to a `pub(crate)` item: it names the item
as code text (`rustdoc::private_intra_doc_links` fails the doc gate).

## Developer experience

A new user reads `README.md`, then the crate root's rustdoc (`src/lib.rs`: a quick start that
is a doc test), then `examples/grow.rs`. Keep the three in step with the API.

- Examples: `examples/single_decree.rs` runs single-decree Paxos on `Decree` and `Acceptor`; a decree has no deployment, so it gives
  each `Acceptor` its disk itself. `examples/grow.rs` is the one tour of the deployments: one
  journal grows from three nodes to the whole deployment by reconfiguration, one stage per
  function, on the toy cluster. A new flavor or driver call gets a stage there, not a new
  example. Each claim of a trace is an assertion, and no example builds a node from the roles
  by hand: a reader copies what an example does. A change of the stages updates the step
  list in `README.md`, the root `README.md` and the table of `src/lib.rs`.
- `examples/common/cluster.rs` holds the toy cluster. `Cluster::pump` is the reference driver
  loop and `Cluster::tick` the reference beat, and a reader copies both. A new example that
  drives a deployment uses this cluster and does not write a network of its own. A new call
  that a driver makes on its clock goes into `Cluster::tick`, into "The beat" of `README.md`
  and into the contract of `src/lib.rs`.
- Keep the driver contract small: `Ready::committed` gives a named struct, never a tuple; a
  node talks to the matchmakers through one bucket (`Ready::to_matchmakers`) and one entry
  point (`ColocatedNode::step_matchmaker`); a `Storage` method that only a deployment with
  matchmakers needs has a default, and that default stops the boot of such a deployment.
- A boot assertion names what is wrong: the field of the `Config` (`Config::assert_valid`), or
  the node, the slot and the ballots of the store.
- A doc example is a test: `cargo test --doc -p paros-consensus` (CI `checks` job). A new
  public entry point of a driver gets one.

## Local rules

- `ColocatedNode::assert_invariants` (`node/invariants.rs`, `pub(super)`) runs at boot and at
  the exit of every public mutating entry point; a new entry point calls it.
- An operating error from outside (a proposal to a node that does not lead, a trim point at or
  below the floor) is a result value or a guarded return. Assert only past that check. Every
  public fn that can panic has `# Panics` (clippy pedantic enforces it).
- `AcceptorConfig::try_new` / `try_with_counts` and `MatchmakerSet::try_new` are the
  only constructors (deserialisation included, through `TryFrom`); they answer a malformed
  membership with a `ShapeError`. `new` and `with_counts` panic on it, for values the
  program builds itself. A configuration from the wire or an operator goes through `try_*`.
- `ColocatedNode::adopt_configuration` (`node/helpers.rs`) is the one way the configuration in force moves.
- A new observability counter is a field of `Counters` (`node/counters.rs`) and of the
  `NodeCounters` snapshot, never a loose `u64` getter.
- `HardState` is two scalars and `#[non_exhaustive]`. A new one changes the storage of every
  driver: justify it in the design note first.
- Delegation is opt-in. With `Config::proxy_count` at zero, no `Audience::Proxy`, no
  `Party::Proxy` and no `Accept.config` is on the wire. The rounds that a proxy deployment
  still runs on the leader are in `ColocatedNode::proxy_for` (D10 of
  `docs/design/paper-departures.md`).
- A role that needs a fact gets it from `ColocatedNode`, for example the acceptor's own records
  when a Phase 1 opens.
- A field of a feedback (`contract/feedback.rs`) exists only when a rule of `paros-controller`
  reads it. Any other count goes in `counters()`.
- `record_own_round` (`node/phase2.rs`): a leader records every round it opens whenever its
  promise allows, so the allocator frontier is durable by construction; never skip it.
- No application and no snapshot: a below-floor node jumps to a peer's trim point
  (`Message::TrimmedTo`, `WriteOp::TrimmedTo`) and never moves its promise.

## Tests & gates

- `cargo nextest run -p paros-consensus`: unit tests and the handover model checker.
- Model-checker env vars (the only ones this crate reads): `HANDOVER_MODEL_SEEDS`,
  `HANDOVER_MODEL_STEPS`, `HANDOVER_MODEL_TRACE` (`models/support.rs`, `env_or`).
- `cargo run -p paros-consensus --example <name>` for each of the two examples, and
  `cargo test --doc -p paros-consensus` for the doc examples (CI `checks` job).
- `cargo check --target wasm32-unknown-unknown -p paros-consensus` with and without
  `--no-default-features`; `cargo check -p paros-consensus --features serde` (CI `portability`).
- `RUSTDOCFLAGS="-D warnings" cargo doc -p paros-consensus --no-deps` (CI `checks` job).
- `scripts/mutants.sh` (`.cargo/mutants.toml`): a mutant of this crate must fail a test of
  this crate or of `consensus-sim` (add `-f <file>` to cut the set). CI runs the mutants of the lines a pull
  request changes (the `mutants` job of `.github/workflows/rust.yml`), and no other.
- Every change needs unit tests here, and a change to a protocol rule needs a
  simulation judge with a red control (root `AGENTS.md`, "Follow the papers").

## Deps & constants

- Features (`Cargo.toml`): `default = ["tracing", "assertions"]`; deps `serde`, `tracing` and
  `moonpool-assertions` (a crates.io version, which the root `Cargo.toml` patches to one git
  commit), all optional. Zero deps with `--no-default-features`.
  `consensus-sim` uses the same moonpool version for every moonpool crate: advance them together.
- `probe!` observes only and compiles to nothing with the `assertions` feature off. Never
  reword a probe's message (the slot is its hash).
- Constants: the page ceilings and the read-window floor are in `contract::limits`;
  `HEARTBEAT_TICKS` and `REPAIR_TIMEOUT_ELECTIONS` are in `node`.
- The crate is public, published with `paros` and `paros-controller` at one version
  (`release-plz.toml`).
  release-plz creates and writes its `CHANGELOG.md`; never edit a changelog by hand.
