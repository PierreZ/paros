---
name: changing-paros-consensus
description: Edit paros-consensus, the sans-IO Paxos roles and ColocatedNode, without breaking its contracts - one role per module and no knowledge acquired by colocation, every quorum question through the membership boundary, hard assert! with Panics doc sections, assert_invariants at every mutating entry point, the plain Multi-Paxos None arm untouched, no RNG/clock/deps/features that decide anything, tracing behind cfg_attr, and the wasm and rustdoc gates. Use when touching acceptor.rs, proposer.rs, replica.rs, journal/, contract/, collector.rs, membership/, matchmaking.rs, matchmaker/, node.rs or node/*.rs, or when adding a Message, a WriteOp or a HardState field.
---

# Changing paros-consensus

This codebase is yours: how it's built is your call, and you'll keep building
on it. What paros is for stays Pierre's call (root `AGENTS.md`).
Merge repeated code and fix what you find next to your change, in the same PR.

`paros-consensus` is a pure synchronous state machine: `step`/`tick` in, one
`Ready` out, `advance()` to acknowledge. No I/O, no clock, no RNG, no
dependency with `--no-default-features`, and no simulation-only path: it is
perturbed only through the methods its caller chooses to call and the data it
is handed. Removing every perturbation leaves the shipped program unchanged
because the perturbation is a caller that stops calling.

## Where a change goes

| Concern | Module |
|---|---|
| durable promise, accepted log, compaction floor, CTRL faulty set | `acceptor.rs` (`Acceptor`); the op that moves the acceptor's floor (`Acceptor::raise_floor`, `WriteOp::AcceptorFloor`) is in `acceptor/retention.rs`; the replica's learned log and its floor are `replica/learned.rs` |
| the retained window (a map with a floor under it, shared by the acceptor's log and the matchmaker's registry) | `retained.rs` (`RetainedWindow`) |
| Phase-1 election and P2c merge, CTRL probe, Phase-2 rounds (the standalone `Rounds` tally the proposer embeds; a round's `Custody` is colocated or delegated to a `ProxyId`; a proxy leader embeds the same tally, never a second kernel), the standing authority (`Authority`: the leadership fence, the `CheckQuorum` window and the observe-only count of the windows each member missed — embedded the same way), bounded recovery (`Recovery`: the slots from a won Phase 1); policies are explicit types, never flags | `proposer.rs` + `proposer/{election,probe,rounds,recovery,authority}.rs` |
| the proxy leader (#142): a `Rounds` plus routing on its own process — fans a delegated `Accept` out to the column, folds, emits `Commit { from: Party::Proxy }`, keeps one round per (slot, ballot) with no timer and no re-send (an acceptor's `Nack` goes to the leader), judges a round over the configuration its delegation carried, forgets the rounds below the leader's chosen watermark and the rounds of a ballot below a later delegation or beat, ignores a delegation or beat below its highest ballot (a CTRL repair inside the leader's chosen prefix never goes to a proxy); ephemeral, no `WriteOp`; judged by the `proxy-leaders` walk of `consensus-sim` | `proxy_leader.rs` (`ProxyLeader`), `proxy_leader/ready.rs` (`ProxyReady`) |
| chosen prefix, contiguous walk, the journal fold (every walked slot judged by `JournalState::apply`, the state sealed at the floor), the journal read (`Replica::read`, `LogRead`), the trim-point jump (`Replica::trim_to`); `chosen_gap()` lives here (`node.replica().chosen_gap()`). No application: paros runs none (#186) | `replica.rs` (`Replica`) |
| the per-journal state machine (#204): `JournalState { owner, generation, next_seq, first_seq }` and its pure `apply`, judged at apply in slot order on every node alike — the safety rule; a propose-time refusal is only ever an optimisation (§2.2) — a write accepted only from the current owner at `next_seq`, a `Duplicate` exactly when the log holds the same write there (the log is the at-most-once table; there is no session ledger), refused otherwise, `truncated` below `first_seq`; `SetLeader` a compare-and-swap on the generation; `Truncate` raises `first_seq` | `journal/state.rs` (`JournalState`, `Outcome`); what the log carries is `journal/command.rs`, its ids `journal/ids.rs` |
| the replica tier (#144): a `Replica` over a durable chosen log on a process with no `Acceptor` — steps `Commit` / `CatchUpResponse` / `TrimmedTo` / `Heartbeat` / `Read` / `CatchUpRequest`, sends `CatchUpRequest`, serves catch-up from its learned records (`replica/catch_up/serve.rs`), reports its durable watermark (`ChosenWatermark` after a synced `WriteOp::Report`), holds a client's `Read` until it executed the index or refuses it on an older basis (`ReadRefused`, §3.4), serves journal reads (`read_log`), writes `WriteOp::Learned` / `SetChosenIndex` / `Truncate` / `TrimmedTo` (never an acceptor op), never in the pool; the coupling analysis (why every acceptor stays a learner) is its module doc; a replica executes each chosen batch through the client table, and the replica `slot % replica_count` answers its clients (`ReplicaReady::results`) | `replica_node.rs` (`ReplicaNode`), `replica_node/ready.rs` (`ReplicaReady`) |
| `AcceptorConfig`, `MatchmakerSet`, `QuorumSystem` — **every** quorum question crosses here; no tally compares a count to a threshold on its own; Phase-1 vs Phase-2 predicates are split on purpose; a grid's column is chosen here (`column_of`) and nowhere else | `membership/` |
| the leaderless read tally (#143): a row's vote watermarks, the maximum, bound to one basis, TTL-bounded; the reads a replica holds until it executed their index (`HeldReads`); the acceptor answers `vote_watermark`, the replica answers `covers` | `quorum_read.rs` (`ReadBasis`, `QuorumRead`, `QuorumReads`, `HeldReads`, `ReadState`) |
| the client reader (Compartmentalized Paxos §3.4): one round of `PreRead`s to a row of its basis, then one `Read` to a replica; sequential and eventual reads; a refusal or a fence above the basis teaches a newer basis | `reader.rs` (`Reader`) |
| the candidate's matchmaking phase (registration tally, `H_b`); the retirement check | `matchmaking.rs`; `matchmaking/retire_check.rs` (`RetireCheck`) |
| the leader-side GC tally (#123): which configured acceptors report a chosen index past the election fence, which matchmakers acked the watermark, the effective floor and the acceptors it retires; knows nothing of leadership or re-sends (that wiring is `node/gc.rs`) | `collector.rs` |
| the registry and generations, the handover, the model checker | `matchmaker.rs`, `matchmaker/{reconfigurer,generation,storage,message,state,ready}.rs`; the model checker is `models/handover.rs` |
| the single decree over the shared roles at slot zero (`Decree<Id, V>`): the handover's successor and `cell init`'s plan (#277) | `decree.rs` |
| the driver contract: `Message`, `WriteOp`, `Storage`, `MemStorage`, `HardState`, `Config`, `Limits` (the page sizes a deployment takes at construction) | `contract/{message,write,storage,mem_storage,hard_state,config,limits}.rs` |
| wiring only: role transitions, timers, message construction, the persist-before-send batch, **no protocol tally**; `phase2` opens, fans out or delegates, folds, decides; `learn` is the learner half | `node.rs` (the protocol entry points), `node/policy.rs` (driver-policy methods), `node/view.rs` (read-only accessors), `node/counters.rs` (`Counters`, `NodeCounters`), `node/ready.rs` (`Ready`), `node/{election,replication,authority,phase2,learn,gc,matchmaking,reconfigure,quorum_reads,catch_up,recover,watermark,boot,acceptor,helpers,invariants}.rs`; `catch_up` serves commit replay and answers a below-floor request with `TrimmedTo` (`serve_catchup`, `on_trimmed_to`) |

The modules make three layers that point down only: foundations (`types`,
`membership`, `journal`, `contract`, `retained`) ← roles ← deployments (`node`,
`proxy_leader`, `replica_node`). A role never uses a deployment, and a deployment
never uses another deployment; `scripts/check-core-layers.sh` checks it. Every
module is `pub` and every item has one path under its module; the root
re-exports only what a driver loop needs (`crates/lib/paros-consensus/AGENTS.md`).

A component must not learn something merely because the deployment colocates
it: the proposer builds no message and knows no role, the acceptor never reads
the chosen prefix, the replica never sees a tally. If a role needs a fact,
`ColocatedNode` hands it in (the acceptor's own records when a Phase 1 opens,
a "below the floor" predicate when Phase 1 closes). A new quorum shape is
a `QuorumSystem` variant, never a rewritten tally or fan-out. A grid's column
(`column_of`) and a read's row (`row_of`) are chosen in `membership/` and
nowhere else; a client reader (`reader::Reader`) runs beside any process,
touches no leader state and reads no clock; a node serves reads through
its colocated replica.

## Plain Multi-Paxos is the `None` arm

A deployment without matchmakers must exchange the same messages and persist
the same scalars it does today: no matchmaker message, no `HardState` field
and no extra round trip may enter the fixed-membership path; a reconfiguration
request there is refused (`accepted: false`). `ColocatedNode` never steps a
matchmaker message. There is no cargo feature and no `cfg` for this; it is
the `None` arm of the same state machine. Read this before touching
`on_check_leader`, `Election`, `HardState` or `Config`.

## Assertions

Hard `assert!`, always on, in release too; crash beats corruption. Operating
errors from external input (a non-leader proposal, a trim point at or below
the floor, a below-floor prepare) are result values or guarded returns, asserted only once
past the validation boundary. Style: precondition stack at entry,
postconditions at exit, split compound conditions, assert positive and
negative space, pair each property across two paths (write-side ordering vs
boot read-back). `ColocatedNode::assert_invariants` (`node/invariants.rs`,
`pub(super)`) is called at boot and at the exit of every public mutating
entry point; a new entry point calls it too. No `debug_assert!` anywhere.
Every public function that can panic carries a `# Panics` section (pedantic
enforces it).

## Constructors and wire types

`AcceptorConfig::new` and `MatchmakerSet::new` and their fallible `try_*`
forms are the only constructors (deserialisation included, through `TryFrom`;
wire and operator input goes through a `try_*` form and gets a `ShapeError`)
because the membership is binary-searched and
normalized; do not add a second path that skips the check. `HardState` is
`#[non_exhaustive]` with two scalars; adding one is a storage-surface change
for every driver, so justify it in the design note first.

## Tracing

`#[cfg_attr(feature = "tracing", tracing::instrument(level = "debug" | "trace", skip_all, fields(node = self.config.id.0, ..)))]`
on every important method: public entry points at `debug`, per-message and
per-tick internals at `trace`; a few cheap fields (node, `from`, `round`,
`slot`), never a whole message; no `ret`, no `err`. The three features
(`tracing` and `assertions`, default on; `serde`, off) are observation-only
and stay so.

## Gates before you are done

```bash
cargo check --target wasm32-unknown-unknown -p paros-consensus
cargo check --target wasm32-unknown-unknown -p paros-consensus --no-default-features
cargo check -p paros-consensus --features serde
RUSTDOCFLAGS="-D warnings" cargo doc -p paros-consensus --no-deps
cargo run -p paros-consensus --example single_decree   # also grow
cargo test --doc -p paros-consensus                    # the doc examples; nextest runs none
cargo nextest run -p paros-consensus                   # incl. the handover model checker
```

Every core change needs unit tests that pin each mechanism locally, and a
change to a protocol rule needs a Specular verdict before it merges
(`docs/specular.md`): a check that passes with the rule and a control that
finds the bug without it. A rule that Compartmentalized Paxos
does not give also gets its entry in `docs/design/paper-departures.md`.
The handover model checker's knobs are env vars, the only ones in the workspace:
`HANDOVER_MODEL_SEEDS`, `HANDOVER_MODEL_STEPS`, `HANDOVER_MODEL_TRACE`.

## Delegation is opt-in, and the allocator is durable

A `Config::proxy_count` of zero is the plain deployment: no `Audience::Proxy`,
no `Party::Proxy`, no `Accept.config` on the wire. On a proxy deployment every
round is delegated, settled leadership or not, except a round below the
leader's first unchosen slot or under the open fence of a move (`proxy_for`), which runs
colocated. **Every round a leader opens is recorded in its own log**
whenever its promise allows, whether or not its vote counts — that record is
what a reboot derives the allocator frontier from (`OwnRecorded` in
[`specs/tla/node/` at 301b57d](https://github.com/PierreZ/paros/tree/301b57dbd930b000b39a4a16ed1a508bac905e5c/specs/tla/node/)).
