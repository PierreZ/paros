# paros-controller

The journal controller (`docs/design/journal-controller.md`): a pure function over the feedback of the
deployments of one journal. Layer 1 of `scripts/layers.sh`, above `paros-consensus`. It is
its own crate so that a change of a rule does not change the consensus core.

## Map

- `lib.rs` → `Policy`, `Decision`, `Order`, `HoldReason` and the crate doc (a doc test).
- `kind.rs` → `Kind` → the kind of a decision with no data: its one stable name, on a metric, in a
  report and in the JSON of `parosctl`, and whether the controller waits.
- `view.rs` → `View`, `Aged` → the last feedback of each node, proxy leader and matchmaker, and
  its age in ticks of the holder of the view.
- `rules.rs` → `evaluate` → the ordered table of rules 1 to 15 and the matchmaker rule (items M1 to M5,
  with M1b) in its doc; the first rule whose
  guard holds gives the decision. `rules/tests.rs` → one table test for each rule and its
  negative, on a majority and on a grid.
- `examples/heal.rs` → four rules in a row, on feedback written by hand.

## Rules

- It reads only the foundations of `paros-consensus`: `contract::feedback`, `membership`, and
  the scalars. It never reads a deployment or a role.
- No I/O, clock, RNG or dependency but `paros-consensus` (with `default-features = false`). The
  features only observe: `serde` adds derives, `tracing` adds spans.
- Never assert on what a feedback holds that a correct peer could send: the feedback is outside
  data. An assertion checks only what the controller computed itself.
- A new field of a feedback is added in `paros-consensus` only when a rule here reads it.
- A rule that changes updates the table in the doc of `rules.rs`, a test in `rules/tests.rs`,
  the card `docs/knowledge/concepts/journal-controller.md` and `docs/design/journal-controller.md`.
- The walk that judges the controller is the `healing` flavor of `consensus-sim`, and
  `healing_grid`, where two members of a grid stop for good, and
  `healing_grid_handover`, where the matchmaker set moves during the heal, and
  `retiring`, where retirements block a campaign and rule 1b gives a node a registration
  (`crates/sim/consensus-sim/src/cluster/control.rs`, the oracles of
  `crates/sim/consensus-sim/src/oracle/healed.rs`).

## Tests & gates

- `cargo nextest run -p paros-controller`, `cargo test --doc -p paros-controller`.
- `cargo run -p paros-controller --example heal` (CI `checks` job).
- `scripts/check-layers.sh --wasm` builds it for wasm32; `scripts/check-core-deps.sh` checks
  its dependencies.
