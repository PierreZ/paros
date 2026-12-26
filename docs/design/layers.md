# Layers

paros is a stack of crates, and each crate is a layer that a program that is not paros can use
alone. A crate depends only on crates of a lower layer.

## The consensus core is a library for everyone

`paros-consensus` stays usable by other people. Anyone can use it to run plain Multi-Paxos,
single-decree Paxos or any flavor that it builds (grid quorums, matchmakers, proxy leaders,
replicas, leaderless reads), with no other part of paros. What paros needs comes from
optional behaviour and composition: a role or a policy that a caller opts into, or a layer
above the core that composes the roles. The core never takes a concept of a service, such as
a cell, a tenant or a placement policy. A need that composition cannot meet is a new optional
behaviour of the core, and its plain arm stays unchanged
(`crates/lib/paros-consensus/AGENTS.md`, "Doctrine").

## The layer table

The one table is `scripts/layers.sh`; read the layers there. In short: layers 0 to 5 are pure
(no runtime, no I/O, workspace crates only with no feature on, and a build for
`wasm32-unknown-unknown`); layer 6 holds the adapters, the only crates that depend on a crate
outside the workspace for what they do; layer 7 holds the facade and the client of a
cell; layers 8 and 9 hold the programs, parosctl and paros-bench, then parosd; layer 10 holds the crates
that only test or show the others, and layer 11 the walk that runs on top of another walk.

## How CI holds the layers

`scripts/check-layers.sh` reads the manifests through `cargo metadata` (no build) and the
sources, and fails when:

1. a crate of the workspace has no row, or a row names a crate that is gone;
2. a crate depends on a crate of the same layer or of a higher layer (normal, build and dev
   dependencies);
3. a crate of layers 0 to 6 has the identifier of a higher crate (`paros_wasm`, for example)
   in its `src/`. The prose name of a crate (`paros-wasm`) is not an item, so a doc comment
   may cite it. For a crate with a one-word name (`parosd`), only a path (`parosd::`) or a
   `use` counts. The facade `paros` is not checked: it defines no item;
4. a crate of layers 0 to 5 has a fault switch (`buggify!` or a fault `hint!`) outside a
   comment, unless the crate is in `FAULT_MARKS` of `scripts/layers.sh`: those marks do
   nothing outside a simulation.

`scripts/check-core-deps.sh` checks that the crates of layers 0 to 5 depend on nothing outside
the workspace with no feature on (a crate of `FAULT_MARKS` also on `moonpool-buggify`), and
only on observation crates with every feature on.
`scripts/check-layers.sh --wasm` builds each of them for `wasm32-unknown-unknown`. A new crate
gets its row in the pull request that creates it.

The same command builds the crates of `BROWSER` in `scripts/layers.sh`, which are above the pure
ones: the facade, and the libraries that a cell in the browser runs. It builds each one alone,
with no default feature. What only the program of `parosd` or `parosctl` needs (a runtime, the
signals, the limit of open files, the log lines) is in its feature `program`, which is on by default. A dependency of
the library must build for the browser, or go in that feature.
