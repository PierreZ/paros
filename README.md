<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/paros-logo-dark.png" />
    <source media="(prefers-color-scheme: light)" srcset="docs/assets/paros-logo-light.png" />
    <img src="docs/assets/paros-logo-light.png" alt="paros" width="200" />
  </picture>
  <h1>paros</h1>
  <p><strong>Paxos, in Rust.</strong> A learning implementation of the Paxos family of
  consensus algorithms, built from the ground up, one proved flavor at a time.</p>
</div>

> ⚠️ A learning project, work in progress. Not intended for production use.

## The name

`paros` is named after [Paros](https://en.wikipedia.org/wiki/Paros), my favorite Greek
island, and winks at [Paxos](https://en.wikipedia.org/wiki/Paxos), the (other) Greek island
Leslie Lamport set [the consensus algorithm](https://en.wikipedia.org/wiki/Paxos_(computer_science))
on. Two islands, one parliament.

## What it is

The design is **sans-IO**: [`paros-consensus`](crates/lib/paros-consensus) is a pure synchronous state machine
(`step` / `tick` in, one `Ready` out, an `advance()` handshake) with no I/O, no clock, and no
randomness. A driver owns it and performs all side effects, honoring the persist-before-send
rule at the heart of Paxos safety.

The repository holds the consensus core (Matchmaker Paxos and Compartmentalized Paxos, built
as their papers give them), the journal controller, a journal built on the core (on moonpool
for its network and storage), the [`paros`](crates/lib/paros) facade, the simulations of the core and of the journal, and
the Paxos pages of the site.

The journal service that came before (`parosd`, `parosctl`, `paros-bench` and the `paros-sim`
simulation) is at the git tag
[`v0.2.0-alpha.1`](https://github.com/PierreZ/paros/tree/v0.2.0-alpha.1). A new, small `parosd`
is being built on the journal:
[the parosd MVP](https://github.com/PierreZ/paros/milestone/1). `nix run .#compose` runs a cell
of five containers on your host, and `nix run .#cell` one of five processes
([docs/demo.md](docs/demo.md)).

👉 **[Read the site](https://pierrez.github.io/paros/)**

## At a glance

| Path | What it is |
|------|------------|
| [`crates/lib/paros-consensus`](crates/lib/paros-consensus) | the sans-IO Paxos roles (proposer, acceptor, replica, matchmaker, proxy leader, quorum reads) and `ColocatedNode`; std-only, wasm-safe, zero deps with `default-features = false` |
| [`crates/lib/paros-control`](crates/lib/paros-control) | the control level of parosd, pure: the commands and the state of a cell, the placement of a journal, what a machine runs |
| [`crates/lib/paros-protocol`](crates/lib/paros-protocol) | the calls of a cell on moonpool-rpc, and their messages |
| [`crates/lib/paros-client`](crates/lib/paros-client) | the client of a cell: it forms the cell, creates a journal, lists the journals and opens one by name |
| [`crates/bin/parosctl`](crates/bin/parosctl) | the command line of a cell: a library and the program `parosctl` |
| [`crates/bin/paros-bench`](crates/bin/paros-bench) | the load generator of a cell: throughput and latency of its journals, with a check of every record |
| [`crates/bin/parosd`](crates/bin/parosd) | the machine of a cell: its manifest, its tasks and its answers; a library and the program `parosd` |
| [`crates/lib/paros-controller`](crates/lib/paros-controller) | the journal controller: a pure function over the feedback of the deployments of one journal that orders a spare in place of a silent acceptor, or the retirement of a node that left; wasm-safe |
| [`crates/lib/paros-journal`](crates/lib/paros-journal) | the journal as a library: the tasks of one journal, the handle with its four calls, the traits a program implements |
| [`crates/lib/paros-journal-moonpool`](crates/lib/paros-journal-moonpool) | the journal's network, clock and storage on moonpool |
| [`crates/lib/paros-journal-port`](crates/lib/paros-journal-port) | the four calls of a journal as one trait, and a journal in memory |
| [`crates/lib/paros-replicated-state-machine`](crates/lib/paros-replicated-state-machine) | a state kept on a journal: the parosd cell will use it |
| [`crates/lib/paros-metrics`](crates/lib/paros-metrics) | the numbers of a program behind a small interface: counters, levels and gauges, with the contract that each output keeps |
| [`crates/lib/paros-metrics-prometheus`](crates/lib/paros-metrics-prometheus) | those numbers for a Prometheus server: the text and the endpoint, on the network of moonpool |
| [`crates/lib/paros`](crates/lib/paros) | the facade a program depends on |
| [`crates/sim/consensus-sim`](crates/sim/consensus-sim) | the random walks, the trace harness and the coverage gate of the core |
| [`crates/sim/journal-sim`](crates/sim/journal-sim) | the journal under deterministic simulation, with its judges |
| [`crates/sim/parosd-sim`](crates/sim/parosd-sim) | a cell of five machines under deterministic simulation: `cell init`, restarts, lost disks |
| [`crates/sim/replicated-state-machine-sim`](crates/sim/replicated-state-machine-sim) | a replicated state machine on that journal, under the same faults, with its judges |
| [`crates/sim/election-sim`](crates/sim/election-sim) | the election of `paros-client` on that journal, under the same faults, with its judges |
| [`crates/support/paros-wasm`](crates/support/paros-wasm) | the engine of the step-through diagrams of the site's Paxos pages, and a live cell of `parosd` for the browser |
| [`crates/support/paros-authz-biscuit`](crates/support/paros-authz-biscuit) | Biscuit tokens: root keys, offline mint and derive, the verifier of a request |
| [`website`](website) | the site |
| [`docs`](docs) | the design, the Paxos knowledge base, design notes and paper references |

## Learning Paxos with paros-consensus

To use the crate, start with its [README](crates/lib/paros-consensus/README.md) and with
[`grow.rs`](crates/lib/paros-consensus/examples/grow.rs).

Two deterministic, runnable examples are in [`paros-consensus`](crates/lib/paros-consensus).
Each one prints a trace and asserts each claim of it.

1. [`single_decree.rs`](crates/lib/paros-consensus/examples/single_decree.rs) — Phase 1, P2c, Phase 2 for one value: why a
   higher ballot must adopt a value that it finds accepted, and an acceptor that restarts from
   its disk. A decree has no deployment, so it gives each `Acceptor` its disk itself.
2. [`grow.rs`](crates/lib/paros-consensus/examples/grow.rs) — one journal that grows from three nodes to the whole
   deployment, one reconfiguration at a time. It drives the deployments (`ColocatedNode`,
   `ProxyLeader`, `ReplicaNode`, `Matchmaker`) as a driver does, with one disk for each process
   and a toy network ([`examples/common/cluster.rs`](crates/lib/paros-consensus/examples/common/cluster.rs)). Its stages:

   1. Three nodes elect a leader. A client becomes the writer and appends; a retry, a wrong
      position and another uuid get their `Outcome`.
   2. The leader crashes with a slot open. The new leader proposes again the value that a promise
      reported (P2c) and fills the slot that nobody reported with a `Noop`.
   3. `reconfigure` grows the journal to five acceptors, and node 3 leaves: register at the matchmakers, Phase 1
      over the old and the new configuration.
   4. `reconfigure` grows it to a 2×3 grid: one column decides a slot, and a row serves a read
      with no leader.
   5. `reconfigure` adds two proxy leaders, which run Phase 2 for the leader, and two replicas,
      which learn the log and answer the clients of their slots.
   6. The matchmaker set hands over to a new set (`MatchmakerReconfigurer`).
   7. The leader crashes in the full deployment. A new leader takes over, and garbage collection
      lets the matchmakers forget the old configurations.
   8. Each deployment reports its `feedback` as plain data. The leader sees a crashed member miss
      its quorum windows.
   9. A node restarts with no memory for old records. Its driver reads them from its disk when the
      writer sends an old write again.

```sh
cargo run -p paros-consensus --example single_decree
cargo run -p paros-consensus --example grow
```

## Build and test

Enter the Nix dev shell (`nix develop`, or rely on direnv), then:

```sh
cargo build
cargo nextest run                  # or: cargo test
cargo fmt && cargo clippy --all-targets -- -D warnings
```

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
