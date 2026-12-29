# paros-journal

The journal as a library: a program runs its tasks and calls its handle. Layer 2 of
`scripts/layers.sh`: pure, no runtime, no I/O. The one crate outside the workspace that it
always uses is `moonpool-buggify` (`FAULT_MARKS` of `scripts/layers.sh`), for `hint!`,
`shard!` and the inline `buggify_*!` sites; the `assertions` feature adds `moonpool-assertions`, which only observes.

## Where a change goes

Each module's doc (`//!`) says what it does and why; read it before you change the module.

| Concern | File |
|---|---|
| the configuration of a journal, its limits and tunables, the address of each node | `src/config.rs`, `src/config/address_book.rs` |
| where each batcher, unbatcher, proxy leader and replica runs now | `src/config/places.rs` |
| the storage, network, clock and random values that a program gives | `src/ports.rs` |
| the numbers of a disk and of a network, and the answers to clients | `src/measured.rs` |
| the numbers of a node and of a controller | `src/numbers.rs` |
| the packets between tasks and handles | `src/wire.rs` |
| what the journal declares to a simulation (`shard!`), and when a declaration ends | `src/shard.rs` |
| one loop for each role: node, matchmaker, controller, batcher, unbatcher | `src/task.rs`, `src/task/` |
| what a node or a replica does while its disk works | `src/task/disk_wait.rs`, `src/task/node/repeat.rs` |
| the handover of the matchmaker set, which only a controller runs | `src/task/controller/handover.rs` |
| the helpers and the replicas that answer no controller | `src/task/controller/silence.rs` |
| the calls of a client and of an operator, the tickets | `src/handle.rs` |
| the must-reach marks | `src/probe.rs` |

`examples/journal.rs` is the main example, `examples/many_writers.rs` the one of a
journal that many writers share, claim and release, `examples/proxy_leaders.rs` the one of proxy
leaders and `examples/replicas.rs` the one of a replica tier; `examples/common/` holds the four
ports in memory, a small executor and the machines. The `checks` job runs each of them.

## Rules

- **Every task and the handle reach a node through an `AddressBook`.** Never read
  `JournalConfig::nodes` to reach a node: the pool grows after the journal starts.
- **Every task and the handle reach a batcher, an unbatcher, a proxy leader or a replica through
  `JournalConfig::place`**, read just before the packet leaves. The lists of `JournalConfig` and
  `JournalConfig::address` hold only the first places.
- **Each shard has one caller**, because the last `shard!` call is the whole truth. Several
  callers are right only when each one declares the shared state of the run (`Ledger`), as for
  the node pool and the replica tier.
- **A wrapper of a `Network` forwards `host`.** The method has no default: with a lost `host`,
  `shard!` names addresses that the simulation does not know, and it protects nothing.
- **A new probe goes on the must-reach list of journal-sim in the same pull request**
  (`crates/sim/journal-sim/tests/must_reach.rs` fails without it). An answer that no run can
  reach gets no probe, and its match arm says why.
- **The time limit of the storage is per I/O, never per call**: a load scans the whole store.
  The storage applies it (`Tunables::storage_timeout`).
- **No `Send` bound on a port**: a future is `Send` when the program's types are.
- A node never starts, finishes or publishes a handover of the matchmakers.
- Never call a task of the journal a "replica": a task has the name of its consensus role.
- This version has no cursor.
