# paros-journal-moonpool

The moonpool side of the journal: it implements the four ports of paros-journal. Layer 6 of
`scripts/layers.sh`: an adapter, the only kind of crate that does I/O. moonpool comes from one
git commit, through the `[patch.crates-io]` of the root `Cargo.toml`, the same commit for every
moonpool line of the workspace, until moonpool publishes it.

## Where a change goes

Each module's doc (`//!`) says what it does and why; read it before you change the module.

| Concern | File |
|---|---|
| the network on moonpool-rpc, the mailboxes and their limits | `src/network.rs` |
| the largest packet of a journal and the frame that holds it | `src/frame.rs` |
| the one-way methods and the bytes of a packet | `src/methods.rs` |
| the stores on moonpool-journal, damage and refusals, the scrub | `src/storage.rs`, `src/storage/` |
| the time limit of each I/O | `src/storage/bounded.rs` |
| the I/O in pieces, and the count that says that a disk works | `src/storage/pieces.rs` |
| the list of a program, whole or lost, never older | `src/storage/list.rs` |
| the address of a task, the clock and the random values | `src/address.rs`, `src/time.rs` |

`examples/journal_sim.rs` runs the journal under moonpool-sim and `examples/journal_tokio.rs`
runs the same program on real sockets; the `checks` job runs both. Each judge of
`tests/two_journals.rs` has a control that must turn red.

## Rules

- **Evidence of damage loses the task.** A store that refuses with `storage::is_damage` lost
  what it held, so a program never runs the task again under its id: it heals around it, as for
  a wiped disk. A matchmaker store with no journal refuses with `storage::is_gone`: to a
  program that formatted it, it is lost too. Any other refusal is a broken rule of the store,
  and a failure of the provider is only a restart of the process.
- **Every packet fits the frame** (`frame_bytes`). A cell fixes the write limits once, for all
  its journals, because a runtime fixes its frame when it starts.
- **The network has no fault point of its own**: a packet leaves as one moonpool-rpc `send`, at
  most once, and moonpool-sim places the faults.
- If moonpool-rpc or moonpool-journal lacks something, fix it in its own moonpool pull request.
