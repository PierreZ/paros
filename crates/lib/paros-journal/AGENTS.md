# paros-journal

The journal as a library (stage 1 of the journal plan:
<https://claude.ai/artifact/MwHhXTvf22h5sRTFfnHhZS>, tab "Stage 1: the
journal"). Layer 2 of `scripts/layers.sh`: pure, no runtime, no I/O. The
one crate outside the workspace is `moonpool-buggify` (`FAULT_MARKS` of
`scripts/layers.sh`): its `hint!` marks name the moments where a simulation
may crash a task, and its `shard!` declarations name the holders of the
data; both do nothing outside a simulation.

- `src/config.rs` → `JournalConfig` (the id, the address of each task, the
  first configuration `members`, the `Tunables`), `Role`, `Address`;
  `node_config` and `matchmaker_config` give the configuration of the core.
  The nodes are the pool; a node outside `members` is a spare.
- `src/ports.rs` → the four traits: `Storage` (one trait for the shapes of
  storage, `Image` + `Write`), `Network` (`receive` is cancel safe),
  `Clock`, `Random`. No `Send` bound: a future is `Send` when the program's
  types are. `Network::host` has no default, so a wrapper must forward it
  (a lost `host` makes `shard!` name addresses that a simulation does not
  know, and it protects nothing).
- `src/wire.rs` → `Packet` (the nine calls), `ClientCall`, `ClientAnswer`,
  and for the operator `Members`, `ChangeRefusal`, `RetireWait`.
- `src/shard.rs` → the two shards of a journal (its nodes, its
  matchmakers), `replication`, `declare_first`. The leader declares the
  configurations in force after each batch when they changed: `next` while
  a configuration before them is in force (a move), none once the garbage
  collection is effective.
- `src/task.rs` + `src/task/` → `run_node` and `run_matchmaker`: one plain
  loop each. Take one input, step, persist the batch, `hint!`, send, answer,
  advance. Inputs wait while a batch is in flight.
- `src/handle.rs` → `Handle` (write, read, set_leader, truncate; members,
  reconfigure, retire), its `Receiver`, `Written`, `Page`, `CallError`. A
  call that left for a node and got no answer is `Unknown` and is never sent
  again by the handle. `reconfigure` is a compare-and-set on the `since` of
  the configuration in force; `retire` goes to the node itself, which
  retires on the floor that a leader's beat carried (`may_retire_heard`),
  and `run_node` then returns `Ok(())`.
- `src/race.rs` → `first` (the first of two futures) and `Mailbox` (one
  answer for one waiting call), std only.
- `examples/journal.rs` → the one example, run by the `checks` job. It has
  its own small executor, since the crate has no runtime.

Rules: the root `AGENTS.md`. Never the word "replica" for a task of the
journal: the library gives tasks, named by their consensus role. Not in
this version: a cursor, many writers, a handover of the matchmakers (the
next pull request of step 4), paros-host.
