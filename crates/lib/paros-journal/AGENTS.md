# paros-journal

The journal as a library (stage 1 of the journal plan:
<https://claude.ai/artifact/MwHhXTvf22h5sRTFfnHhZS>, tab "Stage 1: the
journal"). Layer 2 of `scripts/layers.sh`: pure, no runtime, no I/O. The
one crate outside the workspace is `moonpool-buggify` (`FAULT_MARKS` of
`scripts/layers.sh`): its `hint!` marks name the moments where a simulation
may crash a task, and do nothing outside a simulation.

- `src/config.rs` → `JournalConfig` (the id, the address of each task, the
  `Tunables`), `Role`, `Address`; `node_config` and `matchmaker_config` give
  the configuration of the core.
- `src/ports.rs` → the four traits: `Storage` (one trait for the shapes of
  storage, `Image` + `Write`), `Network` (`receive` is cancel safe),
  `Clock`, `Random`. No `Send` bound: a future is `Send` when the program's
  types are.
- `src/wire.rs` → `Packet` (the eight calls), `ClientCall`, `ClientAnswer`.
- `src/task.rs` + `src/task/` → `run_node` and `run_matchmaker`: one plain
  loop each. Take one input, step, persist the batch, `hint!`, send, answer,
  advance. Inputs wait while a batch is in flight.
- `src/handle.rs` → `Handle` (write, read, set_leader, truncate), its
  `Receiver`, `Written`, `Page`, `CallError`. A call that left for a node and
  got no answer is `Unknown` and is never sent again by the handle.
- `src/race.rs` → `first` (the first of two futures) and `Mailbox` (one
  answer for one waiting call), std only.
- `examples/journal.rs` → the one example, run by the `checks` job. It has
  its own small executor, since the crate has no runtime.

Rules: the root `AGENTS.md`. Never the word "replica" for a task of the
journal: the library gives tasks, named by their consensus role. Not in
this version: a cursor, many writers, a change of members, paros-host.
