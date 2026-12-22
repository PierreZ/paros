# parosd

The machine of a cell. Layer 9 of `scripts/layers.sh`: it stands on
paros-client, because a machine finds the controller as a client does.

- `src/machine.rs` → `run`, `Settings`, `MachineError`. `Failed` asks for a
  restart of the whole process, `Broken` is a bug.
- `src/flags.rs` → `Flags`, the command line, and what it refuses. `src/main.rs`
  → the lock, the runtime, the signals and the exit codes, and nothing else.
- `src/disk.rs` → the manifest (`EntryList` of paros-journal-moonpool) and the
  stores. The order never changes: format the store, write "formatted", run the
  task. A lost manifest makes a new machine, and its stores are deleted first.
- `src/tasks.rs` → one future for each task. `src/watch.rs` → `Watch`, the
  place where a simulation sees the ports of each task.
- `src/answer.rs` → the answers, pure functions of `Option<&Cell>`. `None`, or a
  copy below the position of the request, is `NotReady`, never `NotFound`.
  `where_is` takes the controller from its caller: the election knows it.
- `src/join.rs` → `plan`, `register`, `JoinError`.
- `examples/cell_sim.rs` → real calls, a real client and real commands, with
  played machines. The `checks` job runs it.
- `examples/cell_journals.rs` → the leader and a read of the two journals of a
  running cell. `scripts/demo-cell.sh` runs it.
- `tests/answers.rs` → one test for each rule of the answers.
- `tests/flags.rs` → the command line.
- `scripts/demo-cell.sh` → the two programs on real sockets. The `checks` job
  runs it.
- `tests/machine.rs` → real machines with no fault: what a machine and
  `cell init` refuse. parosd-sim runs the machine under faults.

Rules: the root `AGENTS.md`.
