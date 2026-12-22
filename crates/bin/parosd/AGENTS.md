# parosd

The machine of a cell. Layer 9 of `scripts/layers.sh`: it stands on
paros-client, because a machine finds the controller as a client does.

- `src/machine.rs` → `run`, `Settings`, `MachineError`. `Failed` asks for a
  restart of the whole process, `Broken` is a bug.
- `src/flags.rs` → `Flags`, the command line, and what it refuses. `src/main.rs`
  → the lock, the runtime, the signals, the exit codes and the lines on stderr,
  and nothing else.
- `src/disk.rs` → the manifest (`EntryList` of paros-journal-moonpool) and the
  stores. The order never changes: format the store, write "formatted", run the
  task. A lost manifest makes a new machine, and its stores are deleted first.
  `Watch::opened` hears of it before that.
- `src/follow.rs` → the reader of the control journal. It gives a state only
  after a whole read, and a failed read gives none. A request that waits for a
  read gets one that began after it.
- `src/tasks.rs` → one future for each task. `src/watch.rs` → `Watch`, the
  place where a simulation sees the ports of each task.
- `src/answer.rs` → the answers, pure functions of `Option<&Cell>`. `None`, or a
  copy below the position of the request, is `NotReady`, never `NotFound`.
  `is_enough` names the only answers that an old state may give.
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
  `cell init` refuse, and what a machine says of its disk. parosd-sim runs the machine under faults.
- `tests/journal_calls.rs` → two clients that write and read one journal of a
  cell of real machines, with cuts. The test plays the controller. It runs in
  the campaigns profile. A client that breaks a rule must turn its judge red.

Rules: the root `AGENTS.md`.
