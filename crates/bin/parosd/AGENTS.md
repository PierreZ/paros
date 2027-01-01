# parosd

The machine of a cell. Layer 9 of `scripts/layers.sh`: it stands on
paros-client, because a machine finds the controller as a client does.

- `src/machine.rs` → `run`, `Settings`, `MachineError`. `Failed` asks for a
  restart of the whole process, `Broken` is a bug. The machine makes one `Health` of
  moonpool at its start. The loop sets its top from `open` of paros-control each time it
  shows its state, and the report carries `health.report()` (`ReportReply.state`).
- `src/flags.rs` → `Flags`, the command line, and what it refuses. `src/main.rs`
  → the lock, the runtime, the signals, the exit codes and the lines on stderr,
  and nothing else. What only it needs is
  in the feature `program`: the library also builds for the browser.
- `src/disk.rs` → the manifest (`EntryList` of paros-journal-moonpool) and the
  stores. The order never changes for a task with a store: format the store, write
  "formatted", run the task. A task with an index and no store can run before
  (`Start::Inherited`). A lost manifest makes a new machine, and its stores are deleted first.
  `Watch::opened` hears of it before that.
- `src/copies.rs` → what the machine tells the fault engine of a simulation about
  its lost and new stores. The loss comes before the new task starts.
- `src/follow.rs` → the reader of the control journal. It gives a state only
  after a whole read, and a failed read gives none. A request that waits for a
  read gets one that began after it.
- `src/controller.rs` → `run_cell_controller`: the election, then one reign for
  each term. It does each `Step` of `Reign` and decides nothing: a rule goes in
  `cell/reign.rs` of paros-control. It asks for the step again just before a
  write. `src/controller/health.rs` → the asks of the health check, beside the
  reign. `src/controller/create.rs` → one request that ends in a
  record. A declaration of `forming` ends with its `Declared`, unless the write
  was sent. `src/controller/register.rs` → what a registration checks first.
  `src/controller/seats.rs` → the seats of a lost machine.
  `src/controller/moves.rs` → the tasks of a silent machine, the withdrawal of a replaced node or matchmaker, then the tasks that move to even out the cell. Each look sets the part `cell balancer` of the `Health` of the machine, which the office holds: it closes when the machine loses the lease.
  `src/controller/compact.rs` → the checkpoint and the truncate.
- `src/register.rs` → the register of the election, in memory, beside the loop that waits
  for the disk. `src/shown.rs` → `WhereIs` and the report, beside it too, from the state
  that the loop showed last.
- `src/journal.rs` → `open`, for the reader, the controller and the election.
- `src/helpers.rs` → `Helpers`, the places that every configuration of one journal shares.
- `src/tasks.rs` → one future for each task. `src/watch.rs` → `Watch`, the
  place where a simulation sees the ports of each task, the journals of the
  cell, the registers of the election and the steps of the controller.
- `src/metrics.rs` → the numbers. A label has a fixed set of values: no name of a
  tenant or a journal, no id. A `Caller` goes with its request to the place that
  answers, and its end records the call. What is taken (`hold`) is given back by a
  drop. Measure time with `Exact`: another clock of a simulation moves when it is
  read. `numbers.rs` of parosd-sim judges the counts of the stores and the packets, and
  the gauges of a whole cell.
- `src/decisions.rs` → `Decisions`: the last decision of each controller of a journal, and
  since when it stands.
- `src/parked.rs` → `Parked`: the requests to open a journal that wait for a newer
  description of it, each one until its limit.
- `src/load.rs` → `Window`: the load between two readings of the host. An unknown number
  is absent, never zero. `load.rs` of parosd-sim judges it.
- `src/answer.rs` → the answers, pure functions of `Option<&Cell>`. `None`, or a
  copy below the position of the request, is `NotReady`, never `NotFound`.
  `is_enough` names the only answers that an old state may give.
  `where_is` takes the controller from its caller: the election knows it.
- `src/place.rs` → `Maps`, the newest map of the universe that the machine has, and
  `refusal`: "not here" for a namespace of another cell, never "no such tenant".
- `src/join.rs` → `known`, `plan`, `register`, `Known`, `JoinError`.
- `examples/cell.rs` → a program that uses a cell of five machines under
  moonpool-sim. The `checks` job runs it.
- `examples/cell_journals.rs` → the leader and a read of the two journals of a
  running cell. `scripts/demo-cell.sh` runs it.
- `tests/answers.rs` → one test for each rule of the answers.
- `tests/flags.rs` → the command line and the variables.
- `scripts/cell.sh` → a cell on this host to use by hand (`docs/demo.md`).
- `compose.yaml` and `scripts/compose.sh` → the same with Docker, for a person who
  uses paros. The flake builds the image.
- `scripts/demo-cell.sh` → the two programs on real sockets. The `checks` job
  runs it.
- `scripts/demo-compose.sh` → the tour of `docs/demo.md` on containers. Run it by
  hand, no job does. `scripts/lib/demo-steps.sh` has the steps of both.
- `tests/machine.rs` → real machines with no fault: what a machine and
  `cell init` refuse, and what a machine says of its disk. parosd-sim runs the machine under faults.
- `tests/client/` → clients of a cell of five real machines, in the campaigns
  profile. `cell.rs` has the machines and the faults that a test asks for,
  `slow_disk.rs` a disk that is slow to make a store,
  `journal_calls.rs` two clients that write and read one journal, and
  `scenarios.rs` the client scenarios of `docs/design/cell.md`. A client or a
  machine that breaks a rule must turn its judge red.

Rules: the root `AGENTS.md`.
