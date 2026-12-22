# parosd

The machine of a parosd cell, as a library. The program does not exist yet.
`parosd::run(providers, settings, watch)` is one process of a machine, and it
returns only on an error.

- `src/machine.rs`: `run`. It opens the disk, starts the tasks that the
  manifest names, and answers the calls of the cell.
- `src/disk.rs`: the manifest and the directory of each store, with the format
  rule.
- `src/follow.rs`: reads the control journal again and again, and gives the
  state of the cell to the machine. It answers the calls that need a new read.
- `src/tasks.rs`: runs the tasks of paros-journal, each on its own store.
- `src/watch.rs`: what a program sees of the disk that the machine found and of
  its tasks. A simulation puts its recorders there. A program that wants nothing gives `Unwatched`.
- `src/answer.rs`: the answer to each call of a cell, a pure function of the
  state that the machine holds.
- `src/join.rs`: the two calls that bring a machine in the cell. `plan` asks any
  machine for the plan, and `register` asks the controller.

The rules of a cell are in `crates/lib/paros-control`, and the design is in
`docs/design/cell.md`. `crates/sim/parosd-sim` runs five machines under faults.

## The life of a machine

1. A machine with an empty disk draws a random id and waits.
2. `parosctl init` gives it the plan of the cell. The machine writes the plan
   in its manifest, formats the stores that the plan gives to its id, and
   answers. Its tasks run.
3. It reads the control journal again and again. It formats and runs each task
   that a new record books on it. A read that fails changes nothing, and no
   read stops a task.
4. At a restart, it runs the tasks of its manifest at once. It waits for no
   other machine. It says "not ready" to a client until it read the control
   journal to its end.
5. After it lost its disk, it draws a new id. A damaged manifest is a lost disk:
   the machine deletes every store that is left, and tells `Watch::opened`
   first. It gets the plan from another
   machine and reads the control journal. It finds its old id at its own
   address, and answers that the nodes of that id are lost. The journals heal
   on their spares. It gets no new journal before it is registered, which
   needs #1898 (the cell controller).

When the disk fails or does not answer in time, `run` returns
`MachineError::Failed`. The program must end the whole process and start it
again: a late write of the old process can still land.

## Examples

`examples/cell_sim.rs` runs `parosctl` against a cell of three played machines
under moonpool-sim. The controller dies after it wrote a journal and before it
answers. Run it with `cargo run -p parosd --example cell_sim`.

## Limits

- No machine is the controller yet, so `WhereIs` names none (#1898, the cell
  controller).
- The state of a machine is as old as its last read (`Settings::follow`). It is
  enough to open a journal that it holds. Before the machine says that a journal
  or a tenant is not there, or gives a list, it reads the control journal again.
  Without a majority of that journal these calls say "not ready", within two
  times `Settings::slow_read` when the disk of the machine is not slow.
