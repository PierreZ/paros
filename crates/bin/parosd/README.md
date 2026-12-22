# parosd

The machine of a parosd cell: a library, and the program `parosd` on tokio.

```
parosd --listen 127.0.0.1:4501 --data ./cell/1 --cell 127.0.0.1:4501,127.0.0.1:4502,127.0.0.1:4503
```

- `--listen` is the address of the machine for ever. The machine refuses to
  start at another one, and it refuses port 0 and `0.0.0.0`.
- `--data` is the directory of its disk. One process at a time uses it: the
  program locks the file `LOCK` in it.
- `--cell`, or `PAROS_CELL`, names the machines of the cell. A machine that lost
  its disk asks them for the plan.

The program says on stderr what it found on its disk when it starts, and why it
stops when it fails. A machine whose manifest is damaged says so, and how many
stores it deletes: it goes on as a new machine. SIGINT and
SIGTERM end it at once with code 0. The other exit codes:

| Code | Meaning |
|---|---|
| 75 | the disk or the network failed: start the same command again. An address that the host does not have now counts here too, because it can come back |
| 70 | a wrong flag or a bug: the same command fails again |

Whoever runs the program starts it again after 75. `scripts/demo-cell.sh` has
the loop, and runs five machines on one host.

The library:

`parosd::run(providers, settings, watch)` is one process of a machine, and it
returns only on an error.

- `src/machine.rs`: `run`. It opens the disk, starts the tasks that the
  manifest names, and answers the calls of the cell.
- `src/flags.rs` and `src/main.rs`: the program.
- `src/disk.rs`: the manifest and the directory of each store, with the format
  rule.
- `src/tasks.rs`: runs the tasks of paros-journal, each on its own store.
- `src/watch.rs`: what a program sees of the tasks. A simulation puts its
  recorders there. A program that wants nothing gives `Unwatched`.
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
3. At a restart, it runs the tasks of its manifest at once. It waits for no
   other machine.
4. After it lost its disk, it draws a new id. It gets the plan from another
   machine, finds its old id at its own address, and answers that the nodes of
   that id are lost. The journals heal on their spares.

When the disk fails or does not answer in time, `run` returns
`MachineError::Failed`. The program must end the whole process and start it
again: a late write of the old process can still land.

## Examples

`examples/cell_sim.rs` runs `parosctl` against a cell of three played machines
under moonpool-sim. The controller dies after it wrote a journal and before it
answers. Run it with `cargo run -p parosd --example cell_sim`.

`examples/cell_journals.rs` asks the two journals of a running cell for their
leader and for a read, on real sockets. `scripts/demo-cell.sh` runs it.

## Limits

- No credential and no encryption: use `127.0.0.1`, or a network that you trust.
- Linux is the tested system. On macOS, a flush does not reach the drive, so a
  power cut can lose an acknowledged write.
- The program logs nothing between its start and its end.
- The machine does not read the control journal yet. It runs only the two
  journals of the cell, and it answers "not ready" to `open`, `list` and
  `list_tenants`.
- No machine is the controller yet, so `WhereIs` names none (#1898, the cell
  controller).
- A machine must read the control journal to its end before it answers `open`,
  `list` or `list_tenants`: `src/answer.rs` only turns a state into an answer.
