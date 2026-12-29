# parosd

The machine of a parosd cell: a library, and the program `parosd` on compio,
a runtime with one thread.

```
parosd --listen 127.0.0.1:4501 --data ./cell/1 --cell 127.0.0.1:4501,127.0.0.1:4502,127.0.0.1:4503,127.0.0.1:4504
```

- `--listen` is the address of the machine for ever. The machine refuses to
  start at another one, and it refuses port 0 and `0.0.0.0`.
- `--data` is the directory of its disk. One process at a time uses it: the
  program locks the file `LOCK` in it.
- `--cell`, or `PAROS_CELL`, names the machines of the cell. A machine that lost
  its disk asks them for the plan.
- `--cell-id`, or `PAROS_CELL_ID`, is the id of the cell, 16 hexadecimal digits
  that `parosctl status cell` prints. It is not needed. With it, the machine never
  joins another cell: it ends with code 70 when its disk, or every other machine
  of `--cell`, is of another one. When some of these machines are silent, it logs
  a warning and asks again.
- `--metrics`, or `PAROSD_METRICS`, answers the numbers of the machine at
  `http://IP:PORT/metrics`, for a Prometheus server. Without it, no such port is
  open. The port has no credential, so give it an address that only your own
  network reaches. When another program has the port, the machine
  runs, logs a warning and tries again. `monitoring/alerts.yml`, at the root of
  this repository, holds the alerts of a cell, each with what to do. They want a Prometheus for
  each cell, with the machines in a scrape job of the name `paros`.

The program logs on stderr, one line for each fact: what it found on its disk,
which journals it runs tasks for, a task that ended, when it becomes the
controller, and the error that ends it. It warns before it deletes the stores of
an older machine. `--log`, or `PAROSD_LOG`, sets the level.

A variable `PAROS_*`, `PAROSD_*` or `PAROSCTL_*` that no program of paros reads
ends the program with code 70, so a typing error does not run with a default. The
list is `paros_client::variables`. Kubernetes adds such variables for a service
with the name `paros`: `enableServiceLinks: false` in the pod stops that.

SIGINT and SIGTERM end the program at once with code 0. A start waits up to ten
seconds for the lock and one second for the port, because the process before it
can still end. The other exit codes:

| Code | Meaning |
|---|---|
| 75 | the disk or the network failed: start the same command again. An address that the host does not have now counts here too, because it can come back |
| 70 | a wrong flag, a wrong variable, a record of a newer version of parosd or a bug: the same command fails again |

The program raises its soft limit of open files to the hard one: each store
holds about four files.

On Linux the program runs on `io_uring` only. When the system refuses
`io_uring_setup`, the program ends with code 70 and names what can forbid it: the seccomp profile of the
container must allow `io_uring_setup`, `io_uring_enter` and `io_uring_register`
(the default one of Docker does not, `compose.seccomp.json` does), or the sysctl
`kernel.io_uring_disabled` of the host. When the runtime cannot start for another
reason, no memory for example, the code is 75. macOS has no `io_uring`: there
it runs on the polling driver of compio, for development.

Whoever runs the program starts it again after 75. `scripts/cell.sh` has the
loop, and keeps a cell of five machines on one host (`nix run .#cell`).
`docs/demo.md` is a tour of it.

The library:

`parosd::run(providers, settings, watch)` is one process of a machine, and it
returns only on an error.

- `src/machine.rs`: `run`. It opens the disk, starts the tasks that the
  manifest names, and answers the calls of the cell.
- `src/flags.rs` and `src/main.rs`: the program.
- `src/events.rs`: the lines of the log.
- `src/disk.rs`: the manifest and the directory of each store, with the format
  rule.
- `src/follow.rs`: reads the control journal again and again, and gives the
  state of the cell to the machine. It answers the calls that need a new read.
- `src/controller.rs`: the candidate for the controller of the cell, and the
  controller while the machine has the turn. `src/controller/create.rs`: how
  it creates a tenant or a journal. `src/controller/seats.rs`: how it gives the
  seats of a lost machine to the one that replaced it.
- `src/register.rs`: the register of the election, in memory. It answers the candidates
  while the machine waits for its disk.
- `src/journal.rs`: opens the two journals of the cell.
- `src/tasks.rs`: runs the tasks of paros-journal, each on its own store.
- `src/metrics.rs`: every number of a machine, with its meaning. The machine
  records into `Watch::metrics` and does not know Prometheus: `src/main.rs`
  gives it a `MemoryMetrics` and serves its text.
- `src/watch.rs`: what a program sees of the disk that the machine found, of
  its tasks and of the controller. A simulation puts its recorders there. A
  program that wants only what the machine found gives `Reports`, with
  `NoMetrics` when it wants no numbers.
- `src/answer.rs`: the answer to each call of a cell, a pure function of the
  state that the machine holds.
- `src/join.rs`: the two calls that bring a machine in the cell. `plan` asks any
  machine for the plan, and `register` asks the controller.

The controller does one thing at a time. When the control journal is long, it
writes a checkpoint and truncates the journal before the next request. A create
that has no answer waits while the controller finds out whether its record
landed. Every call to a machine that does not serve gets "not ready", and the
client asks again.

The rules of a cell are in `crates/lib/paros-control`, and the design is in
`docs/design/cell.md`. `crates/sim/parosd-sim` runs five machines under faults.

## The life of a machine

1. A machine with an empty disk draws a random id and waits.
2. `parosctl cell init` gives it the plan of the cell. The machine writes the plan
   in its manifest, formats the stores that the plan gives to its id, and
   answers. Its tasks run.
3. It reads the control journal again and again. It formats and runs each task
   that a new record books on it. A read that fails changes nothing. When a record gave the
   place of a task to another machine, it stops the task. The store of a replica stays until
   the new one holds as much.
4. At a restart, it runs the tasks of its manifest at once. It waits for no
   other machine. It says "not ready" to a client until it read the control
   journal to its end.
5. After it lost its disk, it draws a new id. A damaged manifest is a lost disk:
   the machine deletes every store that is left, and tells `Watch::opened`
   first. It gets the plan from another machine and reads the control journal.
   It finds its old id at its own address, and answers that the nodes of that id
   are lost. The journals heal on their spares. It also runs the proxy leaders,
   the batchers and the unbatchers of that id at once, because they keep nothing on
   disk. It registers its new id with the controller, which gives it the seats of
   the old id. It runs a replica only with its seat, from an empty store, and then
   it gets new journals. A machine that finds only the store of a replica damaged
   formats that store again, and keeps its id.
6. When its old disk comes back after that, the machine reads that another one
   took its address, and stops with `MachineError::Broken`.
7. When it reads a record of the control journal that its version cannot read, it
   stops with `MachineError::Broken` too. A newer version wrote the record. A machine
   that goes on without it holds another state than the others, and could decide from
   it as the controller. Start the newer version on the same disk.

When the disk fails or does not answer in time, `run` returns
`MachineError::Failed`. The program must end the whole process and start it
again: a write that ran out of time can still land until its process is gone.

## Examples

`examples/cell.rs` runs a program against a cell of five real machines under
moonpool-sim. Two tenants use one journal name. Then one machine dies, and both
journals go on. Run it with `cargo run -p parosd --example cell`.

`examples/cell_journals.rs` asks the two journals of a running cell for their
leader and for a read, on real sockets. `scripts/demo-cell.sh` runs it.

## Limits

- No credential and no encryption: use `127.0.0.1`, or a network that you trust.
- Linux is the tested system. On macOS, a flush does not reach the drive, so a
  power cut can lose an acknowledged write.
- A machine that starts with an empty or wrong `--data` directory at the address
  of another one takes its place for good.
- A machine that formats or checks its stores does nothing else meanwhile. When
  its disk is so slow that this takes longer than the lease, a controller loses
  its turn, and another machine takes over.
- The state of a machine is as old as its last read (`Settings::follow`). It is
  enough to open a journal that it holds. Before the machine says that a journal
  or a tenant is not there, or gives a list, it reads the control journal again.
  A slow read holds the call as long as it goes on, and the client asks other machines
  meanwhile. Without the quorums of that journal the read fails, and these calls say
  "not ready".
